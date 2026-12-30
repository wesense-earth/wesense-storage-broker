"""Parquet archive builder — exports readings to deterministic Parquet files."""

import asyncio
import base64
import hashlib
import io
import json
import logging
from datetime import datetime, timezone


import pyarrow as pa
import pyarrow.parquet as pq
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from wesense_ingester.ids.reading_id import generate_reading_id
from wesense_ingester.pipeline import CANONICAL_FIELDS, CANONICAL_FIELDS_V1
from wesense_ingester.signing.keys import IngesterKeyManager
from wesense_ingester.signing.trust import TrustStore

from wesense_gateway.archive.manifest import (
    build_manifest,
    build_trust_snapshot_from_readings,
    compute_readings_hash,
)
from wesense_gateway.archive import BACKGROUND_QUERY_SETTINGS
from wesense_gateway.archive.verifier import verify_signatures
from wesense_gateway.backends.base import StorageBackend

logger = logging.getLogger(__name__)


class ArchiveVerificationError(Exception):
    """A region-day has signed readings but none of them verify."""

# ClickHouse column name for each canonical (signed) field. Only the transport
# field is named differently in storage.
_STORAGE_NAME = {"sensor_transport": "transport_type"}

# Signature metadata stored alongside the canonical fields (not itself signed)
SIGNATURE_COLUMNS = [
    "ingester_id", "key_version", "signing_payload_version", "public_key", "signature",
]

# Every signed field plus signature metadata, in ClickHouse names. Derived from
# the canonical field list so the archive query can never drop a signed field:
# a missing field is rebuilt as its default and the signature no longer verifies.
SIGNED_COLUMNS = [_STORAGE_NAME.get(f, f) for f in CANONICAL_FIELDS] + SIGNATURE_COLUMNS

# Nullable in the canonical reading: None must stay None (not 0) to verify
NULLABLE_FLOAT_COLUMNS = {"latitude", "longitude", "altitude"}
_FLOAT_COLUMNS = {"value"} | NULLABLE_FLOAT_COLUMNS
_UINT_COLUMNS = {"key_version", "signing_payload_version"}


def _parquet_type(name: str) -> pa.DataType:
    if name in _FLOAT_COLUMNS:
        return pa.float64()
    if name in _UINT_COLUMNS:
        return pa.uint32()
    return pa.string()


# Parquet schema v2: reading_id + every signed field + signature metadata, so an
# archive can be verified on its own. Timestamp is ISO 8601 (UTC).
PARQUET_SCHEMA = pa.schema(
    [("reading_id", pa.string())] + [(name, _parquet_type(name)) for name in SIGNED_COLUMNS]
)

# A day with only v1 readings keeps the v1 columns, so every station writes it byte for
# byte the same whether or not it knows a newer version
_AFTER_V1 = {_STORAGE_NAME.get(f, f) for f in CANONICAL_FIELDS} - {_STORAGE_NAME.get(f, f) for f in CANONICAL_FIELDS_V1}
PARQUET_SCHEMA_V1 = pa.schema([field for field in PARQUET_SCHEMA if field.name not in _AFTER_V1])


def _own_key(row: dict) -> Ed25519PublicKey | None:
    """The row's public key, or None where it has none that can be used."""
    try:
        return Ed25519PublicKey.from_public_bytes(base64.b64decode(row["public_key"], validate=True))
    except (KeyError, ValueError, TypeError):
        return None


def _keeps_values(new: dict, old: dict) -> bool:
    for c in SIGNED_COLUMNS:
        # The timestamp is part of the reading ID, which the two already share
        if c in SIGNATURE_COLUMNS or c == "timestamp" or old.get(c) in (None, ""):
            continue
        a, b = new.get(c), old[c]
        if a == b or (a != a and b != b):  # NaN
            continue
        # Earlier file formats wrote a missing position as 0
        if a is None and b == 0 and c in NULLABLE_FLOAT_COLUMNS:
            continue
        return False
    return True


def row_hash(reading: dict) -> bytes:
    """Identifies one signed copy of a reading: 32 bytes."""
    return hashlib.sha256(reading["signature"].encode()).digest()


def read_parquet(data: bytes) -> list[dict] | None:
    """
    The rows of an archive file, in this or an older format, or None for one holding
    columns this version does not know (newer), which it must not rewrite.
    """
    table = pq.read_table(io.BytesIO(data))
    columns = set(table.column_names)
    if not {"reading_id", "signature"} <= columns <= set(PARQUET_SCHEMA.names):
        return None
    return table.to_pylist()


def rows_not_held(data: bytes, held: set[bytes]) -> bytes | None:
    """For a peer: the rows of an archive file whose hashes it does not have, as Parquet."""
    rows = [r for r in read_parquet(data) or [] if row_hash(r) not in held]
    return ParquetArchiveBuilder._export_parquet(None, rows) if rows else None


class ParquetArchiveBuilder:
    """
    Builds Parquet archives from ClickHouse readings.

    Subdivision-level partitioning:
        {country}/{subdivision}/{YYYY}/{MM}/{DD}/readings.parquet

    A file is only ever replaced by one holding all of its readings. A signed copy that
    cannot be verified gives way to a verified copy that keeps all its values.
    """

    def __init__(
        self,
        ch_client,
        trust_store: TrustStore,
        key_manager: IngesterKeyManager,
        backend: StorageBackend,
    ):
        self._ch = ch_client
        self._trust_store = trust_store
        self._key_manager = key_manager
        self._backend = backend
        # Rewriting a file is read, merge, store: one at a time
        self._lock = asyncio.Lock()

    async def archive_period(
        self, period: str, country: str, subdivision: str,
        peer: bytes | None = None, stored: list[dict] | None = None,
    ) -> dict | None:
        """
        Bring one country/subdivision/day up to date.

        The file is the rows it already holds, plus any verified reading it lacks from
        ClickHouse (`stored`, if the caller has read them) or from `peer` (Parquet rows
        another station sent). A peer merge leaves the database to the scheduler.

        Returns the new manifest, or None if there was nothing to add.
        """
        async with self._lock:
            date_parts = period.split("-")
            base_path = f"{country}/{subdivision}/{date_parts[0]}/{date_parts[1]}/{date_parts[2]}"
            existing = await self._backend.retrieve(f"{base_path}/readings.parquet")

            loop = asyncio.get_event_loop()
            merged = await loop.run_in_executor(
                None, self._merge, period, country, subdivision, existing, peer, stored
            )
            if merged is None:
                return None
            rows, parquet_bytes, failed = merged

            # Trust snapshot — sourced directly from the readings' public_key column.
            # Makes archives self-contained without any live TrustStore dependency.
            trust_snapshot = build_trust_snapshot_from_readings(rows)
            reading_ids = sorted(r["reading_id"] for r in rows)
            readings_hash = compute_readings_hash(reading_ids)
            trust_snapshot_json = json.dumps(trust_snapshot, sort_keys=True, indent=2)
            trust_snapshot_hash = hashlib.sha256(trust_snapshot_json.encode()).hexdigest()

            manifest = build_manifest(
                period=period,
                region=country,
                subdivision=subdivision,
                verified_count=len(rows),
                failed_count=failed,
                readings_hash=readings_hash,
                trust_snapshot_hash=trust_snapshot_hash,
                key_manager=self._key_manager,
            )

            await self._backend.store(f"{base_path}/readings.parquet", parquet_bytes)
            await self._backend.store(f"{base_path}/trust_snapshot.json", trust_snapshot_json.encode())
            await self._backend.store(f"{base_path}/manifest.json", json.dumps(manifest, indent=2).encode())

            logger.info(
                "Archived %s/%s/%s — %d readings, hash=%s...",
                country, subdivision, period, len(rows), readings_hash[:16],
            )
            return manifest

    async def reencode(self, period: str, country: str, subdivision: str) -> None:
        """
        Write the file again from its own rows, if this station would write them
        differently: superseded copies are dropped, and the bytes depend on the
        Parquet writer's version as well as the rows.
        """
        async with self._lock:
            path = f"{country}/{subdivision}/{period.replace('-', '/')}/readings.parquet"
            existing = await self._backend.retrieve(path)
            rows = read_parquet(existing) if existing else None
            if rows is None:
                return
            data = await asyncio.get_event_loop().run_in_executor(
                None, lambda: self._export_parquet(self._without_superseded(rows))
            )
            if data != existing:
                await self._backend.store(path, data)

    def _merge(
        self, period: str, country: str, subdivision: str,
        existing: bytes | None, peer: bytes | None, stored: list[dict] | None,
    ) -> tuple[list[dict], bytes, int] | None:
        """(all rows, the file, failed count), or None if the file must stay as it is."""
        key = f"{country}/{subdivision}/{period}"
        held = read_parquet(existing) if existing else []
        if held is None:
            logger.warning("%s: the archive file has a different set of columns; left as it is", key)
            return None

        if peer is not None:
            stored = []
        elif stored is None:
            stored = self._query_readings(period, country, subdivision)
        verified, failed = verify_signatures(stored, self._trust_store)
        if failed:
            logger.warning(
                "%s: %d of %d signed readings in the database do not verify and are left out",
                key, failed, len(stored),
            )

        have = {r["signature"] for r in held}
        added = []
        received = self._verify_peer_rows(peer, period, country, subdivision) if peer else []
        for reading in verified + received:
            if reading["signature"] not in have:
                have.add(reading["signature"])
                added.append(reading)

        if not added:
            if stored and not verified and not held:
                raise ArchiveVerificationError(
                    f"{key}: none of {failed} signed readings verify, so no archive was "
                    "written. The stored rows differ from what was signed; see "
                    "scripts/repair_signed_fields.py and the Data Integrity docs."
                )
            return None

        rows = self._without_superseded(held + added)
        return rows, self._export_parquet(rows), failed

    def _without_superseded(self, rows: list[dict]) -> list[dict]:
        """
        Drop each copy that does not verify where a verified copy of the same reading
        keeps every value it holds, so that nothing but the bad signature is lost.
        """
        keyed = []
        for row in rows:
            if _own_key(row):
                ts = row.get("_ts_unix")
                keyed.append(row if ts is not None else
                             {**row, "_ts_unix": int(datetime.fromisoformat(row["timestamp"]).timestamp())})
        verified, _ = verify_signatures(keyed, self._trust_store)
        good = {r["signature"] for r in verified}
        readings: dict[str, list[dict]] = {}
        for r in verified:
            readings.setdefault(r["reading_id"], []).append(r)
        return [
            r for r in rows
            if r["signature"] in good
            or not any(_keeps_values(new, r) for new in readings.get(r["reading_id"], ()))
        ]

    def _verify_peer_rows(
        self, data: bytes, period: str, country: str, subdivision: str
    ) -> list[dict]:
        """Rows from another station that carry a valid signature and belong in this file."""
        rows = read_parquet(data)
        if rows is None:
            raise ValueError("a peer sent rows with a different set of columns")

        candidates = []
        for reading in rows:
            try:
                ts = datetime.fromisoformat(reading["timestamp"])
                belongs = (
                    ts.astimezone(timezone.utc).date().isoformat() == period
                    and reading["geo_country"] == country
                    and reading["geo_subdivision"] == subdivision
                    and reading["ingester_id"] and reading["signature"]
                )
                # Without a usable key of its own a row cannot be checked at all
                belongs = belongs and _own_key(reading) is not None
            except (ValueError, TypeError):
                belongs = False
            if belongs:
                reading["_ts_unix"] = int(ts.timestamp())
                reading["reading_id"] = generate_reading_id(
                    reading["device_id"], reading["_ts_unix"],
                    reading["reading_type"], reading["value"],
                )
                candidates.append(reading)

        verified, _ = verify_signatures(candidates, self._trust_store)
        if len(verified) != len(rows):
            logger.warning(
                "%s/%s/%s: refused %d of %d rows from a peer",
                country, subdivision, period, len(rows) - len(verified), len(rows),
            )
        return verified

    def _query_readings(
        self, period: str, country: str, subdivision: str
    ) -> list[dict]:
        """Signed readings for one country/subdivision/day."""
        return self._query_day(period, [(country, subdivision)]).get((country, subdivision), [])

    def _query_day(
        self, period: str, regions: list[tuple[str, str]]
    ) -> dict[tuple[str, str], list[dict]]:
        """Query ClickHouse for the signed readings of one day in the given regions.

        One query for many regions: each scans the whole month, so asking region by
        region repeats that scan. All accepted readings are archived (both locally
        ingested and P2P-received).
        """
        columns = SIGNED_COLUMNS
        query = f"""
            SELECT {", ".join(columns)}
            FROM sensor_readings FINAL
            WHERE toDate(timestamp) = {{period:String}}
              AND concat(geo_country, '/', geo_subdivision) IN {{regions:Array(String)}}
              AND signature != ''
            ORDER BY device_id, reading_type, timestamp
        """
        result = self._ch.query(
            query,
            parameters={
                "period": period,
                "regions": [f"{country}/{subdivision}" for country, subdivision in regions],
            },
            settings=BACKGROUND_QUERY_SETTINGS,
        )

        readings: dict[tuple[str, str], list[dict]] = {}
        for row in result.result_rows:
            reading = dict(zip(columns, row))

            # Preserve unix timestamp for signature verification and reading_id
            ts = reading["timestamp"]
            if hasattr(ts, "timestamp"):
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                reading["_ts_unix"] = int(ts.timestamp())
                reading["timestamp"] = ts.isoformat()
            else:
                ts = datetime.fromisoformat(str(ts))
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                reading["_ts_unix"] = int(ts.timestamp())

            reading["reading_id"] = generate_reading_id(
                reading["device_id"],
                reading["_ts_unix"],
                reading["reading_type"],
                reading["value"],
            )
            key = (reading["geo_country"], reading["geo_subdivision"])
            readings.setdefault(key, []).append(reading)

        return readings

    def _export_parquet(self, readings: list[dict]) -> bytes:
        """Export readings to a deterministic Parquet file."""
        # Two signed copies of one reading share an ID, so the signature breaks the tie
        readings_sorted = sorted(
            readings, key=lambda r: (r.get("reading_id", ""), r.get("signature", ""))
        )

        newest = max((int(r.get("signing_payload_version") or 1) for r in readings_sorted), default=1)
        schema = PARQUET_SCHEMA if newest > 1 else PARQUET_SCHEMA_V1

        if newest > 1:
            # A v1 signature does not cover the later fields, and stations differ in what they
            # hold for them: leave them empty, so nothing unsigned passes for signed
            readings_sorted = [
                r if int(r.get("signing_payload_version") or 1) > 1 else {**r, **dict.fromkeys(_AFTER_V1, "")}
                for r in readings_sorted
            ]

        columns = {}
        for field in schema:
            col_name = field.name
            if col_name in NULLABLE_FLOAT_COLUMNS:
                columns[col_name] = [
                    None if r.get(col_name) is None else float(r[col_name]) for r in readings_sorted
                ]
            elif field.type == pa.float64():
                columns[col_name] = [float(r.get(col_name, 0) or 0) for r in readings_sorted]
            elif field.type == pa.uint32():
                columns[col_name] = [int(r.get(col_name, 0) or 0) for r in readings_sorted]
            else:
                columns[col_name] = [str(r.get(col_name, "") or "") for r in readings_sorted]

        table = pa.table(columns, schema=schema)

        buf = io.BytesIO()
        pq.write_table(
            table, buf,
            compression="zstd",
            use_dictionary=False,
            write_statistics=False,
        )
        return buf.getvalue()
