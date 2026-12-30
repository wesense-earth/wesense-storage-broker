"""
Sign stored readings that cannot be verified, with this station's history key.

A reading may have no public key, no signature, or stored values that no longer
match its signature. This signs it as it is stored, with a key kept only for this,
so it can be verified and archived. The signature says that this station vouches
for the reading, not that it was signed when it was taken; the history key's
ingester ID tells the two apart.

Run it on one station only, the one that holds the readings: copies signed on two
stations would both be kept. Back up the readings table first, and run
repair_signed_fields.py --apply first, which recovers original signatures.

Dry run by default; --apply writes. Running it again does nothing more.

Usage, from inside the storage-broker container:
    python scripts/sign_history.py [--apply]           # the database
    python scripts/sign_history.py --files [--apply]   # readings found only in archive files

Run the database step first and let the broker finish its archive cycle before
--files. Afterwards rebuild sensor_latest and stats_daily from the backfill
section of migrations 011 and 012.
"""

import argparse
import asyncio
import base64
import logging
from collections import Counter
from datetime import datetime

from wesense_ingester.pipeline import build_canonical, canonical_to_json
from wesense_ingester.signing.keys import IngesterKeyManager, KeyConfig
from wesense_ingester.signing.trust import TrustStore

from wesense_gateway.archive import BACKGROUND_QUERY_SETTINGS
from wesense_gateway.archive.builder import ParquetArchiveBuilder, read_parquet
from wesense_gateway.backends.iroh import IrohBackend
from wesense_gateway.config import GatewayConfig

from wesense_gateway.stored_rows import as_utc, connect, verifies

logger = logging.getLogger("sign_history")

INSERT_BATCH = 50_000


# Text columns that can hold NULL. An archive file writes NULL as "", so that is what is signed.
NULLABLE_TEXT = ("node_name", "node_info", "node_info_url")


def without_nulls(row: dict) -> dict:
    return {**row, **{c: "" for c in NULLABLE_TEXT if c in row and row[c] is None}}


def is_signed(row: dict) -> bool:
    """Whether the row verifies as an archive file would hold it."""
    return verifies(without_nulls(row))


def signed(row: dict, keys: IngesterKeyManager) -> dict:
    """The row, signed as stored. `row["timestamp"]` is a datetime."""
    row = without_nulls(row)
    version = int(row.get("signing_payload_version") or 1)
    if row.get("firmware_version"):
        version = max(version, 2)  # version 1 does not cover the firmware version
    src = {**row, "timestamp": int(row["timestamp"].timestamp()),
           "sensor_transport": row.get("transport_type", "")}
    payload = canonical_to_json(build_canonical(src, version=version))
    return {
        **row,
        "ingester_id": keys.ingester_id,
        "key_version": keys.key_version,
        "signing_payload_version": version,
        "public_key": base64.b64encode(keys.public_key_bytes).decode(),
        "signature": keys.private_key.sign(payload).hex(),
    }


def sign_database(config: GatewayConfig, keys, apply: bool) -> Counter:
    client, writer = connect(config), connect(config)
    table = config.clickhouse_table
    counts = Counter()
    months = [r[0] for r in client.query(
        f"SELECT DISTINCT toYYYYMM(timestamp) m FROM {table} ORDER BY m",
        settings=BACKGROUND_QUERY_SETTINGS,
    ).result_rows]
    for month in months:
        pending: list[tuple] = []
        with client.query_row_block_stream(
            f"SELECT * FROM {table} FINAL WHERE toYYYYMM(timestamp) = {{m:UInt32}}",
            parameters={"m": month}, settings=BACKGROUND_QUERY_SETTINGS,
        ) as stream:
            columns = list(stream.source.column_names)
            for block in stream:
                for values in block:
                    row = dict(zip(columns, values))
                    row["timestamp"] = as_utc(row["timestamp"])
                    if is_signed(row):
                        counts["already_verify"] += 1
                        continue
                    try:
                        new = signed(row, keys)
                    except (KeyError, ValueError, TypeError) as e:
                        counts["cannot_be_signed"] += 1
                        logger.debug("Cannot sign %s %s: %s", row.get("device_id"), row["timestamp"], e)
                        continue
                    counts["signed"] += 1
                    if not apply:
                        continue
                    pending.append(tuple(new[c] for c in columns))
                    if len(pending) >= INSERT_BATCH:
                        writer.insert(table, pending, column_names=columns)
                        pending = []
        if pending:
            writer.insert(table, pending, column_names=columns)
        logger.info("%s: %s", month, dict(counts))
    return counts


async def sign_file(builder: ParquetArchiveBuilder, backend, path: str, keys, apply: bool) -> int:
    """Sign the rows of one file that have no verified copy. Returns how many."""
    data = await backend.retrieve(path)
    rows = read_parquet(data) if data else None
    if rows is None:
        raise ValueError("cannot be read")
    stamped = [{**r, "timestamp": datetime.fromisoformat(r["timestamp"])} for r in rows]
    good = {r["reading_id"] for r in stamped if r.get("public_key") and verifies(r)}
    new = [signed(r, keys) for r in stamped if r["reading_id"] not in good]
    if new and apply:
        rows += [{**r, "timestamp": r["timestamp"].isoformat()} for r in new]
        await backend.store(path, builder._export_parquet(builder._without_superseded(rows)))
    return len(new)


async def sign_files(config: GatewayConfig, keys, apply: bool) -> Counter:
    backend = IrohBackend(config.archive_replicator_url)
    builder = ParquetArchiveBuilder(None, TrustStore(config.trust_file), keys, backend)
    counts = Counter()
    for region, days in (await backend.get_all_archived_dates()).items():
        for day in days:
            path = f"{region}/{day.replace('-', '/')}/readings.parquet"
            try:
                n = await sign_file(builder, backend, path, keys, apply)
            except Exception as e:
                counts["failed"] += 1
                logger.error("%s: %s", path, e)
                continue
            counts["files"] += 1
            counts["signed"] += n
            counts["files_with_signing"] += bool(n)
            if counts["files"] % 5000 == 0:
                logger.info("%s", dict(counts))
    return counts


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--apply", action="store_true", help="write (default: report only)")
    parser.add_argument("--files", action="store_true", help="sign rows found only in archive files")
    args = parser.parse_args()

    config = GatewayConfig()
    keys = IngesterKeyManager(KeyConfig(key_dir=config.key_dir, key_file="history_key.pem"))
    keys.load_or_generate()
    logger.info("%s with history key %s", "Signing" if args.apply else "Dry run", keys.ingester_id)

    if args.files:
        counts = asyncio.run(sign_files(config, keys, args.apply))
    else:
        counts = sign_database(config, keys, args.apply)
    logger.info("Done: %s", dict(counts))
    return 1 if counts["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
