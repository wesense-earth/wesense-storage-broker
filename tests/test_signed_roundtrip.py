"""A reading signed by an ingester must still verify after the broker stores it
and the archive builder reads it back, and its Parquet archive must carry
every signed field.

Regression: the broker dropped location_source and calibration_status, and the
builder selected 21 of the canonical columns, so no reading signed since the
v1 canonical freeze (2026-04-14) verified and no archives were written.
"""

import asyncio
import base64
import importlib.util
import io
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pyarrow.parquet as pq
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from wesense_ingester.pipeline import (
    CANONICAL_FIELDS,
    CANONICAL_FIELDS_V1,
    CURRENT_CANONICAL_VERSION,
    build_canonical,
    canonical_to_json,
)

from wesense_gateway.archive.builder import (
    PARQUET_SCHEMA,
    SIGNED_COLUMNS,
    ArchiveVerificationError,
    ParquetArchiveBuilder,
)
from wesense_gateway.archive.verifier import verify_signatures
from wesense_gateway.models.reading import ReadingBatch, ReadingIn
from wesense_gateway.pipeline.processor import ReadingProcessor
from wesense_gateway.storage.clickhouse import CLICKHOUSE_COLUMNS

STORAGE_NAME = {"sensor_transport": "transport_type"}


def _signed_gateway_dict(version=CURRENT_CANONICAL_VERSION, **overrides):
    """Build, sign and shape a reading exactly as ReadingPipeline sends it to the broker."""
    reading = {
        "device_id": "govaq_ecan_1",
        "timestamp": 1764288000,
        "reading_type": "pm2_5",
        "reading_type_name": "PM2.5",
        "value": 12.3,
        "unit": "µg/m³",
        "latitude": -43.53,
        "longitude": 172.63,
        "altitude": None,
        "data_source": "ecan",
        "data_source_name": "Environment Canterbury",
        "sensor_transport": "",
        "geo_country": "nz",
        "geo_subdivision": "can",
        "board_model": "",
        "sensor_model": "BAM",
        "calibration_status": "calibrated",
        "deployment_type": "OUTDOOR",
        "deployment_type_source": "manual",
        "node_name": "Christchurch",
        "node_info": "",
        "node_info_url": "",
        "location_source": "manual",
        "data_license": "CC-BY-4.0",
    }
    reading.update(overrides)
    key = Ed25519PrivateKey.generate()
    canonical = build_canonical(reading, version=version)
    signature = key.sign(canonical_to_json(canonical)).hex()
    public_key = base64.b64encode(
        key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    ).decode()

    gateway = dict(canonical)
    gateway["transport_type"] = gateway.pop("sensor_transport")
    gateway.update(
        signature=signature,
        ingester_id="wsi_test0001",
        key_version=1,
        signing_payload_version=version,
        public_key=public_key,
    )
    return gateway


async def _store_and_read_back(gateway: dict) -> list[dict]:
    """POST /readings model → stored ClickHouse row → archive builder fetch."""
    writer = MagicMock()
    writer.add = AsyncMock()
    dedup = MagicMock()
    dedup.is_duplicate.return_value = False
    processor = ReadingProcessor(ch_writer=writer, dedup_cache=dedup)

    await processor.process_batch(ReadingBatch(readings=[ReadingIn(**gateway)]))
    writer.add.assert_awaited_once()
    stored = dict(zip(CLICKHOUSE_COLUMNS, writer.add.call_args[0][0]))

    ch = MagicMock()
    ch.query.return_value.result_rows = [tuple(stored[c] for c in SIGNED_COLUMNS)]
    builder = ParquetArchiveBuilder.__new__(ParquetArchiveBuilder)
    builder._ch = ch
    return builder._query_readings("2025-11-28", "nz", stored["geo_subdivision"])


def test_broker_stores_every_signed_field():
    for field in CANONICAL_FIELDS:
        assert STORAGE_NAME.get(field, field) in CLICKHOUSE_COLUMNS, field


def test_archive_query_selects_every_signed_field():
    for field in CANONICAL_FIELDS:
        assert STORAGE_NAME.get(field, field) in SIGNED_COLUMNS, field


@pytest.mark.parametrize("overrides", [
    {},  # government AQ: location_source=manual, calibration_status=calibrated
    {"data_source": "wesense", "location_source": "gps", "calibration_status": "",
     "sensor_transport": "wifi", "altitude": 12.5},
])
async def test_signed_reading_verifies_after_storage(overrides):
    readings = await _store_and_read_back(_signed_gateway_dict(**overrides))
    verified, failed = verify_signatures(readings, trust_store=MagicMock())
    assert failed == 0
    assert len(verified) == 1


async def test_parquet_archive_carries_every_signed_field_and_keeps_null_altitude():
    readings = await _store_and_read_back(_signed_gateway_dict(version=2, firmware_version="v1.2"))
    builder = ParquetArchiveBuilder.__new__(ParquetArchiveBuilder)
    table = pq.read_table(io.BytesIO(builder._export_parquet(readings)))

    for field in CANONICAL_FIELDS:
        assert STORAGE_NAME.get(field, field) in table.column_names, field
    assert table.column("altitude")[0].as_py() is None
    assert table.column("location_source")[0].as_py() == "manual"
    assert table.column("calibration_status")[0].as_py() == "calibrated"
    assert table.column("firmware_version")[0].as_py() == "v1.2"


@pytest.mark.parametrize("version", [1, 2])
async def test_every_version_verifies_after_storage(version):
    readings = await _store_and_read_back(_signed_gateway_dict(version=version, firmware_version="v1.2"))
    assert verify_signatures(readings, trust_store=MagicMock())[1] == 0


async def test_a_day_of_version_1_readings_is_archived_with_the_version_1_columns():
    readings = await _store_and_read_back(_signed_gateway_dict(version=1, firmware_version="v1.2"))
    builder = ParquetArchiveBuilder.__new__(ParquetArchiveBuilder)
    table = pq.read_table(io.BytesIO(builder._export_parquet(readings)))
    assert "firmware_version" not in table.column_names
    assert table.num_columns == len(PARQUET_SCHEMA) - 1


async def test_archive_period_raises_when_nothing_verifies():
    gateway = _signed_gateway_dict()
    readings = await _store_and_read_back(gateway)
    readings[0]["location_source"] = ""  # what the broker used to store

    builder = ParquetArchiveBuilder.__new__(ParquetArchiveBuilder)
    builder._trust_store = MagicMock()
    builder._lock = asyncio.Lock()
    builder._backend = MagicMock(retrieve=AsyncMock(return_value=None))
    builder._query_readings = MagicMock(return_value=readings)
    with pytest.raises(ArchiveVerificationError, match="none of 1 signed readings verify"):
        await builder.archive_period("2025-11-28", "nz", "can")


def test_repair_restores_a_deployment_type_the_classifier_rewrote():
    path = Path(__file__).resolve().parents[1] / "scripts" / "repair_signed_fields.py"
    spec = importlib.util.spec_from_file_location("repair_signed_fields", path)
    repair = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(repair)

    row = _signed_gateway_dict(data_source="meshtastic", deployment_type="", deployment_type_source="")
    row["timestamp"] = datetime.fromtimestamp(row["timestamp"], tz=timezone.utc)
    assert repair.verifies(row)
    row["deployment_type"] = "OUTDOOR"  # what the old classifier did
    assert not repair.verifies(row)

    symptom, candidates = repair.repair_plan("meshtastic")
    assert symptom == "deployment_type != ''"
    assert any(repair.verifies(row, c) for c in candidates)


def test_repair_writes_rows_back_at_the_time_they_were_read():
    """ClickHouse returns unmarked UTC; inserting that as is would move the row by the local offset."""
    path = Path(__file__).resolve().parents[1] / "scripts" / "repair_signed_fields.py"
    spec = importlib.util.spec_from_file_location("repair_signed_fields", path)
    repair = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(repair)

    row = _signed_gateway_dict(data_source="meshtastic", deployment_type="", deployment_type_source="")
    stored = datetime.fromtimestamp(row["timestamp"], tz=timezone.utc)
    row["timestamp"] = stored.replace(tzinfo=None)  # as the client returns it
    row["deployment_type"] = "OUTDOOR"

    stream = MagicMock()
    stream.__enter__.return_value = stream
    stream.source.column_names = list(row)
    stream.__iter__.return_value = iter([[list(row.values())]])
    client, writer = MagicMock(), MagicMock()
    client.query.return_value.result_rows = [[202611]]
    client.query_row_block_stream.return_value = stream

    repair.repair_source(client, writer, "sensor_readings", "meshtastic", apply=True)

    (_, rows), kwargs = writer.insert.call_args
    written = dict(zip(kwargs["column_names"], rows[0]))
    assert written["timestamp"] == stored and written["timestamp"].tzinfo is not None
    assert written["deployment_type"] == ""


def test_firmware_version_beside_a_version_1_reading_is_stored():
    """Version 1 does not sign it: it travels beside the reading."""
    gateway = _signed_gateway_dict(version=1)
    gateway["firmware_version"] = "v1.0.0-alpha.7"
    row = ReadingProcessor(ch_writer=MagicMock(), dedup_cache=MagicMock())._build_row(ReadingIn(**gateway))
    assert dict(zip(CLICKHOUSE_COLUMNS, row))["firmware_version"] == "v1.0.0-alpha.7"
    assert "firmware_version" not in CANONICAL_FIELDS_V1


def test_radio_figures_are_stored_and_not_signed():
    """What the network measured of a LoRaWAN uplink, not something the sensor said."""
    radio = {"lora_spreading_factor": 9, "lora_rssi": -112, "lora_snr": -7.5}
    build = ReadingProcessor(ch_writer=MagicMock(), dedup_cache=MagicMock())._build_row
    row = dict(zip(CLICKHOUSE_COLUMNS, build(ReadingIn(**{**_signed_gateway_dict(), **radio}))))
    assert {k: row[k] for k in radio} == radio
    assert not set(radio) & set(CANONICAL_FIELDS)
    without = dict(zip(CLICKHOUSE_COLUMNS, build(ReadingIn(**_signed_gateway_dict()))))
    assert [without[k] for k in radio] == [None, None, None]


@pytest.mark.parametrize("bad", ["x", 10**9, -10**9, float("nan"), float("inf"), 9.5, True, [1]])
def test_radio_figure_the_database_cannot_hold_is_dropped_not_refused(bad):
    """Refusing the request would hold back every other reading in the same batch."""
    reading = ReadingIn(**{**_signed_gateway_dict(), "lora_spreading_factor": bad,
                           "lora_rssi": bad, "lora_snr": bad})
    assert reading.lora_spreading_factor is None and reading.lora_rssi is None
    assert reading.lora_snr == (9.5 if bad == 9.5 else None)


async def test_a_version_1_row_in_a_mixed_day_exports_no_unsigned_firmware_version():
    v1 = await _store_and_read_back(_signed_gateway_dict(version=1, firmware_version="unsigned"))
    v2 = await _store_and_read_back(_signed_gateway_dict(version=2, firmware_version="v1.2", value=13.0))
    builder = ParquetArchiveBuilder.__new__(ParquetArchiveBuilder)
    table = pq.read_table(io.BytesIO(builder._export_parquet(v1 + v2)))
    assert sorted(table.column("firmware_version").to_pylist()) == ["", "v1.2"]
