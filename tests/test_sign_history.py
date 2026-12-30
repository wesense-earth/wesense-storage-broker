"""History signing makes an unverifiable reading verify, once."""

import io
import sys
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from wesense_ingester.signing.keys import IngesterKeyManager, KeyConfig
from tests.test_reconcile import DAY, PATH, Station, _reading

sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))
from sign_history import sign_file  # noqa: E402


async def test_a_keyless_row_in_a_file_is_signed_once(tmp_path):
    keys = IngesterKeyManager(KeyConfig(key_dir=str(tmp_path), key_file="history_key.pem"))
    keys.load_or_generate()
    a = Station([dict(await _reading(1.0), public_key="", signature="00")])
    await a.builder.archive_period(*DAY)

    assert await sign_file(a.builder, a, PATH, keys, apply=True) == 1

    rows = pq.read_table(io.BytesIO(a.files[PATH])).to_pylist()
    assert [r["ingester_id"] for r in rows] == [keys.ingester_id]
    assert a.builder._without_superseded(rows) == rows and datetime.fromisoformat(rows[0]["timestamp"])
    assert await sign_file(a.builder, a, PATH, keys, apply=True) == 0
