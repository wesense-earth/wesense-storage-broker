"""History signing makes an unverifiable reading verify, once."""

import io
import sys
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from wesense_ingester.signing.keys import IngesterKeyManager, KeyConfig
from tests.test_reconcile import DAY, PATH, Station, _reading

sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))
from sign_history import is_signed, sign_file, signed  # noqa: E402
from wesense_gateway.stored_rows import verifies  # noqa: E402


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


async def test_a_null_in_the_database_is_signed_as_the_file_writes_it(tmp_path):
    keys = IngesterKeyManager(KeyConfig(key_dir=str(tmp_path), key_file="history_key.pem"))
    keys.load_or_generate()
    stored = dict(await _reading(1.0), node_info_url=None, public_key="", signature="")
    stored["timestamp"] = datetime.fromisoformat(stored["timestamp"])
    assert not is_signed(stored)

    new = signed(stored, keys)

    assert is_signed(new)
    exported = dict(new, node_info_url="")  # what an archive file holds for NULL
    assert verifies(exported)
