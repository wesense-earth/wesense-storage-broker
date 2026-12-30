"""Two stations with different readings for a day end with the same file, losing none."""

import io
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq

from wesense_gateway.archive.builder import ParquetArchiveBuilder, read_parquet, rows_not_held
from wesense_gateway.archive.reconcile import Reconciler
from tests.test_signed_roundtrip import _signed_gateway_dict, _store_and_read_back

DAY = ("2025-11-28", "nz", "can")
PATH = "nz/can/2025/11/28/readings.parquet"


class Station:
    """A broker with its database rows and its archive files, both in memory."""

    def __init__(self, rows):
        self.files = {}
        self.peers = {}
        self.builder = ParquetArchiveBuilder(
            ch_client=None, trust_store=MagicMock(), backend=self,
            key_manager=MagicMock(ingester_id="wsi_station", private_key=MagicMock(sign=lambda _: b"s")),
        )
        self.builder._query_readings = lambda *day: [dict(r) for r in rows]

    async def store(self, path, data):
        self.files[path] = data

    async def retrieve(self, path):
        return self.files.get(path)

    async def differing(self):
        return [
            {"path": PATH, "peer": name, "ours": str(hash(self.files[PATH])), "theirs": str(hash(p.files[PATH]))}
            for name, p in self.peers.items() if p.files[PATH] != self.files[PATH]
        ]

    async def delta(self, path, peer, held):
        hashes = {held[i:i + 32] for i in range(0, len(held), 32)}
        return rows_not_held(self.peers[peer].files[path], hashes) or b""


async def _reading(value, **overrides):
    return (await _store_and_read_back(_signed_gateway_dict(value=value, **overrides)))[0]


def _values(station):
    return sorted(pq.read_table(io.BytesIO(station.files[PATH])).column("value").to_pylist())


async def test_two_stations_converge_on_identical_files():
    shared, only_a, only_b = await _reading(1.0), await _reading(2.0), await _reading(3.0, firmware_version="v1")
    a, b = Station([shared, only_a]), Station([only_b, shared])
    a.peers, b.peers = {"b": b}, {"a": a}
    for s in (a, b):
        await s.builder.archive_period(*DAY)

    await Reconciler(a, lambda: a.builder).run_once()
    await Reconciler(b, lambda: b.builder).run_once()

    assert a.files[PATH] == b.files[PATH]
    assert _values(a) == [1.0, 2.0, 3.0]
    assert await a.builder.archive_period(*DAY) is None  # nothing new, nothing written


async def test_a_peer_merge_does_not_read_the_database():
    a, b = Station([await _reading(1.0)]), Station([await _reading(2.0)])
    a.peers = {"b": b}
    for s in (a, b):
        await s.builder.archive_period(*DAY)
    a.builder._query_readings = MagicMock(side_effect=AssertionError("queried"))
    await Reconciler(a, lambda: a.builder).run_once()
    assert _values(a) == [1.0, 2.0]


async def test_the_same_readings_written_differently_end_as_the_same_bytes():
    one, two = await _reading(1.0), await _reading(2.0)
    a, b = Station([one, two]), Station([one, two])
    a.peers, b.peers = {"b": b}, {"a": a}
    for s in (a, b):
        await s.builder.archive_period(*DAY)
    current = a.files[PATH]
    other = io.BytesIO()  # the same rows as another version of the Parquet writer might put them
    pq.write_table(pq.read_table(io.BytesIO(current)), other, compression="snappy")
    a.files[PATH] = other.getvalue()

    await Reconciler(a, lambda: a.builder).run_once()
    await Reconciler(b, lambda: b.builder).run_once()

    assert a.files[PATH] == b.files[PATH] == current


async def test_a_reading_gone_from_the_database_stays_in_the_file():
    old, late = await _reading(1.0), await _reading(2.0)
    a = Station([old])
    await a.builder.archive_period(*DAY)
    a.builder._query_readings = lambda *day: [dict(late)]
    await a.builder.archive_period(*DAY)
    assert _values(a) == [1.0, 2.0]


async def test_forged_and_misfiled_rows_from_a_peer_are_refused():
    good = await _reading(1.0)
    forged = dict(await _reading(2.0), value=99.0)
    elsewhere = await _reading(3.0, geo_subdivision="wgn")
    keyless = dict(await _reading(4.0), public_key="")
    a, b = Station([good]), Station([])
    await a.builder.archive_period(*DAY)
    sent = b.builder._export_parquet([forged, elsewhere, keyless])
    assert await a.builder.archive_period(*DAY, peer=sent) is None
    assert _values(a) == [1.0]


async def test_a_file_with_columns_this_version_cannot_keep_is_left_alone():
    reading = await _reading(1.0)
    buf = io.BytesIO()
    pq.write_table(pa.table({"reading_id": ["x"], "value": [1.0]}), buf)
    a = Station([reading])
    a.files[PATH] = buf.getvalue()
    assert read_parquet(a.files[PATH]) is None
    assert await a.builder.archive_period(*DAY) is None
    assert a.files[PATH] == buf.getvalue()
