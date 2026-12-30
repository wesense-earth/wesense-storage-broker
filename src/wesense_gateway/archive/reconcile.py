"""
Fetch from peers the readings that their archive files hold and ours lack.

Stations covering the same area do not copy each other's readings files. The archive
replicator notes which files a peer holds in another version; for each, this sends the
peer the hashes of the rows held here, and merges the rows that come back.
"""

import asyncio
import logging
import re

from wesense_gateway.archive.builder import read_parquet, row_hash

logger = logging.getLogger(__name__)

READINGS_PATH = re.compile(
    r"(?P<country>[\w-]+)/(?P<subdivision>[\w-]+)/"
    r"(?P<year>\d{4})/(?P<month>\d{2})/(?P<day>\d{2})/readings\.parquet",
    re.ASCII,
)


class Reconciler:
    def __init__(self, backend, builder):
        self._backend = backend
        self._builder = builder
        # (path, peer) → (our hash, their hash) last dealt with, so that a peer which is
        # merely behind us is asked once, not every cycle
        self._done: dict[tuple[str, str], tuple[str, str]] = {}

    async def run_once(self) -> None:
        # Newest days first: the path ends {YYYY}/{MM}/{DD}/readings.parquet
        differing = sorted(
            await self._backend.differing(), key=lambda d: d["path"].split("/")[2:], reverse=True
        )
        failed, last_error = 0, None
        for entry in differing:
            key = (entry["path"], entry["peer"])
            versions = (entry["ours"], entry["theirs"])
            if self._done.get(key) == versions:
                continue
            try:
                await self._take_from(*key)
                self._done[key] = versions
            except Exception as e:
                failed, last_error = failed + 1, e
        if failed:
            logger.warning(
                "Could not exchange readings for %d archive files; they are tried again. "
                "Last error: %s", failed, last_error,
            )

    async def _take_from(self, path: str, peer: str) -> None:
        match = READINGS_PATH.fullmatch(path)
        if not match:
            raise ValueError(f"not an archive readings path: {path}")
        own = await self._backend.retrieve(path)
        if own is None:
            raise ValueError(f"{path} is indexed but cannot be read")
        rows = read_parquet(own)
        if rows is None:
            return  # a file this version must not rewrite
        new = await self._backend.delta(path, peer, b"".join(map(row_hash, rows)))
        day = (f"{match['year']}-{match['month']}-{match['day']}", match["country"], match["subdivision"])
        if not (new and await self._builder().archive_period(*day, peer=new)):
            # Nothing to add, yet the files differ: they may be one set of rows written two ways
            await self._builder().reencode(*day)


async def reconcile_loop(backend, builder, interval_minutes: float) -> None:
    reconciler = Reconciler(backend, builder)
    while True:
        await asyncio.sleep(interval_minutes * 60)
        try:
            await reconciler.run_once()
        except Exception as e:
            logger.error("Exchanging readings with peers failed: %s", e, exc_info=True)
