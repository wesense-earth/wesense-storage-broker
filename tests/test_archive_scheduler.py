"""A region-day that cannot be verified is not rebuilt until its rows change."""

from unittest.mock import AsyncMock, MagicMock, patch

from wesense_gateway.archive import scheduler as scheduler_module
from wesense_gateway.archive.builder import ArchiveVerificationError
from wesense_gateway.archive.scheduler import ArchiveScheduler
from wesense_gateway.config import GatewayConfig


def _scheduler(tmp_path, fingerprint):
    backend = MagicMock()
    backend.get_all_archived_dates = AsyncMock(return_value={})
    s = ArchiveScheduler(GatewayConfig(archive_data_dir=str(tmp_path)), backend)
    s._get_signed_days = lambda start, end: {("nz", "auk"): {"2026-07-01": fingerprint}}
    return s


async def test_unverifiable_day_is_retried_only_when_its_rows_change(tmp_path):
    builder = MagicMock()
    builder.archive_period = AsyncMock(side_effect=ArchiveVerificationError("none verify"))

    with patch.object(scheduler_module, "ParquetArchiveBuilder", return_value=builder):
        await _scheduler(tmp_path, 111)._run_cycle()
        assert builder.archive_period.await_count == 1

        # A restart must remember it, and unchanged rows are not rebuilt
        again = _scheduler(tmp_path, 111)
        await again._run_cycle()
        assert builder.archive_period.await_count == 1
        assert again.get_stats()["unverifiable_region_days"] == 1

        # Changed rows are tried again, and success forgets the failure
        builder.archive_period = AsyncMock(return_value={"manifest": True})
        repaired = _scheduler(tmp_path, 222)
        await repaired._run_cycle()
        assert builder.archive_period.await_count == 1
        assert repaired.get_stats()["unverifiable_region_days"] == 0


async def test_a_built_day_is_rebuilt_when_its_rows_change_or_its_file_is_gone(tmp_path):
    builder = MagicMock()
    builder.archive_period = AsyncMock(return_value={"manifest": True})
    have_file = {"nz/auk": {"2026-07-01"}}

    with patch.object(scheduler_module, "ParquetArchiveBuilder", return_value=builder):
        async def cycle(fingerprint, files):
            s = _scheduler(tmp_path, fingerprint)
            s._backend.get_all_archived_dates = AsyncMock(return_value=files)
            await s._run_cycle()
            return builder.archive_period.await_count

        assert await cycle(111, {}) == 1
        assert await cycle(111, have_file) == 1
        assert await cycle(222, have_file) == 2
        assert await cycle(222, {}) == 3
