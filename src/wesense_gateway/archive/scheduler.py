"""Background archive scheduler — runs archive cycles on an interval."""

import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from itertools import groupby
from pathlib import Path

import clickhouse_connect
import pyarrow

from wesense_ingester.signing.keys import IngesterKeyManager, KeyConfig
from wesense_ingester.signing.trust import TrustStore

from wesense_gateway.archive import BACKGROUND_QUERY_SETTINGS
from wesense_gateway.archive.builder import (
    PARQUET_SCHEMA,
    SIGNED_COLUMNS,
    ArchiveVerificationError,
    ParquetArchiveBuilder,
)
from wesense_gateway.archive.reconcile import reconcile_loop
from wesense_gateway.archive.remembered import RememberedDays
from wesense_gateway.backends.base import StorageBackend
from wesense_gateway.config import GatewayConfig

logger = logging.getLogger(__name__)


# Enough to share one month scan, few enough to hold in the broker's memory
REGIONS_PER_QUERY = 50

# What this station writes. When it changes, every file is written again.
# The rules number goes up when the same rows would be written differently
FILE_FORMAT = f"rules 2, pyarrow {pyarrow.__version__}: {','.join(PARQUET_SCHEMA.names)}"


class ArchiveScheduler:
    """
    Background asyncio task that runs archive cycles.

    Each cycle:
    1. Query ClickHouse once for every region-day with signed readings, with a fingerprint
    2. Bring up to date, newest first, each day with no file or a changed fingerprint

    A second task exchanges readings with peers (see reconcile.py).
    """

    def __init__(self, config: GatewayConfig, backend: StorageBackend):
        self._config = config
        self._backend = backend
        self._task: asyncio.Task | None = None
        self._ch_client = None
        self._trust_store: TrustStore | None = None
        self._key_manager: IngesterKeyManager | None = None
        self._last_cycle: str = ""
        self._total_archived: int = 0
        self._builder: ParquetArchiveBuilder | None = None
        self._reconcile_task: asyncio.Task | None = None
        # Fingerprints kept on disk: days built, and days of which no reading verifies
        self._built = RememberedDays(Path(config.archive_data_dir) / "built.json")
        self._unverifiable = RememberedDays(
            Path(config.archive_data_dir) / "unverifiable.json"
        )

    async def start(self) -> None:
        """Initialize resources and start the background loop."""
        ch_kwargs = dict(
            host=self._config.clickhouse_host,
            port=8443 if self._config.tls_enabled else self._config.clickhouse_port,
            username=self._config.clickhouse_user,
            password=self._config.clickhouse_password,
            database=self._config.clickhouse_database,
        )
        if self._config.tls_enabled:
            ch_kwargs["secure"] = True
            if self._config.tls_ca_certfile:
                ch_kwargs["verify"] = True
                ch_kwargs["ca_cert"] = self._config.tls_ca_certfile
            else:
                ch_kwargs["verify"] = False
        self._ch_client = clickhouse_connect.get_client(**ch_kwargs)

        self._trust_store = TrustStore(self._config.trust_file)

        self._key_manager = IngesterKeyManager(
            KeyConfig(key_dir=self._config.key_dir)
        )
        self._key_manager.load_or_generate()

        self._task = asyncio.create_task(self._loop())
        self._reconcile_task = asyncio.create_task(
            reconcile_loop(self._backend, self.builder, self._config.reconcile_interval_minutes)
        )
        logger.info(
            "Archive scheduler started (interval=%sh)", self._config.archive_interval_hours
        )

    async def _loop(self) -> None:
        """Bring the files to this format, then run archive cycles on interval."""
        try:
            await self.upgrade_files()
        except Exception as e:
            logger.error("Upgrading archive files failed; it runs again at the next start: %s", e, exc_info=True)

        while True:
            try:
                await self._run_cycle()
            except Exception as e:
                logger.error("Archive cycle failed: %s", e, exc_info=True)

            await asyncio.sleep(self._config.archive_interval_hours * 3600)

    async def upgrade_files(self) -> None:
        """Write every file this station holds in the current format, once per format."""
        marker = Path(self._config.archive_data_dir) / "format.txt"
        if marker.exists() and marker.read_text() == FILE_FORMAT:
            return
        archived = await self._backend.get_all_archived_dates()
        total = sum(len(days) for days in archived.values())
        logger.info("Writing %d archive files in the current format", total)
        done = failed = 0
        for region, days in archived.items():
            country, subdivision = region.split("/")
            for period in days:
                try:
                    await self.builder().reencode(period, country, subdivision)
                except Exception as e:
                    failed += 1
                    logger.error("Failed to upgrade %s/%s: %s", region, period, e)
                done += 1
                if done % 5000 == 0:
                    logger.info("Upgraded %d of %d files", done, total)
        if failed:
            raise RuntimeError(f"{failed} of {total} files were not upgraded")
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(FILE_FORMAT)
        logger.info("All %d archive files are in the current format", total)

    async def _run_cycle(self) -> None:
        """Execute a single gap-aware archive cycle."""
        logger.info("Starting archive cycle...")
        self._last_cycle = datetime.now(timezone.utc).isoformat()

        # Don't archive today — incomplete data would change readings_hash
        yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)

        start_date = None
        if self._config.archive_start_date:
            start_date = date.fromisoformat(self._config.archive_start_date)

        loop = asyncio.get_event_loop()
        regions = await loop.run_in_executor(
            None, self._get_signed_days, start_date, yesterday
        )
        if not regions:
            logger.info("No regions with signed readings to archive")
            return

        logger.info("Regions with signed data: %d", len(regions))
        archived = await self._backend.get_all_archived_dates()
        pending = []
        skipped = 0
        for (country, subdivision), days in regions.items():
            for period, fingerprint in days.items():
                key = f"{country}/{subdivision}/{period}"
                if self._unverifiable.unchanged(key, fingerprint):
                    skipped += 1
                elif not (self._built.unchanged(key, fingerprint)
                          and period in archived.get(f"{country}/{subdivision}", ())):
                    pending.append((period, country, subdivision, fingerprint))
        pending.sort(reverse=True)  # newest days first
        logger.info("Region-days to bring up to date: %d", len(pending))

        failed = done = 0
        loop = asyncio.get_event_loop()
        for period, group in groupby(pending, key=lambda p: p[0]):
            group = list(group)
            for start_at in range(0, len(group), REGIONS_PER_QUERY):
                batch = group[start_at:start_at + REGIONS_PER_QUERY]
                builder = self.builder()
                try:
                    rows = await loop.run_in_executor(
                        None, builder._query_day, period, [(c, s) for _, c, s, _ in batch]
                    )
                except Exception as e:
                    logger.error("Failed to read %s from ClickHouse: %s", period, e, exc_info=True)
                    continue
                for _, country, subdivision, fingerprint in batch:
                    key = f"{country}/{subdivision}/{period}"
                    try:
                        manifest = await builder.archive_period(
                            period, country, subdivision, stored=rows.get((country, subdivision), [])
                        )
                        self._unverifiable.discard(key)
                        self._built.add(key, fingerprint)
                        if manifest:
                            self._total_archived += 1
                    except ArchiveVerificationError as e:
                        self._unverifiable.add(key, fingerprint)
                        failed += 1
                        logger.error("Not archived: %s", e)
                    except Exception as e:
                        logger.error("Failed to archive %s: %s", key, e, exc_info=True)
                done += len(batch)
                self._built.save()
                self._unverifiable.save()
                logger.info("Archive cycle: %d of %d region-days done", done, len(pending))

        if failed or skipped:
            logger.error(
                "Archive cycle complete. %d region-days could not be archived because none "
                "of their readings verify; %d more that failed before and are unchanged "
                "were not retried.",
                failed, skipped,
            )
        else:
            logger.info("Archive cycle complete")

    def builder(self) -> ParquetArchiveBuilder:
        """The one builder: it serialises every write to an archive file."""
        if self._builder is None:
            self._builder = ParquetArchiveBuilder(
                ch_client=self._ch_client,
                trust_store=self._trust_store,
                key_manager=self._key_manager,
                backend=self._backend,
            )
        return self._builder

    def _get_signed_days(
        self, start: date | None, end: date
    ) -> dict[tuple[str, str], dict[str, int]]:
        """
        Every region-day with signed readings: (country, subdivision) → date → fingerprint.

        The fingerprint covers every signed column, so it changes when a day's rows are
        repaired or new ones arrive. All stations archive every reading they accepted
        (local and P2P), see Node Version Compatibility in data-integrity.md.
        """
        conditions = [
            "signature != ''",
            "geo_country != ''",
            "geo_subdivision != ''",
            "toDate(timestamp) <= {end:String}",
        ]
        params = {"end": end.isoformat()}
        if start:
            conditions.append("toDate(timestamp) >= {start:String}")
            params["start"] = start.isoformat()

        query = f"""
            SELECT geo_country, geo_subdivision, toString(toDate(timestamp)) AS d,
                   groupBitXor(cityHash64(toString(tuple({", ".join(SIGNED_COLUMNS)})))) AS fingerprint
            FROM sensor_readings FINAL
            WHERE {' AND '.join(conditions)}
            GROUP BY geo_country, geo_subdivision, d
            ORDER BY geo_country, geo_subdivision, d
        """
        result = self._ch_client.query(query, parameters=params, settings=BACKGROUND_QUERY_SETTINGS)
        regions: dict[tuple[str, str], dict[str, int]] = {}
        for country, subdivision, day, fingerprint in result.result_rows:
            regions.setdefault((country, subdivision), {})[day] = fingerprint
        return regions

    def get_stats(self) -> dict:
        """Return scheduler statistics."""
        return {
            "last_cycle": self._last_cycle,
            "total_archived": self._total_archived,
            "unverifiable_region_days": len(self._unverifiable),
            "interval_hours": self._config.archive_interval_hours,
        }

    async def stop(self) -> None:
        """Cancel the background tasks."""
        for task in (self._task, self._reconcile_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._task = self._reconcile_task = None
