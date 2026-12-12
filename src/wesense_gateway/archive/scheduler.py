"""Background archive scheduler — runs archive cycles on an interval."""

import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import clickhouse_connect

from wesense_ingester.signing.keys import IngesterKeyManager, KeyConfig
from wesense_ingester.signing.trust import TrustStore

from wesense_gateway.archive import BACKGROUND_QUERY_SETTINGS
from wesense_gateway.archive.builder import (
    SIGNED_COLUMNS,
    ArchiveVerificationError,
    ParquetArchiveBuilder,
)
from wesense_gateway.archive.unverifiable import UnverifiableDays
from wesense_gateway.backends.base import StorageBackend
from wesense_gateway.config import GatewayConfig

logger = logging.getLogger(__name__)


class ArchiveScheduler:
    """
    Background asyncio task that runs archive cycles.

    Each cycle:
    1. Query ClickHouse once for every region-day with signed readings, with a fingerprint
    2. Subtract already-archived dates via backend
    3. For each gap: build and store Parquet archive, unless it failed verification
       before and its rows have not changed since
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
        # Region-days with signed readings of which none verify, kept on disk
        self._unverifiable = UnverifiableDays(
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
        logger.info(
            "Archive scheduler started (interval=%sh)", self._config.archive_interval_hours
        )

    async def _loop(self) -> None:
        """Run archive cycles on interval."""
        while True:
            try:
                await self._run_cycle()
            except Exception as e:
                logger.error("Archive cycle failed: %s", e, exc_info=True)

            await asyncio.sleep(self._config.archive_interval_hours * 3600)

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
        archived_by_region = await self._backend.get_all_archived_dates()
        failed = skipped = 0

        builder = ParquetArchiveBuilder(
            ch_client=self._ch_client,
            trust_store=self._trust_store,
            key_manager=self._key_manager,
            backend=self._backend,
        )

        for (country, subdivision), days in regions.items():
            archived = archived_by_region.get(f"{country}/{subdivision}", set())
            missing = []
            for period in sorted(set(days) - archived):
                if self._unverifiable.unchanged(f"{country}/{subdivision}/{period}", days[period]):
                    skipped += 1
                else:
                    missing.append(period)

            if not missing:
                continue

            logger.info(
                "%s/%s: %d to archive of %d total days",
                country, subdivision, len(missing), len(days),
            )

            for i, period in enumerate(missing, 1):
                key = f"{country}/{subdivision}/{period}"
                try:
                    manifest = await builder.archive_period(period, country, subdivision)
                    self._unverifiable.discard(key)
                    if manifest:
                        self._total_archived += 1
                    logger.info(
                        "%s/%s: archived %d/%d (%s)",
                        country, subdivision, i, len(missing), period,
                    )
                except ArchiveVerificationError as e:
                    self._unverifiable.add(key, days[period])
                    failed += 1
                    logger.error("Not archived: %s", e)
                except Exception as e:
                    logger.error(
                        "Failed to archive %s/%s/%s: %s",
                        country, subdivision, period, e, exc_info=True,
                    )

            self._unverifiable.save()

        if failed or skipped:
            logger.error(
                "Archive cycle complete. %d region-days could not be archived because none "
                "of their readings verify; %d more that failed before and are unchanged "
                "were not retried.",
                failed, skipped,
            )
        else:
            logger.info("Archive cycle complete")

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
        """Cancel the background task."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
