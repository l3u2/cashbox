"""Independent APScheduler owner for the Shenzhen first-limit screen job."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from amazingdata_service.core.config import LimitUpScreenConfig
from amazingdata_service.core.errors import SdkError
from amazingdata_service.jobs.limit_up_screen import LimitUpScreenJob
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.executor import SerializedStorageExecutor

_LOGGER = logging.getLogger(__name__)


class LimitUpScreenScheduler:
    """Own one coalescing cron job and optional delayed-start catch-up."""

    def __init__(
        self,
        config: LimitUpScreenConfig,
        job: LimitUpScreenJob,
        repository: DuckDbRepository,
        *,
        storage_executor: SerializedStorageExecutor,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._config = config
        self._job = job
        self._repository = repository
        self._storage_executor = storage_executor
        self._clock = clock or (lambda: datetime.now(ZoneInfo(config.timezone)))
        self._scheduler = AsyncIOScheduler(timezone=ZoneInfo(config.timezone))
        self._started = False

    @property
    def jobs(self):
        """Expose owned APScheduler jobs for lifecycle inspection."""

        return self._scheduler.get_jobs()

    @property
    def started(self) -> bool:
        return self._started

    def start(self) -> None:
        """Register and start the single coalescing cron job exactly once."""

        if self._started:
            return
        self._scheduler.add_job(
            self._run_scheduled,
            trigger="cron",
            id="limit-up-screen",
            hour=self._config.hour,
            minute=self._config.minute,
            timezone=ZoneInfo(self._config.timezone),
            max_instances=1,
            coalesce=True,
            misfire_grace_time=1800,
        )
        self._scheduler.start()
        self._started = True

    def shutdown(self) -> None:
        """Request nonblocking scheduler shutdown once during application teardown."""

        if not self._started:
            return
        self._scheduler.shutdown(wait=False)
        self._started = False

    async def catch_up(self, now: datetime | None = None) -> None:
        """Run once after close when today's screen is missing or failed."""

        if not self._config.enabled:
            return
        current = now if now is not None else self._clock()
        if current.tzinfo is None:
            current = current.replace(tzinfo=ZoneInfo(self._config.timezone))
        else:
            current = current.astimezone(ZoneInfo(self._config.timezone))
        if (current.hour, current.minute) < (self._config.hour, self._config.minute):
            return
        trade_date = current.date()
        existing = await self._storage_executor.call(
            "duckdb",
            self._repository.get_limit_up_screen_run,
            trade_date,
        )
        if existing is not None and existing[0] not in {"failed"}:
            return
        try:
            if not await self._job.is_shenzhen_trading_day(trade_date):
                return
        except SdkError:
            _LOGGER.warning(
                "limit_up_screen catch_up skipped because the trading calendar is unavailable"
            )
            return
        await self._job.run(trade_date)

    async def replay_unsent(self) -> None:
        """Ask the job to resend notifications left pending or failed."""

        await self._job.replay_unsent()

    async def _run_scheduled(self) -> None:
        current = self._clock()
        if current.tzinfo is None:
            current = current.replace(tzinfo=ZoneInfo(self._config.timezone))
        else:
            current = current.astimezone(ZoneInfo(self._config.timezone))
        await self._job.run(current.date())
