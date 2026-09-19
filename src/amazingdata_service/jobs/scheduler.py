"""Opt-in daily collection scheduling through the application service boundary."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date, datetime
from typing import Protocol
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from amazingdata_service.application.collection import CollectionService
from amazingdata_service.core.config import KlineSchedule
from amazingdata_service.jobs.models import CollectionRequest
from amazingdata_service.storage.executor import SerializedStorageExecutor

_LOGGER = logging.getLogger(__name__)


class CalendarUnavailableError(ValueError):
    """Raised when official calendar data cannot form a full requested date window."""


class CalendarService(Protocol):
    """The only calendar dependency production scheduled work needs."""

    async def calendar(self, market: str, data_type: str) -> list[str]: ...


class CollectionScheduler:
    """Own one cron job that turns official trading dates into normal collection jobs."""

    def __init__(
        self,
        schedule: KlineSchedule,
        service: CollectionService,
        *,
        calendar: Sequence[str] | None = None,
        market_service: CalendarService | None = None,
        storage_executor: SerializedStorageExecutor | None = None,
    ) -> None:
        self._schedule = schedule
        self._service = service
        self._calendar = calendar
        self._market_service = market_service
        self._storage_executor = storage_executor
        self._scheduler = AsyncIOScheduler(timezone=ZoneInfo(schedule.timezone))
        self._started = False
        self.last_error: str | None = None

    @property
    def jobs(self):
        """Expose the owned APScheduler jobs for lifecycle inspection."""

        return self._scheduler.get_jobs()

    def start(self) -> None:
        """Register and start the single coalescing cron job exactly once."""

        if self._started:
            return
        self._scheduler.add_job(
            self._run_scheduled_collection,
            trigger="cron",
            id="scheduled-kline-collection",
            hour=self._schedule.hour,
            minute=self._schedule.minute,
            timezone=ZoneInfo(self._schedule.timezone),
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

    def enqueue_for_date(self, execution_date: date) -> None:
        """Synchronously enqueue a full official-calendar date window for tests and fixtures."""

        if self._calendar is None:
            raise CalendarUnavailableError("trading calendar is unavailable")
        self._enqueue_from_calendar(execution_date, self._calendar)

    async def _run_scheduled_collection(self) -> None:
        """Fetch official dates via MarketService before using the normal enqueue path."""

        try:
            if self._market_service is None:
                raise CalendarUnavailableError("trading calendar is unavailable")
            calendar = await self._market_service.calendar("SH", "str")
            execution_date = datetime.now(ZoneInfo(self._schedule.timezone)).date()
            if self._storage_executor is not None:
                await self._storage_executor.call(
                    "duckdb", self._enqueue_from_calendar, execution_date, calendar
                )
            else:
                self._enqueue_from_calendar(execution_date, calendar)
            self.last_error = None
        except Exception:  # noqa: BLE001 - scheduled errors must never disclose SDK details.
            self.last_error = (
                "Scheduled collection skipped because the trading calendar is unavailable."
            )
            _LOGGER.warning("%s", self.last_error)

    def _enqueue_from_calendar(self, execution_date: date, calendar: Sequence[object]) -> None:
        dates = sorted(
            {
                parsed
                for item in calendar
                if (parsed := _parse_calendar_date(item)) is not None and parsed <= execution_date
            }
        )
        if len(dates) < self._schedule.lookback_days:
            raise CalendarUnavailableError("trading calendar does not contain enough trading dates")
        window = dates[-self._schedule.lookback_days :]
        self._service.create_kline_job(
            CollectionRequest(
                codes=self._schedule.codes,
                begin_date=window[0],
                end_date=window[-1],
                period=self._schedule.period,
                batch_size=self._schedule.batch_size,
            )
        )


def _parse_calendar_date(value: object) -> date | None:
    """Normalize SDK string, ISO-date, and ISO-datetime calendar values safely."""

    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    try:
        if len(normalized) == 8 and normalized.isdigit():
            return date.fromisoformat(normalized)
        return datetime.fromisoformat(normalized).date()
    except ValueError:
        return None
