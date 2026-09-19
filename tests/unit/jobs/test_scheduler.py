"""Scheduled collection configuration and enqueue behavior."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from amazingdata_service.core.config import CollectionConfig, KlineSchedule
from amazingdata_service.jobs.scheduler import CollectionScheduler


class RecordingCollectionService:
    """Capture real request objects without requiring durable storage."""

    def __init__(self) -> None:
        self.requests = []

    def create_kline_job(self, request):
        self.requests.append(request)
        return object()


def test_missing_collection_file_keeps_scheduler_disabled(tmp_path: Path) -> None:
    """A missing optional configuration file must never start scheduled SDK work."""

    config = CollectionConfig.from_toml(tmp_path / "missing.toml")

    assert config.schedule.enabled is False
    assert config.realtime.enabled is False


@pytest.mark.parametrize(
    "body",
    [
        "[collection]\nenabled = true\n",
        "[schedule]\nenabled = true\ncodes = []\nperiod = 'day'\nlookback_days = 1\nbatch_size = 1\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'tick'\nlookback_days = 1\nbatch_size = 1\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = 0\nbatch_size = 1\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = true\nbatch_size = 1\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = 1\nbatch_size = 101\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = 1\nbatch_size = 1\ntimezone = 'UTC'\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = 1\nbatch_size = 1\nhour = true\n",
        "[schedule]\nenabled = true\ncodes = ['600000.SH']\nperiod = 'day'\nlookback_days = 1\nbatch_size = 1\nunknown = 'no'\n",
        "[realtime]\nenabled = false\nunknown = 'no'\n",
        """[schedule]
enabled = true
hour = 18
minute = 0
timezone = 'Asia/Shanghai'
codes = ['   ']
period = 'day'
lookback_days = 1
batch_size = 1
""",
    ],
)
def test_collection_config_rejects_unsupported_or_invalid_values(tmp_path: Path, body: str) -> None:
    """Permissive parsing could unexpectedly start an invalid scheduled collection."""

    path = tmp_path / "collection.toml"
    path.write_text(body, encoding="utf-8")

    with pytest.raises((TypeError, ValueError)):
        CollectionConfig.from_toml(path)


def test_scheduled_callback_enqueues_same_request_as_manual_service() -> None:
    """A one-day run must enqueue the same date interval accepted by the normal service."""

    schedule = KlineSchedule(
        enabled=True,
        hour=18,
        minute=0,
        timezone="Asia/Shanghai",
        codes=("600000.SH",),
        period="day",
        lookback_days=1,
        batch_size=50,
    )
    service = RecordingCollectionService()
    scheduler = CollectionScheduler(schedule, service, calendar=["20260918"])

    scheduler.enqueue_for_date(date(2026, 9, 18))

    assert service.requests[0].begin_date == date(2026, 9, 18)
    assert service.requests[0].end_date == date(2026, 9, 18)


def test_scheduler_uses_last_trading_days_up_to_the_execution_date() -> None:
    """Using weekdays instead of the official calendar would select the wrong range around holidays."""

    schedule = KlineSchedule(True, 18, 0, "Asia/Shanghai", ("600000.SH",), "day", 2, 50)
    service = RecordingCollectionService()
    scheduler = CollectionScheduler(
        schedule,
        service,
        calendar=["2026-09-16T15:00:00+08:00", "2026-09-17", "20260918"],
    )

    scheduler.enqueue_for_date(date(2026, 9, 18))

    assert service.requests[0].begin_date == date(2026, 9, 17)
    assert service.requests[0].end_date == date(2026, 9, 18)


def test_scheduler_does_not_enqueue_a_partial_calendar_window() -> None:
    """A shortened range would silently violate the configured collection history."""

    schedule = KlineSchedule(True, 18, 0, "Asia/Shanghai", ("600000.SH",), "day", 2, 50)
    service = RecordingCollectionService()
    scheduler = CollectionScheduler(schedule, service, calendar=["20260918"])

    with pytest.raises(ValueError, match="trading calendar"):
        scheduler.enqueue_for_date(date(2026, 9, 18))

    assert service.requests == []


@pytest.mark.asyncio
async def test_scheduler_start_is_idempotent_and_configures_one_coalesced_cron_job() -> None:
    """Duplicate lifecycle starts must not create duplicate daily collection submissions."""

    schedule = KlineSchedule(True, 18, 5, "Asia/Shanghai", ("600000.SH",), "day", 1, 50)
    scheduler = CollectionScheduler(schedule, RecordingCollectionService(), calendar=["20260918"])

    scheduler.start()
    scheduler.start()
    jobs = scheduler.jobs
    scheduler.shutdown()
    scheduler.shutdown()

    assert len(jobs) == 1
    assert jobs[0].max_instances == 1
    assert jobs[0].coalesce is True
    assert jobs[0].misfire_grace_time == 1800
    assert str(jobs[0].trigger.timezone) == "Asia/Shanghai"
