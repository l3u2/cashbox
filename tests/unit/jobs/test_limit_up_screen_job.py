"""Unit tests for the catch-up-aware Shenzhen first-limit screen job."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from amazingdata_service.application.limit_up_screen import (
    FirstLimit,
    IndustryMembership,
    IndustryRank,
    Pick,
    ScreenResult,
    StockDay,
)
from amazingdata_service.core.config import CollectionConfig, LimitUpScreenConfig
from amazingdata_service.core.errors import SdkUpstreamError
from amazingdata_service.core.storage_health import StorageHealth
from amazingdata_service.jobs.limit_up_scheduler import LimitUpScreenScheduler
from amazingdata_service.jobs.limit_up_screen import LimitUpScreenJob
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.normalize import DataShapeError
from amazingdata_service.storage.duckdb import DuckDbRepository, ScreenRunStatus
from amazingdata_service.storage.executor import SerializedStorageExecutor


def _day(
    code: str,
    trade_date: date,
    close: float,
    preclose: float,
    limit_price: float,
    *,
    volume: int = 100,
    is_st: bool = False,
    is_suspended: bool = False,
    name: str | None = None,
) -> StockDay:
    return StockDay(
        code=code,
        name=name,
        trade_date=trade_date,
        close=close,
        preclose=preclose,
        volume=volume,
        limit_price=limit_price,
        is_st=is_st,
        is_suspended=is_suspended,
    )


def _successful_result() -> ScreenResult:
    industry = IndustryRank("I001", "电池", 1, 10, 0.1)
    first = FirstLimit("000001.SZ", 11.0, 11.0, 0.1)
    picks = (
        Pick("000002.SZ", "二号", 10.6, 0.06, 1),
        Pick("000003.SZ", "三号", 10.5, 0.05, 2),
    )
    return ScreenResult(
        winner=industry,
        first_limits=((first, industry),),
        picks=picks,
        status="succeeded",
    )


class ScriptedScreenGateway:
    """Deterministic gateway surface for screen job unit tests."""

    def __init__(
        self,
        *,
        calendar: Sequence[str] = (),
        codes: Sequence[str] | None = None,
        stock_days: Sequence[StockDay] = (),
        memberships: Sequence[IndustryMembership] = (),
        names: dict[str, str] | None = None,
        fail_after_stock_load: bool = False,
        fail_on_calendar: bool = False,
        stock_day_error: BaseException | None = None,
        membership_error: BaseException | None = None,
    ) -> None:
        self._calendar = tuple(calendar)
        self._codes = tuple(codes) if codes is not None else ("000001.SZ",)
        self._stock_days = tuple(stock_days)
        self._memberships = tuple(memberships)
        self._names = dict(names or {})
        self.fail_after_stock_load = fail_after_stock_load
        self.fail_on_calendar = fail_on_calendar
        self.stock_day_error = stock_day_error
        self.membership_error = membership_error
        self.stock_day_calls = 0
        self.stock_day_batches: list[tuple[str, ...]] = []
        self.run_count = 0
        self.calendar_calls: list[tuple[str, str]] = []
        self.name_calls: list[tuple[str, ...]] = []

    def get_calendar(self, market: str, data_type: str) -> list[str]:
        self.calendar_calls.append((market, data_type))
        if self.fail_on_calendar:
            raise SdkUpstreamError("AmazingData request failed")
        return list(self._calendar)

    def get_shenzhen_stock_codes(self) -> tuple[str, ...]:
        self.run_count += 1
        return self._codes

    def get_stock_days(
        self,
        codes: tuple[str, ...],
        begin_date: date,
        end_date: date,
    ) -> tuple[StockDay, ...]:
        self.stock_day_calls += 1
        self.stock_day_batches.append(codes)
        if self.stock_day_error is not None:
            raise self.stock_day_error
        if self.fail_after_stock_load:
            raise SdkUpstreamError("AmazingData request failed")
        selected = {
            code
            for code in codes
        }
        return tuple(
            day
            for day in self._stock_days
            if day.code in selected and begin_date <= day.trade_date <= end_date
        )

    def get_level2_memberships(self) -> tuple[IndustryMembership, ...]:
        if self.membership_error is not None:
            raise self.membership_error
        return self._memberships

    def get_security_names(self, codes: tuple[str, ...]) -> dict[str, str]:
        self.name_calls.append(codes)
        return {code: self._names[code] for code in codes if code in self._names}


@pytest.fixture
def repository(tmp_path: Path) -> DuckDbRepository:
    repo = DuckDbRepository(tmp_path / "catalog.duckdb", tmp_path / "parquet")
    repo.initialize()
    yield repo
    repo.close()


def _job(
    gateway: ScriptedScreenGateway,
    repository: DuckDbRepository,
    *,
    batch_size: int = 100,
    timeout_seconds: float = 5,
    notifier: RecordingDingTalk | None = None,
) -> tuple[LimitUpScreenJob, SerializedSdkExecutor, SerializedStorageExecutor]:
    sdk_executor = SerializedSdkExecutor(gateway, timeout_seconds=timeout_seconds)
    health = StorageHealth()
    health.mark_ready("duckdb")
    health.mark_ready("parquet")
    storage_executor = SerializedStorageExecutor(health, lambda _component: None)
    job = LimitUpScreenJob(
        gateway,
        repository,
        batch_size=batch_size,
        sdk_executor=sdk_executor,
        storage_executor=storage_executor,
        notifier=notifier,
    )
    return job, sdk_executor, storage_executor


def _scheduler(
    config: LimitUpScreenConfig,
    job: LimitUpScreenJob,
    repository: DuckDbRepository,
    storage_executor: SerializedStorageExecutor,
    *,
    clock: Callable[[], datetime] | None = None,
) -> LimitUpScreenScheduler:
    return LimitUpScreenScheduler(
        config,
        job,
        repository,
        storage_executor=storage_executor,
        clock=clock,
    )


@pytest.mark.asyncio
async def test_non_trading_day_writes_skipped_without_loading_stocks(
    repository: DuckDbRepository,
) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260929",))
    job, sdk_executor, storage_executor = _job(gateway, repository)

    try:
        assert await job.run(date(2026, 9, 30)) == "skipped"
        assert gateway.stock_day_calls == 0
        assert gateway.run_count == 0
        assert repository.get_limit_up_screen_run(date(2026, 9, 30))[0] == "skipped"
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_source_failure_discards_details_and_catch_up_skips_success(
    repository: DuckDbRepository,
) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=("000001.SZ",),
        stock_days=(
            _day("000001.SZ", today, 11, 10, 11),
            _day("000001.SZ", previous, 10, 9, 11),
        ),
        fail_after_stock_load=True,
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)
    try:
        assert await job.run(today) == "failed"
        assert repository.count_limit_up_screen_rows(today)["first_limits"] == 0
        assert repository.get_limit_up_screen_run(today) == ("failed", "Screen failed.")

        gateway.fail_after_stock_load = False
        result = _successful_result()
        repository.replace_limit_up_screen(today, ScreenRunStatus.SUCCEEDED, result, None)
        config = LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")
        after_close = datetime(2026, 9, 30, 16, 15, tzinfo=ZoneInfo("Asia/Shanghai"))
        await _scheduler(
            config,
            job,
            repository,
            storage_executor,
            clock=lambda: after_close,
        ).catch_up()

        assert gateway.run_count == 1
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_batch_boundary_splits_exactly_at_batch_size(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    codes = tuple(f"{index:06d}.SZ" for index in range(1, 102))
    stock_days = []
    for code in codes:
        stock_days.append(_day(code, today, 11, 10, 11))
        stock_days.append(_day(code, previous, 10, 9, 11))
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=codes,
        stock_days=stock_days,
        memberships=(),
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)

    try:
        status = await job.run(today)

        assert status in {"succeeded", "incomplete"}
        assert gateway.stock_day_batches[0] == codes[:100]
        assert gateway.stock_day_batches[1] == codes[100:]
        assert len(gateway.stock_day_batches) == 2
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_missing_winning_industry_quotes_are_fetched_once(
    repository: DuckDbRepository,
) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=("000001.SZ",),
        stock_days=(
            _day("000001.SZ", today, 11, 10, 11),
            _day("000001.SZ", previous, 10, 9, 11),
            _day("600001.SH", today, 10.80, 10, 11, name="沪市候选"),
            _day("600002.SH", today, 10.60, 10, 11, name="沪市二"),
        ),
        memberships=(
            IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600002.SH", date(2020, 1, 1), None),
        ),
        names={"000001.SZ": "平安银行", "600001.SH": "沪市候选", "600002.SH": "沪市二"},
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)

    try:
        status = await job.run(today)

        assert status == "succeeded"
        run = repository.get_limit_up_screen_run(today)
        assert run is not None and run[0] == "succeeded"
        assert repository.count_limit_up_screen_rows(today)["picks"] == 2
        # Initial SZ batch plus one follow-up batch for missing winner constituents.
        assert len(gateway.stock_day_batches) == 2
        assert set(gateway.stock_day_batches[1]) == {"600001.SH", "600002.SH"}
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_incomplete_result_blocks_catch_up(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=("000001.SZ",),
        stock_days=(
            _day("000001.SZ", today, 11, 10, 11),
            _day("000001.SZ", previous, 10, 9, 11),
            _day("600001.SH", today, 10.60, 10, 11),
        ),
        memberships=(
            IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
        ),
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)
    try:
        assert await job.run(today) == "incomplete"
        assert repository.get_limit_up_screen_run(today)[0] == "incomplete"
        initial_runs = gateway.run_count

        config = LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")
        after_close = datetime(2026, 9, 30, 16, 15, tzinfo=ZoneInfo("Asia/Shanghai"))
        await _scheduler(
            config,
            job,
            repository,
            storage_executor,
            clock=lambda: after_close,
        ).catch_up()

        assert gateway.run_count == initial_runs
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


class RecordingDingTalk:
    """Capture outbound texts without opening a socket."""

    def __init__(self, *, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.texts: list[str] = []

    def send(self, text: str) -> None:
        if self.fail_times > 0:
            self.fail_times -= 1
            raise TimeoutError("dingtalk timed out")
        self.texts.append(text)


@pytest.mark.asyncio
async def test_succeeded_screen_sends_keyword_and_industry(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=("000001.SZ",),
        stock_days=(
            _day("000001.SZ", today, 11, 10, 11),
            _day("000001.SZ", previous, 10, 9, 11),
            _day("600001.SH", today, 10.80, 10, 11, name="沪市候选"),
            _day("600002.SH", today, 10.60, 10, 11, name="沪市二"),
        ),
        memberships=(
            IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600002.SH", date(2020, 1, 1), None),
        ),
        names={"000001.SZ": "平安银行", "600001.SH": "沪市候选", "600002.SH": "沪市二"},
    )
    notifier = RecordingDingTalk()
    job, sdk_executor, storage_executor = _job(gateway, repository, notifier=notifier)

    try:
        assert await job.run(today) == "succeeded"

        assert len(notifier.texts) == 1
        assert "首板" in notifier.texts[0]
        assert "电池" in notifier.texts[0]
        assert repository.get_dingtalk_notification(today) == "sent"
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_failed_screen_notifies_without_changing_status(
    repository: DuckDbRepository,
) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260929", "20260930"), fail_on_calendar=True)
    notifier = RecordingDingTalk()
    job, sdk_executor, storage_executor = _job(gateway, repository, notifier=notifier)
    today = date(2026, 9, 30)

    try:
        assert await job.run(today) == "failed"

        assert repository.get_limit_up_screen_run(today) == ("failed", "Screen failed.")
        assert len(notifier.texts) == 1
        assert "筛选失败" in notifier.texts[0]
        assert "首板" in notifier.texts[0]
        assert "AmazingData" not in notifier.texts[0]
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_skipped_screen_does_not_send(repository: DuckDbRepository) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260929",))
    notifier = RecordingDingTalk()
    job, sdk_executor, storage_executor = _job(gateway, repository, notifier=notifier)

    try:
        assert await job.run(date(2026, 9, 30)) == "skipped"
        assert notifier.texts == []
        assert repository.get_dingtalk_notification(date(2026, 9, 30)) is None
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_dingtalk_retries_then_keeps_failed_screen(repository: DuckDbRepository) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260929", "20260930"), fail_on_calendar=True)
    notifier = RecordingDingTalk(fail_times=3)
    job, sdk_executor, storage_executor = _job(gateway, repository, notifier=notifier)
    today = date(2026, 9, 30)

    try:
        assert await job.run(today) == "failed"
        assert notifier.texts == []
        assert repository.get_limit_up_screen_run(today)[0] == "failed"
        assert repository.get_dingtalk_notification(today) == "failed"
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_replay_resends_failed_notification_without_screening(
    repository: DuckDbRepository,
) -> None:
    today = date(2026, 9, 30)
    repository.replace_limit_up_screen(
        today,
        ScreenRunStatus.SUCCEEDED,
        _successful_result(),
        None,
    )
    repository.mark_dingtalk_notification(today, "sent")
    repository.mark_dingtalk_notification(today, "failed")
    gateway = ScriptedScreenGateway(calendar=("20260930",))
    notifier = RecordingDingTalk()
    job, sdk_executor, storage_executor = _job(gateway, repository, notifier=notifier)

    try:
        await job.replay_unsent()

        assert gateway.stock_day_calls == 0
        assert len(notifier.texts) == 1
        assert "电池" in notifier.texts[0]
        assert "更新" in notifier.texts[0]
        assert repository.get_dingtalk_notification(today) == "sent"
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_catch_up_runs_when_missing_after_close(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    previous = date(2026, 9, 29)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        codes=("000001.SZ",),
        stock_days=(
            _day("000001.SZ", today, 11, 10, 11),
            _day("000001.SZ", previous, 10, 9, 11),
            _day("600001.SH", today, 10.80, 10, 11),
            _day("600002.SH", today, 10.60, 10, 11),
        ),
        memberships=(
            IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
            IndustryMembership("A", "电池", "600002.SH", date(2020, 1, 1), None),
        ),
        names={"600001.SH": "一", "600002.SH": "二"},
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)
    config = LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")
    after_close = datetime(2026, 9, 30, 16, 10, tzinfo=ZoneInfo("Asia/Shanghai"))

    try:
        await _scheduler(
            config,
            job,
            repository,
            storage_executor,
            clock=lambda: after_close,
        ).catch_up()

        assert gateway.run_count == 1
        assert repository.get_limit_up_screen_run(today)[0] == "succeeded"
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_catch_up_skips_before_configured_time(repository: DuckDbRepository) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260930",))
    job, sdk_executor, storage_executor = _job(gateway, repository)
    config = LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")
    before_close = datetime(2026, 9, 30, 16, 9, tzinfo=ZoneInfo("Asia/Shanghai"))

    try:
        await _scheduler(
            config,
            job,
            repository,
            storage_executor,
            clock=lambda: before_close,
        ).catch_up()

        assert gateway.run_count == 0
        assert repository.get_limit_up_screen_run(date(2026, 9, 30)) is None
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_scheduler_start_registers_one_coalesced_cron_job(
    repository: DuckDbRepository,
) -> None:
    gateway = ScriptedScreenGateway(calendar=("20260930",))
    job, sdk_executor, storage_executor = _job(gateway, repository)
    config = LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")
    scheduler = _scheduler(config, job, repository, storage_executor)

    try:
        scheduler.start()
        scheduler.start()
        jobs = scheduler.jobs
        scheduler.shutdown()
        scheduler.shutdown()
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)

    assert len(jobs) == 1
    assert jobs[0].id == "limit-up-screen"
    assert jobs[0].max_instances == 1
    assert jobs[0].coalesce is True
    assert jobs[0].misfire_grace_time == 1800
    assert str(jobs[0].trigger.timezone) == "Asia/Shanghai"


def test_limit_up_screen_config_defaults_when_missing(tmp_path: Path) -> None:
    config = CollectionConfig.from_toml(tmp_path / "missing.toml")

    assert config.limit_up_screen == LimitUpScreenConfig(False, 16, 10, "Asia/Shanghai")


def test_enabled_limit_up_screen_rejects_wrong_hour(tmp_path: Path) -> None:
    path = tmp_path / "collection.toml"
    path.write_text(
        """
[limit_up_screen]
enabled = true
hour = 15
minute = 10
timezone = "Asia/Shanghai"
""",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        CollectionConfig.from_toml(path)


def test_enabled_limit_up_screen_accepts_fixed_close_time(tmp_path: Path) -> None:
    path = tmp_path / "collection.toml"
    path.write_text(
        """
[limit_up_screen]
enabled = true
hour = 16
minute = 10
timezone = "Asia/Shanghai"
""",
        encoding="utf-8",
    )

    config = CollectionConfig.from_toml(path)

    assert config.limit_up_screen == LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")


@pytest.mark.asyncio
async def test_shape_error_persists_failed_without_details(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        stock_day_error=DataShapeError("K-line frame for '000001.SZ' contains an invalid volume"),
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)

    try:
        assert await job.run(today) == "failed"
        assert repository.get_limit_up_screen_run(today) == ("failed", "Screen failed.")
        assert repository.count_limit_up_screen_rows(today)["first_limits"] == 0
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_type_error_persists_failed_without_details(repository: DuckDbRepository) -> None:
    today = date(2026, 9, 30)
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        membership_error=TypeError("membership code is not a string"),
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)

    try:
        assert await job.run(today) == "failed"
        assert repository.get_limit_up_screen_run(today) == ("failed", "Screen failed.")
        assert repository.count_limit_up_screen_rows(today)["first_limits"] == 0
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_sdk_timeout_degrades_executor_and_persists_failed(
    repository: DuckDbRepository,
) -> None:
    today = date(2026, 9, 30)

    class BlockingCalendarGateway(ScriptedScreenGateway):
        def __init__(self) -> None:
            super().__init__(calendar=("20260930",))
            import threading

            self.release = threading.Event()

        def get_calendar(self, market: str, data_type: str) -> list[str]:
            self.calendar_calls.append((market, data_type))
            self.release.wait(timeout=1)
            return list(self._calendar)

    gateway = BlockingCalendarGateway()
    job, sdk_executor, storage_executor = _job(gateway, repository, timeout_seconds=0.01)
    try:
        assert await job.run(today) == "failed"
        assert sdk_executor.degraded is True
        assert repository.get_limit_up_screen_run(today) == ("failed", "Screen failed.")
        assert repository.count_limit_up_screen_rows(today)["first_limits"] == 0
        from amazingdata_service.core.errors import SdkUnavailableError

        with pytest.raises(SdkUnavailableError):
            await sdk_executor.call("get_calendar", "SZ", "str")
    finally:
        gateway.release.set()
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)


@pytest.mark.asyncio
async def test_failed_persist_logs_only_fixed_status(
    repository: DuckDbRepository,
    caplog: pytest.LogCaptureFixture,
) -> None:
    today = date(2026, 9, 30)
    secret = "secret-sdk-traceback-text"
    gateway = ScriptedScreenGateway(
        calendar=("20260929", "20260930"),
        membership_error=RuntimeError(secret),
    )
    job, sdk_executor, storage_executor = _job(gateway, repository)

    def fail_replace(*_args, **_kwargs) -> None:
        raise OSError(secret)

    repository.replace_limit_up_screen = fail_replace  # type: ignore[method-assign]
    try:
        with caplog.at_level("INFO"):
            assert await job.run(today) == "failed"
        assert repository.get_limit_up_screen_run(today) is None
        rendered = "\n".join(caplog.messages)
        assert "status=failed" in rendered
        assert secret not in rendered
        assert "OSError" not in rendered
        assert "RuntimeError" not in rendered
    finally:
        sdk_executor.shutdown()
        await storage_executor.shutdown(None, timeout_seconds=1)
