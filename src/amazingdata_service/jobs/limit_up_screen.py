"""Orchestrate one Shenzhen first-limit screen run for a trade date."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any, Protocol

from amazingdata_service.application.limit_up_screen import (
    IndustryMembership,
    Pick,
    ScreenResult,
    StockDay,
    build_screen,
)
from amazingdata_service.notify.dingtalk import format_screen_message
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.storage.duckdb import DuckDbRepository, ScreenRunStatus
from amazingdata_service.storage.executor import SerializedStorageExecutor

_LOGGER = logging.getLogger(__name__)


class ScreenGateway(Protocol):
    """Gateway methods required by the first-limit screen job."""

    def get_calendar(self, market: str, data_type: str) -> list[str]: ...

    def get_shenzhen_stock_codes(self) -> tuple[str, ...]: ...

    def get_stock_days(
        self,
        codes: tuple[str, ...],
        begin_date: date,
        end_date: date,
    ) -> tuple[StockDay, ...]: ...

    def get_level2_memberships(self) -> tuple[IndustryMembership, ...]: ...

    def get_security_names(self, codes: tuple[str, ...]) -> dict[str, str]: ...


class LimitUpScreenJob:
    """Load SDK inputs, build the pure screen result, and persist one run."""

    def __init__(
        self,
        gateway: ScreenGateway,
        repository: DuckDbRepository,
        *,
        batch_size: int,
        sdk_executor: SerializedSdkExecutor,
        storage_executor: SerializedStorageExecutor,
        notifier: object | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        del gateway
        self._repository = repository
        self._batch_size = batch_size
        self._sdk_executor = sdk_executor
        self._storage_executor = storage_executor
        self._notifier = notifier
        self._logger = logger or _LOGGER

    async def is_shenzhen_trading_day(self, trade_date: date) -> bool:
        """Return whether ``trade_date`` appears on the SDK Shenzhen calendar."""

        calendar = await self._sdk_call("get_calendar", "SZ", "str")
        return trade_date in _parse_calendar(calendar)

    async def run(self, trade_date: date) -> str:
        """Execute screening for ``trade_date`` and return the persisted status value."""

        try:
            calendar = await self._sdk_call("get_calendar", "SZ", "str")
            trading_dates = _parse_calendar(calendar)
            if trade_date not in trading_dates:
                await self._persist(trade_date, ScreenRunStatus.SKIPPED, None)
                self._log_fixed_status(trade_date, "skipped")
                await self._notify(trade_date, ScreenRunStatus.SKIPPED, None)
                return ScreenRunStatus.SKIPPED.value

            previous = _previous_trading_date(trading_dates, trade_date)
            if previous is None:
                await self._persist(trade_date, ScreenRunStatus.FAILED, None)
                self._log_fixed_status(trade_date, "failed")
                await self._notify(trade_date, ScreenRunStatus.FAILED, None)
                return ScreenRunStatus.FAILED.value

            codes = await self._sdk_call("get_shenzhen_stock_codes")
            today_rows, previous_rows = await self._load_stock_days(codes, previous, trade_date)
            memberships = await self._sdk_call("get_level2_memberships")
            result = build_screen(today_rows, previous_rows, memberships, trade_date)

            missing = _missing_winner_codes(result, memberships, today_rows, trade_date)
            if missing:
                extra_today, extra_previous = await self._load_stock_days(
                    tuple(missing), previous, trade_date
                )
                today_rows = _merge_stock_days(today_rows, extra_today)
                previous_rows = _merge_stock_days(previous_rows, extra_previous)
                result = build_screen(today_rows, previous_rows, memberships, trade_date)

            names = await self._sdk_call("get_security_names", _result_codes(result))
            result = _apply_names(result, names)
            status = (
                ScreenRunStatus.SUCCEEDED
                if result.status == "succeeded"
                else ScreenRunStatus.INCOMPLETE
            )
            await self._persist(trade_date, status, result)
            self._log_fixed_status(trade_date, status.value, result)
            await self._notify(trade_date, status, result)
            return status.value
        except Exception:  # noqa: BLE001 - source, calc, and persist share one failure row.
            await self._record_failure(trade_date)
            return ScreenRunStatus.FAILED.value

    async def _sdk_call(self, method_name: str, *args: Any) -> Any:
        return await self._sdk_executor.call(method_name, *args)

    async def _load_stock_days(
        self,
        codes: Sequence[str],
        begin_date: date,
        end_date: date,
    ) -> tuple[tuple[StockDay, ...], tuple[StockDay, ...]]:
        today_rows: list[StockDay] = []
        previous_rows: list[StockDay] = []
        for batch in _batches(tuple(codes), self._batch_size):
            rows = await self._sdk_call("get_stock_days", batch, begin_date, end_date)
            for row in rows:
                if row.trade_date == end_date:
                    today_rows.append(row)
                elif row.trade_date == begin_date:
                    previous_rows.append(row)
        return tuple(today_rows), tuple(previous_rows)

    async def _persist(
        self,
        trade_date: date,
        status: ScreenRunStatus,
        result: ScreenResult | None,
    ) -> None:
        await self._storage_executor.call(
            "duckdb",
            self._repository.replace_limit_up_screen,
            trade_date,
            status,
            result,
            None,
        )

    async def _record_failure(self, trade_date: date) -> None:
        try:
            await self._persist(trade_date, ScreenRunStatus.FAILED, None)
        except Exception:  # noqa: BLE001 - a failed status write must not leak exception text.
            self._log_fixed_status(trade_date, "failed")
            return
        self._log_fixed_status(trade_date, "failed")
        await self._notify(trade_date, ScreenRunStatus.FAILED, None)

    async def _notify(
        self,
        trade_date: date,
        status: ScreenRunStatus,
        result: ScreenResult | None,
    ) -> None:
        if self._notifier is None or not getattr(self._notifier, "enabled", True):
            return
        ever_sent = await self._storage_executor.call(
            "duckdb",
            self._repository.dingtalk_notification_was_sent,
            trade_date,
        )
        text = format_screen_message(trade_date, status, result, updated=bool(ever_sent))
        if text is None:
            return
        try:
            await self._storage_executor.call(
                "duckdb",
                self._repository.mark_dingtalk_notification,
                trade_date,
                "pending",
            )
            self._notifier.send(text)
        except Exception:  # noqa: BLE001 - delivery failure must not change the screen result.
            self._logger.info("dingtalk notification failed trade_date=%s", trade_date.isoformat())
            try:
                await self._storage_executor.call(
                    "duckdb",
                    self._repository.mark_dingtalk_notification,
                    trade_date,
                    "failed",
                )
            except Exception:  # noqa: BLE001 - status write failure stays in the log line above.
                return
            return
        await self._storage_executor.call(
            "duckdb",
            self._repository.mark_dingtalk_notification,
            trade_date,
            "sent",
        )

    async def replay_unsent(self) -> None:
        """Resend stored pending or failed notifications without rerunning the screen."""

        if self._notifier is None or not getattr(self._notifier, "enabled", True):
            return
        pending = await self._storage_executor.call(
            "duckdb",
            self._repository.list_unsent_dingtalk_notifications,
        )
        for trade_date in pending:
            snapshot = await self._storage_executor.call(
                "duckdb",
                self._repository.get_limit_up_screen_snapshot,
                trade_date,
            )
            if snapshot is None:
                continue
            await self._notify(trade_date, snapshot[0], snapshot[1])

    def _log_fixed_status(
        self,
        trade_date: date,
        status: str,
        result: ScreenResult | None = None,
    ) -> None:
        industry_counts: dict[str, int] = {}
        pick_codes: list[str] = []
        if result is not None:
            for _first, industry in result.first_limits:
                industry_counts[industry.industry_name] = industry.first_limit_count
            pick_codes = [pick.code for pick in result.picks]
        self._logger.info(
            "limit_up_screen trade_date=%s status=%s industry_counts=%s pick_codes=%s",
            trade_date.isoformat(),
            status,
            industry_counts,
            pick_codes,
        )


def _batches(codes: tuple[str, ...], batch_size: int):
    for index in range(0, len(codes), batch_size):
        yield codes[index : index + batch_size]


def _parse_calendar(values: Sequence[object]) -> list[date]:
    dates: list[date] = []
    seen: set[date] = set()
    for value in values:
        parsed = _parse_calendar_date(value)
        if parsed is None or parsed in seen:
            continue
        seen.add(parsed)
        dates.append(parsed)
    dates.sort()
    return dates


def _parse_calendar_date(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    try:
        if len(normalized) == 8 and normalized.isdigit():
            return date(int(normalized[0:4]), int(normalized[4:6]), int(normalized[6:8]))
        return datetime.fromisoformat(normalized).date()
    except ValueError:
        return None


def _previous_trading_date(trading_dates: Sequence[date], trade_date: date) -> date | None:
    prior = [item for item in trading_dates if item < trade_date]
    if not prior:
        return None
    return prior[-1]


def _missing_winner_codes(
    result: ScreenResult,
    memberships: Sequence[IndustryMembership],
    today_rows: Sequence[StockDay],
    trade_date: date,
) -> list[str]:
    if result.winner is None:
        return []
    loaded = {row.code for row in today_rows}
    missing: list[str] = []
    for membership in memberships:
        if membership.industry_code != result.winner.industry_code:
            continue
        if membership.in_date > trade_date:
            continue
        if membership.out_date is not None and membership.out_date <= trade_date:
            continue
        if membership.code not in loaded:
            missing.append(membership.code)
    # Preserve first-seen order while de-duplicating.
    ordered: list[str] = []
    seen: set[str] = set()
    for code in missing:
        if code in seen:
            continue
        seen.add(code)
        ordered.append(code)
    return ordered


def _merge_stock_days(
    existing: Sequence[StockDay],
    extra: Sequence[StockDay],
) -> tuple[StockDay, ...]:
    by_key = {(row.code, row.trade_date): row for row in existing}
    for row in extra:
        by_key[(row.code, row.trade_date)] = row
    return tuple(by_key.values())


def _result_codes(result: ScreenResult) -> tuple[str, ...]:
    codes: list[str] = []
    seen: set[str] = set()
    for first, _industry in result.first_limits:
        if first.code not in seen:
            seen.add(first.code)
            codes.append(first.code)
    for pick in result.picks:
        if pick.code not in seen:
            seen.add(pick.code)
            codes.append(pick.code)
    return tuple(codes)


def _apply_names(result: ScreenResult, names: dict[str, str]) -> ScreenResult:
    if not names:
        return result
    picks = tuple(
        Pick(
            code=pick.code,
            name=names.get(pick.code, pick.name),
            close=pick.close,
            gain=pick.gain,
            rank=pick.rank,
        )
        for pick in result.picks
    )
    return ScreenResult(
        winner=result.winner,
        first_limits=result.first_limits,
        picks=picks,
        status=result.status,
    )
