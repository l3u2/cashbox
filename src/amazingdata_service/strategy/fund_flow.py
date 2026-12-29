"""Parse public daily fund-flow data and screen for sustained large-order buying.

Two public feeds are supported: Sina's money-flow history (``r0`` bucket =
super-large orders) and Tencent's fund-flow history (``mainNetIn`` = main net
inflow = super-large + large orders). Parsing and the screening rule stay free
of network access so the default test suite never opens a socket.

Both feeds report money in yuan as strings; callers are expected to cache one
row per trading day per stock. ``FundFlowDay.super_large_net`` carries the
active-buying inflow bucket of the chosen feed: Sina's r0 net inflow or
Tencent's main net inflow.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any


@dataclass(frozen=True, slots=True)
class FundFlowDay:
    """One trading day of public money-flow data.

    ``super_large_net`` is the active-buying net inflow in yuan: Sina's r0
    bucket (超大单) or Tencent's main net inflow (主力 = 超大单 + 大单).
    ``net_amount`` is the sum of all four order buckets when the feed reports it.
    """

    trade_date: date
    close: float
    change_ratio: float
    turnover: float
    net_amount: float
    super_large_net: float
    super_large_ratio: float


@dataclass(frozen=True, slots=True)
class SustainedInflow:
    """One stock that met the sustained-inflow rule."""

    code: str
    name: str
    window_start: date
    window_end: date
    days_in_window: int
    inflow_days: int
    streak_days: int
    total_super_large_net: float
    latest_super_large_net: float
    latest_date: date
    close: float
    change_ratio: float
    float_market_cap: float
    total_intensity: float
    daily_intensity: float
    flow_ratio_mean: float
    window_gain: float


def parse_sina_flow_history(payload: Any) -> tuple[FundFlowDay, ...]:
    """Read daily money-flow rows from a Sina ``ssl_qsfx_zjlrqs`` response.

    The endpoint returns a JSON array (``null`` when the code has no history) and
    encodes every number as a string. Duplicate dates keep the last row seen and
    the result is sorted oldest-first so downstream windows are predictable.
    """

    if payload is None:
        return ()
    if not isinstance(payload, list):
        raise TypeError("Sina money-flow payload is not a list")
    by_date: dict[date, FundFlowDay] = {}
    for row in payload:
        if not isinstance(row, dict):
            raise TypeError("money-flow row is not an object")
        day = _parse_row(row)
        by_date[day.trade_date] = day
    return tuple(by_date[key] for key in sorted(by_date))


def parse_tencent_flow_history(payload: Any) -> tuple[FundFlowDay, ...]:
    """Read daily main net inflow rows from a Tencent ``hsfundtab`` response.

    Tencent defines 主力净流入 as super-large plus large orders (single trades of
    at least 20万元 or 6万股). Only ``historyFundFlow.oneDayKlineList`` is read;
    its ``mainNetIn`` is stored in ``super_large_net`` so the screening rule can
    consume it, and ``price`` becomes the close. Change, turnover and total net
    amount are not part of this feed and stay zero.
    """

    if not isinstance(payload, dict):
        raise TypeError("Tencent money-flow payload is not an object")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise TypeError("Tencent money-flow payload is missing data")
    history = data.get("historyFundFlow")
    if history is None:
        return ()
    if not isinstance(history, dict):
        raise TypeError("Tencent historyFundFlow is not an object")
    rows = history.get("oneDayKlineList")
    if rows is None:
        return ()
    if not isinstance(rows, list):
        raise TypeError("Tencent oneDayKlineList is not a list")
    by_date: dict[date, FundFlowDay] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise TypeError("Tencent money-flow row is not an object")
        raw_date = row.get("date")
        if raw_date is None or str(raw_date).strip() == "":
            raise ValueError("Tencent money-flow row is missing date")
        try:
            trade_date = date.fromisoformat(str(raw_date).strip())
        except ValueError as exc:
            raise ValueError(f"Tencent money-flow date is invalid: {raw_date!r}") from exc
        raw_net = row.get("mainNetIn")
        if raw_net is None or raw_net == "":
            raise ValueError("Tencent money-flow row is missing mainNetIn")
        try:
            main_net = float(raw_net)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Tencent money-flow mainNetIn is not numeric: {raw_net!r}") from exc
        try:
            close = float(row.get("price") or 0.0)
        except (TypeError, ValueError):
            close = 0.0
        by_date[trade_date] = FundFlowDay(
            trade_date=trade_date,
            close=close,
            change_ratio=0.0,
            turnover=0.0,
            net_amount=0.0,
            super_large_net=main_net,
            super_large_ratio=0.0,
        )
    return tuple(by_date[key] for key in sorted(by_date))


def _parse_row(row: dict[str, Any]) -> FundFlowDay:
    raw_date = row.get("opendate")
    if raw_date is None or str(raw_date).strip() == "":
        raise ValueError("money-flow row is missing opendate")
    try:
        trade_date = date.fromisoformat(str(raw_date).strip())
    except ValueError as exc:
        raise ValueError(f"money-flow trade_date is invalid: {raw_date!r}") from exc
    return FundFlowDay(
        trade_date=trade_date,
        close=_number(row, "trade"),
        change_ratio=_number(row, "changeratio"),
        turnover=_number(row, "turnover"),
        net_amount=_number(row, "netamount"),
        super_large_net=_number(row, "r0_net"),
        # Sina omits r0_ratio for a few codes; it is informational only.
        super_large_ratio=_optional_number(row, "r0_ratio"),
    )


def _number(row: dict[str, Any], key: str) -> float:
    raw = row.get(key)
    if raw is None or raw == "":
        raise ValueError(f"money-flow row is missing {key}")
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"money-flow {key} is not numeric: {raw!r}") from exc


def _optional_number(row: dict[str, Any], key: str) -> float:
    raw = row.get(key)
    if raw is None or raw == "":
        return 0.0
    try:
        return float(raw)
    except (TypeError, ValueError):
        return 0.0


def build_trading_calendar(
    flows_by_code: Mapping[str, Sequence[FundFlowDay]], *, window: int
) -> tuple[date, ...]:
    """Return the last ``window`` dates that at least half the stocks traded.

    A stock can be suspended for a day, so a date is only treated as a market
    trading day when it appears in at least half of the stocks that have data.
    Only the last ``window`` rows per stock are inspected, which keeps the count
    proportional to the screening window instead of the cached history.
    """

    if window < 1:
        raise ValueError("window must be a positive number of trading days")
    counts: Counter[date] = Counter()
    active = 0
    for flow in flows_by_code.values():
        if not flow:
            continue
        active += 1
        counts.update({day.trade_date for day in flow[-window:]})
    if not counts:
        return ()
    cutoff = max(1, (active + 1) // 2)
    dates = sorted(day for day, count in counts.items() if count >= cutoff)
    return tuple(dates[-window:])


def limit_up_ratio(code: str, name: str = "") -> float:
    """Return the daily price-limit ratio for a Shanghai/Shenzhen A-share.

    Main-board stocks are limited to 10%, ChiNext (300/301) and STAR (688/689)
    to 20%, and risk-warning names to 5%. Beijing listings are not screened.
    """

    if "ST" in name.upper():
        return 0.05
    symbol, _, market = code.partition(".")
    if market.upper() == "SH" and symbol.startswith(("688", "689")):
        return 0.20
    if market.upper() == "SZ" and symbol.startswith(("300", "301")):
        return 0.20
    return 0.10


def limit_up_price(previous_close: float, ratio: float) -> float:
    """Return the exchange limit-up price, rounded half-up to one cent."""

    if previous_close <= 0:
        raise ValueError("previous_close must be positive")
    price = Decimal(str(previous_close)) * (Decimal(1) + Decimal(str(ratio)))
    return float(price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def screen_sustained_inflow(
    flows_by_code: Mapping[str, Sequence[FundFlowDay]],
    names: Mapping[str, str],
    *,
    window: int = 7,
    min_days: int = 5,
    threshold: float = 0.0,
    avoid_limit_up_days: int = 0,
    float_caps: Mapping[str, float] | None = None,
    min_intensity: float = 0.0,
    min_window_gain: float | None = None,
    rank_by: str = "amount",
    closes: Mapping[str, Mapping[date, float]] | None = None,
) -> tuple[SustainedInflow, ...]:
    """Select stocks whose super-large orders were net buyers on enough days.

    ``threshold`` is an exclusive yuan amount per day. ``float_caps`` maps a code
    to its float market capitalisation in yuan; the capital intensity is the
    window's cumulative net inflow divided by that cap. ``min_intensity`` and
    ``min_window_gain`` are fractions (0.01 means 1%); the gain filter is off
    when ``min_window_gain`` is None. ``rank_by`` is ``"intensity"`` or
    ``"amount"``. ``avoid_limit_up_days`` drops stocks that closed at limit-up
    on any of the last N trading days; 0 disables the check.

    ``closes`` optionally supplies real daily closes per code. Sina's money-flow
    ``trade`` field is an average price, so limit-up detection and the window
    gain prefer these closes and fall back to the flow fields only when a date
    is missing. Each flow sequence must be sorted oldest-first.
    """

    if window < 1:
        raise ValueError("window must be a positive number of trading days")
    if min_days < 1 or min_days > window:
        raise ValueError("min_days must be between 1 and window")
    if avoid_limit_up_days < 0 or avoid_limit_up_days > window:
        raise ValueError("avoid_limit_up_days must be between 0 and window")
    if rank_by not in {"intensity", "amount"}:
        raise ValueError("rank_by must be 'intensity' or 'amount'")
    calendar = build_trading_calendar(flows_by_code, window=window)
    if not calendar:
        return ()
    recent_dates = calendar[-avoid_limit_up_days:] if avoid_limit_up_days else ()
    results: list[SustainedInflow] = []
    for code, flow in flows_by_code.items():
        name = names.get(code)
        if not name or not flow:
            continue
        by_date = {day.trade_date: day for day in flow}
        present = [by_date[day] for day in calendar if day in by_date]
        if not present:
            continue
        real_closes = closes.get(code) if closes is not None else None
        inflow_days = sum(1 for day in present if day.super_large_net > threshold)
        if inflow_days < min_days:
            continue
        if recent_dates and _closed_limit_up(flow, recent_dates, code, name, real_closes):
            continue
        total_super_large = sum(day.super_large_net for day in present)
        cap = float(float_caps.get(code, 0.0)) if float_caps is not None else 0.0
        total_intensity = total_super_large / cap if cap > 0 else 0.0
        if total_intensity < min_intensity:
            continue
        window_gain = _window_gain(flow, present, real_closes)
        if min_window_gain is not None and window_gain < min_window_gain:
            continue
        ratios = [day.super_large_ratio for day in present if day.super_large_ratio]
        flow_ratio_mean = sum(ratios) / len(ratios) if ratios else 0.0
        streak = 0
        for day in reversed(calendar):
            entry = by_date.get(day)
            if entry is None or entry.super_large_net <= threshold:
                break
            streak += 1
        latest = present[-1]
        latest_close = latest.close
        latest_change = latest.change_ratio
        if real_closes and latest.trade_date in real_closes:
            latest_close = real_closes[latest.trade_date]
            previous_close = _previous_close_before(real_closes, latest.trade_date)
            if previous_close and previous_close > 0:
                latest_change = latest_close / previous_close - 1.0
        if latest_change == 0.0:
            position = next(
                (index for index, day in enumerate(flow) if day.trade_date == latest.trade_date),
                -1,
            )
            if position > 0 and flow[position - 1].close > 0 and latest_close > 0:
                latest_change = latest_close / flow[position - 1].close - 1.0
        results.append(
            SustainedInflow(
                code=code,
                name=name,
                window_start=calendar[0],
                window_end=calendar[-1],
                days_in_window=len(present),
                inflow_days=inflow_days,
                streak_days=streak,
                total_super_large_net=total_super_large,
                latest_super_large_net=latest.super_large_net,
                latest_date=latest.trade_date,
                close=latest_close,
                change_ratio=latest_change,
                float_market_cap=cap,
                total_intensity=total_intensity,
                daily_intensity=total_intensity / len(calendar),
                flow_ratio_mean=flow_ratio_mean,
                window_gain=window_gain,
            )
        )
    if rank_by == "intensity":
        results.sort(key=lambda item: (-item.total_intensity, -item.inflow_days, item.code))
    else:
        results.sort(
            key=lambda item: (-item.inflow_days, -item.total_super_large_net, item.code)
        )
    return tuple(results)


def _window_gain(
    flow: Sequence[FundFlowDay],
    present: Sequence[FundFlowDay],
    closes: Mapping[date, float] | None,
) -> float:
    """Return the close-to-close return from before the window to its last row."""

    if not present:
        return 0.0
    first = present[0].trade_date
    last = present[-1].trade_date
    if closes:
        base = _previous_close_before(closes, first)
        if base and first in closes and last in closes:
            return closes[last] / base - 1.0
    positions = {day.trade_date: index for index, day in enumerate(flow)}
    start = positions.get(first)
    if start is None or start == 0:
        return 0.0
    base_price = flow[start - 1].close
    if base_price <= 0:
        return 0.0
    return present[-1].close / base_price - 1.0


def _previous_close_before(closes: Mapping[date, float], trade_date: date) -> float | None:
    earlier = [day for day in closes if day < trade_date]
    if not earlier:
        return None
    return closes[max(earlier)]


def _closed_limit_up(
    flow: Sequence[FundFlowDay],
    dates: Sequence[date],
    code: str,
    name: str,
    closes: Mapping[date, float] | None,
) -> bool:
    """Return whether any of ``dates`` closed at that board's limit-up price.

    Real closes are preferred. When a date is missing, the flow's change ratio is
    used instead: on a limit-up day the average price is pinned near the limit,
    so a ratio at the board's limit is a conservative signal.
    """

    ratio = limit_up_ratio(code, name)
    by_date = {day.trade_date: day for day in flow}
    for trade_date in dates:
        if closes:
            day_close = closes.get(trade_date)
            previous_close = _previous_close_before(closes, trade_date)
            if day_close is not None and previous_close is not None and previous_close > 0:
                if day_close >= limit_up_price(previous_close, ratio) - 0.005:
                    return True
                continue
        entry = by_date.get(trade_date)
        if entry is not None and entry.change_ratio >= ratio - 0.001:
            return True
    return False
