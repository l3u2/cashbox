"""Fixed-rule monthly strategy combination.

The rules are registered before any market-data run and are not fitted to a
return target:

- Faber trend sleeve: hold an equal weight of assets whose month-end close is
  above their own moving average, otherwise leave that sleeve in cash.
  Source: Meb Faber, "A Quantitative Approach to Tactical Asset Allocation"
  (2007), commonly implemented with a 10-month average.
- Momentum sleeve: hold the strongest assets by month-end total return, and
  only when that return beats cash over the same span. Source: Gary Antonacci,
  Dual Momentum Investing (2014), commonly implemented with 12 months.
- A sector sleeve uses the same momentum rule with its own lookback and codes.

A signal uses closes on or before the month-end. The fill is the next bar's
close. The newest month-end signal is pending and does not earn a return in
the sample.
"""

from __future__ import annotations

import csv
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from math import sqrt
from pathlib import Path

import pyarrow.parquet as pq


@dataclass(frozen=True, slots=True)
class Sleeve:
    name: str
    weight: float
    codes: tuple[str, ...]
    kind: str
    months: int
    top_n: int = 1


@dataclass(frozen=True, slots=True)
class ComboSpec:
    sleeves: tuple[Sleeve, ...]
    cash_annual_rate: float = 0.015
    commission_rate: float = 0.0002
    screen_weight: float = 0.0
    min_years: float = 5.0
    hurdle: float = 0.05


@dataclass(frozen=True, slots=True)
class Holding:
    trade_date: date
    weights: dict[str, float]


@dataclass(frozen=True, slots=True)
class BacktestReport:
    equity: float
    cagr: float
    years: float
    max_drawdown: float
    volatility: float
    hurdle_status: str
    holdings: tuple[Holding, ...]
    pending_weights: dict[str, float]
    equity_curve: tuple[tuple[date, float], ...]


def trend_weights(
    closes: Mapping[str, Sequence[tuple[date, float]]],
    as_of: date,
    months: int,
) -> dict[str, float]:
    """Equal-weight assets whose month-end close is above their moving average."""

    selected: list[str] = []
    for code in sorted(closes):
        points = _month_ends(closes[code], as_of)
        if len(points) < months:
            continue
        window = points[-months:]
        average = sum(price for _, price in window) / months
        if window[-1][1] > average:
            selected.append(code)
    if not selected:
        return {}
    weight = 1.0 / len(selected)
    return {code: weight for code in selected}


def momentum_weights(
    closes: Mapping[str, Sequence[tuple[date, float]]],
    as_of: date,
    months: int,
    top_n: int,
    cash_annual_rate: float,
) -> dict[str, float]:
    """Equal-weight the strongest assets that beat cash over the lookback."""

    hurdle = (1 + cash_annual_rate) ** (months / 12) - 1
    ranked: list[tuple[float, str]] = []
    for code in sorted(closes):
        points = _month_ends(closes[code], as_of)
        if len(points) < months + 1:
            continue
        total_return = points[-1][1] / points[-(months + 1)][1] - 1
        if total_return > hurdle:
            ranked.append((total_return, code))
    ranked.sort(key=lambda item: (-item[0], item[1]))
    chosen = [code for _, code in ranked[:top_n]]
    if not chosen:
        return {}
    weight = 1.0 / len(chosen)
    return {code: weight for code in chosen}


def target_weights(
    closes: Mapping[str, Sequence[tuple[date, float]]],
    spec: ComboSpec,
    as_of: date,
    screen_picks: Sequence[str] = (),
) -> dict[str, float]:
    """Combine sleeve targets. Missing sleeve budget and failed signals stay cash."""

    _validate_spec(spec)
    combined: dict[str, float] = {}
    for sleeve in spec.sleeves:
        panel = {code: closes[code] for code in sleeve.codes if code in closes}
        sleeve_weights = _sleeve_weights(panel, sleeve, spec.cash_annual_rate, as_of)
        for code, weight in sleeve_weights.items():
            combined[code] = combined.get(code, 0.0) + sleeve.weight * weight
    cash = 1.0 - sum(combined.values())
    scale = 1.0 - spec.screen_weight
    combined = {code: weight * scale for code, weight in combined.items()}
    cash *= scale
    picks = tuple(dict.fromkeys(screen_picks))
    if spec.screen_weight > 0 and picks:
        each = spec.screen_weight / len(picks)
        for code in picks:
            combined[code] = combined.get(code, 0.0) + each
    else:
        cash += spec.screen_weight
    cleaned = {code: round(weight, 10) for code, weight in combined.items() if round(weight, 10) > 0}
    cash = round(cash, 10)
    if cash > 0:
        cleaned["CASH"] = cash
    return cleaned


def run_backtest(
    closes: Mapping[str, Sequence[tuple[date, float]]],
    spec: ComboSpec,
    screen_picks: Mapping[date, Sequence[str]] | None = None,
) -> BacktestReport:
    """Mark the combo to the close panel and fill each signal on the next bar."""

    _validate_spec(spec)
    panel = {code: _sorted_points(series) for code, series in closes.items()}
    dates = sorted({trade_date for series in panel.values() for trade_date, _ in series})
    if len(dates) < 2:
        raise ValueError("at least two closes are required")
    signals = _signal_dates(dates)
    picks_by_date = screen_picks or {}
    equity = 1.0
    weights: dict[str, float] = {}
    holdings: list[Holding] = []
    curve: list[tuple[date, float]] = [(dates[0], 1.0)]
    peak = 1.0
    max_drawdown = 0.0

    for index in range(1, len(dates)):
        previous, current = dates[index - 1], dates[index]
        weights, growth = _accrue(weights, panel, previous, current, spec.cash_annual_rate)
        equity *= growth
        if previous in signals:
            target = target_weights(panel, spec, previous, picks_by_date.get(previous, ()))
            weights, equity = _rebalance(weights, target, equity, spec.commission_rate)
            if index < len(dates) - 1:
                holdings.append(Holding(current, dict(weights)))
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, (peak - equity) / peak if peak else 0.0)
        curve.append((current, equity))

    last_signal = max(signals)
    pending = target_weights(panel, spec, last_signal, picks_by_date.get(last_signal, ()))
    years = (dates[-1] - dates[0]).days / 365.25
    cagr = equity ** (1 / years) - 1 if years > 0 and equity > 0 else 0.0
    return BacktestReport(
        equity=equity,
        cagr=cagr,
        years=years,
        max_drawdown=max_drawdown,
        volatility=_annualized_volatility(curve, years),
        hurdle_status=classify_hurdle(
            cagr, years, hurdle=spec.hurdle, min_years=spec.min_years
        ),
        holdings=tuple(holdings),
        pending_weights=pending,
        equity_curve=tuple(curve),
    )


def classify_hurdle(
    cagr: float,
    years: float,
    *,
    hurdle: float = 0.05,
    min_years: float = 5.0,
) -> str:
    """Return cleared only when the sample is long enough and CAGR meets the hurdle."""

    if years < min_years:
        return "insufficient_sample"
    if cagr >= hurdle:
        return "cleared"
    return "below_hurdle"


def load_parquet_closes(klines_root: Path) -> dict[str, tuple[tuple[date, float], ...]]:
    """Read daily closes from the gateway's partitioned Parquet layout."""

    latest: dict[str, dict[date, tuple[datetime, float]]] = {}
    root = Path(klines_root)
    for path in sorted(root.glob("period=day/trade_date=*/data.parquet")):
        table = pq.read_table(path, columns=["code", "kline_time", "close"])
        for code, kline_time, close in zip(
            table.column("code").to_pylist(),
            table.column("kline_time").to_pylist(),
            table.column("close").to_pylist(),
            strict=True,
        ):
            if close <= 0:
                raise ValueError("close must be positive")
            trade_date = kline_time.date() if isinstance(kline_time, datetime) else kline_time
            by_date = latest.setdefault(str(code), {})
            current = by_date.get(trade_date)
            if current is None or kline_time >= current[0]:
                by_date[trade_date] = (kline_time, float(close))
    return {
        code: tuple((trade_date, price) for trade_date, (_, price) in sorted(days.items()))
        for code, days in sorted(latest.items())
    }


def load_close_panel(path: Path) -> dict[str, tuple[tuple[date, float], ...]]:
    """Load a date, code, close CSV into a close panel."""

    grouped: dict[str, list[tuple[date, float]]] = {}
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            close = float(row["close"])
            if close <= 0:
                raise ValueError("close must be positive")
            trade_date = date.fromisoformat(row["trade_date"])
            grouped.setdefault(row["code"], []).append((trade_date, close))
    return {code: tuple(sorted(points)) for code, points in grouped.items()}


def _sleeve_weights(
    closes: Mapping[str, Sequence[tuple[date, float]]],
    sleeve: Sleeve,
    cash_annual_rate: float,
    as_of: date,
) -> dict[str, float]:
    if sleeve.kind == "trend":
        return trend_weights(closes, as_of, sleeve.months)
    if sleeve.kind == "momentum":
        return momentum_weights(closes, as_of, sleeve.months, sleeve.top_n, cash_annual_rate)
    raise ValueError(f"unsupported sleeve kind: {sleeve.kind}")


def _validate_spec(spec: ComboSpec) -> None:
    if not spec.sleeves:
        raise ValueError("at least one sleeve is required")
    if spec.screen_weight < 0 or spec.screen_weight > 1:
        raise ValueError("screen weight must be from 0 to 1")
    total = 0.0
    for sleeve in spec.sleeves:
        if sleeve.weight <= 0:
            raise ValueError("sleeve weight must be positive")
        if sleeve.months < 1 or sleeve.top_n < 1:
            raise ValueError("sleeve lookback and top_n must be positive")
        if not sleeve.codes:
            raise ValueError("sleeve codes must be non-empty")
        total += sleeve.weight
    if total > 1 + 1e-12:
        raise ValueError("sleeve weights must sum to at most 1")


def _month_ends(
    series: Sequence[tuple[date, float]], as_of: date
) -> list[tuple[date, float]]:
    latest: dict[tuple[int, int], tuple[date, float]] = {}
    for trade_date, close in series:
        if trade_date > as_of:
            continue
        if close <= 0:
            raise ValueError("close must be positive")
        key = (trade_date.year, trade_date.month)
        current = latest.get(key)
        if current is None or trade_date >= current[0]:
            latest[key] = (trade_date, close)
    return [latest[key] for key in sorted(latest)]


def _sorted_points(series: Sequence[tuple[date, float]]) -> tuple[tuple[date, float], ...]:
    points = tuple(sorted(series))
    seen: set[date] = set()
    for trade_date, close in points:
        if close <= 0:
            raise ValueError("close must be positive")
        if trade_date in seen:
            raise ValueError(f"duplicate close on {trade_date.isoformat()}")
        seen.add(trade_date)
    return points


def _signal_dates(dates: Sequence[date]) -> set[date]:
    last: dict[tuple[int, int], date] = {}
    for trade_date in dates:
        last[(trade_date.year, trade_date.month)] = trade_date
    return set(last.values())


def _price_on_or_before(series: Sequence[tuple[date, float]], day: date) -> float:
    price: float | None = None
    for trade_date, close in series:
        if trade_date > day:
            break
        price = close
    if price is None:
        raise ValueError(f"no close on or before {day.isoformat()}")
    return price


def _accrue(
    weights: Mapping[str, float],
    panel: Mapping[str, Sequence[tuple[date, float]]],
    previous: date,
    current: date,
    cash_annual_rate: float,
) -> tuple[dict[str, float], float]:
    days = (current - previous).days
    cash_growth = (1 + cash_annual_rate) ** (days / 365.25)
    cash_weight = 1.0 - sum(weights.values())
    gross = cash_weight * cash_growth
    grown: dict[str, float] = {}
    for code, weight in weights.items():
        if weight <= 0:
            continue
        previous_price = _price_on_or_before(panel[code], previous)
        current_price = _price_on_or_before(panel[code], current)
        value = weight * (current_price / previous_price)
        grown[code] = value
        gross += value
    if gross <= 0:
        raise ValueError("portfolio value must stay positive")
    drifted = {code: value / gross for code, value in grown.items() if value > 0}
    return drifted, gross


def _rebalance(
    current: Mapping[str, float],
    target: Mapping[str, float],
    equity: float,
    commission_rate: float,
) -> tuple[dict[str, float], float]:
    target_assets = {code: weight for code, weight in target.items() if code != "CASH" and weight > 0}
    traded = 0.0
    for code in set(current) | set(target_assets):
        traded += abs(target_assets.get(code, 0.0) - current.get(code, 0.0))
    equity -= equity * commission_rate * traded
    return target_assets, equity


def _annualized_volatility(curve: Sequence[tuple[date, float]], years: float) -> float:
    if len(curve) < 3 or years <= 0:
        return 0.0
    returns = [curve[index][1] / curve[index - 1][1] - 1 for index in range(1, len(curve))]
    mean = sum(returns) / len(returns)
    variance = sum((item - mean) ** 2 for item in returns) / (len(returns) - 1)
    intervals_per_year = len(returns) / years
    return sqrt(variance) * sqrt(intervals_per_year)
