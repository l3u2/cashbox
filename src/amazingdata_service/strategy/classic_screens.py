"""Classic daily-bar stock screens gathered from public quant research.

Each screen is a pre-registered rule on backward-adjusted daily bars only. The
runner script fetches bars, applies universe filters and records the top N picks;
this module stays pure so every rule is unit-testable without network access.

Rules implemented:
* ``screen_momentum_60d``: 12-month style momentum skipping the latest 5 days
  (close[-6] / close[-61] - 1), positive momentum and close above MA20.
* ``screen_reversal_5d``: short-term reversal in a long-term uptrend
  (lowest 5-day return, close above MA60, last day not limit-down).
* ``screen_low_volatility_60d``: lowest 20-day realised volatility among stocks
  above MA60 (defensive low-volatility sleeve).
* ``screen_volume_breakout_20d``: 20-day closing high with 5/20-day volume ratio
  >= 1.5 and a non-limit-up daily gain between 0% and 9.5%.
* ``screen_ma_trend``: bullish moving-average stack MA5 > MA10 > MA20 > MA60,
  close above MA5, 20-day gain between 0% and 25%.
"""

from __future__ import annotations

import math
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date

from amazingdata_service.strategy.public_bars import DailyBar


@dataclass(frozen=True, slots=True)
class ClassicPick:
    code: str
    name: str
    score: float
    last_date: date
    close: float
    detail: str


def screen_momentum_60d(
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    *,
    top_n: int = 5,
) -> tuple[ClassicPick, ...]:
    scored: list[tuple[str, float]] = []
    for code, series in bars.items():
        if code not in names or len(series) < 65:
            continue
        closes = [bar.close for bar in series]
        if closes[-61] <= 0:
            continue
        momentum = closes[-6] / closes[-61] - 1.0
        ma20 = sum(closes[-20:]) / 20.0
        if momentum <= 0 or closes[-1] < ma20:
            continue
        scored.append((code, momentum))
    return _build(scored, bars, names, top_n, lambda value, _: f"60日动量{value * 100:.1f}%")


def screen_reversal_5d(
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    *,
    top_n: int = 5,
) -> tuple[ClassicPick, ...]:
    scored: list[tuple[str, float]] = []
    for code, series in bars.items():
        if code not in names or len(series) < 61:
            continue
        closes = [bar.close for bar in series]
        if closes[-6] <= 0:
            continue
        five_day = closes[-1] / closes[-6] - 1.0
        ma60 = sum(closes[-60:]) / 60.0
        last_change = closes[-1] / closes[-2] - 1.0 if closes[-2] > 0 else 0.0
        if closes[-1] < ma60 or last_change <= -0.095:
            continue
        scored.append((code, -five_day))
    return _build(scored, bars, names, top_n, lambda value, _: f"5日反转{value * 100:+.1f}%")


def screen_low_volatility_60d(
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    *,
    top_n: int = 5,
) -> tuple[ClassicPick, ...]:
    scored: list[tuple[str, float]] = []
    for code, series in bars.items():
        if code not in names or len(series) < 61:
            continue
        closes = [bar.close for bar in series]
        ma60 = sum(closes[-60:]) / 60.0
        if closes[-1] < ma60:
            continue
        returns = [
            closes[index] / closes[index - 1] - 1.0
            for index in range(len(closes) - 20, len(closes))
            if closes[index - 1] > 0
        ]
        if len(returns) < 20:
            continue
        vol = statistics.pstdev(returns) * math.sqrt(252)
        scored.append((code, -vol))
    return _build(scored, bars, names, top_n, lambda value, _: f"20日波动{-value * 100:.1f}%")


def screen_volume_breakout_20d(
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    *,
    top_n: int = 5,
) -> tuple[ClassicPick, ...]:
    scored: list[tuple[str, float]] = []
    for code, series in bars.items():
        if code not in names or len(series) < 25:
            continue
        closes = [bar.close for bar in series]
        volumes = [bar.volume for bar in series]
        previous_high = max(closes[-21:-1])
        if previous_high <= 0 or closes[-1] <= previous_high:
            continue
        change = closes[-1] / closes[-2] - 1.0 if closes[-2] > 0 else 0.0
        if change < 0.0 or change > 0.095:
            continue
        avg20 = sum(volumes[-20:]) / 20.0
        avg5 = sum(volumes[-5:]) / 5.0
        if avg20 <= 0 or avg5 / avg20 < 1.5:
            continue
        breakout = closes[-1] / previous_high - 1.0
        scored.append((code, breakout * (avg5 / avg20)))
    return _build(scored, bars, names, top_n, lambda value, _: f"突破量价{value * 100:.1f}")


def screen_ma_trend(
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    *,
    top_n: int = 5,
) -> tuple[ClassicPick, ...]:
    scored: list[tuple[str, float]] = []
    for code, series in bars.items():
        if code not in names or len(series) < 61:
            continue
        closes = [bar.close for bar in series]
        ma5 = sum(closes[-5:]) / 5.0
        ma10 = sum(closes[-10:]) / 10.0
        ma20 = sum(closes[-20:]) / 20.0
        ma60 = sum(closes[-60:]) / 60.0
        gain20 = closes[-1] / closes[-21] - 1.0 if closes[-21] > 0 else 0.0
        if not (ma5 > ma10 > ma20 > ma60) or closes[-1] <= ma5:
            continue
        if gain20 < 0.0 or gain20 > 0.25:
            continue
        strength = (ma5 / ma20 - 1.0) + 0.5 * (ma20 / ma60 - 1.0)
        scored.append((code, strength))
    return _build(scored, bars, names, top_n, lambda value, _: f"均线强度{value * 100:.1f}%")


def _build(
    scored: list[tuple[str, float]],
    bars: Mapping[str, Sequence[DailyBar]],
    names: Mapping[str, str],
    top_n: int,
    describe,
) -> tuple[ClassicPick, ...]:
    scored.sort(key=lambda item: (-item[1], item[0]))
    picks: list[ClassicPick] = []
    for code, value in scored[: max(0, top_n)]:
        last = bars[code][-1]
        picks.append(
            ClassicPick(
                code=code,
                name=names[code],
                score=value,
                last_date=last.trade_date,
                close=last.close,
                detail=describe(value, last),
            )
        )
    return tuple(picks)


STRATEGIES = {
    "momentum_60d": screen_momentum_60d,
    "reversal_5d": screen_reversal_5d,
    "low_vol_60d": screen_low_volatility_60d,
    "volume_breakout_20d": screen_volume_breakout_20d,
    "ma_trend_20d": screen_ma_trend,
}
