"""Cross-sectional quant ranking for sustained main-net-inflow candidates.

The base rule (5+ positive main-inflow days out of the last 7) alone is a noisy
screen: public quant research finds short-window raw net-inflow factors weak,
extreme crowding in the top decile negative, and mid-high, persistent inflow
combined with moderate price action more useful. This module adds the common
multi-factor logic:

* resonance: 5-, 10- and 20-day cumulative main net inflow all positive;
* persistence: at least 12 positive days out of the last 20 and a decay-weighted
  flow score favouring recent days;
* anti-pulse: no single day contributes more than half of the 7-day inflow;
* anti-crowding: exclude stocks already up sharply (5-day gain > 10% or 20-day
  gain > 25%);
* composite score (percentile ranks of winsorized factors, 0-100):
  flow ratio 30% (net inflow / estimated turnover), capital intensity 25%
  (net inflow / float market cap), persistence 20%, stability 15% (low CV and
  low single-day concentration), low crowding 10% (volatility, bias, recent gain).

All factors use only data up to the flow window's last trading date.
"""

from __future__ import annotations

import math
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date

from amazingdata_service.strategy.fund_flow import FundFlowDay

MIN_POSITIVE_DAYS_20 = 12
MAX_SINGLE_DAY_SHARE = 0.5
MAX_GAIN_5 = 0.10
MAX_GAIN_20 = 0.25


@dataclass(frozen=True, slots=True)
class InflowScore:
    code: str
    score: float
    flow_ratio: float
    intensity: float
    positive_days_20: int
    max_day_share: float
    gain_5: float
    gain_20: float
    bias_20: float
    volatility_20: float


def rank_sustained_inflows(
    flows: Mapping[str, Sequence[FundFlowDay]],
    closes: Mapping[str, Mapping[date, float]],
    amounts: Mapping[str, Mapping[date, float]],
    float_caps: Mapping[str, float],
    codes: Sequence[str],
) -> tuple[InflowScore, ...]:
    """Return candidates that pass the quant filters, best score first."""

    pool: list[tuple[str, dict[str, float]]] = []
    for code in codes:
        flow = list(flows.get(code, ()))
        series = closes.get(code, {})
        amount_series = amounts.get(code, {})
        if len(flow) < 20 or len(series) < 21:
            continue
        ordered_dates = sorted(series)
        ordered_closes = [series[day] for day in ordered_dates]
        ordered_amounts = [amount_series.get(day, 0.0) for day in ordered_dates]
        recent_flows = [day.super_large_net for day in flow[-20:]]
        if len(recent_flows) < 20 or min(ordered_closes[-21:]) <= 0:
            continue
        s5, s10, s20 = (
            sum(recent_flows[-5:]),
            sum(recent_flows[-10:]),
            sum(recent_flows[-20:]),
        )
        if s5 <= 0 or s10 <= 0 or s20 <= 0:
            continue
        pos20 = sum(1 for value in recent_flows if value > 0)
        if pos20 < MIN_POSITIVE_DAYS_20:
            continue
        last7 = recent_flows[-7:]
        positive_sum = sum(value for value in last7 if value > 0)
        if positive_sum <= 0:
            continue
        max_share = max(last7) / positive_sum
        if max_share > MAX_SINGLE_DAY_SHARE:
            continue
        gain5 = ordered_closes[-1] / ordered_closes[-6] - 1.0
        gain20 = ordered_closes[-1] / ordered_closes[-21] - 1.0
        if gain5 > MAX_GAIN_5 or gain20 > MAX_GAIN_20:
            continue
        a5, a10, a20 = (
            sum(ordered_amounts[-5:]),
            sum(ordered_amounts[-10:]),
            sum(ordered_amounts[-20:]),
        )
        if a5 <= 0 or a10 <= 0 or a20 <= 0:
            continue
        flow_ratio = 0.4 * s5 / a5 + 0.35 * s10 / a10 + 0.25 * s20 / a20
        cap = float(float_caps.get(code, 0.0))
        if cap <= 0:
            continue
        intensity = sum(recent_flows[-7:]) / cap
        weights = [0.3, 0.25, 0.18, 0.12, 0.08, 0.05, 0.02][: len(last7)][::-1]
        scale = max(a20 / 20, 1.0)
        decay = sum(
            weight * (1.0 if value > 0 else -1.0) * math.log1p(abs(value) / scale)
            for weight, value in zip(weights, last7)
        ) / sum(weights)
        persistence = pos20 / 20.0 + 0.2 * decay
        mean_flow = sum(last7) / len(last7)
        cv = statistics.pstdev(last7) / (abs(mean_flow) + 1.0)
        stability = -(0.5 * cv + max_share)
        ma20 = sum(ordered_closes[-20:]) / 20.0
        bias20 = ordered_closes[-1] / ma20 - 1.0
        returns = [
            ordered_closes[i] / ordered_closes[i - 1] - 1.0
            for i in range(len(ordered_closes) - 19, len(ordered_closes))
        ]
        volatility20 = statistics.pstdev(returns) * math.sqrt(252)
        crowding = -(
            volatility20 * 0.5
            + max(bias20, 0.0)
            + max(gain5 - 0.03, 0.0) * 3.0
        )
        pool.append(
            (
                code,
                {
                    "flow_ratio": flow_ratio,
                    "intensity": intensity,
                    "persistence": persistence,
                    "stability": stability,
                    "crowding": crowding,
                    "pos20": float(pos20),
                    "max_share": max_share,
                    "gain5": gain5,
                    "gain20": gain20,
                    "bias20": bias20,
                    "volatility20": volatility20,
                },
            )
        )
    if not pool:
        return ()
    factors = {
        key: _percentile_ranks(_winsorize([values[key] for _, values in pool]))
        for key in ("flow_ratio", "intensity", "persistence", "stability", "crowding")
    }
    scored: list[InflowScore] = []
    for index, (code, values) in enumerate(pool):
        score = 100.0 * (
            0.30 * factors["flow_ratio"][index]
            + 0.25 * factors["intensity"][index]
            + 0.20 * factors["persistence"][index]
            + 0.15 * factors["stability"][index]
            + 0.10 * factors["crowding"][index]
        )
        scored.append(
            InflowScore(
                code=code,
                score=score,
                flow_ratio=values["flow_ratio"],
                intensity=values["intensity"],
                positive_days_20=int(values["pos20"]),
                max_day_share=values["max_share"],
                gain_5=values["gain5"],
                gain_20=values["gain20"],
                bias_20=values["bias20"],
                volatility_20=values["volatility20"],
            )
        )
    return tuple(sorted(scored, key=lambda item: (-item.score, item.code)))


def _winsorize(values: list[float], low: float = 0.02, high: float = 0.95) -> list[float]:
    if len(values) < 10:
        return list(values)
    ordered = sorted(values)
    last = len(ordered) - 1
    floor = ordered[int(low * last)]
    ceiling = ordered[int(high * last)]
    return [min(max(value, floor), ceiling) for value in values]


def _percentile_ranks(values: list[float]) -> list[float]:
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    position = 0
    while position < len(order):
        end = position
        while end + 1 < len(order) and values[order[end + 1]] == values[order[position]]:
            end += 1
        average = (position + end) / 2 / (len(values) - 1) if len(values) > 1 else 0.5
        for index in range(position, end + 1):
            ranks[order[index]] = average
        position = end + 1
    return ranks
