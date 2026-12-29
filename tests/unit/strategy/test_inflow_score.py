from datetime import date, timedelta

import pytest

from amazingdata_service.strategy.fund_flow import FundFlowDay
from amazingdata_service.strategy.inflow_score import rank_sustained_inflows


def _series(code: str, *, inflow: float = 1e7, pulse: bool = False, gain5: float = 0.03, gain20: float = 0.03):
    start = date(2026, 12, 1)
    dates = [start + timedelta(days=index) for index in range(30)]
    flows = []
    closes = {}
    amounts = {}
    for index, day in enumerate(dates):
        value = inflow if index % 4 != 0 else inflow * 0.5
        if pulse and index == len(dates) - 1:
            value = inflow * 40
        flows.append(
            FundFlowDay(
                trade_date=day,
                close=10.0,
                change_ratio=0.0,
                turnover=0.0,
                net_amount=0.0,
                super_large_net=value,
                super_large_ratio=0.0,
            )
        )
        closes[day] = 10.0
        if index == len(dates) - 1:
            closes[day] = 10.0 * (1.0 + gain5)
        if index == len(dates) - 21:
            closes[day] = 10.0 * (1.0 + gain5) / (1.0 + gain20)
        amounts[day] = 1e9
    return flows, closes, amounts


def test_rank_prefers_stronger_more_persistent_flow() -> None:
    flows = {}
    closes = {}
    amounts = {}
    for code, inflow in (("A", 5e7), ("B", 2e7), ("C", 1e7)):
        flow, close, amount = _series(code, inflow=inflow)
        flows[code] = flow
        closes[code] = close
        amounts[code] = amount

    ranked = rank_sustained_inflows(
        flows, closes, amounts, {"A": 5e9, "B": 5e9, "C": 5e9}, ["A", "B", "C"]
    )

    assert [item.code for item in ranked] == ["A", "B", "C"]
    assert ranked[0].score > ranked[1].score > ranked[2].score
    assert ranked[0].positive_days_20 == 20


def test_rank_filters_single_day_pulse_and_overextended_gain() -> None:
    flows = {}
    closes = {}
    amounts = {}
    for code, kwargs in (
        ("OK", {}),
        ("PULSE", {"pulse": True}),
        ("HOT5", {"gain5": 0.20}),
        ("HOT20", {"gain20": 0.40}),
    ):
        flow, close, amount = _series(code, **kwargs)
        flows[code] = flow
        closes[code] = close
        amounts[code] = amount

    ranked = rank_sustained_inflows(
        flows,
        closes,
        amounts,
        {code: 5e9 for code in flows},
        list(flows),
    )

    assert [item.code for item in ranked] == ["OK"]


def test_rank_requires_all_flow_windows_positive() -> None:
    flow, close, amount = _series("NEG", inflow=1e7)
    # Break the 20-day window while keeping the last 7 days positive.
    flow[15] = FundFlowDay(
        trade_date=flow[15].trade_date,
        close=10.0,
        change_ratio=0.0,
        turnover=0.0,
        net_amount=0.0,
        super_large_net=-5e9,
        super_large_ratio=0.0,
    )

    ranked = rank_sustained_inflows(
        {"NEG": flow}, {"NEG": close}, {"NEG": amount}, {"NEG": 5e9}, ["NEG"]
    )

    assert ranked == ()
