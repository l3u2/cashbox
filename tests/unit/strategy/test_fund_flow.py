from datetime import date

import pytest

from amazingdata_service.strategy.fund_flow import (
    FundFlowDay,
    build_trading_calendar,
    limit_up_price,
    limit_up_ratio,
    parse_sina_flow_history,
    parse_tencent_flow_history,
    screen_sustained_inflow,
)


def _row(
    day: str,
    r0_net: str,
    *,
    net: str = "1000",
    close: str = "10.0",
    change: str = "0.01",
    turnover: str = "1.0",
    r0_ratio: str = "0.1",
) -> dict[str, str]:
    return {
        "opendate": day,
        "trade": close,
        "changeratio": change,
        "turnover": turnover,
        "netamount": net,
        "r0_net": r0_net,
        "r0_ratio": r0_ratio,
    }


def _flow(day: int, r0_net: float, *, month: int = 11) -> FundFlowDay:
    return FundFlowDay(
        trade_date=date(2026, month, day),
        close=10.0,
        change_ratio=0.0,
        turnover=1.0,
        net_amount=0.0,
        super_large_net=r0_net,
        super_large_ratio=0.0,
    )


def _flow_at(
    day: int,
    close: float,
    r0_net: float = 1.0,
    ratio: float = 0.0,
    change: float = 0.0,
) -> FundFlowDay:
    return FundFlowDay(
        trade_date=date(2026, 11, day),
        close=close,
        change_ratio=change,
        turnover=1.0,
        net_amount=0.0,
        super_large_net=r0_net,
        super_large_ratio=ratio,
    )


def test_parse_flow_history_orders_rows_and_reads_super_large_net() -> None:
    payload = [
        _row("2026-11-25", "-2.5E7", close="12.3"),
        _row("2026-11-24", "1.2E8", close="12.1"),
    ]

    days = parse_sina_flow_history(payload)

    assert [day.trade_date for day in days] == [date(2026, 11, 24), date(2026, 11, 25)]
    assert days[0].super_large_net == pytest.approx(1.2e8)
    assert days[1].close == pytest.approx(12.3)
    assert days[1].super_large_net == pytest.approx(-2.5e7)


def test_parse_flow_history_accepts_numbers_and_none_payload() -> None:
    payload = [
        {
            "opendate": "2026-11-25",
            "trade": 12.3,
            "changeratio": 0.02,
            "turnover": 3.1,
            "netamount": 1000.0,
            "r0_net": 2000.0,
            "r0_ratio": 0.5,
        }
    ]

    assert parse_sina_flow_history(payload)[0].super_large_net == pytest.approx(2000.0)
    assert parse_sina_flow_history(None) == ()
    assert parse_sina_flow_history([]) == ()


def test_parse_flow_history_rejects_malformed_payloads() -> None:
    with pytest.raises(TypeError, match="list"):
        parse_sina_flow_history({"data": []})
    with pytest.raises(ValueError, match="r0_net"):
        parse_sina_flow_history(
            [
                {
                    "opendate": "2026-11-25",
                    "trade": "1",
                    "changeratio": "0.01",
                    "turnover": "1",
                    "netamount": "1",
                    "r0_ratio": "0.1",
                }
            ]
        )
    with pytest.raises(ValueError, match="opendate"):
        parse_sina_flow_history([{"r0_net": "1"}])
    with pytest.raises(ValueError, match="trade_date"):
        parse_sina_flow_history([_row("2026-13-01", "1")])


def test_parse_flow_history_tolerates_a_missing_super_large_ratio() -> None:
    row = _row("2026-11-25", "5")
    del row["r0_ratio"]

    assert parse_sina_flow_history([row])[0].super_large_ratio == pytest.approx(0.0)


def test_parse_flow_history_keeps_the_last_row_for_duplicate_dates() -> None:
    payload = [_row("2026-11-24", "1"), _row("2026-11-24", "2")]

    assert parse_sina_flow_history(payload)[0].super_large_net == pytest.approx(2.0)


def test_build_trading_calendar_drops_dates_most_stocks_do_not_trade() -> None:
    flows = {
        "A": tuple(_flow(day, 1.0) for day in range(17, 24)),
        "B": tuple(_flow(day, 1.0) for day in range(17, 24)),
        "C": tuple(_flow(day, 1.0) for day in (17, 18, 19)),
    }

    assert build_trading_calendar(flows, window=7) == tuple(
        date(2026, 11, day) for day in range(17, 24)
    )
    assert build_trading_calendar(flows, window=3) == (
        date(2026, 11, 21),
        date(2026, 11, 22),
        date(2026, 11, 23),
    )


def test_screen_requires_enough_positive_days_and_sorts_by_strength() -> None:
    dates = list(range(17, 24))
    flows = {
        "600000.SH": tuple(_flow(day, 1e8) for day in dates[:5])
        + tuple(_flow(day, -1e8) for day in dates[5:]),
        "600001.SH": tuple(_flow(day, 2e8) for day in dates[:6])
        + (_flow(dates[6], -1e8),),
        "600002.SH": tuple(_flow(day, 3e8) for day in dates[:4])
        + tuple(_flow(day, -1e8) for day in dates[4:]),
    }
    names = {"600000.SH": "甲", "600001.SH": "乙", "600002.SH": "丙"}

    results = screen_sustained_inflow(flows, names, window=7, min_days=5)

    assert [item.code for item in results] == ["600001.SH", "600000.SH"]
    assert results[0].inflow_days == 6
    assert results[0].total_super_large_net == pytest.approx(6 * 2e8 - 1e8)
    assert results[0].latest_super_large_net == pytest.approx(-1e8)
    assert results[1].inflow_days == 5
    assert results[1].streak_days == 0


def test_screen_counts_only_calendar_dates_and_tracks_streak() -> None:
    dates = list(range(17, 24))
    flows = {
        "600000.SH": (
            _flow(17, -1.0),
            _flow(18, 1.0),
            _flow(19, -1.0),
            _flow(20, 1.0),
            _flow(21, 1.0),
            _flow(22, 1.0),
            _flow(23, 1.0),
        ),
        "600009.SH": tuple(_flow(day, 1.0) for day in dates),
    }

    results = screen_sustained_inflow(
        flows, {"600000.SH": "甲", "600009.SH": "乙"}, window=7, min_days=5
    )

    assert [item.code for item in results] == ["600009.SH", "600000.SH"]
    assert results[0].streak_days == 7
    assert results[1].streak_days == 4
    assert results[1].inflow_days == 5


def test_screen_applies_amount_threshold_and_rejects_bad_windows() -> None:
    dates = list(range(17, 24))
    flows = {
        "600000.SH": tuple(_flow(day, 5_000_000.0) for day in dates),
    }

    assert screen_sustained_inflow(flows, {"600000.SH": "甲"}, window=7, min_days=5) != ()
    assert (
        screen_sustained_inflow(
            flows, {"600000.SH": "甲"}, window=7, min_days=5, threshold=1e7
        )
        == ()
    )
    with pytest.raises(ValueError, match="min_days"):
        screen_sustained_inflow(flows, {}, window=4, min_days=5)
    with pytest.raises(ValueError, match="window"):
        screen_sustained_inflow(flows, {}, window=0, min_days=1)


def test_screen_ignores_codes_without_name_and_empty_history() -> None:
    flows = {
        "600000.SH": tuple(_flow(day, 1.0) for day in range(17, 24)),
        "600001.SH": (),
    }

    results = screen_sustained_inflow(flows, {"600001.SH": "乙"}, window=7, min_days=5)

    assert results == ()


def test_limit_up_ratio_depends_on_board_and_st_status() -> None:
    assert limit_up_ratio("600000.SH") == pytest.approx(0.10)
    assert limit_up_ratio("000001.SZ") == pytest.approx(0.10)
    assert limit_up_ratio("688001.SH") == pytest.approx(0.20)
    assert limit_up_ratio("300750.SZ") == pytest.approx(0.20)
    assert limit_up_ratio("301282.SZ") == pytest.approx(0.20)
    assert limit_up_ratio("600000.SH", "*ST某某") == pytest.approx(0.05)


def test_limit_up_price_rounds_half_up_to_the_cent() -> None:
    assert limit_up_price(7.77, 0.10) == pytest.approx(8.55)
    assert limit_up_price(10.05, 0.20) == pytest.approx(12.06)
    assert limit_up_price(3.33, 0.10) == pytest.approx(3.66)
    assert limit_up_price(10.00, 0.05) == pytest.approx(10.50)


def test_screen_excludes_a_limit_up_within_the_recent_days() -> None:
    dates = list(range(17, 24))
    hit_today = (10.0, 10.0, 10.0, 10.0, 10.0, 11.0, 10.5)
    hit_earlier = (10.0, 11.0, 10.5, 10.6, 10.7, 10.8, 10.9)
    flows = {
        "600000.SH": tuple(_flow_at(day, close) for day, close in zip(dates, hit_today)),
        "600001.SH": tuple(
            _flow_at(day, close) for day, close in zip(dates, hit_earlier)
        ),
        "688001.SH": tuple(_flow_at(day, close) for day, close in zip(dates, hit_today)),
    }
    names = {"600000.SH": "甲", "600001.SH": "乙", "688001.SH": "丙"}
    closes = {
        "600000.SH": {date(2026, 11, day): close for day, close in zip(dates, hit_today)},
        "600001.SH": {
            date(2026, 11, day): close for day, close in zip(dates, hit_earlier)
        },
        "688001.SH": {date(2026, 11, day): close for day, close in zip(dates, hit_today)},
    }

    filtered = screen_sustained_inflow(
        flows, names, window=7, min_days=5, avoid_limit_up_days=2, closes=closes
    )
    unfiltered = screen_sustained_inflow(flows, names, window=7, min_days=5)

    assert [item.code for item in filtered] == ["600001.SH", "688001.SH"]
    assert [item.code for item in unfiltered] == ["600000.SH", "600001.SH", "688001.SH"]


def test_screen_does_not_treat_a_near_limit_close_as_limit_up() -> None:
    dates = list(range(17, 24))
    closes = (10.0, 10.0, 10.0, 10.0, 10.0, 10.99, 10.5)
    flows = {"600000.SH": tuple(_flow_at(day, close) for day, close in zip(dates, closes))}
    real = {"600000.SH": {date(2026, 11, day): close for day, close in zip(dates, closes)}}

    results = screen_sustained_inflow(
        flows,
        {"600000.SH": "甲"},
        window=7,
        min_days=5,
        avoid_limit_up_days=2,
        closes=real,
    )

    assert [item.code for item in results] == ["600000.SH"]


def test_screen_falls_back_to_change_ratio_without_real_closes() -> None:
    dates = list(range(17, 24))
    ratios = (0.0, 0.0, 0.0, 0.0, 0.0, 0.10, 0.01)
    flows = {
        "600000.SH": tuple(
            _flow_at(day, 10.0, change=ratio) for day, ratio in zip(dates, ratios)
        )
    }

    results = screen_sustained_inflow(
        flows, {"600000.SH": "甲"}, window=7, min_days=5, avoid_limit_up_days=2
    )

    assert results == ()


def _intensity_fixture() -> tuple[dict[str, tuple[FundFlowDay, ...]], dict[str, str]]:
    series = {
        16: 10.0,
        17: 10.2,
        18: 10.4,
        19: 10.6,
        20: 10.8,
        21: 11.0,
        22: 11.5,
        23: 12.0,
    }
    flows = {
        "600000.SH": tuple(
            _flow_at(day, close, 1e7, ratio=0.1 if day in (22, 23) else 0.0)
            for day, close in series.items()
        ),
        "600001.SH": tuple(
            _flow_at(day, close, 1e7, ratio=0.1 if day in (22, 23) else 0.0)
            for day, close in series.items()
        ),
    }
    return flows, {"600000.SH": "甲", "600001.SH": "乙"}


def test_screen_computes_intensity_window_gain_and_flow_ratio() -> None:
    flows, names = _intensity_fixture()
    caps = {"600000.SH": 1e9, "600001.SH": 2e8}

    results = screen_sustained_inflow(
        flows, names, window=7, min_days=5, float_caps=caps, rank_by="intensity"
    )

    assert [item.code for item in results] == ["600001.SH", "600000.SH"]
    small = results[0]
    assert small.float_market_cap == pytest.approx(2e8)
    assert small.total_intensity == pytest.approx(0.35)
    assert small.daily_intensity == pytest.approx(0.35 / 7)
    assert small.window_gain == pytest.approx(0.2)
    assert small.flow_ratio_mean == pytest.approx(0.1)
    assert results[1].total_intensity == pytest.approx(0.07)


def test_screen_keeps_legacy_amount_order_by_default() -> None:
    flows, names = _intensity_fixture()
    caps = {"600000.SH": 1e9, "600001.SH": 2e8}

    results = screen_sustained_inflow(flows, names, window=7, min_days=5, float_caps=caps)

    assert [item.code for item in results] == ["600000.SH", "600001.SH"]


def test_screen_applies_intensity_and_window_gain_filters() -> None:
    flows, names = _intensity_fixture()
    caps = {"600000.SH": 1e9, "600001.SH": 2e8}

    strong = screen_sustained_inflow(
        flows, names, window=7, min_days=5, float_caps=caps, min_intensity=0.10
    )
    winners = screen_sustained_inflow(
        flows, names, window=7, min_days=5, min_window_gain=0.10
    )
    losers = screen_sustained_inflow(
        flows, names, window=7, min_days=5, min_window_gain=0.50
    )

    assert [item.code for item in strong] == ["600001.SH"]
    assert len(winners) == 2
    assert losers == ()


def test_screen_rejects_unknown_rank_mode() -> None:
    flows, names = _intensity_fixture()

    with pytest.raises(ValueError, match="rank_by"):
        screen_sustained_inflow(flows, names, window=7, min_days=5, rank_by="sharpe")


def test_screen_prefers_real_closes_for_limit_up_detection() -> None:
    series = {16: 9.5, 17: 10.0, 18: 10.0, 19: 10.0, 20: 10.0, 21: 10.0, 22: 9.7, 23: 10.67}
    flow = tuple(
        _flow_at(day, close, 1.0, ratio=0.02 if day == 23 else 0.0)
        for day, close in sorted(series.items())
    )
    real = {
        date(2026, 11, 16): 9.0,
        **{
            date(2026, 11, day): close
            for day, close in series.items()
            if day != 16
        },
    }
    names = {"600000.SH": "甲"}

    fallback = screen_sustained_inflow(
        {"600000.SH": flow}, names, window=7, min_days=5, avoid_limit_up_days=2
    )
    exact = screen_sustained_inflow(
        {"600000.SH": flow},
        names,
        window=7,
        min_days=5,
        avoid_limit_up_days=2,
        closes={"600000.SH": real},
    )

    assert [item.code for item in fallback] == ["600000.SH"]
    assert exact == ()


def test_screen_uses_real_closes_for_window_gain_and_latest_price() -> None:
    series = {day: 10.0 for day in range(16, 24)}
    flow = tuple(_flow_at(day, close) for day, close in sorted(series.items()))
    real = {date(2026, 11, day): close for day, close in series.items()}
    real[date(2026, 11, 16)] = 8.0
    real[date(2026, 11, 23)] = 11.2

    results = screen_sustained_inflow(
        {"600000.SH": flow},
        {"600000.SH": "甲"},
        window=7,
        min_days=5,
        closes={"600000.SH": real},
    )

    assert results[0].close == pytest.approx(11.2)
    assert results[0].window_gain == pytest.approx(11.2 / 8.0 - 1)


def test_parse_tencent_flow_history_maps_main_net_inflow_and_sorts() -> None:
    payload = {
        "code": 0,
        "msg": "ok",
        "data": {
            "historyFundFlow": {
                "oneDayKlineList": [
                    {"date": "2026-12-28", "mainNetIn": "-134671615", "price": "10.63", "avgIn": "0"},
                    {"date": "2026-12-25", "mainNetIn": "353248854", "price": "11.47", "avgIn": "0"},
                ]
            }
        },
    }

    days = parse_tencent_flow_history(payload)

    assert [day.trade_date for day in days] == [date(2026, 12, 25), date(2026, 12, 28)]
    assert days[0].super_large_net == pytest.approx(353248854.0)
    assert days[1].super_large_net == pytest.approx(-134671615.0)
    assert days[0].close == pytest.approx(11.47)


def test_parse_tencent_flow_history_handles_empty_and_rejects_bad_shapes() -> None:
    assert parse_tencent_flow_history({"data": {"historyFundFlow": None}}) == ()
    assert parse_tencent_flow_history({"data": {"historyFundFlow": {"oneDayKlineList": []}}}) == ()
    with pytest.raises(TypeError, match="object"):
        parse_tencent_flow_history([])
    with pytest.raises(TypeError, match="data"):
        parse_tencent_flow_history({})
    with pytest.raises(ValueError, match="mainNetIn"):
        parse_tencent_flow_history(
            {"data": {"historyFundFlow": {"oneDayKlineList": [{"date": "2026-12-28", "price": "10"}]}}}
        )
    with pytest.raises(ValueError, match="date"):
        parse_tencent_flow_history(
            {"data": {"historyFundFlow": {"oneDayKlineList": [{"date": "bad", "mainNetIn": "1"}]}}}
        )
