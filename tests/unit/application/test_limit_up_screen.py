from datetime import date

from amazingdata_service.application.limit_up_screen import (
    IndustryMembership,
    StockDay,
    build_screen,
    find_first_limits,
)


def _day(code: str, close: float, preclose: float, limit_price: float, **kwargs) -> StockDay:
    values = {
        "name": code,
        "trade_date": date(2026, 9, 30),
        "volume": 100,
        "is_st": False,
        "is_suspended": False,
    }
    values.update(kwargs)
    return StockDay(code, close=close, preclose=preclose, limit_price=limit_price, **values)


def test_rounds_to_fen_and_requires_a_prior_non_limit_close() -> None:
    today = (
        _day("000001.SZ", 11.005, 10, 11),
        _day("000002.SZ", 10.99, 10, 11),
        _day("000003.SZ", 12, 11, 12),
    )
    previous = (
        _day("000001.SZ", 10, 9, 11, trade_date=date(2026, 9, 29)),
        _day("000002.SZ", 10, 9, 11, trade_date=date(2026, 9, 29)),
        _day("000003.SZ", 11, 10, 11, trade_date=date(2026, 9, 29)),
    )

    first_limits = find_first_limits(today, previous)

    assert [item.code for item in first_limits] == ["000001.SZ"]
    assert build_screen(today, previous, (), date(2026, 9, 30)).first_limits == ()


def test_excludes_suspended_st_zero_volume_and_missing_previous_data() -> None:
    today = (
        _day("000001.SZ", 11, 10, 11, is_suspended=True),
        _day("000002.SZ", 11, 10, 11, is_st=True),
        _day("000003.SZ", 11, 10, 11, volume=0),
        _day("000004.SZ", 11, 10, 11),
    )
    previous = (_day("000001.SZ", 10, 9, 11, trade_date=date(2026, 9, 29)),)

    result = build_screen(today, previous, (), date(2026, 9, 30))

    assert result.first_limits == ()


def test_counts_one_stock_in_every_current_level_two_industry() -> None:
    memberships = (
        IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "000009.SZ", date(2020, 1, 1), date(2026, 9, 30)),
    )
    result = build_screen(
        (_day("000001.SZ", 11, 10, 11),),
        (_day("000001.SZ", 10, 9, 11, trade_date=date(2026, 9, 29)),),
        memberships,
        date(2026, 9, 30),
    )

    assert {item.industry_name for _stock, item in result.first_limits} == {"电池", "电网"}
    assert all(item.first_limit_count == 1 for _stock, item in result.first_limits)


def test_tie_uses_ratio_then_name_and_picks_non_limit_gainers() -> None:
    today = (
        _day("000001.SZ", 11, 10, 11),
        _day("000002.SZ", 11, 10, 11),
        _day("600001.SH", 10.60, 10, 11),
        _day("600002.SH", 10.40, 10, 11),
        _day("600003.SH", 11, 10, 11),
    )
    previous = (
        _day(code, 10, 9, 11, trade_date=date(2026, 9, 29))
        for code in ("000001.SZ", "000002.SZ")
    )
    memberships = (
        IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网设备", "000002.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网设备", "000008.SZ", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600002.SH", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600003.SH", date(2020, 1, 1), None),
    )

    result = build_screen(tuple(today), tuple(previous), memberships, date(2026, 9, 30))

    assert result.winner is not None
    assert result.winner.industry_name == "电池"
    assert result.winner.ratio == 1
    assert [item.code for item in result.picks] == ["600001.SH"]
    assert result.status == "incomplete"
