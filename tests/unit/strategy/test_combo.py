from datetime import date, datetime

import pytest

from amazingdata_service.sdk.ports import KlineRow
from amazingdata_service.storage.parquet import ParquetKlineStore
from amazingdata_service.strategy.combo import (
    ComboSpec,
    Sleeve,
    classify_hurdle,
    load_close_panel,
    load_parquet_closes,
    momentum_weights,
    run_backtest,
    target_weights,
    trend_weights,
)
from amazingdata_service.strategy.preset import cashbox_combo_v1


def test_trend_sleeve_holds_assets_above_the_moving_average() -> None:
    closes = {
        "510300.SH": (
            (date(2020, 1, 31), 10.0),
            (date(2020, 2, 28), 12.0),
            (date(2020, 3, 31), 11.0),
        ),
        "511010.SH": (
            (date(2020, 1, 31), 10.0),
            (date(2020, 2, 28), 9.0),
            (date(2020, 3, 31), 12.0),
        ),
    }

    assert trend_weights(closes, date(2020, 3, 31), months=2) == {"511010.SH": 1.0}


def test_trend_sleeve_is_cash_when_no_asset_is_above_its_average() -> None:
    closes = {
        "510300.SH": (
            (date(2020, 1, 31), 12.0),
            (date(2020, 2, 28), 10.0),
        )
    }

    assert trend_weights(closes, date(2020, 2, 28), months=2) == {}


def test_momentum_return_looks_back_n_month_ends() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 200.0),
            (date(2020, 3, 31), 110.0),
        )
    }

    assert momentum_weights(closes, date(2020, 3, 31), months=2, top_n=1, cash_annual_rate=0) == {
        "A": 1.0
    }


def test_momentum_is_cash_when_the_leader_does_not_beat_cash() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 100.0),
            (date(2020, 3, 31), 101.0),
        )
    }

    assert (
        momentum_weights(closes, date(2020, 3, 31), months=2, top_n=1, cash_annual_rate=0.12) == {}
    )


def test_combo_adds_sleeve_weights_and_parks_the_remainder_in_cash() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 10.0),
            (date(2020, 2, 28), 12.0),
            (date(2020, 3, 31), 11.0),
        ),
        "B": (
            (date(2020, 1, 31), 10.0),
            (date(2020, 2, 28), 9.0),
            (date(2020, 3, 31), 12.0),
        ),
    }
    spec = ComboSpec(
        sleeves=(
            Sleeve("trend", 0.5, ("A", "B"), "trend", months=2),
            Sleeve("momentum", 0.3, ("A", "B"), "momentum", months=2),
        ),
        cash_annual_rate=0.0,
    )

    assert target_weights(closes, spec, date(2020, 3, 31)) == {"B": 0.8, "CASH": 0.2}


def test_backtest_earns_only_the_move_after_the_next_bar() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 110.0),
            (date(2020, 3, 31), 120.0),
            (date(2020, 4, 30), 132.0),
        ),
        "B": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 100.0),
            (date(2020, 3, 31), 100.0),
            (date(2020, 4, 30), 100.0),
        ),
    }
    spec = ComboSpec(
        sleeves=(Sleeve("trend", 1.0, ("A", "B"), "trend", months=2),),
        cash_annual_rate=0.0,
        commission_rate=0.0,
    )

    report = run_backtest(closes, spec)

    assert report.equity == pytest.approx(1.10)
    assert report.holdings[-1].trade_date == date(2020, 3, 31)
    assert report.holdings[-1].weights == {"A": 1.0}
    assert report.pending_weights["A"] == pytest.approx(1.0)


def test_backtest_charges_commission_only_on_traded_assets() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 110.0),
            (date(2020, 3, 31), 120.0),
            (date(2020, 4, 30), 132.0),
        )
    }
    spec = ComboSpec(
        sleeves=(Sleeve("trend", 1.0, ("A",), "trend", months=2),),
        cash_annual_rate=0.0,
        commission_rate=0.01,
    )

    report = run_backtest(closes, spec)

    assert report.equity == pytest.approx(0.99 * 1.10)


def test_cash_compounds_by_actual_day_count_before_the_first_trade() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 10.0),
            (date(2021, 1, 29), 10.0),
        )
    }
    spec = ComboSpec(
        sleeves=(Sleeve("trend", 1.0, ("A",), "trend", months=1),),
        cash_annual_rate=0.02,
        commission_rate=0.0,
    )

    report = run_backtest(closes, spec)

    assert report.equity == pytest.approx(1.02 ** (364 / 365.25))
    assert report.holdings == ()


def test_screen_satellite_is_bought_next_bar_and_does_not_scale_into_missing_picks() -> None:
    closes = {
        "A": (
            (date(2020, 1, 31), 100.0),
            (date(2020, 2, 28), 110.0),
            (date(2020, 3, 31), 120.0),
            (date(2020, 4, 30), 120.0),
        ),
        "PICK": (
            (date(2020, 1, 31), 50.0),
            (date(2020, 2, 28), 50.0),
            (date(2020, 3, 31), 50.0),
            (date(2020, 4, 30), 55.0),
        ),
    }
    spec = ComboSpec(
        sleeves=(Sleeve("trend", 1.0, ("A",), "trend", months=2),),
        cash_annual_rate=0.0,
        commission_rate=0.0,
        screen_weight=0.10,
    )

    report = run_backtest(closes, spec, screen_picks={date(2020, 2, 28): ("PICK",)})

    assert report.holdings[-1].weights["A"] == pytest.approx(0.90)
    assert report.holdings[-1].weights["PICK"] == pytest.approx(0.10)
    assert report.equity == pytest.approx(0.90 * 1.0 + 0.10 * 1.10)


def test_hurdle_requires_five_percent_and_five_years() -> None:
    assert classify_hurdle(cagr=0.06, years=6) == "cleared"
    assert classify_hurdle(cagr=0.04, years=6) == "below_hurdle"
    assert classify_hurdle(cagr=0.08, years=2) == "insufficient_sample"


def test_cashbox_combo_v1_keeps_the_preregistered_rules() -> None:
    spec = cashbox_combo_v1()

    assert [(item.name, item.weight, item.kind, item.months, item.top_n) for item in spec.sleeves] == [
        ("faber_trend", 0.50, "trend", 10, 1),
        ("dual_momentum", 0.30, "momentum", 12, 1),
        ("sector_momentum", 0.20, "momentum", 6, 1),
    ]
    assert spec.sleeves[0].codes == ("510300.SH", "510500.SH", "511010.SH", "518880.SH")
    assert spec.sleeves[2].codes == (
        "512010.SH",
        "159928.SZ",
        "512880.SH",
        "512660.SH",
        "512400.SH",
        "512800.SH",
    )
    assert spec.cash_annual_rate == 0.015
    assert spec.commission_rate == 0.0002
    assert spec.screen_weight == 0.0
    assert spec.hurdle == 0.05
    assert spec.min_years == 5.0


def test_load_parquet_closes_reads_daily_partition_closes(tmp_path) -> None:
    ParquetKlineStore(tmp_path).upsert(
        [
            KlineRow(
                code="510300.SH",
                kline_time=datetime.fromisoformat("2020-01-31T15:00:00"),
                open=4.0,
                high=4.3,
                low=3.9,
                close=4.2,
                volume=100,
                amount=420.0,
                period="day",
            )
        ]
    )

    assert load_parquet_closes(tmp_path) == {"510300.SH": ((date(2020, 1, 31), 4.2),)}


def test_load_close_panel_rejects_a_nonpositive_close(tmp_path) -> None:
    path = tmp_path / "closes.csv"
    path.write_text("trade_date,code,close\n2020-01-31,A,0\n", encoding="utf-8")

    with pytest.raises(ValueError, match="positive"):
        load_close_panel(path)
