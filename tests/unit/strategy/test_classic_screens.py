from datetime import date, timedelta

from amazingdata_service.strategy.classic_screens import (
    screen_low_volatility_60d,
    screen_ma_trend,
    screen_momentum_60d,
    screen_reversal_5d,
    screen_volume_breakout_20d,
)
from amazingdata_service.strategy.public_bars import DailyBar


def _bars(closes, volumes=None):
    if volumes is None:
        volumes = [1000.0] * len(closes)
    start = date(2026, 1, 1)
    return [
        DailyBar(
            trade_date=start + timedelta(days=index),
            open=close,
            close=close,
            high=close,
            low=close,
            volume=volume,
        )
        for index, (close, volume) in enumerate(zip(closes, volumes))
    ]


def test_momentum_skips_last_five_days_and_requires_ma20() -> None:
    rising = [10.0 + 0.1 * index for index in range(70)]
    falling = [30.0 - 0.1 * index for index in range(70)]
    picks = screen_momentum_60d(
        {"A": _bars(rising), "B": _bars(falling)}, {"A": "甲", "B": "乙"}, top_n=5
    )
    assert [p.code for p in picks] == ["A"]
    assert picks[0].score > 0


def test_reversal_picks_biggest_pullback_above_ma60() -> None:
    base = [10.0 + 0.05 * index for index in range(65)]
    pulled = base[:-1] + [base[-2] * 0.95]
    weak = [5.0 - 0.01 * index for index in range(65)]
    picks = screen_reversal_5d(
        {"A": _bars(pulled), "B": _bars(weak)}, {"A": "甲", "B": "乙"}
    )
    assert [p.code for p in picks] == ["A"]


def test_low_vol_picks_steadiest_series_above_ma60() -> None:
    steady = [10.0 + 0.02 * index for index in range(65)]
    choppy = [10.0 + (0.5 if index % 2 else -0.5) + 0.05 * index for index in range(65)]
    picks = screen_low_volatility_60d(
        {"A": _bars(steady), "B": _bars(choppy)}, {"A": "甲", "B": "乙"}
    )
    assert picks[0].code == "A"


def test_volume_breakout_requires_new_high_and_volume_expansion() -> None:
    flat = [10.0] * 24
    volumes = [1000.0] * 19 + [2000.0] * 6
    breakout = _bars(flat + [10.5], volumes)
    no_volume = _bars(flat + [10.5], [1000.0] * 25)
    picks = screen_volume_breakout_20d(
        {"A": breakout, "B": no_volume}, {"A": "甲", "B": "乙"}
    )
    assert [p.code for p in picks] == ["A"]


def test_ma_trend_requires_bullish_stack_and_moderate_gain() -> None:
    trending = [10.0 + 0.05 * index for index in range(65)]
    picks = screen_ma_trend({"A": _bars(trending)}, {"A": "甲"})
    assert [p.code for p in picks] == ["A"]
