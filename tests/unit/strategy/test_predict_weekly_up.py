import importlib.util
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from amazingdata_service.strategy.public_bars import DailyBar

_SCRIPT = Path(__file__).parents[3] / "scripts" / "predict_weekly_up.py"
_SPEC = importlib.util.spec_from_file_location("predict_weekly_up", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
predict = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(predict)


def _bar(day: date, close: float) -> DailyBar:
    return DailyBar(day, close, close, close * 1.01, close * 0.99, 1000)


def test_chunk_date_range_covers_the_span_without_overlap() -> None:
    chunks = predict.chunk_date_range(date(2020, 1, 1), date(2020, 3, 1), 30)

    assert chunks[0][0] == date(2020, 1, 1)
    assert chunks[-1][1] == date(2020, 3, 1)
    for index, (begin, finish) in enumerate(chunks):
        assert begin <= finish
        if index:
            assert begin == chunks[index - 1][1] + timedelta(days=1)
    assert sum((finish - begin).days + 1 for begin, finish in chunks) == 61


def test_chunk_date_range_rejects_a_bad_width_and_empty_span() -> None:
    with pytest.raises(ValueError, match="positive"):
        predict.chunk_date_range(date(2020, 1, 1), date(2020, 1, 2), 0)
    assert predict.chunk_date_range(date(2020, 2, 1), date(2020, 1, 1), 30) == ()


def test_merge_bars_lets_later_groups_win() -> None:
    day = date(2024, 1, 2)
    merged = predict.merge_bars(
        (_bar(day, 10.0), _bar(day + timedelta(days=1), 11.0)),
        (_bar(day, 12.0),),
    )

    assert [bar.trade_date for bar in merged] == [day, day + timedelta(days=1)]
    assert merged[0].close == 12.0


def test_bar_cache_round_trips(tmp_path: Path) -> None:
    path = tmp_path / "bars" / "sz300450.csv"
    bars = (_bar(date(2024, 1, 2), 10.5), _bar(date(2024, 1, 3), 11.25))

    predict.write_bars_csv(path, bars)

    assert predict.read_bars_csv(path) == bars


def test_bar_cache_rejects_an_unexpected_header(tmp_path: Path) -> None:
    path = tmp_path / "bars.csv"
    path.write_text("day,close\n2024-01-02,10\n", encoding="utf-8")

    with pytest.raises(ValueError, match="缓存列"):
        predict.read_bars_csv(path)


def test_drop_incomplete_last_bar_only_drops_today_before_close() -> None:
    today = date(2024, 1, 5)
    bars = (_bar(today - timedelta(days=1), 10.0), _bar(today, 11.0))
    zone = ZoneInfo("Asia/Shanghai")

    assert predict.drop_incomplete_last_bar(bars, datetime(2024, 1, 5, 14, 0, tzinfo=zone)) == (
        bars[0],
    )
    assert predict.drop_incomplete_last_bar(bars, datetime(2024, 1, 5, 15, 0, tzinfo=zone)) == bars
    assert predict.drop_incomplete_last_bar(
        bars, datetime(2024, 1, 6, 9, 0, tzinfo=zone)
    ) == bars


def test_resolve_query_accepts_a_code_without_network() -> None:
    match = predict._resolve_query("300450.SZ", object())

    assert match.code == "300450.SZ"
    assert match.market == "SZ"


def test_resolve_query_infers_a_bare_code_without_network() -> None:
    match = predict._resolve_query("600000", object())

    assert match.code == "600000.SH"
    assert match.market == "SH"


def test_load_bars_rejects_beijing_codes_before_any_request() -> None:
    with pytest.raises(ValueError, match="北交所"):
        predict._load_bars(
            "830799.BJ",
            date(2020, 1, 1),
            date(2024, 1, 1),
            Path("."),
            False,
            object(),
        )
