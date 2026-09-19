from dataclasses import FrozenInstanceError
from datetime import date, datetime
from typing import get_type_hints

import pandas as pd
import pytest

from amazingdata_service.sdk.normalize import DataShapeError, normalize_kline_frames
from amazingdata_service.sdk.ports import (
    AmazingDataGateway,
    Endpoint,
    GatewayStatus,
    KlineQuery,
    KlineRow,
)


def test_normalize_kline_frames_preserves_code_and_types() -> None:
    frame = pd.DataFrame(
        [{"open": 10, "high": 12, "low": 9, "close": 11, "volume": 123, "amount": 456.5}],
        index=pd.to_datetime(["2026-09-18 15:00:00"]),
    )
    rows = normalize_kline_frames({"600000.SH": frame}, period="day")
    assert rows[0].code == "600000.SH"
    assert rows[0].kline_time == datetime(2026, 9, 18, 15, 0)  # noqa: DTZ001
    assert rows[0].volume == 123
    assert rows[0].period == "day"
    assert isinstance(rows[0].open, float)
    assert isinstance(rows[0].amount, float)


def test_normalize_kline_frames_uses_kline_time_column_when_present() -> None:
    frame = pd.DataFrame(
        [
            {
                "kline_time": "2026-09-18 09:31:00",
                "open": 1,
                "high": 2,
                "low": 1,
                "close": 2,
                "volume": 3,
                "amount": 4,
            }
        ]
    )
    rows = normalize_kline_frames({"000001.SZ": frame}, period="min1")
    assert rows[0].kline_time == datetime(2026, 9, 18, 9, 31)  # noqa: DTZ001


def test_normalize_kline_frames_coerces_numeric_values_and_sorts_rows() -> None:
    later = pd.DataFrame(
        [
            {
                "open": "10.5",
                "high": "12",
                "low": "9",
                "close": "11.25",
                "volume": "123",
                "amount": "456.5",
            }
        ],
        index=pd.to_datetime(["2026-09-18 15:00:00"]),
    )
    earlier = pd.DataFrame(
        [
            {
                "kline_time": "2026-09-18 09:30:00",
                "open": "1",
                "high": "2",
                "low": "1",
                "close": "2",
                "volume": "3",
                "amount": "4",
            }
        ]
    )
    rows = normalize_kline_frames({"600000.SH": later, "000001.SZ": earlier}, period="day")

    assert [(row.kline_time, row.code) for row in rows] == [
        (datetime(2026, 9, 18, 9, 30), "000001.SZ"),  # noqa: DTZ001
        (datetime(2026, 9, 18, 15, 0), "600000.SH"),  # noqa: DTZ001
    ]
    assert rows[1].open == 10.5
    assert rows[1].high == 12.0
    assert rows[1].volume == 123
    assert rows[1].amount == 456.5


def test_normalize_kline_frames_sorts_same_timestamp_by_code() -> None:
    frame = pd.DataFrame(
        [
            {
                "open": 1,
                "high": 2,
                "low": 1,
                "close": 2,
                "volume": 3,
                "amount": 4,
            }
        ],
        index=pd.to_datetime(["2026-09-18 09:30:00"]),
    )
    rows = normalize_kline_frames({"600000.SH": frame, "000001.SZ": frame}, period="day")

    assert [row.code for row in rows] == ["000001.SZ", "600000.SH"]


def test_normalize_kline_frames_normalizes_mixed_timestamp_awareness_to_naive_shanghai() -> None:
    naive_frame = pd.DataFrame(
        [{"open": 1, "high": 2, "low": 1, "close": 2, "volume": 3, "amount": 4}],
        index=pd.to_datetime(["2026-09-18 09:30:00"]),
    )
    utc_frame = pd.DataFrame(
        [{"open": 1, "high": 2, "low": 1, "close": 2, "volume": 3, "amount": 4}],
        index=pd.to_datetime(["2026-09-18 11:31:00+02:00"], utc=True),
    )

    rows = normalize_kline_frames({"NAIVE": naive_frame, "UTC": utc_frame}, period="day")

    assert [(row.code, row.kline_time) for row in rows] == [
        ("NAIVE", datetime(2026, 9, 18, 9, 30)),  # noqa: DTZ001
        ("UTC", datetime(2026, 9, 18, 17, 31)),  # noqa: DTZ001
    ]
    assert all(row.kline_time.tzinfo is None for row in rows)


@pytest.mark.parametrize("volume", [9007199254740993, "9007199254740993", 9223372036854775807])
def test_volume_above_float_precision_is_preserved_exactly(volume) -> None:
    frame = pd.DataFrame([{
        "kline_time": "2026-09-18 09:30:00", "open": 1, "high": 2,
        "low": 1, "close": 2, "volume": volume, "amount": 4,
    }])
    assert normalize_kline_frames({"600000.SH": frame}, "day")[0].volume == int(volume)


@pytest.mark.parametrize("volume", [1.5, "9007199254740993.5", "NaN"])
def test_fractional_or_invalid_volume_is_rejected(volume) -> None:
    frame = pd.DataFrame([{
        "kline_time": "2026-09-18 09:30:00", "open": 1, "high": 2,
        "low": 1, "close": 2, "volume": volume, "amount": 4,
    }])
    with pytest.raises(DataShapeError, match="volume"):
        normalize_kline_frames({"600000.SH": frame}, "day")


def test_mixed_aware_and_naive_rows_preserve_local_trading_dates() -> None:
    frame = pd.DataFrame([
        {"kline_time": stamp, "open": 1, "high": 2, "low": 1, "close": 2,
         "volume": 3, "amount": 4}
        for stamp in ["2026-09-18T09:30:00", "2026-09-17T18:00:00Z"]
    ])
    rows = normalize_kline_frames({"600000.SH": frame}, "day")
    assert [row.kline_time.isoformat() for row in rows] == [
        "2026-09-18T02:00:00", "2026-09-18T09:30:00",
    ]


def test_normalize_kline_frames_rejects_missing_ohlcva_columns() -> None:
    frame = pd.DataFrame(
        [{"open": 10, "high": 12, "low": 9, "close": 11, "volume": 123}],
        index=pd.to_datetime(["2026-09-18 15:00:00"]),
    )

    with pytest.raises(DataShapeError, match="amount"):
        normalize_kline_frames({"600000.SH": frame}, period="day")


def test_normalize_kline_frames_rejects_invalid_timestamp_or_numeric_value() -> None:
    frame = pd.DataFrame(
        [
            {
                "kline_time": "not-a-time",
                "open": "not-a-number",
                "high": 2,
                "low": 1,
                "close": 2,
                "volume": 3,
                "amount": 4,
            }
        ]
    )

    with pytest.raises(DataShapeError):
        normalize_kline_frames({"000001.SZ": frame}, period="min1")


def test_normalize_kline_frames_does_not_mutate_input_frames() -> None:
    frame = pd.DataFrame(
        [
            {
                "kline_time": "2026-09-18 09:31:00",
                "open": "1",
                "high": "2",
                "low": "1",
                "close": "2",
                "volume": "3",
                "amount": "4",
            }
        ]
    )
    original = frame.copy(deep=True)

    normalize_kline_frames({"000001.SZ": frame}, period="min1")

    pd.testing.assert_frame_equal(frame, original)


def test_sdk_contracts_are_frozen_and_slotted() -> None:
    endpoint = Endpoint(host="localhost", port=1234)
    status = GatewayStatus(
        available=True, logged_in=False, endpoint_index=None, version=None, detail=None
    )
    query = KlineQuery(
        codes=("000001.SZ",), begin_date=date(2026, 9, 1), end_date=date(2026, 9, 18), period="day"
    )
    row = KlineRow(
        code="000001.SZ",
        kline_time=datetime(2026, 9, 18),  # noqa: DTZ001
        open=1.0,
        high=2.0,
        low=1.0,
        close=2.0,
        volume=3,
        amount=4.0,
        period="day",
    )

    for value in (endpoint, status, query, row):
        assert value.__slots__
        with pytest.raises(FrozenInstanceError):
            value.__class__.__setattr__(value, value.__slots__[0], None)


def test_gateway_protocol_exposes_required_method_annotations() -> None:
    hints = get_type_hints(AmazingDataGateway.query_klines)

    assert hints["query"] is KlineQuery
    assert hints["return"] == list[KlineRow]
