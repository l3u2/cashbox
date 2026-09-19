"""Convert AmazingData K-line frames into stable domain rows."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import datetime

import pandas as pd

from amazingdata_service.sdk.ports import KlineRow


class DataShapeError(ValueError):
    """Raised when an SDK response cannot be represented as K-line rows."""


_NUMERIC_COLUMNS = ("open", "high", "low", "close", "volume", "amount")


def normalize_kline_frames(frames: Mapping[str, pd.DataFrame], period: str) -> list[KlineRow]:
    """Normalize per-security K-line frames without modifying the inputs."""

    rows: list[KlineRow] = []
    for code, frame in frames.items():
        missing = [column for column in _NUMERIC_COLUMNS if column not in frame.columns]
        if missing:
            raise DataShapeError(
                f"K-line frame for {code!r} is missing columns: {', '.join(missing)}"
            )

        copied = frame.copy(deep=True)
        if "kline_time" in copied.columns:
            time_values = copied["kline_time"]
        elif isinstance(copied.index, pd.DatetimeIndex):
            time_values = copied.index
        else:
            raise DataShapeError(
                f"K-line frame for {code!r} requires a kline_time column or DatetimeIndex"
            )

        parsed_times = pd.to_datetime(time_values, errors="coerce")
        if bool(pd.isna(parsed_times).any()):
            raise DataShapeError(f"K-line frame for {code!r} contains an invalid kline_time")

        numeric_values: dict[str, pd.Series] = {}
        for column in _NUMERIC_COLUMNS:
            converted = pd.to_numeric(copied[column], errors="coerce")
            if any(not _is_finite(value) for value in converted):
                raise DataShapeError(f"K-line frame for {code!r} contains an invalid {column}")
            numeric_values[column] = converted

        for position, kline_time in enumerate(parsed_times):
            volume = float(numeric_values["volume"].iloc[position])
            if not volume.is_integer():
                raise DataShapeError(f"K-line frame for {code!r} contains a non-integral volume")
            rows.append(
                KlineRow(
                    code=code,
                    kline_time=_to_datetime(kline_time),
                    open=float(numeric_values["open"].iloc[position]),
                    high=float(numeric_values["high"].iloc[position]),
                    low=float(numeric_values["low"].iloc[position]),
                    close=float(numeric_values["close"].iloc[position]),
                    volume=int(volume),
                    amount=float(numeric_values["amount"].iloc[position]),
                    period=period,
                )
            )

    return sorted(rows, key=lambda row: (row.kline_time, row.code))


def _is_finite(value: object) -> bool:
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _to_datetime(value: object) -> datetime:
    timestamp = value if isinstance(value, pd.Timestamp) else pd.Timestamp(value)
    if timestamp.tzinfo is not None:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.tz_localize(None).to_pydatetime()
