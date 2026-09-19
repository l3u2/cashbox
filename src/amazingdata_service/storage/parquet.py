"""Atomic, idempotent partitioned Parquet storage for normalized K-lines."""

from __future__ import annotations

import os
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
from pyarrow.parquet import ParquetFile, write_table

from amazingdata_service.sdk.ports import KlineRow


class KlinePeriod(str, Enum):
    """Historical K-line periods accepted by the gateway application boundary."""

    MIN1 = "min1"
    MIN3 = "min3"
    MIN5 = "min5"
    MIN10 = "min10"
    MIN15 = "min15"
    MIN30 = "min30"
    MIN60 = "min60"
    MIN120 = "min120"
    DAY = "day"
    WEEK = "week"
    MONTH = "month"
    SEASON = "season"
    YEAR = "year"


class StorageWriteError(RuntimeError):
    """Raised when an atomic Parquet partition write cannot be completed."""


@dataclass(frozen=True, slots=True)
class WriteResult:
    """Outcome of an upsert; inserted rows exclude corrections to existing keys."""

    partitions: int
    inserted_rows: int
    total_rows: int


_COLUMN_NAMES = ("code", "kline_time", "open", "high", "low", "close", "volume", "amount")
_SCHEMA = pa.schema(
    [
        pa.field("code", pa.string(), nullable=False),
        pa.field("kline_time", pa.timestamp("us"), nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.int64(), nullable=False),
        pa.field("amount", pa.float64(), nullable=False),
    ]
)


class ParquetKlineStore:
    """Upsert K-lines into period and exchange-local trade-date partitions."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    def upsert(self, rows: Sequence[KlineRow]) -> WriteResult:
        """Atomically merge rows, treating ``code/kline_time/period`` as the stable key."""

        partitions = _group_rows(rows)
        inserted_rows = 0
        total_rows = 0
        for (period, trade_date), incoming_rows in partitions.items():
            partition_path = (
                self._root / f"period={period.value}" / f"trade_date={trade_date.isoformat()}"
            )
            final_path = partition_path / "data.parquet"
            try:
                partition_path.mkdir(parents=True, exist_ok=True)
                existing_records = _read_records(final_path, period) if final_path.exists() else []
                incoming_records = [_record_from_row(row) for row in incoming_rows]
                existing_keys = {_record_key(record) for record in existing_records}
                incoming_keys = {_record_key(record) for record in incoming_records}
                inserted_rows += len(incoming_keys - existing_keys)

                merged_records = _merge_records(existing_records, incoming_records)
                table = pa.Table.from_pylist(
                    [{name: record[name] for name in _COLUMN_NAMES} for record in merged_records],
                    schema=_SCHEMA,
                )
                _replace_partition(table, partition_path, final_path)
                total_rows += len(merged_records)
            except OSError as error:
                raise StorageWriteError("Unable to write Parquet partition") from error

        return WriteResult(
            partitions=len(partitions), inserted_rows=inserted_rows, total_rows=total_rows
        )


def _group_rows(rows: Sequence[KlineRow]) -> dict[tuple[KlinePeriod, date], list[KlineRow]]:
    grouped: dict[tuple[KlinePeriod, date], list[KlineRow]] = defaultdict(list)
    for row in rows:
        try:
            period = KlinePeriod(row.period)
        except ValueError as error:
            raise ValueError("K-line period is unsupported") from error
        grouped[(period, row.kline_time.date())].append(row)
    return grouped


def _read_records(path: Path, period: KlinePeriod) -> list[dict[str, object]]:
    try:
        with ParquetFile(path) as reader:
            table = reader.read(columns=list(_COLUMN_NAMES))
        return [{**record, "period": period.value} for record in table.to_pylist()]
    except Exception as error:
        raise StorageWriteError("Unable to read existing Parquet partition") from error


def _record_from_row(row: KlineRow) -> dict[str, object]:
    return {
        "code": row.code,
        "kline_time": row.kline_time,
        "open": row.open,
        "high": row.high,
        "low": row.low,
        "close": row.close,
        "volume": row.volume,
        "amount": row.amount,
        "period": row.period,
    }


def _record_key(record: dict[str, object]) -> tuple[str, datetime, str]:
    return record["code"], record["kline_time"], record["period"]  # type: ignore[return-value]


def _merge_records(
    existing_records: list[dict[str, object]], incoming_records: list[dict[str, object]]
) -> list[dict[str, object]]:
    merged = {_record_key(record): record for record in existing_records}
    merged.update({_record_key(record): record for record in incoming_records})
    return sorted(merged.values(), key=lambda record: (record["kline_time"], record["code"]))


def _replace_partition(table: pa.Table, partition_path: Path, final_path: Path) -> None:
    temp_path = partition_path / f"data.{uuid4().hex}.tmp.parquet"
    try:
        write_table(table, temp_path)
        with ParquetFile(temp_path) as reader:
            if reader.schema_arrow != table.schema or reader.metadata.num_rows != table.num_rows:
                raise StorageWriteError("Temporary Parquet partition validation failed")
        os.replace(temp_path, final_path)
    except StorageWriteError:
        _remove_temp_file(temp_path)
        raise
    except Exception as error:
        _remove_temp_file(temp_path)
        raise StorageWriteError("Unable to write Parquet partition") from error


def _remove_temp_file(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass
