from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import amazingdata_service.storage.parquet as parquet_module
from amazingdata_service.sdk.ports import KlineRow
from amazingdata_service.storage.parquet import ParquetKlineStore, StorageWriteError


def row(
    *,
    code: str = "600000.SH",
    when: str = "2026-09-18T15:00:00",
    close: float = 10,
    period: str = "day",
) -> KlineRow:
    return KlineRow(
        code=code,
        kline_time=datetime.fromisoformat(when),
        open=9,
        high=11,
        low=8,
        close=close,
        volume=100,
        amount=1_000,
        period=period,
    )


def read_close(root: Path) -> float:
    table = pq.read_table(root / "period=day" / "trade_date=2026-09-18" / "data.parquet")
    return table.column("close")[0].as_py()


def test_upsert_replaces_duplicate_key_without_counting_correction_as_insert(tmp_path: Path) -> None:
    store = ParquetKlineStore(tmp_path)
    first = row(close=10)
    corrected = row(close=11)

    initial = store.upsert([first])
    result = store.upsert([corrected])

    table = pq.read_table(
        tmp_path / "period=day" / "trade_date=2026-09-18" / "data.parquet"
    )
    assert table.num_rows == 1
    assert table.column("close")[0].as_py() == 11
    assert initial.inserted_rows == 1
    assert result.inserted_rows == 0
    assert result.partitions == 1
    assert result.total_rows == 1


def test_upsert_counts_one_incoming_duplicate_key_once(tmp_path: Path) -> None:
    result = ParquetKlineStore(tmp_path).upsert([row(close=10), row(close=11)])

    assert result.inserted_rows == 1
    assert result.total_rows == 1
    assert read_close(tmp_path) == 11


def test_upsert_sums_final_rows_across_touched_partitions(tmp_path: Path) -> None:
    result = ParquetKlineStore(tmp_path).upsert(
        [
            row(code="600000.SH", when="2026-09-18T15:00:00"),
            row(code="000001.SZ", when="2026-09-19T09:31:00"),
        ]
    )

    assert result.partitions == 2
    assert result.inserted_rows == 2
    assert result.total_rows == 2
    assert (tmp_path / "period=day" / "trade_date=2026-09-19" / "data.parquet").is_file()


def test_failed_write_keeps_existing_partition(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = ParquetKlineStore(tmp_path)
    store.upsert([row(close=10)])

    def raise_disk_error(*args, **kwargs) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(parquet_module, "write_table", raise_disk_error)

    with pytest.raises(StorageWriteError):
        store.upsert([row(close=11)])

    assert read_close(tmp_path) == 10
    assert list((tmp_path / "period=day" / "trade_date=2026-09-18").glob("*.tmp.parquet")) == []


def test_upsert_rejects_unknown_period_before_constructing_partition_path(tmp_path: Path) -> None:
    store = ParquetKlineStore(tmp_path)

    with pytest.raises(ValueError, match="period"):
        store.upsert([row(period="../day")])

    assert list(tmp_path.iterdir()) == []
