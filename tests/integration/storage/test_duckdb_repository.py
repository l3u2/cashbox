from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from shutil import copyfile

import pytest

from amazingdata_service.jobs.models import CollectionRequest, JobStatus
from amazingdata_service.sdk.ports import KlineRow
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.parquet import ParquetKlineStore


@pytest.fixture
def repository(tmp_path: Path) -> DuckDbRepository:
    database_path = tmp_path / "catalog.duckdb"
    store_root = tmp_path / "parquet" / "klines"
    with DuckDbRepository(database_path, store_root) as value:
        value.initialize()
        yield value


def request(*, codes: tuple[str, ...] = ("600000.SH",)) -> CollectionRequest:
    return CollectionRequest(
        codes=codes,
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 19),
        period="day",
        batch_size=50,
    )


def kline(*, code: str, when: str) -> KlineRow:
    return KlineRow(
        code=code,
        kline_time=datetime.fromisoformat(when),
        open=9.0,
        high=11.0,
        low=8.0,
        close=10.0,
        volume=9_223_372_036_854_775_000,
        amount=1_000.0,
        period="day",
    )


def test_claim_is_fifo_and_atomic(repository: DuckDbRepository) -> None:
    first = repository.create_job(request(codes=("600000.SH",)))
    repository.create_job(request(codes=("000001.SZ",)))

    claimed = repository.claim_next_job()
    next_claimed = repository.claim_next_job()

    assert claimed is not None
    assert claimed.id == first.id
    assert claimed.status is JobStatus.RUNNING
    assert next_claimed is not None
    assert next_claimed.status is JobStatus.RUNNING
    assert repository.claim_next_job() is None


def test_startup_marks_only_running_jobs_interrupted(repository: DuckDbRepository) -> None:
    running = repository.create_job(request())
    repository.claim_next_job()
    pending = repository.create_job(request(codes=("000001.SZ",)))

    assert repository.interrupt_running_jobs() == 1
    assert repository.get_job(running.id).status is JobStatus.INTERRUPTED  # type: ignore[union-attr]
    assert repository.get_job(pending.id).status is JobStatus.PENDING  # type: ignore[union-attr]


def test_job_persists_utc_timestamps_request_progress_and_generic_error(tmp_path: Path) -> None:
    database_path = tmp_path / "catalog.duckdb"
    root = tmp_path / "parquet" / "klines"
    repository = DuckDbRepository(database_path, root)
    repository.initialize()
    created = repository.create_job(request())
    claimed = repository.claim_next_job()
    assert claimed is not None
    repository.set_progress(claimed.id, total_batches=2, completed_batches=1, stored_rows=3)
    repository.fail_job(claimed.id, "password=secret " + "x" * 600)
    repository.close()

    with DuckDbRepository(database_path, root) as reopened:
        job = reopened.get_job(created.id)

    assert job is not None
    assert job.request == request()
    assert job.status is JobStatus.FAILED
    assert (job.total_batches, job.completed_batches, job.stored_rows) == (2, 1, 3)
    assert job.created_at.tzinfo is UTC
    assert job.started_at is not None and job.started_at.tzinfo is UTC
    assert job.finished_at is not None and job.finished_at.tzinfo is UTC
    assert job.error_summary is not None
    assert len(job.error_summary) <= 500
    assert "secret" not in job.error_summary


def test_query_klines_filters_bound_codes_dates_and_period(repository: DuckDbRepository, tmp_path: Path) -> None:
    store = ParquetKlineStore(tmp_path / "parquet" / "klines")
    store.upsert(
        [
            kline(code="600000.SH", when="2026-09-18T15:00:00"),
            kline(code="000001.SZ", when="2026-09-18T15:00:00"),
            kline(code="600000.SH", when="2026-09-19T15:00:00"),
        ]
    )

    rows = repository.query_klines(
        codes=("600000.SH",),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    )

    assert [row.code for row in rows] == ["600000.SH"]
    assert rows[0].kline_time == datetime.fromisoformat("2026-09-18T15:00:00")
    assert rows[0].volume == 9_223_372_036_854_775_000


def test_query_klines_keeps_injection_like_codes_bound(repository: DuckDbRepository, tmp_path: Path) -> None:
    store = ParquetKlineStore(tmp_path / "parquet" / "klines")
    injected_code = "600000.SH') OR 1=1 --"
    store.upsert(
        [
            kline(code=injected_code, when="2026-09-18T15:00:00"),
            kline(code="000001.SZ", when="2026-09-18T15:00:00"),
        ]
    )

    rows = repository.query_klines(
        codes=(injected_code,),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    )

    assert [row.code for row in rows] == [injected_code]


def test_query_klines_ignores_valid_writer_temp_parquet(repository: DuckDbRepository, tmp_path: Path) -> None:
    root = tmp_path / "parquet" / "klines"
    store = ParquetKlineStore(root)
    store.upsert([kline(code="600000.SH", when="2026-09-18T15:00:00")])
    partition = root / "period=day" / "trade_date=2026-09-18"
    copyfile(partition / "data.parquet", partition / "data.writer.tmp.parquet")

    rows = repository.query_klines(
        codes=("600000.SH",),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    )

    assert [row.code for row in rows] == ["600000.SH"]


def test_query_klines_ignores_partial_writer_temp_parquet(
    repository: DuckDbRepository, tmp_path: Path
) -> None:
    root = tmp_path / "parquet" / "klines"
    store = ParquetKlineStore(root)
    store.upsert([kline(code="600000.SH", when="2026-09-18T15:00:00")])
    partial_path = root / "period=day" / "trade_date=2026-09-18" / "data.writer.tmp.parquet"
    partial_path.write_bytes(b"not a parquet file")

    rows = repository.query_klines(
        codes=("600000.SH",),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    )

    assert [row.code for row in rows] == ["600000.SH"]


def test_query_klines_deduplicates_requested_codes_before_limit(
    repository: DuckDbRepository, tmp_path: Path
) -> None:
    store = ParquetKlineStore(tmp_path / "parquet" / "klines")
    store.upsert(
        [
            kline(code="600000.SH", when="2026-09-18T09:30:00"),
            kline(code="000001.SZ", when="2026-09-18T09:31:00"),
        ]
    )

    rows = repository.query_klines(
        codes=("600000.SH", "600000.SH", "000001.SZ"),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=2,
    )

    assert [row.code for row in rows] == ["600000.SH", "000001.SZ"]


def test_query_klines_returns_empty_when_root_has_no_parquet(repository: DuckDbRepository) -> None:
    assert repository.query_klines(
        codes=("600000.SH",),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    ) == []
