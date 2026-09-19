"""Collection job application and worker behavior."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime

import pytest

from amazingdata_service.application.collection import CollectionService, InvalidCollectionRequest
from amazingdata_service.core.storage_health import StorageHealth
from amazingdata_service.jobs.models import CollectionJob, CollectionRequest, JobStatus
from amazingdata_service.jobs.worker import CollectionWorker
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import KlineQuery, KlineRow
from amazingdata_service.storage.parquet import StorageWriteError, WriteResult


class CollectionGateway:
    """Return one literal K-line per requested code and retain ordered batch calls."""

    def __init__(self) -> None:
        self.error: Exception | None = None
        self.queries: list[tuple[str, ...]] = []

    def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        self.queries.append(query.codes)
        if self.error is not None:
            raise self.error
        return [
            KlineRow(
                code=code,
                kline_time=datetime(2026, 9, 18, 15, 0, tzinfo=UTC),
                open=1.0,
                high=2.0,
                low=1.0,
                close=2.0,
                volume=3,
                amount=4.0,
                period=query.period,
            )
            for code in query.codes
        ]


class BlockingCollectionGateway(CollectionGateway):
    """Hold the SDK call until the test deliberately releases it."""

    def __init__(self) -> None:
        super().__init__()
        self.started = threading.Event()
        self.release = threading.Event()

    def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        self.queries.append(query.codes)
        self.started.set()
        self.release.wait()
        return [
            KlineRow(
                code=code,
                kline_time=datetime(2026, 9, 18, 15, 0, tzinfo=UTC),
                open=1.0,
                high=2.0,
                low=1.0,
                close=2.0,
                volume=3,
                amount=4.0,
                period=query.period,
            )
            for code in query.codes
        ]


class InMemoryJobRepository:
    """Model the worker's durable job state transitions without DuckDB or filesystem I/O."""

    def __init__(self) -> None:
        self._jobs: dict[str, CollectionJob] = {}
        self._next_id = 1

    def create_job(self, request: CollectionRequest) -> CollectionJob:
        job = CollectionJob(
            id=f"job-{self._next_id}",
            request=request,
            status=JobStatus.PENDING,
            total_batches=0,
            completed_batches=0,
            stored_rows=0,
            created_at=datetime(2026, 9, 19, tzinfo=UTC),
            started_at=None,
            finished_at=None,
            error_summary=None,
        )
        self._next_id += 1
        self._jobs[job.id] = job
        return job

    def claim_next_job(self) -> CollectionJob | None:
        job = next((job for job in self._jobs.values() if job.status is JobStatus.PENDING), None)
        if job is None:
            return None
        return self._replace(job, status=JobStatus.RUNNING, started_at=datetime.now(UTC))

    def set_progress(
        self,
        job_id: str,
        *,
        completed_batches: int,
        stored_rows: int,
        total_batches: int | None = None,
    ) -> CollectionJob:
        job = self._running_job(job_id)
        return self._replace(
            job,
            total_batches=job.total_batches if total_batches is None else total_batches,
            completed_batches=completed_batches,
            stored_rows=stored_rows,
        )

    def succeed_job(self, job_id: str) -> CollectionJob:
        job = self._running_job(job_id)
        return self._replace(job, status=JobStatus.SUCCEEDED, finished_at=datetime.now(UTC))

    def fail_job(self, job_id: str, error_type: str) -> CollectionJob:
        job = self._running_job(job_id)
        return self._replace(
            job,
            status=JobStatus.FAILED,
            finished_at=datetime.now(UTC),
            error_summary=f"{error_type}: Collection failed.",
        )

    def get_job(self, job_id: str) -> CollectionJob | None:
        return self._jobs.get(job_id)

    def _running_job(self, job_id: str) -> CollectionJob:
        job = self._jobs[job_id]
        if job.status is not JobStatus.RUNNING:
            raise ValueError("Collection job is not running")
        return job

    def _replace(self, job: CollectionJob, **changes: object) -> CollectionJob:
        updated = replace(job, **changes)
        self._jobs[job.id] = updated
        return updated


class InMemoryKlineStore:
    """Track K-line keys and inserted-row counts without writing Parquet."""

    def __init__(self) -> None:
        self._rows: dict[tuple[str, datetime, str], KlineRow] = {}

    def upsert(self, rows: Sequence[KlineRow]) -> WriteResult:
        incoming = {(row.code, row.kline_time, row.period): row for row in rows}
        inserted_rows = len(set(incoming) - set(self._rows))
        self._rows.update(incoming)
        partitions = {(row.period, row.kline_time.date()) for row in incoming.values()}
        return WriteResult(
            partitions=len(partitions),
            inserted_rows=inserted_rows,
            total_rows=len(self._rows),
        )


@dataclass
class Dependencies:
    repository: InMemoryJobRepository
    store: InMemoryKlineStore
    gateway: CollectionGateway
    executor: SerializedSdkExecutor

    def as_kwargs(self) -> dict[str, object]:
        return {"repository": self.repository, "store": self.store, "executor": self.executor}


@pytest.fixture
def dependencies() -> Dependencies:
    repository = InMemoryJobRepository()
    gateway = CollectionGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=1)
    value = Dependencies(repository, InMemoryKlineStore(), gateway, executor)
    try:
        yield value
    finally:
        executor.shutdown()


def request(
    *,
    codes: tuple[str, ...] = ("600000.SH",),
    begin_date: date = date(2026, 9, 18),
    end_date: date = date(2026, 9, 19),
    period: str = "day",
    batch_size: int = 50,
) -> CollectionRequest:
    return CollectionRequest(codes, begin_date, end_date, period, batch_size)


def test_dependencies_use_in_memory_storage_doubles(dependencies: Dependencies) -> None:
    """Default worker tests must not create DuckDB connections or Parquet files."""

    assert type(dependencies.repository) is InMemoryJobRepository
    assert type(dependencies.store) is InMemoryKlineStore


@pytest.mark.asyncio
async def test_worker_batches_fetches_updates_progress_and_succeeds(dependencies: Dependencies) -> None:
    """A missing ordered batch, write, or state transition must leave job state incorrect."""

    job = dependencies.repository.create_job(request(codes=("A.SH", "B.SH", "C.SH"), batch_size=2))
    worker = CollectionWorker(**dependencies.as_kwargs())

    assert await worker.run_once() is True
    assert dependencies.gateway.queries == [("A.SH", "B.SH"), ("C.SH",)]
    saved = dependencies.repository.get_job(job.id)
    assert saved is not None
    assert saved.status is JobStatus.SUCCEEDED
    assert (saved.total_batches, saved.completed_batches, saved.stored_rows) == (2, 2, 3)


@pytest.mark.asyncio
async def test_worker_claims_queued_jobs_in_fifo_order(dependencies: Dependencies) -> None:
    """A later pending job must not run before the first enqueued job."""

    first = dependencies.repository.create_job(request(codes=("FIRST.SH",)))
    second = dependencies.repository.create_job(request(codes=("SECOND.SH",)))
    worker = CollectionWorker(**dependencies.as_kwargs())

    assert await worker.run_once() is True
    assert await worker.run_once() is True

    assert dependencies.gateway.queries == [("FIRST.SH",), ("SECOND.SH",)]
    assert dependencies.repository.get_job(first.id).status is JobStatus.SUCCEEDED  # type: ignore[union-attr]
    assert dependencies.repository.get_job(second.id).status is JobStatus.SUCCEEDED  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_worker_progress_counts_only_newly_inserted_rows(dependencies: Dependencies) -> None:
    """Using returned row count instead of inserted rows would inflate durable progress."""

    dependencies.store.upsert(
        [
            KlineRow(
                code="A.SH",
                kline_time=datetime(2026, 9, 18, 15, 0, tzinfo=UTC),
                open=1.0,
                high=2.0,
                low=1.0,
                close=2.0,
                volume=3,
                amount=4.0,
                period="day",
            )
        ]
    )
    job = dependencies.repository.create_job(request(codes=("A.SH", "B.SH"), batch_size=2))

    await CollectionWorker(**dependencies.as_kwargs()).run_once()

    saved = dependencies.repository.get_job(job.id)
    assert saved is not None
    assert saved.stored_rows == 1


@pytest.mark.asyncio
async def test_worker_masks_credentials_when_job_fails(dependencies: Dependencies) -> None:
    """An SDK failure must not copy exception text into a durable job summary."""

    dependencies.gateway.error = RuntimeError("password=secret host=private.example")
    job = dependencies.repository.create_job(request())

    assert await CollectionWorker(**dependencies.as_kwargs()).run_once() is True

    saved = dependencies.repository.get_job(job.id)
    assert saved is not None
    assert saved.status is JobStatus.FAILED
    assert saved.error_summary is not None
    assert "secret" not in saved.error_summary
    assert "private.example" not in saved.error_summary


@pytest.mark.asyncio
async def test_worker_parquet_failure_downgrades_only_parquet_health(
    dependencies: Dependencies, monkeypatch: pytest.MonkeyPatch
) -> None:
    health = StorageHealth()
    health.mark_ready("duckdb")
    health.mark_ready("parquet")
    job = dependencies.repository.create_job(request())

    def fail_write(rows):
        raise StorageWriteError("private storage path")

    monkeypatch.setattr(dependencies.store, "upsert", fail_write)
    worker = CollectionWorker(
        **dependencies.as_kwargs(), on_storage_failure=health.mark_unavailable
    )

    assert await worker.run_once() is True
    saved = dependencies.repository.get_job(job.id)
    assert saved is not None
    assert saved.status is JobStatus.FAILED
    assert saved.error_summary == "StorageWriteError: Collection failed."
    assert health.duckdb_ready is True
    assert health.parquet_ready is False
    assert health.ready is False


@pytest.mark.asyncio
async def test_worker_storage_failure_stops_later_claims(
    dependencies: Dependencies, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = dependencies.repository.create_job(request(codes=("FIRST.SH",)))
    second = dependencies.repository.create_job(request(codes=("SECOND.SH",)))

    def fail_write(rows):
        raise StorageWriteError("private storage path")

    monkeypatch.setattr(dependencies.store, "upsert", fail_write)
    worker = CollectionWorker(**dependencies.as_kwargs())

    assert await worker.run_once() is True
    assert await worker.run_once() is False
    assert dependencies.gateway.queries == [("FIRST.SH",)]
    assert dependencies.repository.get_job(first.id).status is JobStatus.FAILED  # type: ignore[union-attr]
    assert dependencies.repository.get_job(second.id).status is JobStatus.PENDING  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "invalid_request",
    [
        request(codes=()),
        request(codes=("",)),
        request(codes=("  ",)),
        CollectionRequest(["A.SH"], date(2026, 9, 18), date(2026, 9, 19), "day", 1),
        request(begin_date=date(2026, 9, 20), end_date=date(2026, 9, 19)),
        request(period="tick"),
        request(batch_size=0),
        request(batch_size=101),
    ],
)
def test_service_rejects_invalid_requests_before_persistence(
    dependencies: Dependencies, invalid_request: CollectionRequest
) -> None:
    """Every invalid request must fail without creating a durable pending job."""

    service = CollectionService(dependencies.repository)

    with pytest.raises(InvalidCollectionRequest):
        service.create_kline_job(invalid_request)

    assert dependencies.repository.claim_next_job() is None


@pytest.mark.asyncio
async def test_service_wakes_started_idle_worker_after_persisting_a_job(
    dependencies: Dependencies
) -> None:
    """A persisted job must wake the worker rather than waiting for its idle poll interval."""

    worker = CollectionWorker(**dependencies.as_kwargs(), idle_wait_seconds=1)
    service = CollectionService(dependencies.repository, on_job_created=worker.notify)
    worker.start()
    try:
        job = service.create_kline_job(request())
        for _ in range(20):
            saved = service.get_job(job.id)
            if saved is not None and saved.status is JobStatus.SUCCEEDED:
                break
            await asyncio.sleep(0)
        else:
            pytest.fail("worker did not wake to process the newly persisted job")
        assert dependencies.gateway.queries == [("600000.SH",)]
    finally:
        await worker.stop(timeout_seconds=1)


@pytest.mark.asyncio
async def test_worker_does_not_lose_a_notification_after_an_empty_claim(
    dependencies: Dependencies, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Clearing a post-claim notification would defer a new job until the poll timeout."""

    worker = CollectionWorker(**dependencies.as_kwargs(), idle_wait_seconds=1)
    service = CollectionService(dependencies.repository, on_job_created=worker.notify)
    original_run_once = worker.run_once
    empty_claim_finished = asyncio.Event()
    job_created = asyncio.Event()
    first_attempt = True

    async def pause_after_first_empty_claim() -> bool:
        nonlocal first_attempt
        claimed = await original_run_once()
        if first_attempt:
            first_attempt = False
            assert claimed is False
            empty_claim_finished.set()
            await job_created.wait()
        return claimed

    monkeypatch.setattr(worker, "run_once", pause_after_first_empty_claim)
    worker.start()
    try:
        await asyncio.wait_for(empty_claim_finished.wait(), timeout=1)
        job = service.create_kline_job(request())
        job_created.set()

        async def wait_for_success() -> None:
            while service.get_job(job.id).status is not JobStatus.SUCCEEDED:  # type: ignore[union-attr]
                await asyncio.sleep(0)

        await asyncio.wait_for(wait_for_success(), timeout=0.2)
    finally:
        await worker.stop(timeout_seconds=1)


@pytest.mark.asyncio
async def test_worker_stop_prevents_further_claims_and_cancels_a_timed_out_batch() -> None:
    """Stopping during a blocking SDK batch must leave later jobs unclaimed and degrade the executor."""

    repository = InMemoryJobRepository()
    gateway = BlockingCollectionGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=10)
    worker = CollectionWorker(repository=repository, store=InMemoryKlineStore(), executor=executor)
    first = repository.create_job(request(codes=("A.SH",), batch_size=1))
    second = repository.create_job(request(codes=("B.SH",), batch_size=1))
    worker.start()
    try:
        await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
        await worker.stop(timeout_seconds=0.01)

        assert executor.degraded is True
        assert repository.get_job(first.id).status is JobStatus.RUNNING  # type: ignore[union-attr]
        assert repository.get_job(second.id).status is JobStatus.PENDING  # type: ignore[union-attr]
    finally:
        gateway.release.set()
        executor.shutdown()


@pytest.mark.asyncio
async def test_worker_stop_finishes_only_the_active_batch() -> None:
    """Stopping during batch one must not begin batch two of the already claimed job."""

    repository = InMemoryJobRepository()
    gateway = BlockingCollectionGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=10)
    worker = CollectionWorker(repository=repository, store=InMemoryKlineStore(), executor=executor)
    job = repository.create_job(request(codes=("A.SH", "B.SH"), batch_size=1))
    worker.start()
    try:
        await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
        stopping = asyncio.create_task(worker.stop(timeout_seconds=0.5))
        await asyncio.sleep(0)
        gateway.release.set()
        await stopping

        saved = repository.get_job(job.id)
        assert gateway.queries == [("A.SH",)]
        assert saved is not None
        assert saved.status is JobStatus.RUNNING
        assert saved.completed_batches == 1
    finally:
        gateway.release.set()
        executor.shutdown()
