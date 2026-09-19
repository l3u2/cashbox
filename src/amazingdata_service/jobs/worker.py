"""Sequential background execution for durable K-line collection jobs."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from itertools import product

from amazingdata_service.core.storage_health import (
    StorageComponent,
    StorageHealth,
    StorageUnavailableError,
)
from amazingdata_service.jobs.models import CollectionJob
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import KlineQuery
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.executor import SerializedStorageExecutor
from amazingdata_service.storage.parquet import ParquetKlineStore, StorageWriteError


class _StorageFailure(RuntimeError):
    """Carry a safe error type after a repository or Parquet operation failed."""

    def __init__(self, component: StorageComponent, error_type: str) -> None:
        self.component = component
        self.error_type = error_type


class CollectionWorker:
    """Claim and process at most one durable K-line collection job at a time."""

    def __init__(
        self,
        *,
        repository: DuckDbRepository,
        store: ParquetKlineStore,
        executor: SerializedSdkExecutor,
        idle_wait_seconds: float = 1.0,
        on_storage_failure: Callable[[StorageComponent], None] | None = None,
        storage_health: StorageHealth | None = None,
        storage_executor: SerializedStorageExecutor | None = None,
        max_query_days: int = 366,
    ) -> None:
        if idle_wait_seconds <= 0:
            raise ValueError("idle_wait_seconds must be positive")
        if max_query_days < 1:
            raise ValueError("max_query_days must be positive")
        self._repository = repository
        self._store = store
        self._executor = executor
        self._idle_wait_seconds = min(idle_wait_seconds, 1.0)
        self._on_storage_failure = on_storage_failure
        self._storage_health = storage_health
        self._storage_executor = storage_executor
        self._max_query_days = max_query_days
        self._wake_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._accepting_claims = True

    def start(self) -> None:
        """Start one background loop; repeated calls leave the existing task unchanged."""

        if not self._accepting_claims or self._task is not None:
            return
        self._task = asyncio.create_task(self._run(), name="amazingdata-collection-worker")

    def notify(self) -> None:
        """Wake an idle started worker after a job is persisted."""

        self._wake_event.set()

    async def stop(self, timeout_seconds: float) -> None:
        """Stop claiming work and bound shutdown wait for an active SDK batch."""

        if timeout_seconds < 0:
            raise ValueError("timeout_seconds must not be negative")
        self._stop_accepting_claims()
        task = self._task
        if task is None:
            return
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=timeout_seconds)
        except TimeoutError:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def run_once(self) -> bool:
        """Claim and fully process one job, returning whether a job was claimed."""

        if not self._accepting_claims or not self._storage_available():
            self._stop_accepting_claims()
            return False
        try:
            job = await self._storage_call("duckdb", self._claim_next_job)
        except StorageUnavailableError:
            self._stop_accepting_claims()
            return False
        except Exception:  # noqa: BLE001 - a repository adapter failure must stop claims safely.
            self._report_storage_failure("duckdb")
            self._stop_accepting_claims()
            return False
        if job is None:
            return False
        try:
            await self._process_job(job)
        except asyncio.CancelledError:
            raise
        except _StorageFailure as error:
            await self._fail_job(job.id, error.error_type)
            self._stop_accepting_claims()
        except Exception as error:  # noqa: BLE001 - dependencies expose broad failure types.
            await self._fail_job(job.id, type(error).__name__)
        return True

    async def _run(self) -> None:
        while self._accepting_claims:
            self._wake_event.clear()
            if await self.run_once():
                continue
            if not self._accepting_claims:
                return
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self._idle_wait_seconds)
            except TimeoutError:
                pass

    async def _process_job(self, job: CollectionJob) -> None:
        batches = tuple(_batches(job.request.codes, job.request.batch_size))
        windows = tuple(
            _date_windows(job.request.begin_date, job.request.end_date, self._max_query_days)
        )
        completed_batches = job.completed_batches
        stored_rows = job.stored_rows
        await self._set_progress(
            job.id,
            total_batches=len(batches) * len(windows),
            completed_batches=completed_batches,
            stored_rows=stored_rows,
        )
        for codes, (begin_date, end_date) in product(batches, windows):
            if not self._accepting_claims or not self._storage_available():
                return
            rows = await self._executor.call(
                "query_klines",
                KlineQuery(
                    codes=codes,
                    begin_date=begin_date,
                    end_date=end_date,
                    period=job.request.period,
                ),
            )
            try:
                result = await self._storage_call("parquet", self._store.upsert, rows)
            except StorageWriteError as error:
                self._report_storage_failure("parquet")
                raise _StorageFailure("parquet", type(error).__name__) from error
            completed_batches += 1
            stored_rows += result.inserted_rows
            await self._set_progress(
                job.id,
                completed_batches=completed_batches,
                stored_rows=stored_rows,
            )
            if not self._accepting_claims or not self._storage_available():
                return
        try:
            await self._storage_call("duckdb", self._repository.succeed_job, job.id)
        except StorageUnavailableError:
            self._stop_accepting_claims()
            return
        except Exception as error:
            self._report_storage_failure("duckdb")
            raise _StorageFailure("duckdb", type(error).__name__) from error

    async def _set_progress(
        self,
        job_id: str,
        *,
        completed_batches: int,
        stored_rows: int,
        total_batches: int | None = None,
    ) -> None:
        try:
            await self._storage_call(
                "duckdb",
                self._repository.set_progress,
                job_id,
                completed_batches=completed_batches,
                stored_rows=stored_rows,
                total_batches=total_batches,
            )
        except StorageUnavailableError:
            self._stop_accepting_claims()
            raise
        except Exception as error:
            self._report_storage_failure("duckdb")
            raise _StorageFailure("duckdb", type(error).__name__) from error

    async def _fail_job(self, job_id: str, error_type: str) -> None:
        if self._storage_health is not None and not self._storage_health.duckdb_ready:
            return
        try:
            await self._storage_call(
                "duckdb", self._repository.fail_job, job_id, error_type, recovery=True
            )
        except Exception:  # noqa: BLE001 - a failed status write is a storage outage.
            self._report_storage_failure("duckdb")
            self._stop_accepting_claims()

    def _report_storage_failure(self, component: StorageComponent) -> None:
        if self._storage_health is not None:
            self._storage_health.mark_unavailable(component)
        if self._on_storage_failure is not None:
            self._on_storage_failure(component)

    def _storage_available(self) -> bool:
        return self._storage_health is None or self._storage_health.ready

    def _claim_next_job(self) -> CollectionJob | None:
        # Recheck on the storage thread: stop may have happened while this claim was queued.
        if not self._accepting_claims:
            return None
        return self._repository.claim_next_job()

    async def _storage_call(self, component, operation, *args, recovery=False, **kwargs):
        if self._storage_executor is not None:
            return await self._storage_executor.call(
                component, operation, *args, recovery=recovery, **kwargs
            )
        # Standalone in-memory tests can supply synchronous doubles without a thread owner.
        return operation(*args, **kwargs)

    def _stop_accepting_claims(self) -> None:
        self._accepting_claims = False
        self._wake_event.set()


def _batches(codes: tuple[str, ...], batch_size: int) -> Iterator[tuple[str, ...]]:
    for index in range(0, len(codes), batch_size):
        yield codes[index : index + batch_size]


def _date_windows(begin: date, end: date, max_days: int) -> Iterator[tuple[date, date]]:
    while begin <= end:
        window_end = begin + timedelta(days=min(max_days - 1, (end - begin).days))
        yield begin, window_end
        if window_end == end:
            return
        begin = window_end + timedelta(days=1)
