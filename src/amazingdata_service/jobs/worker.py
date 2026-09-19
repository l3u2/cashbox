"""Sequential background execution for durable K-line collection jobs."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

from amazingdata_service.jobs.models import CollectionJob
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import KlineQuery
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.parquet import ParquetKlineStore


class CollectionWorker:
    """Claim and process at most one durable K-line collection job at a time."""

    def __init__(
        self,
        *,
        repository: DuckDbRepository,
        store: ParquetKlineStore,
        executor: SerializedSdkExecutor,
        idle_wait_seconds: float = 1.0,
    ) -> None:
        if idle_wait_seconds <= 0:
            raise ValueError("idle_wait_seconds must be positive")
        self._repository = repository
        self._store = store
        self._executor = executor
        self._idle_wait_seconds = min(idle_wait_seconds, 1.0)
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
        self._accepting_claims = False
        self._wake_event.set()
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

        if not self._accepting_claims:
            return False
        job = self._repository.claim_next_job()
        if job is None:
            return False
        try:
            await self._process_job(job)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - dependencies expose broad failure types.
            self._repository.fail_job(job.id, type(error).__name__)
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
        completed_batches = job.completed_batches
        stored_rows = job.stored_rows
        self._repository.set_progress(
            job.id,
            total_batches=len(batches),
            completed_batches=completed_batches,
            stored_rows=stored_rows,
        )
        for codes in batches:
            rows = await self._executor.call(
                "query_klines",
                KlineQuery(
                    codes=codes,
                    begin_date=job.request.begin_date,
                    end_date=job.request.end_date,
                    period=job.request.period,
                ),
            )
            result = self._store.upsert(rows)
            completed_batches += 1
            stored_rows += result.inserted_rows
            self._repository.set_progress(
                job.id,
                completed_batches=completed_batches,
                stored_rows=stored_rows,
            )
            if not self._accepting_claims:
                return
        self._repository.succeed_job(job.id)


def _batches(codes: tuple[str, ...], batch_size: int) -> Iterator[tuple[str, ...]]:
    for index in range(0, len(codes), batch_size):
        yield codes[index : index + batch_size]
