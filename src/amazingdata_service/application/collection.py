"""Collection-job validation and persistence use cases."""

from __future__ import annotations

from collections.abc import Callable

from amazingdata_service.core.storage_health import (
    StorageComponent,
    StorageHealth,
    StorageUnavailableError,
)
from amazingdata_service.jobs.models import CollectionJob, CollectionRequest
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.parquet import KlinePeriod


class InvalidCollectionRequest(ValueError):
    """Raised when a collection request cannot be persisted safely."""


class CollectionService:
    """Validate and enqueue durable K-line collection jobs."""

    def __init__(
        self,
        repository: DuckDbRepository,
        *,
        on_job_created: Callable[[], None] | None = None,
        on_storage_failure: Callable[[StorageComponent], None] | None = None,
        storage_health: StorageHealth | None = None,
    ) -> None:
        self._repository = repository
        self._on_job_created = on_job_created
        self._on_storage_failure = on_storage_failure
        self._storage_health = storage_health

    def create_kline_job(self, request: CollectionRequest) -> CollectionJob:
        """Validate, persist, and signal a new K-line collection job."""

        _validate_request(request)
        if self._storage_health is not None:
            self._storage_health.require_ready()
        try:
            job = self._repository.create_job(request)
        except Exception as error:
            self._report_storage_failure("duckdb")
            raise StorageUnavailableError("Persistent K-line storage is unavailable") from error
        if self._on_job_created is not None:
            self._on_job_created()
        return job

    def get_job(self, job_id: str) -> CollectionJob | None:
        """Return the durable state for one collection job."""

        if self._storage_health is not None:
            self._storage_health.require_ready()
        try:
            return self._repository.get_job(job_id)
        except Exception as error:
            self._report_storage_failure("duckdb")
            raise StorageUnavailableError("Persistent K-line storage is unavailable") from error

    def _report_storage_failure(self, component: StorageComponent) -> None:
        if self._storage_health is not None:
            self._storage_health.mark_unavailable(component)
        if self._on_storage_failure is not None:
            self._on_storage_failure(component)


def _validate_request(request: CollectionRequest) -> None:
    if not isinstance(request.codes, tuple) or not request.codes:
        raise InvalidCollectionRequest("Collection codes must be a non-empty tuple")
    if any(not isinstance(code, str) or not code.strip() for code in request.codes):
        raise InvalidCollectionRequest("Collection codes must be non-blank strings")
    if request.begin_date > request.end_date:
        raise InvalidCollectionRequest("Collection end date must not precede begin date")
    try:
        KlinePeriod(request.period)
    except ValueError as error:
        raise InvalidCollectionRequest("Collection period is unsupported") from error
    if (
        not isinstance(request.batch_size, int)
        or isinstance(request.batch_size, bool)
        or not 1 <= request.batch_size <= 100
    ):
        raise InvalidCollectionRequest("Collection batch size must be between 1 and 100")
