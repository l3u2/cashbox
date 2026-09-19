"""Validated REST endpoints for durable K-line collection and reads."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Annotated, Self
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field, model_validator

from amazingdata_service.api.dependencies import (
    get_collection_service,
    get_duckdb_repository,
    get_stored_query_max_rows,
    report_storage_failure,
)
from amazingdata_service.api.market import KlineItem
from amazingdata_service.application.collection import CollectionService, InvalidCollectionRequest
from amazingdata_service.application.market import KLINE_PERIODS
from amazingdata_service.core.storage_health import StorageUnavailableError
from amazingdata_service.jobs.models import CollectionJob, CollectionRequest, JobStatus
from amazingdata_service.storage.duckdb import DuckDbRepository

router = APIRouter(prefix="/api/v1")
_CODE_PATTERN = re.compile(r"^[0-9A-Z]{5,8}\.(SH|SZ|BJ|HK|CFFEX)$")


class CollectionCreateRequest(BaseModel):
    """Public request body for a manually queued K-line collection."""

    model_config = ConfigDict(extra="forbid")

    codes: list[str] = Field(min_length=1)
    begin_date: date
    end_date: date
    period: str
    batch_size: int = Field(ge=1, le=100)

    @model_validator(mode="after")
    def validate_supported_values(self) -> Self:
        """Reject non-canonical codes, periods, and date windows before persistence."""

        if any(_CODE_PATTERN.fullmatch(code) is None for code in self.codes):
            raise ValueError("codes are unsupported")
        if self.period not in KLINE_PERIODS:
            raise ValueError("period is unsupported")
        if self.end_date < self.begin_date:
            raise ValueError("end_date must not precede begin_date")
        return self

    def to_request(self) -> CollectionRequest:
        """Convert the transport DTO to the application boundary DTO."""

        return CollectionRequest(
            codes=tuple(self.codes),
            begin_date=self.begin_date,
            end_date=self.end_date,
            period=self.period,
            batch_size=self.batch_size,
        )


class CollectionJobResponse(BaseModel):
    """Stable JSON representation of a durable collection job."""

    job_id: str
    status: JobStatus
    codes: list[str]
    begin_date: date
    end_date: date
    period: str
    batch_size: int
    total_batches: int
    completed_batches: int
    stored_rows: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error_summary: str | None

    @classmethod
    def from_job(cls, job: CollectionJob) -> Self:
        """Expose durable state while retaining the repository's safe error summary."""

        return cls(
            job_id=job.id,
            status=job.status,
            codes=list(job.request.codes),
            begin_date=job.request.begin_date,
            end_date=job.request.end_date,
            period=job.request.period,
            batch_size=job.request.batch_size,
            total_batches=job.total_batches,
            completed_batches=job.completed_batches,
            stored_rows=job.stored_rows,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            error_summary=job.error_summary,
        )


class StoredKlineResponse(BaseModel):
    """Envelope for persistent K-line query results."""

    items: list[KlineItem]
    count: int


def _validate_stored_query(
    codes: list[str], begin_date: date, end_date: date, period: str
) -> tuple[str, ...]:
    if not codes or any(_CODE_PATTERN.fullmatch(code) is None for code in codes):
        raise InvalidCollectionRequest("Stored K-line codes are unsupported")
    if end_date < begin_date:
        raise InvalidCollectionRequest("Stored K-line end date must not precede begin date")
    if period not in KLINE_PERIODS:
        raise InvalidCollectionRequest("Stored K-line period is unsupported")
    return tuple(codes)


@router.post(
    "/collections/klines",
    response_model=CollectionJobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_collection(
    http_request: Request,
    request: CollectionCreateRequest,
    service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionJobResponse:
    """Persist one K-line collection job and notify the started worker."""

    job = await http_request.app.state.storage_executor.call(
        "duckdb", service.create_kline_job, request.to_request()
    )
    return CollectionJobResponse.from_job(job)


@router.get("/collections/{job_id}", response_model=CollectionJobResponse)
async def get_collection(
    request: Request,
    job_id: UUID,
    service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionJobResponse:
    """Return durable status and progress for a collection job."""

    job = await request.app.state.storage_executor.call("duckdb", service.get_job, str(job_id))
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
    return CollectionJobResponse.from_job(job)


@router.get("/klines", response_model=StoredKlineResponse)
async def get_stored_klines(
    request: Request,
    codes: Annotated[list[str], Query(min_length=1)],
    begin_date: date,
    end_date: date,
    period: str,
    repository: Annotated[DuckDbRepository, Depends(get_duckdb_repository)],
    max_rows: Annotated[int, Depends(get_stored_query_max_rows)],
) -> StoredKlineResponse:
    """Read normalized K-lines from local Parquet through bounded DuckDB queries."""

    validated_codes = _validate_stored_query(codes, begin_date, end_date, period)
    try:
        rows = await request.app.state.storage_executor.call(
            "duckdb",
            repository.query_klines,
            codes=validated_codes,
            begin_date=begin_date,
            end_date=end_date,
            period=period,
            limit=max_rows,
        )
    except (ValueError, TypeError, ArithmeticError) as error:
        raise InvalidCollectionRequest("Stored K-line query is invalid") from error
    except StorageUnavailableError:
        raise
    except Exception as error:
        report_storage_failure(request, "duckdb")
        raise StorageUnavailableError("Persistent K-line storage is unavailable") from error
    items = [KlineItem.from_row(row) for row in rows]
    return StoredKlineResponse(items=items, count=len(items))
