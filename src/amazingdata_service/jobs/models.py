"""Serializable contracts for durable K-line collection jobs."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum


class JobStatus(str, Enum):
    """States a persisted collection job can occupy."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


@dataclass(frozen=True, slots=True)
class CollectionRequest:
    """JSON-safe input consumed by the collection worker."""

    codes: tuple[str, ...]
    begin_date: date
    end_date: date
    period: str
    batch_size: int

    def to_json(self) -> str:
        """Return the durable, non-secret request representation."""

        return json.dumps(
            {
                "codes": self.codes,
                "begin_date": self.begin_date.isoformat(),
                "end_date": self.end_date.isoformat(),
                "period": self.period,
                "batch_size": self.batch_size,
            },
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, value: str) -> CollectionRequest:
        """Reconstruct a request previously persisted by :meth:`to_json`."""

        data = json.loads(value)
        if not isinstance(data, Mapping):
            raise TypeError("Collection job request must be a JSON object")
        codes = data.get("codes")
        if not isinstance(codes, list) or not all(isinstance(code, str) for code in codes):
            raise ValueError("Collection job request codes must be strings")
        begin_date = data.get("begin_date")
        end_date = data.get("end_date")
        period = data.get("period")
        batch_size = data.get("batch_size")
        if not isinstance(begin_date, str) or not isinstance(end_date, str):
            raise TypeError("Collection job request dates must be ISO dates")
        if not isinstance(period, str) or not isinstance(batch_size, int):
            raise TypeError("Collection job request is invalid")
        return cls(
            codes=tuple(codes),
            begin_date=date.fromisoformat(begin_date),
            end_date=date.fromisoformat(end_date),
            period=period,
            batch_size=batch_size,
        )


@dataclass(frozen=True, slots=True)
class CollectionJob:
    """Durable state and progress for one collection request."""

    id: str
    request: CollectionRequest
    status: JobStatus
    total_batches: int
    completed_batches: int
    stored_rows: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error_summary: str | None
