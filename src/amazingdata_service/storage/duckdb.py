"""DuckDB persistence for collection jobs and stored K-line reads."""

from __future__ import annotations

import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, time
from enum import Enum
from pathlib import Path
from typing import Self
from uuid import uuid4

import duckdb

from amazingdata_service.application.limit_up_screen import (
    FirstLimit,
    IndustryRank,
    Pick,
    ScreenResult,
)
from amazingdata_service.jobs.models import CollectionJob, CollectionRequest, JobStatus
from amazingdata_service.sdk.ports import KlineRow
from amazingdata_service.storage.parquet import KlinePeriod

_GENERIC_FAILURE = "Collection failed."
_SCREEN_FAILURE = "Screen failed."
_ERROR_TYPE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]{0,199}")


class ScreenRunStatus(str, Enum):
    """States a persisted limit-up screen run can occupy."""

    SKIPPED = "skipped"
    SUCCEEDED = "succeeded"
    INCOMPLETE = "incomplete"
    FAILED = "failed"


class DuckDbRepository:
    """Thread-safe repository backed by one local DuckDB connection."""

    def __init__(self, database_path: Path, parquet_root: Path) -> None:
        self._database_path = Path(database_path)
        self._parquet_root = Path(parquet_root).resolve(strict=False)
        self._parquet_glob_sql = _sql_string_literal(
            (self._parquet_root / "period=*" / "trade_date=*" / "data.parquet").as_posix()
        )
        self._lock = threading.RLock()
        self._connection = duckdb.connect(str(self._database_path))
        self._closed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        self.close()

    def close(self) -> None:
        """Release the database connection. This operation is idempotent."""

        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def initialize(self) -> None:
        """Create persistent storage tables when they do not already exist."""

        with self._lock:
            self._require_open()
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS collection_jobs (
                    id VARCHAR PRIMARY KEY,
                    request_json VARCHAR NOT NULL,
                    status VARCHAR NOT NULL CHECK (status IN (
                        'pending', 'running', 'succeeded', 'failed', 'interrupted'
                    )),
                    total_batches BIGINT NOT NULL DEFAULT 0 CHECK (total_batches >= 0),
                    completed_batches BIGINT NOT NULL DEFAULT 0 CHECK (completed_batches >= 0),
                    stored_rows BIGINT NOT NULL DEFAULT 0 CHECK (stored_rows >= 0),
                    created_at TIMESTAMPTZ NOT NULL,
                    started_at TIMESTAMPTZ,
                    finished_at TIMESTAMPTZ,
                    error_summary VARCHAR
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS limit_up_screen_runs (
                    trade_date DATE PRIMARY KEY,
                    status VARCHAR NOT NULL CHECK (status IN (
                        'skipped', 'succeeded', 'incomplete', 'failed'
                    )),
                    winner_code VARCHAR,
                    winner_name VARCHAR,
                    first_limit_count BIGINT,
                    pick_count BIGINT,
                    error_summary VARCHAR,
                    finished_at TIMESTAMPTZ
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS limit_up_screen_industries (
                    trade_date DATE NOT NULL,
                    industry_code VARCHAR NOT NULL,
                    industry_name VARCHAR NOT NULL,
                    first_limit_count BIGINT NOT NULL,
                    shenzhen_constituent_count BIGINT NOT NULL,
                    ratio DOUBLE NOT NULL,
                    PRIMARY KEY (trade_date, industry_code)
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS limit_up_screen_first_limits (
                    trade_date DATE NOT NULL,
                    code VARCHAR NOT NULL,
                    industry_code VARCHAR NOT NULL,
                    close DOUBLE NOT NULL,
                    limit_price DOUBLE NOT NULL,
                    gain DOUBLE NOT NULL,
                    PRIMARY KEY (trade_date, code, industry_code)
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS dingtalk_notifications (
                    trade_date DATE PRIMARY KEY,
                    status VARCHAR NOT NULL CHECK (status IN ('pending', 'sent', 'failed')),
                    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                    updated_at TIMESTAMPTZ,
                    ever_sent BOOLEAN NOT NULL DEFAULT FALSE
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS limit_up_screen_picks (
                    trade_date DATE NOT NULL,
                    rank BIGINT NOT NULL,
                    code VARCHAR NOT NULL,
                    name VARCHAR,
                    close DOUBLE NOT NULL,
                    gain DOUBLE NOT NULL,
                    PRIMARY KEY (trade_date, rank)
                )
                """
            )

    def replace_limit_up_screen(
        self,
        trade_date: date,
        status: ScreenRunStatus,
        result: ScreenResult | None,
        error_summary: str | None,
    ) -> None:
        """Atomically replace one trading day's screen run and detail rows."""

        persist_details = status in (ScreenRunStatus.SUCCEEDED, ScreenRunStatus.INCOMPLETE)
        if persist_details and result is None:
            raise ValueError("Screen result is required for succeeded or incomplete status")
        stored_error = _SCREEN_FAILURE if status is ScreenRunStatus.FAILED else None
        winner_code: str | None = None
        winner_name: str | None = None
        first_limit_count: int | None = None
        pick_count: int | None = None
        if persist_details and result is not None:
            if result.winner is not None:
                winner_code = result.winner.industry_code
                winner_name = result.winner.industry_name
            first_limit_count = len({first.code for first, _industry in result.first_limits})
            pick_count = len(result.picks)

        with self._transaction():
            self._connection.execute(
                "DELETE FROM limit_up_screen_picks WHERE trade_date = ?",
                [trade_date],
            )
            self._connection.execute(
                "DELETE FROM limit_up_screen_first_limits WHERE trade_date = ?",
                [trade_date],
            )
            self._connection.execute(
                "DELETE FROM limit_up_screen_industries WHERE trade_date = ?",
                [trade_date],
            )
            self._connection.execute(
                "DELETE FROM limit_up_screen_runs WHERE trade_date = ?",
                [trade_date],
            )
            self._connection.execute(
                """
                INSERT INTO limit_up_screen_runs (
                    trade_date, status, winner_code, winner_name,
                    first_limit_count, pick_count, error_summary, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    trade_date,
                    status.value,
                    winner_code,
                    winner_name,
                    first_limit_count,
                    pick_count,
                    stored_error,
                    _utc_now(),
                ],
            )
            if persist_details and result is not None:
                industries = {
                    industry.industry_code: industry
                    for _first_limit, industry in result.first_limits
                }
                if result.winner is not None:
                    industries.setdefault(result.winner.industry_code, result.winner)
                for industry in industries.values():
                    self._connection.execute(
                        """
                        INSERT INTO limit_up_screen_industries (
                            trade_date, industry_code, industry_name,
                            first_limit_count, shenzhen_constituent_count, ratio
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [
                            trade_date,
                            industry.industry_code,
                            industry.industry_name,
                            industry.first_limit_count,
                            industry.shenzhen_constituent_count,
                            industry.ratio,
                        ],
                    )
                for first_limit, industry in result.first_limits:
                    self._connection.execute(
                        """
                        INSERT INTO limit_up_screen_first_limits (
                            trade_date, code, industry_code, close, limit_price, gain
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [
                            trade_date,
                            first_limit.code,
                            industry.industry_code,
                            first_limit.close,
                            first_limit.limit_price,
                            first_limit.gain,
                        ],
                    )
                for pick in result.picks:
                    self._connection.execute(
                        """
                        INSERT INTO limit_up_screen_picks (
                            trade_date, rank, code, name, close, gain
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [
                            trade_date,
                            pick.rank,
                            pick.code,
                            pick.name,
                            pick.close,
                            pick.gain,
                        ],
                    )

    def get_limit_up_screen_run(self, trade_date: date) -> tuple[str, str | None] | None:
        """Return ``(status, error_summary)`` for a trade date, or ``None``."""

        with self._lock:
            self._require_open()
            row = self._connection.execute(
                """
                SELECT status, error_summary
                FROM limit_up_screen_runs
                WHERE trade_date = ?
                """,
                [trade_date],
            ).fetchone()
        if row is None:
            return None
        return (row[0], row[1])

    def mark_dingtalk_notification(self, trade_date: date, status: str) -> None:
        """Insert or replace one day's outbound notification state."""

        if status not in {"pending", "sent", "failed"}:
            raise ValueError("notification status is unsupported")
        with self._lock:
            self._require_open()
            self._connection.execute(
                """
                INSERT INTO dingtalk_notifications (
                    trade_date, status, attempts, updated_at, ever_sent
                )
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT (trade_date) DO UPDATE SET
                    status = excluded.status,
                    attempts = dingtalk_notifications.attempts + 1,
                    updated_at = excluded.updated_at,
                    ever_sent = dingtalk_notifications.ever_sent OR excluded.ever_sent
                """,
                [trade_date, status, _utc_now(), status == "sent"],
            )

    def get_dingtalk_notification(self, trade_date: date) -> str | None:
        """Return the notification status for ``trade_date``, or ``None``."""

        with self._lock:
            self._require_open()
            row = self._connection.execute(
                "SELECT status FROM dingtalk_notifications WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
        if row is None:
            return None
        return str(row[0])

    def dingtalk_notification_was_sent(self, trade_date: date) -> bool:
        """Return whether this trade date has ever been delivered."""

        with self._lock:
            self._require_open()
            row = self._connection.execute(
                "SELECT ever_sent FROM dingtalk_notifications WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
        return bool(row and row[0])

    def get_limit_up_screen_snapshot(
        self, trade_date: date
    ) -> tuple[ScreenRunStatus, ScreenResult | None] | None:
        """Rebuild one stored screen so a failed notification can be resent."""

        with self._lock:
            self._require_open()
            run = self._connection.execute(
                """
                SELECT status, winner_code, winner_name, first_limit_count, pick_count
                FROM limit_up_screen_runs
                WHERE trade_date = ?
                """,
                [trade_date],
            ).fetchone()
            if run is None:
                return None
            status = ScreenRunStatus(run[0])
            if status not in (ScreenRunStatus.SUCCEEDED, ScreenRunStatus.INCOMPLETE):
                return (status, None)
            industry_rows = self._connection.execute(
                """
                SELECT industry_code, industry_name, first_limit_count,
                       shenzhen_constituent_count, ratio
                FROM limit_up_screen_industries
                WHERE trade_date = ?
                """,
                [trade_date],
            ).fetchall()
            first_rows = self._connection.execute(
                """
                SELECT code, industry_code, close, limit_price, gain
                FROM limit_up_screen_first_limits
                WHERE trade_date = ?
                """,
                [trade_date],
            ).fetchall()
            pick_rows = self._connection.execute(
                """
                SELECT rank, code, name, close, gain
                FROM limit_up_screen_picks
                WHERE trade_date = ?
                ORDER BY rank
                """,
                [trade_date],
            ).fetchall()
        industries = {
            row[0]: IndustryRank(row[0], row[1], int(row[2]), int(row[3]), float(row[4]))
            for row in industry_rows
        }
        winner = industries.get(run[1]) if run[1] is not None else None
        first_limits = tuple(
            (
                FirstLimit(row[0], float(row[2]), float(row[3]), float(row[4])),
                industries[row[1]],
            )
            for row in first_rows
            if row[1] in industries
        )
        picks = tuple(
            Pick(row[1], row[2], float(row[3]), float(row[4]), int(row[0])) for row in pick_rows
        )
        return (
            status,
            ScreenResult(winner=winner, first_limits=first_limits, picks=picks, status=status.value),
        )

    def list_unsent_dingtalk_notifications(self) -> tuple[date, ...]:
        """Return trade dates whose notification is still pending or failed."""

        with self._lock:
            self._require_open()
            rows = self._connection.execute(
                """
                SELECT trade_date
                FROM dingtalk_notifications
                WHERE status IN ('pending', 'failed')
                ORDER BY trade_date
                """
            ).fetchall()
        return tuple(row[0] for row in rows)

    def get_limit_up_screen_first_limit_count(self, trade_date: date) -> int | None:
        """Return the stored distinct first-limit stock count, or ``None``."""

        with self._lock:
            self._require_open()
            row = self._connection.execute(
                """
                SELECT first_limit_count
                FROM limit_up_screen_runs
                WHERE trade_date = ?
                """,
                [trade_date],
            ).fetchone()
        if row is None or row[0] is None:
            return None
        return int(row[0])

    def count_limit_up_screen_rows(self, trade_date: date) -> dict[str, int]:
        """Return detail-row counts for industries, first limits, and picks."""

        with self._lock:
            self._require_open()
            industries = self._connection.execute(
                "SELECT COUNT(*) FROM limit_up_screen_industries WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
            first_limits = self._connection.execute(
                "SELECT COUNT(*) FROM limit_up_screen_first_limits WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
            picks = self._connection.execute(
                "SELECT COUNT(*) FROM limit_up_screen_picks WHERE trade_date = ?",
                [trade_date],
            ).fetchone()
        return {
            "industries": int(industries[0]) if industries is not None else 0,
            "first_limits": int(first_limits[0]) if first_limits is not None else 0,
            "picks": int(picks[0]) if picks is not None else 0,
        }

    def create_job(self, request: CollectionRequest) -> CollectionJob:
        """Persist a pending job with a UUID identifier."""

        now = _utc_now()
        job = CollectionJob(
            id=str(uuid4()),
            request=request,
            status=JobStatus.PENDING,
            total_batches=0,
            completed_batches=0,
            stored_rows=0,
            created_at=now,
            started_at=None,
            finished_at=None,
            error_summary=None,
        )
        with self._lock:
            self._require_open()
            self._connection.execute(
                """
                INSERT INTO collection_jobs (
                    id, request_json, status, total_batches, completed_batches, stored_rows,
                    created_at, started_at, finished_at, error_summary
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    job.id,
                    request.to_json(),
                    job.status.value,
                    job.total_batches,
                    job.completed_batches,
                    job.stored_rows,
                    job.created_at,
                    None,
                    None,
                    None,
                ],
            )
        return job

    def claim_next_job(self) -> CollectionJob | None:
        """Atomically claim the oldest pending job, if one exists."""

        with self._transaction():
            row = self._connection.execute(
                """
                SELECT id FROM collection_jobs
                WHERE status = ?
                ORDER BY created_at ASC, id ASC
                LIMIT 1
                """,
                [JobStatus.PENDING.value],
            ).fetchone()
            if row is None:
                return None
            job_id = row[0]
            now = _utc_now()
            changed = self._connection.execute(
                """
                UPDATE collection_jobs
                SET status = ?, started_at = ?
                WHERE id = ? AND status = ?
                RETURNING id
                """,
                [JobStatus.RUNNING.value, now, job_id, JobStatus.PENDING.value],
            ).fetchone()
            if changed is None:
                return None
            return self._get_job(job_id)

    def set_progress(
        self,
        job_id: str,
        *,
        completed_batches: int,
        stored_rows: int,
        total_batches: int | None = None,
    ) -> CollectionJob:
        """Store non-negative running-job progress counters."""

        if (
            completed_batches < 0
            or stored_rows < 0
            or (total_batches is not None and total_batches < 0)
        ):
            raise ValueError("Collection job progress cannot be negative")
        with self._transaction():
            changed = self._connection.execute(
                """
                UPDATE collection_jobs
                SET total_batches = COALESCE(?, total_batches),
                    completed_batches = ?,
                    stored_rows = ?
                WHERE id = ? AND status = ?
                RETURNING id
                """,
                [total_batches, completed_batches, stored_rows, job_id, JobStatus.RUNNING.value],
            ).fetchone()
            if changed is None:
                raise ValueError("Collection job is not running")
            job = self._get_job(job_id)
            assert job is not None
            return job

    def succeed_job(self, job_id: str) -> CollectionJob:
        """Mark a running job successfully completed."""

        return self._finish_job(job_id, JobStatus.SUCCEEDED, None)

    def fail_job(self, job_id: str, error_type: str) -> CollectionJob:
        """Mark a running job failed without persisting exception details."""

        return self._finish_job(job_id, JobStatus.FAILED, _generic_error_summary(error_type))

    def interrupt_running_jobs(self) -> int:
        """Mark jobs left running by a previous process as interrupted."""

        with self._transaction():
            rows = self._connection.execute(
                """
                UPDATE collection_jobs
                SET status = ?, finished_at = ?
                WHERE status = ?
                RETURNING id
                """,
                [JobStatus.INTERRUPTED.value, _utc_now(), JobStatus.RUNNING.value],
            ).fetchall()
            return len(rows)

    def get_job(self, job_id: str) -> CollectionJob | None:
        """Return a job by ID, or ``None`` when it is absent."""

        with self._lock:
            self._require_open()
            return self._get_job(job_id)

    def query_klines(
        self,
        *,
        codes: tuple[str, ...],
        begin_date: date,
        end_date: date,
        period: str,
        limit: int,
    ) -> list[KlineRow]:
        """Read stored K-lines using bound user values and an internal Parquet path."""

        if not codes:
            return []
        if any(not isinstance(code, str) for code in codes):
            raise ValueError("K-line codes must be strings")
        requested_codes = tuple(dict.fromkeys(codes))
        if end_date < begin_date:
            raise ValueError("K-line end date must not precede begin date")
        if limit < 1:
            raise ValueError("K-line limit must be positive")
        try:
            selected_period = KlinePeriod(period).value
        except ValueError as error:
            raise ValueError("K-line period is unsupported") from error
        if not any(self._parquet_root.glob("period=*/trade_date=*/data.parquet")):
            return []

        code_values = ", ".join("(?)" for _ in requested_codes)
        sql = f"""
            WITH requested_codes(code) AS (VALUES {code_values})
            SELECT source.code, source.kline_time, source.open, source.high, source.low,
                   source.close, source.volume, source.amount, source.period
            FROM read_parquet({self._parquet_glob_sql}, hive_partitioning = true, union_by_name = true)
                 AS source
            JOIN requested_codes USING (code)
            WHERE source.kline_time >= ?
              AND source.kline_time <= ?
              AND source.period = ?
            ORDER BY source.kline_time ASC, source.code ASC
            LIMIT ?
        """
        parameters: list[object] = [
            *requested_codes,
            begin_date,
            datetime.combine(end_date, time.max),
            selected_period,
            limit,
        ]
        with self._lock:
            self._require_open()
            records = self._connection.execute(sql, parameters).fetchall()
        return [
            KlineRow(
                code=record[0],
                kline_time=record[1],
                open=record[2],
                high=record[3],
                low=record[4],
                close=record[5],
                volume=record[6],
                amount=record[7],
                period=record[8],
            )
            for record in records
        ]

    def _finish_job(
        self, job_id: str, status: JobStatus, error_summary: str | None
    ) -> CollectionJob:
        with self._transaction():
            changed = self._connection.execute(
                """
                UPDATE collection_jobs
                SET status = ?, finished_at = ?, error_summary = ?
                WHERE id = ? AND status = ?
                RETURNING id
                """,
                [status.value, _utc_now(), error_summary, job_id, JobStatus.RUNNING.value],
            ).fetchone()
            if changed is None:
                raise ValueError("Collection job is not running")
            job = self._get_job(job_id)
            assert job is not None
            return job

    def _get_job(self, job_id: str) -> CollectionJob | None:
        row = self._connection.execute(
            """
            SELECT id, request_json, status, total_batches, completed_batches, stored_rows,
                   created_at, started_at, finished_at, error_summary
            FROM collection_jobs
            WHERE id = ?
            """,
            [job_id],
        ).fetchone()
        if row is None:
            return None
        return CollectionJob(
            id=row[0],
            request=CollectionRequest.from_json(row[1]),
            status=JobStatus(row[2]),
            total_batches=row[3],
            completed_batches=row[4],
            stored_rows=row[5],
            created_at=_as_utc(row[6]),
            started_at=_as_utc(row[7]) if row[7] is not None else None,
            finished_at=_as_utc(row[8]) if row[8] is not None else None,
            error_summary=row[9],
        )

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        with self._lock:
            self._require_open()
            self._connection.execute("BEGIN TRANSACTION")
            try:
                yield
            except BaseException:
                self._connection.execute("ROLLBACK")
                raise
            else:
                self._connection.execute("COMMIT")

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeError("DuckDbRepository is closed")


def _sql_string_literal(value: str) -> str:
    """Return an escaped SQL literal for a repository-owned file glob."""

    return "'" + value.replace("'", "''") + "'"


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _generic_error_summary(error_type: str) -> str:
    """Keep only a safe exception class name, never exception text or secrets."""

    if _ERROR_TYPE.fullmatch(error_type):
        return f"{error_type}: {_GENERIC_FAILURE}"[:500]
    return _GENERIC_FAILURE
