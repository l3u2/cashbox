# AmazingData Collection Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the completed AmazingData gateway with idempotent Parquet storage, DuckDB querying, persistent collection jobs, a serialized worker, and opt-in scheduled K-line collection.

**Architecture:** Keep collection inside the existing modular monolith. API and scheduler only enqueue jobs in DuckDB; one background worker claims jobs, fetches SDK K-lines through the existing serialized executor, and atomically upserts daily Parquet partitions. Stored-data queries use DuckDB with bound parameters and internal SQL whitelists.

**Tech Stack:** Python 3.11, FastAPI, pandas, PyArrow, DuckDB, APScheduler 3.x, pytest, AmazingData gateway interfaces from Phase 1.

**Spec:** `docs/superpowers/specs/2026-09-19-amazingdata-fastapi-platform-design.md`

## Global Constraints

- Complete `docs/superpowers/plans/2026-09-19-amazingdata-gateway.md` first.
- Run on Windows with one FastAPI process and one SDK executor.
- Store SDK cache separately under `data/sdk_cache` and platform K-lines under `data/parquet/klines`.
- Partition K-lines by `period` and `trade_date`; deduplicate by `code + kline_time + period`.
- Write a same-directory temporary Parquet file and use `os.replace` only after successful validation.
- Keep scheduling disabled until explicitly enabled in `config/collection.toml`.
- Never automatically retry jobs left running by a process crash; mark them `interrupted` on startup.
- Use DuckDB bound parameters for values and internal whitelists for SQL identifiers and Parquet paths.
- Do not run real account, repository, or network tests in the default suite.
- Every executable script or module must document its exact directly runnable command.

## Planned File Map

- `src/amazingdata_service/storage/parquet.py`: atomic partition upsert.
- `src/amazingdata_service/storage/duckdb.py`: K-line reads and persistent job records.
- `src/amazingdata_service/jobs/models.py`: collection request and job state types.
- `src/amazingdata_service/jobs/worker.py`: sequential claim/fetch/write loop.
- `src/amazingdata_service/jobs/scheduler.py`: opt-in APScheduler enqueueing.
- `src/amazingdata_service/application/collection.py`: collection and stored-query use cases.
- `src/amazingdata_service/api/collection.py`: create/status/query routes.
- `config/collection.example.toml`: complete scheduler and fixed-subscription example.
- `tests/integration/`: temporary DuckDB and Parquet end-to-end coverage.

---

### Task 1: Implement Atomic, Idempotent Parquet K-Line Storage

**Files:**
- Modify: `pyproject.toml`
- Create: `src/amazingdata_service/storage/__init__.py`
- Create: `src/amazingdata_service/storage/parquet.py`
- Create: `tests/integration/storage/test_parquet_store.py`

**Interfaces:**
- Consumes: `KlineRow` from the gateway plan.
- Produces: `WriteResult(partitions: int, inserted_rows: int, total_rows: int)`.
- Produces: `ParquetKlineStore(root: Path)` with `upsert(rows: Sequence[KlineRow]) -> WriteResult`.

- [ ] **Step 1: Add PyArrow and DuckDB dependencies**

Add to project dependencies:

```toml
"pyarrow>=18,<23",
"duckdb>=1.3,<2",
```

Run: `.\.venv\Scripts\python.exe -m pip install -e ".[dev]"`

- [ ] **Step 2: Write failing idempotency and atomicity tests**

```python
def test_upsert_is_idempotent_and_replaces_duplicate_key(tmp_path: Path) -> None:
    store = ParquetKlineStore(tmp_path)
    first = row(code="600000.SH", when="2026-09-18T15:00:00", close=10)
    corrected = row(code="600000.SH", when="2026-09-18T15:00:00", close=11)
    store.upsert([first])
    result = store.upsert([corrected])
    table = pq.read_table(
        tmp_path / "period=day" / "trade_date=2026-09-18" / "data.parquet"
    ).to_pandas()
    assert len(table) == 1
    assert table.iloc[0]["close"] == 11
    assert result.total_rows == 1


def test_failed_write_keeps_existing_partition(tmp_path: Path, monkeypatch) -> None:
    store = ParquetKlineStore(tmp_path)
    store.upsert([row(close=10)])
    monkeypatch.setattr(parquet_module, "write_table", raise_disk_error)
    with pytest.raises(StorageWriteError):
        store.upsert([row(close=11)])
    assert read_close(tmp_path) == 10
```

- [ ] **Step 3: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_parquet_store.py -q`

Expected: FAIL because `ParquetKlineStore` is absent.

- [ ] **Step 4: Implement partitioned merge, deduplication, validation, and replace**

Group rows by `(period, kline_time.date())`. For each partition, read the existing file when present, concatenate old and new rows, keep the last row for duplicate `(code, kline_time, period)`, sort by `(kline_time, code)`, write `data.<uuid>.tmp.parquet`, read its schema and row count back, then call `os.replace(temp_path, final_path)`. Delete only the temporary file on exceptions.

Reject periods outside an internal enum and build paths from enum values and ISO dates only.

- [ ] **Step 5: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_parquet_store.py -q`

Expected: idempotency, corrected-value, split-partition, and failed-write tests pass.

- [ ] **Step 6: Commit Parquet storage**

```powershell
git add pyproject.toml src/amazingdata_service/storage tests/integration/storage
git commit -m "feat: add atomic Parquet K-line storage"
```

---

### Task 2: Add DuckDB Job Persistence and Stored K-Line Queries

**Files:**
- Create: `src/amazingdata_service/jobs/__init__.py`
- Create: `src/amazingdata_service/jobs/models.py`
- Create: `src/amazingdata_service/storage/duckdb.py`
- Create: `tests/integration/storage/test_duckdb_repository.py`

**Interfaces:**
- Produces: `JobStatus` enum values `pending`, `running`, `succeeded`, `failed`, `interrupted`.
- Produces: `CollectionJob` with ID, request JSON, status, progress counts, timestamps, and masked error summary.
- Produces: `DuckDbRepository(database_path: Path, parquet_root: Path)` methods `initialize`, `create_job`, `claim_next_job`, `set_progress`, `succeed_job`, `fail_job`, `interrupt_running_jobs`, `get_job`, and `query_klines`.

- [ ] **Step 1: Write failing job-transition tests**

```python
def test_claim_is_fifo_and_atomic(repository) -> None:
    first = repository.create_job(request(codes=["600000.SH"]))
    repository.create_job(request(codes=["000001.SZ"]))
    claimed = repository.claim_next_job()
    assert claimed.id == first.id
    assert claimed.status is JobStatus.RUNNING


def test_startup_marks_only_running_jobs_interrupted(repository) -> None:
    running = repository.create_job(request())
    repository.claim_next_job()
    pending = repository.create_job(request())
    assert repository.interrupt_running_jobs() == 1
    assert repository.get_job(running.id).status is JobStatus.INTERRUPTED
    assert repository.get_job(pending.id).status is JobStatus.PENDING
```

- [ ] **Step 2: Write a failing bound-parameter K-line query test**

```python
def test_query_klines_filters_codes_and_dates(repository, populated_parquet) -> None:
    rows = repository.query_klines(
        codes=("600000.SH",),
        begin_date=date(2026, 9, 18),
        end_date=date(2026, 9, 18),
        period="day",
        limit=100,
    )
    assert {row.code for row in rows} == {"600000.SH"}
```

- [ ] **Step 3: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_duckdb_repository.py -q`

Expected: FAIL because models and repository are absent.

- [ ] **Step 4: Implement schema initialization and transactional state changes**

Create a `collection_jobs` table with a UUID text primary key, request JSON, constrained status, integer progress fields, UTC timestamps, and an error summary capped at 500 characters. Guard one DuckDB connection with a `threading.RLock` and wrap claim/update operations in transactions.

For K-line reads, use DuckDB `read_parquet(..., hive_partitioning=true, union_by_name=true)`, bind dates/codes/limit as values, and accept only period enum values. If no Parquet files exist, return an empty list instead of leaking a DuckDB file error.

- [ ] **Step 5: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_duckdb_repository.py -q`

Expected: job persistence, interruption recovery, and stored query tests pass.

- [ ] **Step 6: Commit DuckDB persistence and query support**

```powershell
git add src/amazingdata_service/jobs src/amazingdata_service/storage tests/integration/storage
git commit -m "feat: persist collection jobs and query K-lines with DuckDB"
```

---

### Task 3: Implement the Sequential Collection Worker

**Files:**
- Create: `src/amazingdata_service/jobs/worker.py`
- Create: `src/amazingdata_service/application/collection.py`
- Create: `tests/unit/jobs/test_worker.py`

**Interfaces:**
- Consumes: `SerializedSdkExecutor`, `DuckDbRepository`, `ParquetKlineStore`, and `KlineQuery`.
- Produces: `CollectionRequest(codes, begin_date, end_date, period, batch_size)`.
- Produces: `CollectionService.create_kline_job(request) -> CollectionJob` and `get_job(job_id) -> CollectionJob | None`.
- Produces: `CollectionWorker.start()`, `stop(timeout_seconds: float)`, and `run_once() -> bool`.

- [ ] **Step 1: Write failing successful-job and batching tests**

```python
@pytest.mark.asyncio
async def test_worker_batches_fetches_updates_progress_and_succeeds(dependencies) -> None:
    job = dependencies.repository.create_job(request(codes=("A.SH", "B.SH", "C.SH"), batch_size=2))
    worker = CollectionWorker(**dependencies.as_kwargs())
    assert await worker.run_once() is True
    assert dependencies.gateway.queries == [("A.SH", "B.SH"), ("C.SH",)]
    saved = dependencies.repository.get_job(job.id)
    assert saved.status is JobStatus.SUCCEEDED
    assert saved.completed_batches == 2
```

- [ ] **Step 2: Write a failing error-masking test**

```python
@pytest.mark.asyncio
async def test_worker_masks_credentials_when_job_fails(dependencies) -> None:
    dependencies.gateway.error = RuntimeError("password=secret host=private.example")
    job = dependencies.repository.create_job(request())
    await CollectionWorker(**dependencies.as_kwargs()).run_once()
    saved = dependencies.repository.get_job(job.id)
    assert saved.status is JobStatus.FAILED
    assert "secret" not in saved.error_summary
    assert "private.example" not in saved.error_summary
```

- [ ] **Step 3: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_worker.py -q`

Expected: FAIL because collection service and worker are absent.

- [ ] **Step 4: Implement enqueueing, deterministic batches, and one-job execution**

Validate codes, date range, period, and `1 <= batch_size <= 100` before persistence. `run_once()` atomically claims one job, splits codes in input order, calls the existing SDK executor for each batch, writes returned rows immediately, and updates completed batch and row counts after each successful write.

On exception, store only the exception class plus a generic message selected from the application exception type. Never persist `repr(exception)` from the SDK.

- [ ] **Step 5: Implement the stoppable background loop**

Run the worker loop as one asyncio task in FastAPI lifespan. Use an `asyncio.Event` to wake on new jobs and a configurable idle wait capped at one second. `stop()` stops claiming new work and waits only for the active batch up to the supplied timeout.

- [ ] **Step 6: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_worker.py -q`

Expected: batching, progress, success, failure, masking, and stop tests pass.

- [ ] **Step 7: Commit the collection worker**

```powershell
git add src/amazingdata_service/application/collection.py src/amazingdata_service/jobs tests/unit/jobs
git commit -m "feat: process K-line collection jobs sequentially"
```

---

### Task 4: Expose Collection and Stored K-Line APIs

**Files:**
- Create: `src/amazingdata_service/api/collection.py`
- Modify: `src/amazingdata_service/api/dependencies.py`
- Modify: `src/amazingdata_service/api/health.py`
- Modify: `src/amazingdata_service/main.py`
- Create: `tests/api/test_collection.py`
- Create: `tests/api/test_stored_klines.py`
- Modify: `tests/api/test_readiness.py`

**Interfaces:**
- Consumes: `CollectionService` and `DuckDbRepository`.
- Produces: `POST /api/v1/collections/klines`, `GET /api/v1/collections/{job_id}`, and `GET /api/v1/klines`.
- Extends: `GET /health/ready` with DuckDB and Parquet-directory readiness without exposing filesystem paths.

- [ ] **Step 1: Write failing API tests for enqueue, status, and stored query**

```python
def test_create_collection_returns_202_and_job_id(collection_client) -> None:
    response = collection_client.post("/api/v1/collections/klines", json={
        "codes": ["600000.SH"],
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
        "batch_size": 50,
    })
    assert response.status_code == 202
    assert response.json()["status"] == "pending"
    assert response.json()["job_id"]


def test_stored_query_returns_empty_items_before_collection(collection_client) -> None:
    response = collection_client.get(
        "/api/v1/klines",
        params={"codes": "600000.SH", "begin_date": "2026-09-18", "end_date": "2026-09-18", "period": "day"},
    )
    assert response.status_code == 200
    assert response.json() == {"items": [], "count": 0}
```

- [ ] **Step 2: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_collection.py tests/api/test_stored_klines.py -q`

Expected: FAIL because routes are absent.

- [ ] **Step 3: Implement routes and lifecycle wiring**

Initialize the repository, interrupt stale running jobs, create the store/service/worker, and start the worker during lifespan. Return 404 for unknown job IDs. Cap stored-query responses at a configured maximum and return a stable count/items envelope. Extend readiness with `duckdb` and `parquet` booleans; a storage initialization failure returns readiness 503 while liveness remains 200.

- [ ] **Step 4: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_collection.py tests/api/test_stored_klines.py -q`

Expected: create, inspect, validation, unknown-job, and stored-query tests pass.

- [ ] **Step 5: Commit collection APIs**

```powershell
git add src/amazingdata_service/api src/amazingdata_service/main.py tests/api
git commit -m "feat: expose K-line collection and stored query APIs"
```

---

### Task 5: Add Opt-In Scheduled Collection

**Files:**
- Modify: `pyproject.toml`
- Modify: `src/amazingdata_service/core/config.py`
- Create: `src/amazingdata_service/jobs/scheduler.py`
- Modify: `src/amazingdata_service/main.py`
- Modify: `config/collection.example.toml`
- Create: `tests/unit/jobs/test_scheduler.py`

**Interfaces:**
- Produces: `CollectionConfig.from_toml(path: Path) -> CollectionConfig`, preserving the Phase 1 `RealtimeConfig` under its `realtime` field.
- Produces: `KlineSchedule(enabled: bool, hour: int, minute: int, timezone: str, codes: tuple[str, ...], period: str, lookback_days: int, batch_size: int)`.
- Produces: `CollectionScheduler.start()` and `shutdown()`.

- [ ] **Step 1: Add APScheduler 3.x**

Add `"apscheduler>=3.11,<4"` to project dependencies and reinstall the editable package.

- [ ] **Step 2: Write failing disabled-by-default and enqueue tests**

```python
def test_missing_collection_file_keeps_scheduler_disabled(tmp_path: Path) -> None:
    config = CollectionConfig.from_toml(tmp_path / "missing.toml")
    assert config.schedule.enabled is False


def test_scheduled_callback_enqueues_same_request_as_manual_service(fake_service) -> None:
    schedule = KlineSchedule(
        enabled=True, hour=18, minute=0, timezone="Asia/Shanghai",
        codes=("600000.SH",), period="day", lookback_days=1, batch_size=50,
    )
    scheduler = CollectionScheduler(schedule, fake_service, calendar=fake_calendar())
    scheduler.enqueue_for_date(date(2026, 9, 18))
    assert fake_service.requests[0].begin_date == date(2026, 9, 18)
    assert fake_service.requests[0].end_date == date(2026, 9, 18)
```

- [ ] **Step 3: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_scheduler.py -q`

Expected: FAIL because collection configuration and scheduler are absent.

- [ ] **Step 4: Implement strict TOML loading and opt-in scheduling**

Use standard-library `tomllib`. Unknown keys, an empty enabled code list, invalid periods, non-positive lookback, and non-`Asia/Shanghai` timezones must fail startup with a configuration error. A missing file behaves as disabled.

Use `AsyncIOScheduler` with one cron trigger and `max_instances=1`, `coalesce=True`, and `misfire_grace_time=1800`. The callback computes the configured trading-date window through the existing calendar service and enqueues a normal collection request; it never calls the SDK itself.

- [ ] **Step 5: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_scheduler.py -q`

Expected: disabled, validation, enqueue, coalescing configuration, and shutdown tests pass.

- [ ] **Step 6: Commit scheduled collection**

```powershell
git add pyproject.toml config src/amazingdata_service tests/unit/jobs
git commit -m "feat: schedule opt-in K-line collection"
```

---

### Task 6: Document and Verify the Complete Local Platform

**Files:**
- Modify: `README.md`
- Modify: `.env.example`
- Modify: `config/collection.example.toml`
- Create: `tests/integration/test_collection_flow.py`

**Interfaces:**
- Produces a tested flow: enqueue -> worker fetch -> Parquet upsert -> DuckDB query -> API response.

- [ ] **Step 1: Write the failing end-to-end fake-SDK flow test**

```python
def test_collection_flow_persists_and_serves_klines(platform_client, worker) -> None:
    created = platform_client.post("/api/v1/collections/klines", json={
        "codes": ["600000.SH"],
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
        "batch_size": 50,
    }).json()
    asyncio.run(worker.run_once())
    status = platform_client.get(f"/api/v1/collections/{created['job_id']}").json()
    stored = platform_client.get("/api/v1/klines", params={
        "codes": "600000.SH", "begin_date": "2026-09-18",
        "end_date": "2026-09-18", "period": "day",
    }).json()
    assert status["status"] == "succeeded"
    assert stored["count"] == 1
```

- [ ] **Step 2: Run the end-to-end test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/test_collection_flow.py -q`

Expected: FAIL until all lifespan dependencies are wired consistently.

- [ ] **Step 3: Complete lifecycle wiring and update operator documentation**

README must document data directories, task states, manual collection through Swagger/curl, stored queries, scheduler enablement, rerun idempotency, the 500 GB SDK cache guidance from the manual, backup considerations, and the timeout-degraded restart procedure. Include exact Windows commands and keep all credentials as named placeholders.

- [ ] **Step 4: Run the end-to-end test and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/test_collection_flow.py -q`

Expected: the complete fake-SDK collection flow passes.

- [ ] **Step 5: Run final automated verification**

Run: `.\.venv\Scripts\python.exe -m pytest -q`

Expected: all non-live tests pass; no real SDK network method is invoked.

Run: `.\.venv\Scripts\python.exe -m ruff check src tests`

Expected: no findings.

Run: `.\.venv\Scripts\python.exe -m amazingdata_service --help`

Expected: exit 0 and list `serve`.

Run: `git diff --check`

Expected: no whitespace errors.

- [ ] **Step 6: Start the local service and perform HTTP smoke checks**

Run: `.\.venv\Scripts\python.exe -m amazingdata_service serve`

In another terminal run:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-WebRequest http://127.0.0.1:8000/docs -UseBasicParsing
```

Expected: liveness returns `status=ok`; OpenAPI documentation returns HTTP 200. Without `.env` credentials, readiness returns HTTP 503 with a masked structured error while liveness remains 200.

- [ ] **Step 7: Perform final secret and artifact inspection**

Run: `git status --short`

Run: `git grep -n -E "(password=|101\\.|140\\.|211500)" -- ':!docs/superpowers/plans/*' ':!docs/superpowers/specs/*'`

Expected: `.env`, private wheels, SDK cache, DuckDB, Parquet, the supplied PDF, account identifiers, and endpoint addresses are absent from tracked changes.

- [ ] **Step 8: Commit the completed collection platform**

```powershell
git add README.md .env.example config src tests pyproject.toml
git commit -m "docs: complete AmazingData collection platform operations"
```
