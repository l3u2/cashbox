# Shenzhen First-Limit Screen Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** After each Shenzhen trading day closes, find first-time limit-up stocks, rank their level-2 industries, and save two or three non-limit stocks from the winning industry that rose more than 5%.

**Architecture:** Add an independent APScheduler job to the existing one-process gateway. The job reuses the logged-in serialized SDK executor, calculates the screen in pure functions, and atomically replaces that day's four DuckDB result tables. It does not enqueue K-line collection jobs or add an HTTP route.

**Tech Stack:** Python 3.11, APScheduler 3.x, DuckDB, pytest, the existing AmazingData gateway and serialized SDK executor.

**Spec:** `docs/superpowers/specs/2026-09-30-sz-first-limit-up-screen-design.md`

## Global Constraints

- Run inside the existing FastAPI process and reuse its SDK login. Do not start a second process.
- Trigger at 16:10 `Asia/Shanghai`; use the SDK Shenzhen calendar (`market="SZ"`, `data_type="str"`).
- Screen only `.SZ` A-shares, including ChiNext. Exclude suspended, ST, and zero-volume stocks from both first-limit detection and picks.
- A first limit requires today's close, rounded to fen, to reach today's limit price, while the previous close did not reach the previous limit price. Missing or non-positive previous close excludes the stock.
- Count one stock once in every current level-2 industry membership. Ties use Shenzhen constituent ratio, including suspended and ST names, then industry name.
- Picks come from all current constituents of the winning industry, including Shanghai names. They must gain more than 5%, not be limit-up, and not be suspended or ST. Keep at most three, highest gain first.
- Fewer than two picks is `incomplete` and must not automatically rerun. Any source-data failure discards the in-memory result and writes only `failed`.
- SDK calls go through `SerializedSdkExecutor`, in batches of at most 100 codes.
- Industry calls in AmazingData 1.1.9 expose `local_path` and `is_local`, not a date window. Pass `is_local=False` and the absolute `data/sdk_cache` path. Do not add an HDF5-free date-window path unless the installed signature grows those parameters.
- Logs contain trade date, status, industry counts, and selected codes only.
- Default tests clear inherited `AMAZINGDATA_*` values and never import the private SDK or open a network connection.
- This version has no HTTP API, concept data, order placement, or separate database.

## Planned File Map

- `src/amazingdata_service/application/limit_up_screen.py`: pure input records, rounding, first-limit detection, ranking, and pick selection.
- `src/amazingdata_service/jobs/limit_up_screen.py`: SDK loading, batching, orchestration, logging, and run lifecycle.
- `src/amazingdata_service/jobs/limit_up_scheduler.py`: one cron job plus startup catch-up.
- `src/amazingdata_service/storage/duckdb.py`: four screen tables and one transactional replace method.
- `src/amazingdata_service/sdk/ports.py`: narrow source-data contracts.
- `src/amazingdata_service/sdk/real.py`: real SDK normalization for status, industries, constituents, and names.
- `src/amazingdata_service/core/config.py`: strict `[limit_up_screen]` parsing.
- `config/collection.example.toml`: disabled example table.
- `README.md`: operator timing, cache path, and failure behavior.

---

### Task 1: Add Pure First-Limit and Ranking Rules

**Files:**
- Create: `src/amazingdata_service/application/limit_up_screen.py`
- Test: `tests/unit/application/test_limit_up_screen.py`

**Interfaces:**
- Consumes: nothing from later tasks.
- Produces: `StockDay(code: str, name: str | None, trade_date: date, close: float | None, preclose: float | None, volume: int | None, limit_price: float | None, is_st: bool, is_suspended: bool)`.
- Produces: `IndustryMembership(industry_code: str, industry_name: str, code: str, in_date: date, out_date: date | None)`.
- Produces: `FirstLimit(code: str, close: float, limit_price: float, gain: float)`.
- Produces: `IndustryRank(industry_code: str, industry_name: str, first_limit_count: int, shenzhen_constituent_count: int, ratio: float)`.
- Produces: `Pick(code: str, name: str | None, close: float, gain: float, rank: int)`.
- Produces: `ScreenResult(winner: IndustryRank | None, first_limits: tuple[tuple[FirstLimit, IndustryRank], ...], picks: tuple[Pick, ...], status: str)`.
- Produces: `find_first_limits(today: Sequence[StockDay], previous: Sequence[StockDay]) -> tuple[FirstLimit, ...]`.
- Produces: `rank_industries(first_limits: Sequence[FirstLimit], memberships: Sequence[IndustryMembership], trade_date: date) -> tuple[IndustryRank, ...]`.
- Produces: `select_picks(candidates: Sequence[StockDay], limit: int = 3) -> tuple[Pick, ...]`.
- Produces: `build_screen(today: Sequence[StockDay], previous: Sequence[StockDay], memberships: Sequence[IndustryMembership], trade_date: date) -> ScreenResult`.

- [ ] **Step 1: Write failing rule tests**

```python
from datetime import date

from amazingdata_service.application.limit_up_screen import (
    IndustryMembership,
    StockDay,
    build_screen,
)


def _day(code: str, close: float, preclose: float, limit_price: float, **kwargs) -> StockDay:
    values = {
        "name": code,
        "trade_date": date(2026, 9, 30),
        "volume": 100,
        "is_st": False,
        "is_suspended": False,
    }
    values.update(kwargs)
    return StockDay(code, close=close, preclose=preclose, limit_price=limit_price, **values)


def test_rounds_to_fen_and_requires_a_prior_non_limit_close() -> None:
    today = (
        _day("000001.SZ", 11.005, 10, 11),
        _day("000002.SZ", 10.99, 10, 11),
        _day("000003.SZ", 12, 11, 12),
    )
    previous = (
        _day("000001.SZ", 10, 9, 10, trade_date=date(2026, 9, 29)),
        _day("000002.SZ", 10, 9, 10, trade_date=date(2026, 9, 29)),
        _day("000003.SZ", 11, 10, 11, trade_date=date(2026, 9, 29)),
    )

    result = build_screen(today, previous, (), date(2026, 9, 30))

    assert [item.code for item, _industry in result.first_limits] == ["000001.SZ"]


def test_excludes_suspended_st_zero_volume_and_missing_previous_data() -> None:
    today = (
        _day("000001.SZ", 11, 10, 11, is_suspended=True),
        _day("000002.SZ", 11, 10, 11, is_st=True),
        _day("000003.SZ", 11, 10, 11, volume=0),
        _day("000004.SZ", 11, 10, 11),
    )
    previous = (_day("000001.SZ", 10, 9, 10, trade_date=date(2026, 9, 29)),)

    result = build_screen(today, previous, (), date(2026, 9, 30))

    assert result.first_limits == ()


def test_counts_one_stock_in_every_current_level_two_industry() -> None:
    memberships = (
        IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "000009.SZ", date(2020, 1, 1), date(2026, 9, 30)),
    )
    result = build_screen(
        (_day("000001.SZ", 11, 10, 11),),
        (_day("000001.SZ", 10, 9, 10, trade_date=date(2026, 9, 29)),),
        memberships,
        date(2026, 9, 30),
    )

    assert {item.industry_name for _stock, item in result.first_limits} == {"电池", "电网"}
    assert all(item.first_limit_count == 1 for _stock, item in result.first_limits)


def test_tie_uses_ratio_then_name_and_picks_non_limit_gainers() -> None:
    today = (
        _day("000001.SZ", 11, 10, 11),
        _day("000002.SZ", 11, 10, 11),
        _day("600001.SH", 10.60, 10, 11),
        _day("600002.SH", 10.40, 10, 11),
        _day("600003.SH", 11, 10, 11),
    )
    previous = (
        _day(code, 10, 9, 10, trade_date=date(2026, 9, 29))
        for code in ("000001.SZ", "000002.SZ")
    )
    memberships = (
        IndustryMembership("A", "电池", "000001.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网设备", "000002.SZ", date(2020, 1, 1), None),
        IndustryMembership("B", "电网设备", "000008.SZ", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600001.SH", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600002.SH", date(2020, 1, 1), None),
        IndustryMembership("A", "电池", "600003.SH", date(2020, 1, 1), None),
    )

    result = build_screen(tuple(today), tuple(previous), memberships, date(2026, 9, 30))

    assert result.winner is not None
    assert result.winner.industry_name == "电池"
    assert result.winner.ratio == 1
    assert [item.code for item in result.picks] == ["600001.SH"]
    assert result.status == "incomplete"
```

- [ ] **Step 2: Run the focused test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/application/test_limit_up_screen.py -q`

Expected: FAIL because `amazingdata_service.application.limit_up_screen` does not exist.

- [ ] **Step 3: Implement the pure records and rules**

Round a price with `Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)`. Compare rounded close and rounded limit price. Calculate gain only from a positive `preclose`.

Treat missing volume, volume below 1, suspension, ST, missing previous row, missing previous limit, and missing or non-positive previous close as ineligible. A membership is current when `in_date <= trade_date` and `out_date` is missing or greater than `trade_date`.

Count Shenzhen constituents with `code.endswith(".SZ")`, including suspended and ST rows present in memberships. Sort ranks by `(-first_limit_count, -ratio, industry_name)`. Select eligible candidates whose gain is greater than `0.05` and whose rounded close is below the rounded limit price. Sort picks by `(-gain, code)` and number `rank` from 1. Set status to `incomplete` when fewer than two picks exist, including when no first limit exists; otherwise set `succeeded`.

- [ ] **Step 4: Run the focused test and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/application/test_limit_up_screen.py -q`

Expected: PASS.

- [ ] **Step 5: Commit the pure screen**

```powershell
git add src/amazingdata_service/application/limit_up_screen.py tests/unit/application/test_limit_up_screen.py
git commit -m "feat: add Shenzhen first-limit screening rules"
```

---

### Task 2: Persist One Trading Day Atomically

**Files:**
- Modify: `src/amazingdata_service/storage/duckdb.py`
- Test: `tests/integration/storage/test_limit_up_screen_repository.py`

**Interfaces:**
- Consumes: `ScreenResult`, `IndustryRank`, `FirstLimit`, and `Pick` from Task 1.
- Produces: `ScreenRunStatus` with values `skipped`, `succeeded`, `incomplete`, `failed`.
- Produces: `DuckDbRepository.replace_limit_up_screen(trade_date: date, status: ScreenRunStatus, result: ScreenResult | None, error_summary: str | None) -> None`.
- Produces: `DuckDbRepository.get_limit_up_screen_run(trade_date: date) -> tuple[str, str | None] | None`, returning `(status, error_summary)`.

- [ ] **Step 1: Write failing persistence tests**

```python
from datetime import date
from pathlib import Path

from amazingdata_service.storage.duckdb import DuckDbRepository, ScreenRunStatus


def test_replace_overwrites_details_and_failed_rerun_removes_them(tmp_path: Path) -> None:
    repository = DuckDbRepository(tmp_path / "catalog.duckdb", tmp_path / "parquet")
    repository.initialize()
    trade_date = date(2026, 9, 30)
    repository.replace_limit_up_screen(
        trade_date,
        ScreenRunStatus.SUCCEEDED,
        successful_result(),
        None,
    )

    repository.replace_limit_up_screen(trade_date, ScreenRunStatus.FAILED, None, "Screen failed.")

    assert repository.get_limit_up_screen_run(trade_date) == ("failed", "Screen failed.")
    assert repository.count_limit_up_screen_rows(trade_date) == {
        "industries": 0,
        "first_limits": 0,
        "picks": 0,
    }
    repository.close()
```

Add a second test that writes two industries, one stock in both industries, and one pick, then reads back the exact counts and the saved status. `successful_result()` must build the Task 1 dataclasses locally in this test file.

- [ ] **Step 2: Run the repository test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_limit_up_screen_repository.py -q`

Expected: FAIL because the repository methods do not exist.

- [ ] **Step 3: Add the four tables and transactional replace**

Extend `initialize()` with:

- `limit_up_screen_runs(trade_date DATE PRIMARY KEY, status VARCHAR CHECK status IN ('skipped','succeeded','incomplete','failed'), winner_code VARCHAR, winner_name VARCHAR, first_limit_count BIGINT, pick_count BIGINT, error_summary VARCHAR, finished_at TIMESTAMPTZ)`
- `limit_up_screen_industries(trade_date DATE, industry_code VARCHAR, industry_name VARCHAR, first_limit_count BIGINT, shenzhen_constituent_count BIGINT, ratio DOUBLE, PRIMARY KEY(trade_date, industry_code))`
- `limit_up_screen_first_limits(trade_date DATE, code VARCHAR, industry_code VARCHAR, close DOUBLE, limit_price DOUBLE, gain DOUBLE, PRIMARY KEY(trade_date, code, industry_code))`
- `limit_up_screen_picks(trade_date DATE, rank BIGINT, code VARCHAR, name VARCHAR, close DOUBLE, gain DOUBLE, PRIMARY KEY(trade_date, rank))`

Inside the existing `_transaction()`, delete all four tables for `trade_date`, insert the run row, and insert detail rows only when status is `succeeded` or `incomplete`. Store `Screen failed.` for every failure; do not persist exception text supplied by the caller.

- [ ] **Step 4: Run the repository test and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/integration/storage/test_limit_up_screen_repository.py -q`

Expected: PASS. Existing collection repository tests must remain untouched by this task's queries.

- [ ] **Step 5: Commit screen persistence**

```powershell
git add src/amazingdata_service/storage/duckdb.py tests/integration/storage/test_limit_up_screen_repository.py
git commit -m "feat: persist Shenzhen first-limit screen results"
```

---

### Task 3: Load Screen Inputs Through the SDK Boundary

**Files:**
- Modify: `src/amazingdata_service/sdk/ports.py`
- Modify: `src/amazingdata_service/sdk/real.py`
- Modify: `tests/fakes/amazingdata_module.py`
- Test: `tests/unit/sdk/test_screen_gateway.py`

**Interfaces:**
- Consumes: `StockDay` and `IndustryMembership` from Task 1.
- Produces: `AmazingDataGateway.get_shenzhen_stock_codes() -> tuple[str, ...]`.
- Produces: `AmazingDataGateway.get_stock_days(codes: tuple[str, ...], begin_date: date, end_date: date) -> tuple[StockDay, ...]`.
- Produces: `AmazingDataGateway.get_level2_memberships() -> tuple[IndustryMembership, ...]`.
- Produces: `AmazingDataGateway.get_security_names(codes: tuple[str, ...]) -> dict[str, str]`.

- [ ] **Step 1: Write failing adapter tests against the fake module**

```python
def test_screen_gateway_normalizes_status_industry_and_names(settings_factory, tmp_path) -> None:
    module = FakeAmazingDataModule()
    module.stock_rows = [status_row("000001.SZ", "20260930", 11, 10, 11, volume=100)]
    module.industry_rows = [industry_row("801010.SI", "电池", level=2)]
    module.constituent_rows = [constituent_row("801010.SI", "000001.SZ", "20200101", None)]
    module.name_rows = [name_row("000001.SZ", "平安银行")]
    gateway = RealAmazingDataGateway(settings_factory(), module_loader=lambda: module)

    assert gateway.get_shenzhen_stock_codes() == ("000001.SZ",)
    assert gateway.get_stock_days(("000001.SZ",), date(2026, 9, 29), date(2026, 9, 30))[0].close == 11
    assert gateway.get_level2_memberships()[0].industry_name == "电池"
    assert gateway.get_security_names(("000001.SZ",)) == {"000001.SZ": "平安银行"}
    assert module.industry_local_flags == [False]
```

The fake methods must accept the documented keyword names and record `is_local`. The test must also assert a Shanghai code from the stock universe is removed and a level-1 industry row is removed.

- [ ] **Step 2: Run the adapter test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_screen_gateway.py -q`

Expected: FAIL because the gateway methods are absent.

- [ ] **Step 3: Add the real adapter methods**

Use `BaseData.get_code_list(security_type="EXTRA_STOCK_A")`, then retain codes ending in `.SZ`. For each batch, call `InfoData.get_history_stock_status(code_list, begin_date=YYYYMMDD, end_date=YYYYMMDD)` and `MarketData.query_kline` through the existing K-line normalization. Join rows by code and trade date. Map `IS_ST_SEC == "1"` and `IS_SUSP_SEC == "1"` to true.

For industries, call `get_industry_base_info(local_path=absolute_data_sdk_cache, is_local=False)` and retain `LEVEL_TYPE == 2`. Pass those `INDEX_CODE` values to `get_industry_constituent` with the same cache arguments. Parse `INDATE` and `OUTDATE`; blank or NaN out dates become `None`.

Call `get_stock_basic(code_list)` in batches and map `MARKET_CODE` to `SECURITY_NAME`. A missing name is omitted from the dictionary. Every unexpected SDK exception becomes `SdkUpstreamError("AmazingData request failed")` without retaining the original exception.

- [ ] **Step 4: Run adapter and existing gateway tests**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_screen_gateway.py tests/unit/sdk/test_real_gateway.py -q`

Expected: PASS. The new methods must be optional from the perspective of existing fake gateways used by HTTP tests: screen code checks with `getattr` before calling them, so do not force every old fake to implement them in this task.

- [ ] **Step 5: Commit the SDK screen boundary**

```powershell
git add src/amazingdata_service/sdk/ports.py src/amazingdata_service/sdk/real.py tests/fakes/amazingdata_module.py tests/unit/sdk/test_screen_gateway.py
git commit -m "feat: load first-limit screen inputs from SDK"
```

---

### Task 4: Orchestrate One Catch-Up-Aware Close Job

**Files:**
- Create: `src/amazingdata_service/jobs/limit_up_screen.py`
- Create: `src/amazingdata_service/jobs/limit_up_scheduler.py`
- Modify: `src/amazingdata_service/core/config.py`
- Modify: `config/collection.example.toml`
- Test: `tests/unit/jobs/test_limit_up_screen_job.py`

**Interfaces:**
- Consumes: Task 1 functions, Task 2 repository methods, and Task 3 gateway methods.
- Produces: `LimitUpScreenConfig(enabled: bool, hour: int, minute: int, timezone: str)`.
- Produces: `CollectionConfig.limit_up_screen: LimitUpScreenConfig`.
- Produces: `LimitUpScreenJob.run(trade_date: date) -> str`.
- Produces: `LimitUpScreenScheduler.start() -> None`, `shutdown() -> None`, and `catch_up(now: datetime) -> None`.

- [ ] **Step 1: Write failing job and schedule tests**

```python
def test_non_trading_day_writes_skipped_without_loading_stocks() -> None:
    gateway = ScriptedScreenGateway(calendar=("20260929",))
    job = LimitUpScreenJob(gateway, repository, batch_size=100)

    assert job.run(date(2026, 9, 30)) == "skipped"
    assert gateway.stock_day_calls == 0
    assert repository.get_limit_up_screen_run(date(2026, 9, 30))[0] == "skipped"


def test_source_failure_discards_details_and_catch_up_skips_success() -> None:
    gateway = ScriptedScreenGateway(calendar=("20260930",), fail_after_stock_load=True)
    job = LimitUpScreenJob(gateway, repository, batch_size=100)
    assert job.run(date(2026, 9, 30)) == "failed"
    assert repository.count_limit_up_screen_rows(date(2026, 9, 30))["first_limits"] == 0

    gateway.fail_after_stock_load = False
    repository.replace_limit_up_screen(date(2026, 9, 30), ScreenRunStatus.SUCCEEDED, result, None)
    LimitUpScreenScheduler(config, job, repository, clock=lambda: after_close).catch_up()

    assert gateway.run_count == 1
```

Also cover a two-stock batch boundary at exactly 100 codes, a missing winning-industry quote fetch, an `incomplete` result that blocks catch-up, and a TOML table with the wrong hour being rejected when enabled.

- [ ] **Step 2: Run the job test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_limit_up_screen_job.py -q`

Expected: FAIL because the job and scheduler modules do not exist.

- [ ] **Step 3: Implement config, job, and scheduler**

Add `[limit_up_screen]` to the strict TOML allowlist. Disabled or missing tables return `LimitUpScreenConfig(False, 16, 10, "Asia/Shanghai")`. Enabled tables must contain exactly `enabled`, `hour`, `minute`, and `timezone`, and those values must be `true`, `16`, `10`, and `Asia/Shanghai`.

`LimitUpScreenJob.run` gets the Shenzhen calendar through the gateway. A date absent from that calendar writes `skipped`. Otherwise load `.SZ` codes, batched stock days for today and the previous calendar date, level-2 memberships, and names. Build the pure result. If the winner has constituents whose today row was not loaded, fetch those codes in batches and rebuild once. Then replace the repository rows.

On any `SdkError`, write `failed` and return `failed`. Log only `trade_date`, `status`, industry counts, and pick codes through the existing configured logger.

The scheduler owns one cron job named `limit-up-screen`, with `max_instances=1`, `coalesce=True`, and `misfire_grace_time=1800`. `catch_up` runs only when enabled, local time is at or after the configured minute, today is a Shenzhen trading day, and the stored status is missing or `failed`.

- [ ] **Step 4: Run job and config tests**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/jobs/test_limit_up_screen_job.py tests/unit/jobs/test_scheduler.py -q`

Expected: PASS. Existing K-line schedule tests still reject unknown tables other than the newly allowed screen table.

- [ ] **Step 5: Commit the scheduled job**

```powershell
git add src/amazingdata_service/jobs/limit_up_screen.py src/amazingdata_service/jobs/limit_up_scheduler.py src/amazingdata_service/core/config.py config/collection.example.toml tests/unit/jobs/test_limit_up_screen_job.py
git commit -m "feat: schedule Shenzhen first-limit screening"
```

---

### Task 5: Start and Stop the Job With the Gateway

**Files:**
- Modify: `src/amazingdata_service/main.py`
- Modify: `README.md`
- Test: `tests/api/test_limit_up_screen_lifecycle.py`

**Interfaces:**
- Consumes: `LimitUpScreenJob` and `LimitUpScreenScheduler` from Task 4.
- Produces: `app.state.limit_up_screen_scheduler` when the screen table is enabled and storage initialization succeeds.

- [ ] **Step 1: Write failing lifecycle tests**

```python
async def test_enabled_screen_starts_after_storage_and_stops_before_sdk_logout(tmp_path) -> None:
    app = create_app(settings_for(tmp_path), gateway)
    async with app.router.lifespan_context(app):
        assert app.state.limit_up_screen_scheduler.started is True
        app.state.limit_up_screen_scheduler.catch_up_calls == 1
    assert app.state.limit_up_screen_scheduler.stopped_before_logout is True


async def test_disabled_screen_does_not_create_scheduler(tmp_path) -> None:
    app = create_app(settings_for(tmp_path), gateway)
    async with app.router.lifespan_context(app):
        assert app.state.limit_up_screen_scheduler is None
```

The enabled fixture writes `[limit_up_screen]` with `enabled = true`, `hour = 16`, `minute = 10`, and `timezone = "Asia/Shanghai"`. Use the existing injectable fake gateway and a scheduler spy; do not import AmazingData.

- [ ] **Step 2: Run the lifecycle test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_limit_up_screen_lifecycle.py -q`

Expected: FAIL because application startup never creates the screen scheduler.

- [ ] **Step 3: Wire startup and shutdown**

After the collection worker starts and the SDK connect attempt finishes, create `LimitUpScreenJob` with the gateway, repository, and `settings.max_query_codes`. Create its scheduler only when `collection_config.limit_up_screen.enabled` and the repository exists. Call `start()` and then `catch_up(datetime.now(ZoneInfo("Asia/Shanghai")))`.

In the existing shutdown sequence, stop this scheduler immediately before stopping the collection scheduler. Leave SDK logout and storage shutdown in their current order. Storage initialization failure must leave the screen scheduler unset and must not prevent liveness.

Document in `README.md` that the job is disabled by default, runs at 16:10 on Shenzhen trading days, uses `data/sdk_cache` for the SDK industry cache, overwrites the same trade date, and requires a process restart after SDK timeout degradation.

- [ ] **Step 4: Run lifecycle and full local verification**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_limit_up_screen_lifecycle.py tests/api/test_scheduled_collection_lifecycle.py -q`

Expected: PASS.

Run: `.\.venv\Scripts\python.exe -m pytest -q`

Expected: PASS. The default suite remains marked to skip live tests.

Run: `.\.venv\Scripts\python.exe -m ruff check src tests`

Expected: exit 0.

- [ ] **Step 5: Commit gateway integration**

```powershell
git add src/amazingdata_service/main.py README.md tests/api/test_limit_up_screen_lifecycle.py
git commit -m "feat: run first-limit screen during gateway lifespan"
```
