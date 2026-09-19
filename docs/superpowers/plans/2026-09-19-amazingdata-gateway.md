# AmazingData FastAPI Gateway Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a locally runnable FastAPI gateway for AmazingData login, readiness, securities, calendars, historical K-lines, and fixed-universe real-time WebSocket streaming.

**Architecture:** Use an application factory with dependency-injected SDK ports. The real SDK adapter lazily imports AmazingData and executes all blocking SDK work through one serialized executor; tests use deterministic fakes and never import or connect to the private SDK. A daemon SDK subscription thread hands events to the asyncio WebSocket hub through a bounded queue.

**Tech Stack:** Python 3.11, FastAPI, Uvicorn, Pydantic v2, pydantic-settings, pandas, pytest, pytest-asyncio, HTTPX, Ruff, AmazingData 1.1.9, tgw 1.0.9.2.

**Spec:** `docs/superpowers/specs/2026-09-19-amazingdata-fastapi-platform-design.md`

## Global Constraints

- Run on Windows with `E:\Python311\python.exe`; install project packages into `.venv`.
- Bind the HTTP service to `127.0.0.1` and use exactly one Uvicorn worker.
- Load SDK username, password, and ordered endpoints only from untracked `.env` values.
- Never log credentials, complete endpoint addresses, or bulk market payloads.
- Keep SDK imports lazy so normal tests cannot install certificates or contact external services.
- Serialize all blocking SDK queries; do not call the native extension on the asyncio event-loop thread.
- Limit direct K-line queries to 100 codes and 366 calendar days by default.
- Do not expose `begin_time` or `end_time`; the local AmazingData 1.1.9 `query_kline` signature does not support them.
- Keep the underlying real-time subscription set fixed for the process lifetime.
- Every executable Python module must include its exact directly runnable command in its module docstring.
- Default pytest execution must exclude tests marked `live`.

## Planned File Map

- `pyproject.toml`: package metadata, public dependencies, pytest, coverage, and Ruff configuration.
- `.env.example`: non-secret SDK and service configuration names.
- `config/collection.example.toml`: non-secret fixed real-time subscription configuration.
- `src/amazingdata_service/core/config.py`: validated environment and TOML settings.
- `src/amazingdata_service/core/errors.py`: stable application exceptions and API error payloads.
- `src/amazingdata_service/sdk/ports.py`: SDK-facing protocols and DTOs.
- `src/amazingdata_service/sdk/normalize.py`: DataFrame-to-domain conversion.
- `src/amazingdata_service/sdk/real.py`: lazy AmazingData adapter and ordered endpoint login.
- `src/amazingdata_service/sdk/executor.py`: single-worker blocking-call execution and degraded state.
- `src/amazingdata_service/application/market.py`: query use cases.
- `src/amazingdata_service/application/realtime.py`: bounded real-time hub and fixed subscription runner.
- `src/amazingdata_service/api/dependencies.py`: app-state dependency access.
- `src/amazingdata_service/api/health.py`: liveness and readiness routes.
- `src/amazingdata_service/api/market.py`: securities, calendar, and K-line routes.
- `src/amazingdata_service/api/realtime.py`: WebSocket route.
- `src/amazingdata_service/main.py`: application factory and lifespan.
- `src/amazingdata_service/__main__.py`: documented Windows CLI entry point.
- `tests/`: fake SDK, unit tests, and API integration tests.

---

### Task 1: Bootstrap the Package, Configuration, and Liveness Endpoint

**Files:**
- Create: `pyproject.toml`
- Create: `.env.example`
- Create: `config/collection.example.toml`
- Create: `src/amazingdata_service/__init__.py`
- Create: `src/amazingdata_service/core/__init__.py`
- Create: `src/amazingdata_service/core/config.py`
- Create: `src/amazingdata_service/main.py`
- Create: `src/amazingdata_service/api/__init__.py`
- Create: `src/amazingdata_service/api/health.py`
- Create: `tests/conftest.py`
- Create: `tests/api/test_health.py`

**Interfaces:**
- Produces: `Settings(BaseSettings)`, `create_app(settings: Settings | None = None) -> FastAPI`.
- Produces: `GET /health/live -> {"status": "ok"}`.

- [ ] **Step 1: Write the failing liveness and secure-default configuration tests**

```python
from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app


def test_liveness_does_not_require_sdk_credentials() -> None:
    client = TestClient(create_app(Settings(_env_file=None)))
    response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_service_defaults_to_loopback_and_one_worker() -> None:
    settings = Settings(_env_file=None)
    assert settings.http_host == "127.0.0.1"
    assert settings.http_workers == 1
```

- [ ] **Step 2: Run the focused test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_health.py -q`

Expected: FAIL because `amazingdata_service` does not exist.

- [ ] **Step 3: Add packaging, dependencies, settings, and the minimal application factory**

Use these dependency groups in `pyproject.toml`:

```toml
[project]
name = "amazingdata-service"
version = "0.1.0"
requires-python = ">=3.11,<3.12"
dependencies = [
  "fastapi>=0.116,<1",
  "uvicorn>=0.35,<1",
  "pydantic>=2.11,<3",
  "pydantic-settings>=2.10,<3",
  "pandas>=2.2,<3",
]

[project.optional-dependencies]
dev = [
  "httpx>=0.28,<1",
  "pytest>=8.4,<9",
  "pytest-asyncio>=1.1,<2",
  "ruff>=0.12,<1",
]

[tool.pytest.ini_options]
addopts = "-m 'not live'"
markers = ["live: requires explicit real AmazingData credentials and network access"]
testpaths = ["tests"]

[tool.ruff]
line-length = 100
target-version = "py311"
```

Implement secure defaults in `core/config.py`:

```python
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AMAZINGDATA_", extra="ignore")

    http_host: str = "127.0.0.1"
    http_port: int = 8000
    http_workers: int = 1
    username: str | None = None
    password: str | None = None
    endpoints: str = ""
    sdk_timeout_seconds: float = 30.0
    max_query_codes: int = 100
    max_query_days: int = 366
    collection_config_path: str = "config/collection.toml"
```

Create `/health/live` with an `APIRouter`, include it in `create_app()`, and keep SDK construction out of this task.

- [ ] **Step 4: Install the editable public project dependencies**

Run: `.\.venv\Scripts\python.exe -m pip install -e ".[dev]"`

Expected: installation succeeds without installing or importing AmazingData.

- [ ] **Step 5: Run the focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_health.py -q`

Expected: 2 tests pass.

- [ ] **Step 6: Commit the bootstrap**

```powershell
git add pyproject.toml .env.example config src tests
git commit -m "feat: bootstrap AmazingData FastAPI gateway"
```

---

### Task 2: Define SDK Ports and Normalize K-Line Results

**Files:**
- Create: `src/amazingdata_service/sdk/__init__.py`
- Create: `src/amazingdata_service/sdk/ports.py`
- Create: `src/amazingdata_service/sdk/normalize.py`
- Create: `tests/unit/sdk/test_normalize.py`

**Interfaces:**
- Produces: `Endpoint(host: str, port: int)`, `GatewayStatus(available: bool, logged_in: bool, endpoint_index: int | None, version: str | None, detail: str | None)`.
- Produces: `KlineQuery(codes: tuple[str, ...], begin_date: date, end_date: date, period: str)`.
- Produces: `KlineRow(code: str, kline_time: datetime, open: float, high: float, low: float, close: float, volume: int, amount: float, period: str)`.
- Produces: `AmazingDataGateway` protocol with `connect`, `status`, `get_securities`, `get_calendar`, and `query_klines`.
- Produces: `normalize_kline_frames(frames: Mapping[str, pd.DataFrame], period: str) -> list[KlineRow]`.

- [ ] **Step 1: Write failing normalization tests**

```python
from datetime import datetime

import pandas as pd

from amazingdata_service.sdk.normalize import normalize_kline_frames


def test_normalize_kline_frames_preserves_code_and_types() -> None:
    frame = pd.DataFrame(
        [{"open": 10, "high": 12, "low": 9, "close": 11, "volume": 123, "amount": 456.5}],
        index=pd.to_datetime(["2026-09-18 15:00:00"]),
    )
    rows = normalize_kline_frames({"600000.SH": frame}, period="day")
    assert rows[0].code == "600000.SH"
    assert rows[0].kline_time == datetime(2026, 9, 18, 15, 0)
    assert rows[0].volume == 123
    assert rows[0].period == "day"


def test_normalize_kline_frames_uses_kline_time_column_when_present() -> None:
    frame = pd.DataFrame([{
        "kline_time": "2026-09-18 09:31:00",
        "open": 1, "high": 2, "low": 1, "close": 2, "volume": 3, "amount": 4,
    }])
    rows = normalize_kline_frames({"000001.SZ": frame}, period="min1")
    assert rows[0].kline_time == datetime(2026, 9, 18, 9, 31)
```

- [ ] **Step 2: Run the tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_normalize.py -q`

Expected: FAIL because SDK DTOs and normalization are absent.

- [ ] **Step 3: Implement focused immutable DTOs, the protocol, and conversion**

Define the protocol exactly as follows:

```python
class AmazingDataGateway(Protocol):
    def connect(self) -> GatewayStatus: ...
    def status(self) -> GatewayStatus: ...
    def get_securities(self, security_type: str) -> list[dict[str, Any]]: ...
    def get_calendar(self, market: str, data_type: str) -> list[str]: ...
    def query_klines(self, query: KlineQuery) -> list[KlineRow]: ...
```

Normalization must accept either a `kline_time` column or a DatetimeIndex, reject missing OHLCVA columns with `DataShapeError`, coerce numeric values explicitly, sort by `(kline_time, code)`, and never mutate input frames.

- [ ] **Step 4: Run the focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_normalize.py -q`

Expected: all normalization tests pass.

- [ ] **Step 5: Commit SDK contracts and normalization**

```powershell
git add src/amazingdata_service/sdk tests/unit/sdk
git commit -m "feat: define SDK gateway contracts and K-line normalization"
```

---

### Task 3: Implement Lazy SDK Login, Ordered Failover, and Serialized Execution

**Files:**
- Create: `src/amazingdata_service/core/errors.py`
- Create: `src/amazingdata_service/core/logging.py`
- Create: `src/amazingdata_service/sdk/real.py`
- Create: `src/amazingdata_service/sdk/executor.py`
- Create: `tests/fakes/amazingdata_module.py`
- Create: `tests/unit/sdk/test_real_gateway.py`
- Create: `tests/unit/sdk/test_executor.py`
- Create: `tests/unit/core/test_logging.py`

**Interfaces:**
- Consumes: DTOs and `AmazingDataGateway` from Task 2.
- Produces: `parse_endpoints(value: str) -> tuple[Endpoint, ...]`.
- Produces: `RealAmazingDataGateway(settings: Settings, module_loader: Callable[[], ModuleType])`.
- Produces: `SerializedSdkExecutor(gateway: AmazingDataGateway, timeout_seconds: float)` with async `call(method_name: str, *args, **kwargs)` and `degraded` property.
- Produces exceptions: `SdkUnavailableError`, `SdkAuthenticationError`, `SdkTimeoutError`, `SdkUpstreamError`.
- Produces: `SecretRedactionFilter(secrets: Iterable[str])` for every configured log handler.

- [ ] **Step 1: Write failing ordered-failover and lazy-import tests**

```python
def test_connect_tries_endpoints_in_order_without_exposing_addresses(settings_factory) -> None:
    module = FakeAmazingDataModule(login_failures=1)
    gateway = RealAmazingDataGateway(
        settings_factory(endpoints="primary.invalid:8600,backup.invalid:8600"),
        module_loader=lambda: module,
    )
    status = gateway.connect()
    assert [call["host"] for call in module.login_calls] == ["primary.invalid", "backup.invalid"]
    assert status.logged_in is True
    assert status.endpoint_index == 1
    assert "backup.invalid" not in repr(status)


def test_constructor_does_not_load_private_sdk(settings_factory) -> None:
    loaded = False
    def loader():
        nonlocal loaded
        loaded = True
        raise AssertionError("must stay lazy")
    RealAmazingDataGateway(settings_factory(), module_loader=loader)
    assert loaded is False
```

- [ ] **Step 2: Write the failing timeout-to-degraded test**

```python
@pytest.mark.asyncio
async def test_timeout_marks_executor_degraded() -> None:
    gateway = BlockingGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=0.01)
    with pytest.raises(SdkTimeoutError):
        await executor.call("get_calendar", "SH", "str")
    assert executor.degraded is True
    with pytest.raises(SdkUnavailableError):
        await executor.call("get_calendar", "SH", "str")
```

- [ ] **Step 3: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_real_gateway.py tests/unit/sdk/test_executor.py -q`

Expected: FAIL because the real adapter and executor are absent.

- [ ] **Step 4: Implement lazy module loading and endpoint failover**

`connect()` must validate that credentials and at least one endpoint exist, call `module.login(username=..., password=..., host=..., port=...)`, store only the successful endpoint index, and convert all endpoint failures to a generic authentication error without embedding raw exception strings in API-safe details.

Map SDK methods as follows:

```python
base = module.BaseData()
base.get_code_info(security_type=security_type)
base.get_calendar(market=market, data_type=data_type)
calendar = base.get_calendar()
market_data = module.MarketData(calendar)
market_data.query_kline(codes, begin_date=yyyymmdd_start, end_date=yyyymmdd_end, period=period)
```

Use signature inspection only to select supported keyword spelling; never execute an undocumented method.

- [ ] **Step 5: Implement the one-worker executor and degraded state**

Use `ThreadPoolExecutor(max_workers=1, thread_name_prefix="amazingdata-sdk")`, `asyncio.get_running_loop().run_in_executor`, and `asyncio.wait_for`. After a timeout, reject subsequent calls because Python cannot safely terminate the native call.

- [ ] **Step 6: Run focused tests and verify GREEN**

Add and pass this log-redaction assertion before the combined run:

```python
def test_log_filter_redacts_all_configured_secrets(caplog) -> None:
    logger = configured_logger(secrets=["account-value", "password-value", "private-host"])
    logger.error("account-value password-value private-host")
    assert "account-value" not in caplog.text
    assert "password-value" not in caplog.text
    assert "private-host" not in caplog.text
    assert caplog.text.count("[REDACTED]") == 3
```

Install `SecretRedactionFilter` on application handlers before any SDK login attempt. Ignore empty secrets and redact both `record.msg` and rendered exception text.

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/sdk/test_real_gateway.py tests/unit/sdk/test_executor.py tests/unit/core/test_logging.py -q`

Expected: failover, masking, laziness, serialization, and degraded-state tests pass.

- [ ] **Step 7: Commit the real SDK boundary**

```powershell
git add src/amazingdata_service/core src/amazingdata_service/sdk tests/fakes tests/unit
git commit -m "feat: add lazy AmazingData adapter and serialized execution"
```

---

### Task 4: Expose Readiness and Market REST APIs

**Files:**
- Create: `src/amazingdata_service/application/__init__.py`
- Create: `src/amazingdata_service/application/market.py`
- Create: `src/amazingdata_service/api/dependencies.py`
- Create: `src/amazingdata_service/api/market.py`
- Modify: `src/amazingdata_service/api/health.py`
- Modify: `src/amazingdata_service/main.py`
- Create: `tests/fakes/gateway.py`
- Create: `tests/api/test_readiness.py`
- Create: `tests/api/test_market.py`

**Interfaces:**
- Consumes: `SerializedSdkExecutor` and DTOs from Tasks 2-3.
- Produces: `MarketService` async methods `securities`, `calendar`, and `query_klines`.
- Refines: `create_app(settings: Settings | None = None, gateway: AmazingDataGateway | None = None) -> FastAPI` so tests can inject a fake without importing AmazingData.
- Produces: `GET /health/ready`, `GET /api/v1/securities`, `GET /api/v1/calendar`, `POST /api/v1/klines/query`.
- Produces stable errors shaped as `{"error": {"code": str, "message": str, "request_id": str}}`.

- [ ] **Step 1: Write failing API contract tests**

```python
def test_query_klines_uses_stable_response_shape(client_with_fake_gateway) -> None:
    response = client_with_fake_gateway.post("/api/v1/klines/query", json={
        "codes": ["600000.SH"],
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
    })
    assert response.status_code == 200
    assert response.json()["items"][0]["code"] == "600000.SH"
    assert response.json()["items"][0]["period"] == "day"


def test_query_rejects_more_than_configured_codes(client_factory) -> None:
    client = client_factory(max_query_codes=1)
    response = client.post("/api/v1/klines/query", json={
        "codes": ["600000.SH", "000001.SZ"],
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
    })
    assert response.status_code == 422
```

Also cover a 367-day range, invalid code format, unsupported `security_type`, not-ready 503, timeout 504, and upstream 502.

- [ ] **Step 2: Run API tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_readiness.py tests/api/test_market.py -q`

Expected: FAIL because routes and services are absent.

- [ ] **Step 3: Implement request models, use cases, dependencies, and exception handlers**

Use code pattern `^[0-9A-Z]{5,8}\.(SH|SZ|BJ|HK|CFFEX)$`, explicit period values from the installed SDK constants mapped behind the gateway, and date-span validation in the Pydantic model. Add request-ID middleware that accepts or generates `X-Request-ID` and returns it in both headers and errors.

Readiness reports component booleans, SDK version, endpoint index, and degraded status only. It must never include an endpoint value.

- [ ] **Step 4: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/api/test_readiness.py tests/api/test_market.py -q`

Expected: all REST contract and error mapping tests pass.

- [ ] **Step 5: Commit REST gateway behavior**

```powershell
git add src/amazingdata_service/application src/amazingdata_service/api src/amazingdata_service/main.py tests
git commit -m "feat: expose AmazingData market REST APIs"
```

---

### Task 5: Add Fixed-Universe Real-Time WebSocket Streaming

**Files:**
- Modify: `src/amazingdata_service/sdk/ports.py`
- Modify: `src/amazingdata_service/sdk/real.py`
- Modify: `src/amazingdata_service/core/config.py`
- Create: `src/amazingdata_service/application/realtime.py`
- Create: `src/amazingdata_service/api/realtime.py`
- Modify: `src/amazingdata_service/main.py`
- Create: `tests/unit/application/test_realtime.py`
- Create: `tests/api/test_realtime_websocket.py`

**Interfaces:**
- Produces: `MarketEvent(type: str, code: str, period: str, timestamp: datetime, data: Mapping[str, Any])`.
- Extends gateway with blocking `run_subscription(codes: tuple[str, ...], periods: tuple[str, ...], emit: Callable[[MarketEvent], None]) -> None`.
- Produces: `RealtimeHub(max_client_queue: int)` with `register`, `unregister`, `publish`, and code/period filtering.
- Produces: `SubscriptionRunner.start() -> None` that starts exactly one daemon thread.
- Produces: `RealtimeConfig(codes: tuple[str, ...], periods: tuple[str, ...], client_queue_size: int)` and `load_realtime_config(path: Path) -> RealtimeConfig`.
- Produces: `WS /ws/v1/market`.

- [ ] **Step 1: Write failing bounded-queue and filtering tests**

```python
@pytest.mark.asyncio
async def test_slow_client_drops_oldest_event() -> None:
    hub = RealtimeHub(max_client_queue=1)
    client = hub.register(codes={"600000.SH"}, periods={"snapshot"})
    hub.publish(event("600000.SH", 1))
    hub.publish(event("600000.SH", 2))
    received = await client.queue.get()
    assert received.data["last"] == 2
    assert client.dropped == 1


def test_client_cannot_request_unconfigured_code(websocket_client) -> None:
    with websocket_client.websocket_connect("/ws/v1/market") as ws:
        ws.send_json({"codes": ["000001.SZ"], "periods": ["snapshot"]})
        assert ws.receive_json()["error"]["code"] == "subscription_not_configured"
```

- [ ] **Step 2: Run focused tests and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/application/test_realtime.py tests/api/test_realtime_websocket.py -q`

Expected: FAIL because the real-time hub and route are absent.

- [ ] **Step 3: Implement the SDK callback bridge and bounded hub**

The SDK adapter must construct `SubscribeData`, register callbacks for each configured period, convert SDK objects to JSON-safe dictionaries without introspecting private members, and call `sub_data.run()` only in `SubscriptionRunner`'s daemon thread.

Capture the running asyncio loop during app lifespan. The SDK callback calls `loop.call_soon_threadsafe(hub.publish, event)`. Each client queue has a fixed size; on full, remove one item before inserting the newest event.

Read the `[realtime]` TOML table with standard-library `tomllib`. A missing file or `enabled = false` produces an empty subscription set and does not start the SDK subscription thread. Reject unknown keys, duplicate codes, unsupported periods, and non-positive queue sizes before app startup.

- [ ] **Step 4: Implement WebSocket handshake, validation, filtering, and cleanup**

Require the first client frame within 10 seconds. Validate requested codes and periods as subsets of server configuration. Unregister the client in `finally` for normal close, timeout, and send failure.

- [ ] **Step 5: Run focused tests and verify GREEN**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/application/test_realtime.py tests/api/test_realtime_websocket.py -q`

Expected: queue, filtering, rejection, and disconnect cleanup tests pass.

- [ ] **Step 6: Commit real-time streaming**

```powershell
git add src/amazingdata_service tests
git commit -m "feat: stream configured AmazingData subscriptions over WebSocket"
```

---

### Task 6: Add the Windows Entry Point, Documentation, and Gateway Verification

**Files:**
- Create: `src/amazingdata_service/__main__.py`
- Create: `README.md`
- Modify: `.env.example`
- Modify: `config/collection.example.toml`
- Create: `tests/unit/test_cli.py`
- Create: `tests/live/test_sdk_connection_live.py`

**Interfaces:**
- Consumes: `create_app`, settings, and real gateway from earlier tasks.
- Produces commands: `python -m amazingdata_service serve` and explicit `pytest -m live tests/live/test_sdk_connection_live.py -q`.

- [ ] **Step 1: Write a failing CLI help test**

```python
def test_module_help_lists_serve_command() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "amazingdata_service", "--help"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0
    assert "serve" in result.stdout
```

- [ ] **Step 2: Run the CLI test and verify RED**

Run: `.\.venv\Scripts\python.exe -m pytest tests/unit/test_cli.py -q`

Expected: FAIL because `__main__.py` is absent.

- [ ] **Step 3: Implement the documented executable module**

Start `src/amazingdata_service/__main__.py` with this exact module docstring:

```python
"""Run the AmazingData local gateway.

Commands:
    .\.venv\Scripts\python.exe -m amazingdata_service serve
    .\.venv\Scripts\python.exe -m amazingdata_service serve --port 8000
"""
```

Use `argparse`; force host `127.0.0.1` and workers `1`, and reject attempts to override either safety setting.

- [ ] **Step 4: Add safe setup and operation documentation**

README must document creating `.venv`, installing `.[dev]`, installing the private local AmazingData cp311 wheel without embedding its machine-specific path in project metadata, copying `.env.example`, copying `config/collection.example.toml`, starting the service, checking `/docs`, and running default tests. Explain that live verification is opt-in and may consume licensed data.

The live test must skip unless `AMAZINGDATA_RUN_LIVE=1`, query only readiness/login state, and never fetch an all-market code list.

Install the supplied private wheel into the project environment during execution with:

```powershell
.\.venv\Scripts\python.exe -m pip install "E:\Download\Google\星耀数智\AmazingData\AmazingData-1.1.9-cp311-none-any.whl"
```

Do not put this workstation-specific source path in `pyproject.toml`, `.env.example`, or the operator-facing README.

- [ ] **Step 5: Run complete gateway verification**

Run: `.\.venv\Scripts\python.exe -m pytest -q`

Expected: all non-live tests pass and the live test is deselected.

Run: `.\.venv\Scripts\python.exe -m ruff check src tests`

Expected: no Ruff findings.

Run: `.\.venv\Scripts\python.exe -m amazingdata_service --help`

Expected: exit 0 and show `serve`.

- [ ] **Step 6: Inspect the diff for secrets and unintended SDK artifacts**

Run: `git diff --check`

Run: `git grep -n -E "(password=|101\\.|140\\.|211500)" -- ':!docs/superpowers/plans/*' ':!docs/superpowers/specs/*'`

Expected: no actual credential, provided account identifier, or server address appears in tracked application files.

- [ ] **Step 7: Commit the runnable gateway**

```powershell
git add README.md .env.example config src tests pyproject.toml
git commit -m "docs: add Windows gateway setup and verification"
```
