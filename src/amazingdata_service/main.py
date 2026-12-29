from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from amazingdata_service.api.collection import router as collection_router
from amazingdata_service.api.dependencies import StorageUnavailableError
from amazingdata_service.api.health import router as health_router
from amazingdata_service.api.market import router as market_router
from amazingdata_service.api.realtime import router as realtime_router
from amazingdata_service.application.collection import CollectionService, InvalidCollectionRequest
from amazingdata_service.application.market import InvalidMarketRequest, MarketService
from amazingdata_service.application.realtime import RealtimeHub, SubscriptionRunner
from amazingdata_service.core.config import CollectionConfig, Settings
from amazingdata_service.core.errors import (
    SdkAuthenticationError,
    SdkError,
    SdkTimeoutError,
    SdkUnavailableError,
    SdkUpstreamError,
)
from amazingdata_service.core.storage_health import StorageComponent, StorageHealth
from amazingdata_service.jobs.limit_up_scheduler import LimitUpScreenScheduler
from amazingdata_service.jobs.limit_up_screen import LimitUpScreenJob
from amazingdata_service.jobs.scheduler import CollectionScheduler
from amazingdata_service.jobs.worker import CollectionWorker
from amazingdata_service.notify.dingtalk import DingTalkNotifier
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import AmazingDataGateway
from amazingdata_service.sdk.real import RealAmazingDataGateway
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.executor import SerializedStorageExecutor
from amazingdata_service.storage.parquet import ParquetKlineStore


def _error_response(request: Request, status_code: int, code: str, message: str) -> JSONResponse:
    request_id = getattr(request.state, "request_id", uuid4().hex)
    return JSONResponse(
        status_code=status_code,
        content={"error": {"code": code, "message": message, "request_id": request_id}},
        headers={"X-Request-ID": request_id},
    )


def _sync_storage_state(app: FastAPI) -> None:
    health: StorageHealth = app.state.storage_health
    app.state.storage_ready = health.ready
    app.state.duckdb_ready = health.duckdb_ready
    app.state.parquet_ready = health.parquet_ready


def _mark_storage_ready(app: FastAPI, component: StorageComponent) -> None:
    app.state.storage_health.mark_ready(component)
    _sync_storage_state(app)


def _mark_storage_unavailable(app: FastAPI, component: StorageComponent) -> None:
    app.state.storage_health.mark_unavailable(component)
    _sync_storage_state(app)


def create_app(
    settings: Settings | None = None,
    gateway: AmazingDataGateway | None = None,
) -> FastAPI:
    """Create an app with a lazily constructed SDK adapter or injectable fake gateway."""

    configured_settings = settings or Settings()
    configured_gateway = (
        gateway if gateway is not None else RealAmazingDataGateway(configured_settings)
    )
    collection_config = CollectionConfig.from_toml(Path(configured_settings.collection_config_path))
    realtime_config = collection_config.realtime
    executor = SerializedSdkExecutor(configured_gateway, configured_settings.sdk_timeout_seconds)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.storage_health.reset()
        _sync_storage_state(app)
        repository: DuckDbRepository | None = None
        worker: CollectionWorker | None = None
        scheduler: CollectionScheduler | None = None
        limit_up_scheduler: LimitUpScreenScheduler | None = None
        hub: RealtimeHub | None = None
        runner: SubscriptionRunner | None = None
        storage_executor: SerializedStorageExecutor | None = None
        connected = False
        try:
            storage_executor = SerializedStorageExecutor(
                app.state.storage_health,
                lambda component: _mark_storage_unavailable(app, component),
            )
            app.state.storage_executor = storage_executor
            try:
                data_root = Path(configured_settings.data_root)
                parquet_root = data_root / "parquet" / "klines"
                data_root.mkdir(parents=True, exist_ok=True)
                parquet_root.mkdir(parents=True, exist_ok=True)
                store = ParquetKlineStore(parquet_root)
                _mark_storage_ready(app, "parquet")
                repository = DuckDbRepository(data_root / "catalog.duckdb", parquet_root)
                repository.initialize()
                repository.interrupt_running_jobs()
            except Exception:  # noqa: BLE001 - storage failure must not prevent liveness.
                _mark_storage_unavailable(app, "duckdb")
            else:
                loop = asyncio.get_running_loop()
                worker = CollectionWorker(
                    repository=repository,
                    store=store,
                    executor=executor,
                    storage_health=app.state.storage_health,
                    storage_executor=storage_executor,
                    max_query_days=configured_settings.max_query_days,
                    on_storage_failure=lambda component: _mark_storage_unavailable(app, component),
                )
                service = CollectionService(
                    repository,
                    on_job_created=lambda: loop.call_soon_threadsafe(worker.notify),
                    storage_health=app.state.storage_health,
                    on_storage_failure=lambda component: _mark_storage_unavailable(app, component),
                )
                app.state.repository = repository
                app.state.store = store
                app.state.parquet_store = store
                app.state.service = service
                app.state.collection_service = service
                app.state.worker = worker
                app.state.collection_worker = worker
                _mark_storage_ready(app, "duckdb")
                worker.start()
                if collection_config.schedule.enabled:
                    scheduler = CollectionScheduler(
                        collection_config.schedule,
                        service,
                        market_service=app.state.market_service,
                        storage_executor=storage_executor,
                    )
                    app.state.collection_scheduler = scheduler
                    scheduler.start()
            try:
                status = await executor.call("connect")
                connected = status.logged_in
            except (SdkAuthenticationError, SdkUnavailableError, SdkUpstreamError, SdkTimeoutError):
                pass
            # Only the successful storage path assigns app.state.repository; a failed
            # initialize leaves the local variable set but must not start this job.
            if collection_config.limit_up_screen.enabled and app.state.repository is not None:
                screen_job = LimitUpScreenJob(
                    configured_gateway,
                    app.state.repository,
                    batch_size=min(configured_settings.max_query_codes, 100),
                    sdk_executor=executor,
                    storage_executor=storage_executor,
                    notifier=DingTalkNotifier(configured_settings.dingtalk_webhook_url),
                )
                limit_up_scheduler = LimitUpScreenScheduler(
                    collection_config.limit_up_screen,
                    screen_job,
                    app.state.repository,
                    storage_executor=storage_executor,
                )
                app.state.limit_up_screen_scheduler = limit_up_scheduler
                limit_up_scheduler.start()
                await limit_up_scheduler.replay_unsent()
                await limit_up_scheduler.catch_up(datetime.now(ZoneInfo("Asia/Shanghai")))
            hub = RealtimeHub(realtime_config.client_queue_size)
            app.state.realtime_hub = hub
            app.state.realtime_runner = None
            run_subscription = getattr(configured_gateway, "run_subscription", None)
            if realtime_config.enabled and callable(run_subscription):
                runner = SubscriptionRunner(
                    configured_gateway,
                    realtime_config.codes,
                    realtime_config.periods,
                    hub,
                    asyncio.get_running_loop(),
                    ingress_queue_size=realtime_config.ingress_queue_size,
                )
                app.state.realtime_runner = runner
                runner.start()
            yield
        finally:
            try:
                if runner is not None:
                    runner.stop()
                if hub is not None:
                    hub.fail("The market data subscription is unavailable.")
                if limit_up_scheduler is not None:
                    limit_up_scheduler.shutdown()
                if scheduler is not None:
                    scheduler.shutdown()
                if worker is not None:
                    try:
                        await worker.stop(
                            configured_settings.collection_worker_stop_timeout_seconds
                        )
                    except Exception:  # noqa: BLE001,S110 - SDK cleanup must still proceed.
                        pass
                if connected and not executor.degraded:
                    try:
                        await asyncio.wait_for(
                            executor.call("disconnect"),
                            timeout=min(configured_settings.sdk_timeout_seconds, 1.0),
                        )
                    except (SdkError, TimeoutError):
                        pass
            finally:
                executor.shutdown()
                _mark_storage_unavailable(app, "duckdb")
                _mark_storage_unavailable(app, "parquet")
                app.state.repository = None
                app.state.store = None
                app.state.parquet_store = None
                app.state.service = None
                app.state.collection_service = None
                app.state.worker = None
                app.state.collection_worker = None
                app.state.collection_scheduler = None
                app.state.limit_up_screen_scheduler = None
                if storage_executor is not None:
                    await storage_executor.shutdown(
                        repository.close if repository is not None else None,
                        timeout_seconds=min(
                            configured_settings.collection_worker_stop_timeout_seconds, 1.0
                        ),
                    )

    app = FastAPI(lifespan=lifespan)
    app.state.settings = configured_settings
    app.state.gateway = configured_gateway
    app.state.sdk_executor = executor
    app.state.market_service = MarketService(executor, configured_settings)
    app.state.realtime_config = realtime_config
    app.state.collection_config = collection_config
    app.state.storage_health = StorageHealth()
    _sync_storage_state(app)
    app.state.repository = None
    app.state.store = None
    app.state.parquet_store = None
    app.state.service = None
    app.state.collection_service = None
    app.state.worker = None
    app.state.collection_worker = None
    app.state.collection_scheduler = None
    app.state.limit_up_screen_scheduler = None
    app.state.storage_executor = None

    @app.middleware("http")
    async def add_request_id(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or uuid4().hex
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, _: RequestValidationError) -> JSONResponse:
        return _error_response(request, 422, "validation_error", "Request validation failed.")

    @app.exception_handler(InvalidMarketRequest)
    @app.exception_handler(InvalidCollectionRequest)
    async def invalid_market_request(request: Request, _: InvalidMarketRequest) -> JSONResponse:
        return _error_response(request, 422, "validation_error", "Request validation failed.")

    @app.exception_handler(StorageUnavailableError)
    async def storage_unavailable(request: Request, _: StorageUnavailableError) -> JSONResponse:
        return _error_response(
            request, 503, "storage_unavailable", "Persistent K-line storage is unavailable."
        )

    @app.exception_handler(SdkTimeoutError)
    async def sdk_timeout(request: Request, _: SdkTimeoutError) -> JSONResponse:
        return _error_response(request, 504, "sdk_timeout", "The market data request timed out.")

    @app.exception_handler(SdkUpstreamError)
    async def sdk_upstream(request: Request, _: SdkUpstreamError) -> JSONResponse:
        return _error_response(
            request, 502, "sdk_upstream_error", "The market data service failed."
        )

    @app.exception_handler(SdkAuthenticationError)
    @app.exception_handler(SdkUnavailableError)
    async def sdk_unavailable(
        request: Request, _: SdkAuthenticationError | SdkUnavailableError
    ) -> JSONResponse:
        return _error_response(
            request, 503, "sdk_unavailable", "The market data service is unavailable."
        )

    @app.exception_handler(HTTPException)
    @app.exception_handler(StarletteHTTPException)
    async def http_error(
        request: Request, error: HTTPException | StarletteHTTPException
    ) -> JSONResponse:
        message = "Not found." if error.status_code == 404 else "Request failed."
        return _error_response(request, error.status_code, "http_error", message)

    @app.exception_handler(ResponseValidationError)
    async def response_validation_error(
        request: Request, _: ResponseValidationError
    ) -> JSONResponse:
        return _error_response(request, 500, "internal_error", "An internal server error occurred.")

    @app.exception_handler(Exception)
    async def internal_error(request: Request, _: Exception) -> JSONResponse:
        return _error_response(request, 500, "internal_error", "An internal server error occurred.")

    app.include_router(health_router)
    app.include_router(collection_router)
    app.include_router(market_router)
    app.include_router(realtime_router)
    return app
