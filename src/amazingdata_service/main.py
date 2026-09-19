from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from amazingdata_service.api.health import router as health_router
from amazingdata_service.api.market import router as market_router
from amazingdata_service.api.realtime import router as realtime_router
from amazingdata_service.application.market import InvalidMarketRequest, MarketService
from amazingdata_service.application.realtime import RealtimeHub, SubscriptionRunner
from amazingdata_service.core.config import Settings, load_realtime_config
from amazingdata_service.core.errors import (
    SdkAuthenticationError,
    SdkError,
    SdkTimeoutError,
    SdkUnavailableError,
    SdkUpstreamError,
)
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import AmazingDataGateway
from amazingdata_service.sdk.real import RealAmazingDataGateway


def _error_response(request: Request, status_code: int, code: str, message: str) -> JSONResponse:
    request_id = getattr(request.state, "request_id", uuid4().hex)
    return JSONResponse(
        status_code=status_code,
        content={"error": {"code": code, "message": message, "request_id": request_id}},
        headers={"X-Request-ID": request_id},
    )


def create_app(
    settings: Settings | None = None,
    gateway: AmazingDataGateway | None = None,
) -> FastAPI:
    """Create an app with a lazily constructed SDK adapter or injectable fake gateway."""

    configured_settings = settings or Settings()
    configured_gateway = gateway if gateway is not None else RealAmazingDataGateway(configured_settings)
    executor = SerializedSdkExecutor(configured_gateway, configured_settings.sdk_timeout_seconds)
    realtime_config = load_realtime_config(Path(configured_settings.collection_config_path))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            await executor.call("connect")
        except (SdkAuthenticationError, SdkUnavailableError, SdkUpstreamError, SdkTimeoutError):
            pass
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
            runner.start()
            app.state.realtime_runner = runner
        try:
            yield
        finally:
            runner = app.state.realtime_runner
            if runner is not None:
                runner.stop()
            hub.fail("The market data subscription is unavailable.")
            try:
                if not executor.degraded:
                    try:
                        await asyncio.wait_for(
                            executor.call("disconnect"),
                            timeout=min(configured_settings.sdk_timeout_seconds, 1.0),
                        )
                    except (SdkError, TimeoutError):
                        pass
            finally:
                executor.shutdown()

    app = FastAPI(lifespan=lifespan)
    app.state.settings = configured_settings
    app.state.gateway = configured_gateway
    app.state.sdk_executor = executor
    app.state.market_service = MarketService(executor, configured_settings)
    app.state.realtime_config = realtime_config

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
    async def invalid_market_request(request: Request, _: InvalidMarketRequest) -> JSONResponse:
        return _error_response(request, 422, "validation_error", "Request validation failed.")

    @app.exception_handler(SdkTimeoutError)
    async def sdk_timeout(request: Request, _: SdkTimeoutError) -> JSONResponse:
        return _error_response(request, 504, "sdk_timeout", "The market data request timed out.")

    @app.exception_handler(SdkUpstreamError)
    async def sdk_upstream(request: Request, _: SdkUpstreamError) -> JSONResponse:
        return _error_response(request, 502, "sdk_upstream_error", "The market data service failed.")

    @app.exception_handler(SdkAuthenticationError)
    @app.exception_handler(SdkUnavailableError)
    async def sdk_unavailable(
        request: Request, _: SdkAuthenticationError | SdkUnavailableError
    ) -> JSONResponse:
        return _error_response(request, 503, "sdk_unavailable", "The market data service is unavailable.")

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
    app.include_router(market_router)
    app.include_router(realtime_router)
    return app
