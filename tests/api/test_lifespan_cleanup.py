"""Bounded lifecycle cleanup with fake SDK work only."""

import asyncio
import threading

import httpx
import pytest

from amazingdata_service.core.config import Settings
from amazingdata_service.core.errors import SdkUnavailableError
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


class CleanupGateway(FakeGateway):
    def __init__(self, *, block_query=False, block_logout=False, fail_logout=False):
        super().__init__()
        self.block_query = block_query
        self.block_logout = block_logout
        self.fail_logout = fail_logout
        self.started = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()
        self.disconnect_calls = 0
        self.worker_threads = []

    def connect(self):
        self.worker_threads.append(threading.get_ident())
        return super().connect()

    def get_calendar(self, market, data_type):
        if self.block_query:
            self.started.set()
            self.release.wait(3)
            self.finished.set()
        return super().get_calendar(market, data_type)

    def disconnect(self):
        self.disconnect_calls += 1
        self.worker_threads.append(threading.get_ident())
        if self.block_logout:
            self.started.set()
            self.release.wait(3)
            self.finished.set()
        self.logged_in = False
        if self.fail_logout:
            raise RuntimeError("private logout failure")


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_logout", [False, True])
async def test_lifespan_disconnects_through_same_serial_worker(fail_logout) -> None:
    gateway = CleanupGateway(fail_logout=fail_logout)
    app = create_app(Settings(_env_file=None), gateway)
    async with app.router.lifespan_context(app):
        assert gateway.logged_in
    assert gateway.disconnect_calls == 1
    assert not gateway.logged_in
    assert len(set(gateway.worker_threads)) == 1
    assert gateway.worker_threads[0] != threading.get_ident()


@pytest.mark.asyncio
async def test_cancelled_query_degrades_readiness_and_skips_logout_with_bounded_close() -> None:
    gateway = CleanupGateway(block_query=True)
    app = create_app(Settings(_env_file=None, sdk_timeout_seconds=5), gateway)
    lifecycle = app.router.lifespan_context(app)
    await lifecycle.__aenter__()
    task = asyncio.create_task(app.state.sdk_executor.call("get_calendar", "SH", "str"))
    try:
        assert await asyncio.to_thread(gateway.started.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://testserver") as client:
            response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.json()["degraded"] is True
        with pytest.raises(SdkUnavailableError):
            await app.state.sdk_executor.call("get_calendar", "SH", "str")
        await asyncio.wait_for(lifecycle.__aexit__(None, None, None), 0.2)
        assert gateway.disconnect_calls == 0
        assert not gateway.finished.is_set()
    finally:
        gateway.release.set()
        assert await asyncio.to_thread(gateway.finished.wait, 1)
        await lifecycle.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_blocking_logout_does_not_hold_lifespan_open() -> None:
    gateway = CleanupGateway(block_logout=True)
    app = create_app(Settings(_env_file=None, sdk_timeout_seconds=0.02), gateway)
    try:
        async with app.router.lifespan_context(app):
            pass
        assert gateway.disconnect_calls == 1
        assert app.state.sdk_executor.degraded
        assert not gateway.finished.is_set()
    finally:
        gateway.release.set()
        if gateway.started.is_set():
            assert await asyncio.to_thread(gateway.finished.wait, 1)


@pytest.mark.asyncio
async def test_shutdown_stops_realtime_delivery_before_logout_without_joining_sdk(tmp_path) -> None:
    from datetime import datetime

    from amazingdata_service.sdk.ports import MarketEvent

    class StreamingCleanupGateway(CleanupGateway):
        def run_subscription(self, codes, periods, emit):
            self.emit = emit
            self.started.set()
            self.release.wait(3)
            self.finished.set()

        def disconnect(self):
            self.emit(MarketEvent("snapshot", "600000.SH", "snapshot",
                                  datetime(2026, 9, 19, 9, 30), {"last": 7}))  # noqa: DTZ001
            super().disconnect()

    path = tmp_path / "collection.toml"
    path.write_text('[realtime]\nenabled = true\ncodes = ["600000.SH"]\n'
                    'periods = ["snapshot"]\n', encoding="utf-8")
    gateway = StreamingCleanupGateway()
    app = create_app(Settings(_env_file=None, collection_config_path=str(path)), gateway)
    lifecycle = app.router.lifespan_context(app)
    await lifecycle.__aenter__()
    try:
        assert await asyncio.to_thread(gateway.started.wait, 1)
        client = app.state.realtime_hub.register({"600000.SH"}, {"snapshot"})
        await asyncio.wait_for(lifecycle.__aexit__(None, None, None), 0.2)
        await asyncio.sleep(0)
        assert client.queue.empty()
        assert gateway.disconnect_calls == 1
        assert not gateway.finished.is_set()
    finally:
        gateway.release.set()
        assert await asyncio.to_thread(gateway.finished.wait, 1)
        app.state.realtime_runner._thread.join(timeout=1)
        assert not app.state.realtime_runner._thread.is_alive()
        await lifecycle.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_shutdown_stops_collection_before_sdk_and_closes_storage(tmp_path, monkeypatch) -> None:
    from amazingdata_service.jobs.worker import CollectionWorker
    from amazingdata_service.sdk.executor import SerializedSdkExecutor
    from amazingdata_service.storage.duckdb import DuckDbRepository

    events: list[str] = []
    original_stop = CollectionWorker.stop
    original_shutdown = SerializedSdkExecutor.shutdown
    original_close = DuckDbRepository.close

    async def stop(self, timeout_seconds: float) -> None:
        events.append("worker")
        await original_stop(self, timeout_seconds)

    def shutdown(self, wait: bool = False) -> None:
        events.append("executor")
        original_shutdown(self, wait)

    def close(self) -> None:
        events.append("repository")
        original_close(self)

    class OrderedGateway(CleanupGateway):
        def disconnect(self):
            events.append("disconnect")
            super().disconnect()

    monkeypatch.setattr(CollectionWorker, "stop", stop)
    monkeypatch.setattr(SerializedSdkExecutor, "shutdown", shutdown)
    monkeypatch.setattr(DuckDbRepository, "close", close)
    settings = Settings(_env_file=None, data_root=str(tmp_path / "data"))
    app = create_app(settings, OrderedGateway())
    async with app.router.lifespan_context(app):
        pass

    assert events.index("worker") < events.index("disconnect")
    assert events.index("disconnect") < events.index("executor") < events.index("repository")


@pytest.mark.asyncio
async def test_stored_query_is_guarded_after_lifespan_shutdown(tmp_path) -> None:
    app = create_app(Settings(_env_file=None, data_root=str(tmp_path / "data")), CleanupGateway())
    lifecycle = app.router.lifespan_context(app)
    await lifecycle.__aenter__()
    await lifecycle.__aexit__(None, None, None)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.get(
            "/api/v1/klines",
            params={
                "codes": "600000.SH",
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "storage_unavailable"
    assert app.state.storage_ready is False
    assert app.state.repository is None
    assert app.state.store is None
