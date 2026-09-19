"""WebSocket contract tests for configured realtime market events."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from amazingdata_service.sdk.ports import MarketEvent
from tests.fakes.gateway import FakeGateway


class StreamingGateway(FakeGateway):
    """Keep the SDK callback controllable while its blocking method remains active."""

    def __init__(self) -> None:
        super().__init__()
        self.started = threading.Event()
        self.release = threading.Event()
        self.emit = None

    def run_subscription(self, codes, periods, emit) -> None:
        self.emit = emit
        self.started.set()
        self.release.wait()


class FailingStreamingGateway(FakeGateway):
    """Fail the blocking SDK run loop without importing or calling the real SDK."""

    def __init__(self) -> None:
        super().__init__()
        self.started = threading.Event()

    def run_subscription(self, codes, periods, emit) -> None:
        self.started.set()
        raise RuntimeError("private SDK failure")


async def _wait_until(predicate) -> None:
    for _ in range(50):
        if predicate():
            return
        await asyncio.sleep(0.001)
    raise AssertionError("condition was not reached")


def _websocket_scope(app) -> dict[str, object]:
    return {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "scheme": "ws",
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
        "root_path": "",
        "path": "/ws/v1/market",
        "raw_path": b"/ws/v1/market",
        "query_string": b"",
        "headers": [],
        "subprotocols": [],
        "state": {},
        "app": app,
    }


def _write_config(path: Path) -> None:
    path.write_text(
        """[realtime]
enabled = true
codes = ["600000.SH"]
periods = ["snapshot"]
client_queue_size = 2
""",
        encoding="utf-8",
    )


def _app_with_streaming_gateway(tmp_path) -> tuple[object, StreamingGateway]:
    path = tmp_path / "collection.toml"
    _write_config(path)
    gateway = StreamingGateway()
    return create_app(Settings(_env_file=None, collection_config_path=str(path)), gateway), gateway


def test_client_cannot_request_unconfigured_code(tmp_path) -> None:
    """A websocket cannot expand the server's fixed subscription universe."""

    app, gateway = _app_with_streaming_gateway(tmp_path)
    with TestClient(app) as client:
        assert gateway.started.wait(timeout=1)
        with client.websocket_connect("/ws/v1/market") as websocket:
            websocket.send_json({"codes": ["000001.SZ"], "periods": ["snapshot"]})
            assert websocket.receive_json()["error"]["code"] == "subscription_not_configured"
    gateway.release.set()


def test_disabled_realtime_does_not_require_a_subscription_gateway(tmp_path) -> None:
    """REST-only fakes remain valid when the deployment disables realtime streaming."""

    path = tmp_path / "collection.toml"
    path.write_text(
        """[realtime]
enabled = false
codes = ["600000.SH"]
periods = ["snapshot"]
client_queue_size = 2
""",
        encoding="utf-8",
    )
    app = create_app(
        Settings(_env_file=None, collection_config_path=str(path)),
        FakeGateway(),
    )

    with TestClient(app) as client:
        response = client.get("/health/live")

    assert response.status_code == 200
    assert app.state.realtime_runner is None


def test_malformed_subscription_frame_uses_a_stable_error_envelope(tmp_path) -> None:
    """An invalid first websocket frame must not escape as a framework-specific error."""

    app, gateway = _app_with_streaming_gateway(tmp_path)
    with TestClient(app) as client:
        assert gateway.started.wait(timeout=1)
        with client.websocket_connect("/ws/v1/market") as websocket:
            websocket.send_text("not-json")
            assert websocket.receive_json()["error"] == {
                "code": "validation_error",
                "message": "The subscription request is invalid.",
            }
    gateway.release.set()


def test_binary_subscription_frame_uses_a_stable_error_envelope(tmp_path) -> None:
    """A binary first frame is not a JSON subscription request."""

    app, gateway = _app_with_streaming_gateway(tmp_path)
    with TestClient(app) as client:
        assert gateway.started.wait(timeout=1)
        with client.websocket_connect("/ws/v1/market") as websocket:
            websocket.send_bytes(b'{"codes":["600000.SH"]}')
            assert websocket.receive_json()["error"] == {
                "code": "validation_error",
                "message": "The subscription request is invalid.",
            }
    gateway.release.set()


@pytest.mark.asyncio
async def test_idle_asgi_disconnect_unregisters_without_an_event(tmp_path) -> None:
    """A disconnect frame must release an idle queue even when no market event arrives."""

    app, gateway = _app_with_streaming_gateway(tmp_path)
    inbound: asyncio.Queue[dict[str, object]] = asyncio.Queue()
    sent: list[dict[str, object]] = []

    async def receive() -> dict[str, object]:
        return await inbound.get()

    async def send(message: dict[str, object]) -> None:
        sent.append(message)

    async with app.router.lifespan_context(app):
        await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
        task = asyncio.create_task(app(_websocket_scope(app), receive, send))
        try:
            await inbound.put({"type": "websocket.connect"})
            await _wait_until(lambda: sent == [{"type": "websocket.accept", "subprotocol": None, "headers": []}])
            await inbound.put(
                {
                    "type": "websocket.receive",
                    "text": json.dumps({"codes": ["600000.SH"], "periods": ["snapshot"]}),
                }
            )
            await _wait_until(lambda: app.state.realtime_hub.client_count == 1)
            await inbound.put({"type": "websocket.disconnect", "code": 1000})

            await asyncio.wait_for(task, timeout=0.2)
            assert app.state.realtime_hub.client_count == 0
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    gateway.release.set()


@pytest.mark.asyncio
async def test_terminal_subscription_failure_closes_an_idle_client(tmp_path) -> None:
    """A client must receive a safe error instead of waiting forever after runner failure."""

    path = tmp_path / "collection.toml"
    _write_config(path)
    gateway = FailingStreamingGateway()
    app = create_app(Settings(_env_file=None, collection_config_path=str(path)), gateway)
    inbound: asyncio.Queue[dict[str, object]] = asyncio.Queue()
    sent: list[dict[str, object]] = []

    async def receive() -> dict[str, object]:
        return await inbound.get()

    async def send(message: dict[str, object]) -> None:
        sent.append(message)

    async with app.router.lifespan_context(app):
        await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
        task = asyncio.create_task(app(_websocket_scope(app), receive, send))
        try:
            await inbound.put({"type": "websocket.connect"})
            await _wait_until(lambda: any(message["type"] == "websocket.accept" for message in sent))
            await inbound.put(
                {
                    "type": "websocket.receive",
                    "text": json.dumps({"codes": ["600000.SH"], "periods": ["snapshot"]}),
                }
            )
            await _wait_until(lambda: any(message["type"] == "websocket.send" for message in sent))

            body = next(message["text"] for message in sent if message["type"] == "websocket.send")
            assert json.loads(body)["error"]["code"] == "subscription_unavailable"
            await asyncio.wait_for(task, timeout=0.2)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


def test_websocket_streams_matching_events_and_unregisters_on_disconnect(tmp_path) -> None:
    """A valid client receives JSON-safe events and leaves no registered queue on close."""

    app, gateway = _app_with_streaming_gateway(tmp_path)
    with TestClient(app) as client:
        assert gateway.started.wait(timeout=1)
        with client.websocket_connect("/ws/v1/market") as websocket:
            websocket.send_json({"codes": ["600000.SH"], "periods": ["snapshot"]})
            assert gateway.emit is not None
            gateway.emit(
                MarketEvent(
                    type="snapshot",
                    code="600000.SH",
                    period="snapshot",
                    timestamp=datetime(2026, 9, 19, 9, 30, tzinfo=UTC),
                    data={"last": 7},
                )
            )
            assert websocket.receive_json() == {
                "type": "snapshot",
                "code": "600000.SH",
                "period": "snapshot",
                "timestamp": "2026-09-19T09:30:00Z",
                "data": {"last": 7},
            }
            assert app.state.realtime_hub.client_count == 1
        assert app.state.realtime_hub.client_count == 0
    gateway.release.set()
