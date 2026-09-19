"""Real loopback Uvicorn transport, with a fake SDK and deterministic teardown."""

import asyncio
import json
import socket
import threading
from datetime import datetime

import pytest
import uvicorn

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from amazingdata_service.sdk.ports import MarketEvent
from tests.fakes.gateway import FakeGateway


class TransportGateway(FakeGateway):
    def run_subscription(self, codes, periods, emit):
        self.emit = emit


async def wait_until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_uvicorn_websocket_handshake_and_event_on_ephemeral_loopback(tmp_path) -> None:
    config_path = tmp_path / "collection.toml"
    config_path.write_text(
        '[realtime]\nenabled = true\ncodes = ["600000.SH"]\nperiods = ["snapshot"]\n'
        'ingress_queue_size = 2\n', encoding="utf-8",
    )
    gateway = TransportGateway()
    app = create_app(Settings(_env_file=None, collection_config_path=str(config_path)), gateway)
    previous_threads = set(threading.enumerate())
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error",
                                            timeout_graceful_shutdown=1))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    writer = None
    try:
        await wait_until(lambda: server.started or serving.done())
        assert server.started
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            (f"GET /ws/v1/market HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
             "Upgrade: websocket\r\nConnection: Upgrade\r\n"
             "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
             "Sec-WebSocket-Version: 13\r\n\r\n").encode()
        )
        await writer.drain()
        response = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
        assert response.startswith(b"HTTP/1.1 101 "), response
        writer.close()
        await writer.wait_closed()

        from websockets.asyncio.client import connect

        async with connect(f"ws://127.0.0.1:{port}/ws/v1/market", proxy=None) as connection:
            await connection.send(json.dumps({"codes": ["600000.SH"], "periods": ["snapshot"]}))
            await wait_until(lambda: app.state.realtime_hub.client_count == 1)
            gateway.emit(MarketEvent("snapshot", "600000.SH", "snapshot",
                                     datetime(2026, 9, 19, 9, 30), {"last": 7}))  # noqa: DTZ001
            message = json.loads(await asyncio.wait_for(connection.recv(), 2))
            assert message == {"type": "snapshot", "code": "600000.SH", "period": "snapshot",
                               "timestamp": "2026-09-19T09:30:00", "data": {"last": 7}}
        await wait_until(lambda: app.state.realtime_hub.client_count == 0)
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
        server.should_exit = True
        try:
            await asyncio.wait_for(serving, 3)
        finally:
            listener.close()
            if not serving.done():
                serving.cancel()
                await asyncio.gather(serving, return_exceptions=True)
        await wait_until(lambda: not any(
            thread.name.startswith("amazingdata-") and thread not in previous_threads
            for thread in threading.enumerate()
        ))
    assert gateway.disconnect_calls == 1
    assert serving.done() and not serving.cancelled()
    with socket.socket() as probe:
        assert probe.connect_ex(("127.0.0.1", port)) != 0
