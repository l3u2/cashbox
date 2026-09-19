"""Realtime configuration, queueing, and SDK-thread bridge contracts."""

from __future__ import annotations

import asyncio
import threading
from datetime import UTC, datetime

import pytest

from amazingdata_service.application.realtime import (
    RealtimeHub,
    SubscriptionRunner,
    load_realtime_config,
)
from amazingdata_service.sdk.ports import MarketEvent


def event(code: str, last: int, period: str = "snapshot") -> MarketEvent:
    """Build a literal event fixture for client-facing hub behavior."""

    return MarketEvent(
        type="snapshot" if period == "snapshot" else "kline",
        code=code,
        period=period,
        timestamp=datetime(2026, 9, 19, 9, 30, tzinfo=UTC),
        data={"last": last},
    )


@pytest.mark.asyncio
async def test_slow_client_drops_oldest_event() -> None:
    """A full client queue must retain the newest matching market event."""

    hub = RealtimeHub(max_client_queue=1)
    client = hub.register(codes={"600000.SH"}, periods={"snapshot"})

    hub.publish(event("600000.SH", 1))
    hub.publish(event("600000.SH", 2))

    received = await client.queue.get()
    assert received.data["last"] == 2
    assert client.dropped == 1


@pytest.mark.asyncio
async def test_hub_only_delivers_events_matching_a_client_subscription() -> None:
    """A changed code or period must not leak an event to another client."""

    hub = RealtimeHub(max_client_queue=2)
    client = hub.register(codes={"600000.SH"}, periods={"snapshot"})

    hub.publish(event("000001.SZ", 1))
    hub.publish(event("600000.SH", 2, period="min1"))
    hub.publish(event("600000.SH", 3))

    received = await client.queue.get()
    assert received.data == {"last": 3}
    assert client.queue.empty()


def test_load_realtime_config_reads_the_fixed_subscription_universe(tmp_path) -> None:
    """An enabled TOML table must preserve its declared codes and periods."""

    path = tmp_path / "collection.toml"
    path.write_text(
        """[realtime]
enabled = true
codes = ["600000.SH", "000001.SZ"]
periods = ["snapshot", "min1"]
client_queue_size = 3
ingress_queue_size = 8
""",
        encoding="utf-8",
    )

    config = load_realtime_config(path)

    assert config.codes == ("600000.SH", "000001.SZ")
    assert config.periods == ("snapshot", "min1")
    assert config.client_queue_size == 3
    assert config.ingress_queue_size == 8


@pytest.mark.parametrize(
    "body",
    [
        "enabled = true\ncodes = [\"600000.SH\"]\nperiods = [\"snapshot\"]\nunknown = true\n",
        "enabled = true\ncodes = [\"600000.SH\", \"600000.SH\"]\nperiods = [\"snapshot\"]\n",
        "enabled = true\ncodes = [\"600000.SH\"]\nperiods = [\"snapshot\", \"snapshot\"]\n",
        "enabled = true\ncodes = [\"600000.SH\"]\nperiods = [\"tick\"]\n",
        "enabled = true\ncodes = [\"600000.SH\"]\nperiods = [\"snapshot\"]\nclient_queue_size = 0\n",
        "ingress_queue_size = 0\n",
        "ingress_queue_size = -1\n",
        "ingress_queue_size = true\n",
        "ingress_queue_size = 1.5\n",
    ],
)
def test_load_realtime_config_rejects_invalid_subscription_settings(tmp_path, body: str) -> None:
    """Bad fixed-universe settings must fail before the app starts."""

    path = tmp_path / "collection.toml"
    path.write_text(f"[realtime]\n{body}", encoding="utf-8")

    with pytest.raises(ValueError):
        load_realtime_config(path)


def test_load_realtime_config_disables_a_missing_or_disabled_file(tmp_path) -> None:
    """No source configuration must result in no SDK subscription universe."""

    missing = load_realtime_config(tmp_path / "missing.toml")
    disabled_path = tmp_path / "disabled.toml"
    disabled_path.write_text(
        """[realtime]
enabled = false
codes = ["600000.SH"]
periods = ["snapshot"]
client_queue_size = 4
""",
        encoding="utf-8",
    )
    disabled = load_realtime_config(disabled_path)

    assert missing.codes == ()
    assert missing.periods == ()
    assert disabled.codes == ()
    assert disabled.periods == ()
    assert disabled.client_queue_size == 4
    assert missing.ingress_queue_size > 0


class BlockingSubscriptionGateway:
    """Emit one SDK event, then model the SDK's non-stoppable blocking run loop."""

    def __init__(self) -> None:
        self.calls = 0
        self.started = threading.Event()
        self.release = threading.Event()
        self.emit = None

    def run_subscription(self, codes, periods, emit) -> None:
        self.calls += 1
        self.emit = emit
        emit(event(codes[0], 7, periods[0]))
        self.started.set()
        self.release.wait()


class FailingSubscriptionGateway:
    """Model a terminal SDK run-loop failure without an external dependency."""

    def __init__(self) -> None:
        self.started = threading.Event()

    def run_subscription(self, codes, periods, emit) -> None:
        self.started.set()
        raise RuntimeError("private SDK failure")


@pytest.mark.asyncio
async def test_subscription_runner_starts_once_and_bridges_to_the_event_loop() -> None:
    """The blocking SDK callback must publish through the captured asyncio loop."""

    hub = RealtimeHub(max_client_queue=1)
    client = hub.register(codes={"600000.SH"}, periods={"snapshot"})
    gateway = BlockingSubscriptionGateway()
    runner = SubscriptionRunner(
        gateway=gateway,
        codes=("600000.SH",),
        periods=("snapshot",),
        hub=hub,
        loop=asyncio.get_running_loop(),
    )

    runner.start()
    runner.start()
    await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
    received = await asyncio.wait_for(client.queue.get(), timeout=1)
    gateway.release.set()

    assert gateway.calls == 1
    assert received.data == {"last": 7}


@pytest.mark.asyncio
async def test_subscription_runner_records_a_safe_terminal_failure() -> None:
    """A failed SDK loop must be observable without exposing its exception text."""

    gateway = FailingSubscriptionGateway()
    runner = SubscriptionRunner(
        gateway=gateway,
        codes=("600000.SH",),
        periods=("snapshot",),
        hub=RealtimeHub(max_client_queue=1),
        loop=asyncio.get_running_loop(),
    )
    runner.start()
    await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
    await asyncio.sleep(0)

    assert runner.failed is True
    assert runner.failure == "The market data subscription is unavailable."


@pytest.mark.asyncio
async def test_subscription_runner_drops_callbacks_after_stop() -> None:
    """A callback arriving after shutdown must not target a closed application loop."""

    hub = RealtimeHub(max_client_queue=1)
    client = hub.register(codes={"600000.SH"}, periods={"snapshot"})
    gateway = BlockingSubscriptionGateway()
    runner = SubscriptionRunner(
        gateway=gateway,
        codes=("600000.SH",),
        periods=("snapshot",),
        hub=hub,
        loop=asyncio.get_running_loop(),
    )
    runner.start()
    await asyncio.wait_for(asyncio.to_thread(gateway.started.wait), timeout=1)
    await asyncio.wait_for(client.queue.get(), timeout=1)

    runner.stop()
    assert gateway.emit is not None
    gateway.emit(event("600000.SH", 8))
    await asyncio.sleep(0)
    gateway.release.set()

    assert client.queue.empty()


class HeldLoop:
    """Hold loop wakeups while a real producer thread bursts events."""

    def __init__(self):
        self.callbacks = []

    def call_soon_threadsafe(self, callback, *args):
        self.callbacks.append((callback, args))

    def dispatch(self):
        callbacks, self.callbacks = self.callbacks, []
        for callback, args in callbacks:
            callback(*args)


class BurstGateway:
    def run_subscription(self, codes, periods, emit):
        for value in range(10_000):
            emit(event(codes[0], value, periods[0]))


@pytest.mark.parametrize("stop_before_dispatch", [False, True])
def test_burst_bounds_ingress_and_coalesces_wakeups(stop_before_dispatch) -> None:
    loop = HeldLoop()
    hub = RealtimeHub(max_client_queue=20)
    client = hub.register({"600000.SH"}, {"snapshot"})
    runner = SubscriptionRunner(BurstGateway(), ("600000.SH",), ("snapshot",), hub, loop,
                                ingress_queue_size=8)
    runner.start()
    try:
        runner._thread.join(timeout=1)
        assert not runner._thread.is_alive()
        assert len(loop.callbacks) == 1
        assert runner.ingress_queue_depth == 8
        assert runner.ingress_dropped == 9992
        if stop_before_dispatch:
            runner.stop()
        loop.dispatch()
        assert runner.ingress_queue_depth == 0
        if stop_before_dispatch:
            assert client.queue.empty()
        else:
            assert [client.queue.get_nowait().data["last"] for _ in range(8)] == list(
                range(9992, 10_000)
            )
            assert client.dropped == 0
    finally:
        runner.stop()
