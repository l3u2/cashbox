"""Fixed-universe realtime subscriptions and loop-owned client queues."""

from __future__ import annotations

import asyncio
import logging
import threading
from dataclasses import dataclass
from queue import Queue

from amazingdata_service.core.config import (
    DEFAULT_REALTIME_INGRESS_QUEUE_SIZE,
    RealtimeConfig,
    load_realtime_config,
)
from amazingdata_service.sdk.ports import AmazingDataGateway, MarketEvent


@dataclass(eq=False, slots=True)
class RealtimeClient:
    """A websocket consumer and its bounded, loop-owned event queue."""

    queue: asyncio.Queue[MarketEvent]
    codes: frozenset[str]
    periods: frozenset[str]
    dropped: int = 0


class RealtimeHub:
    """Fan out matching events without letting one slow client block other clients."""

    def __init__(self, max_client_queue: int) -> None:
        if max_client_queue <= 0:
            raise ValueError("max_client_queue must be positive")
        self._max_client_queue = max_client_queue
        self._clients: set[RealtimeClient] = set()
        self._failure: str | None = None
        self._failure_event = asyncio.Event()

    @property
    def client_count(self) -> int:
        """Return the number of currently registered websocket consumers."""

        return len(self._clients)

    @property
    def failure(self) -> str | None:
        """Return the safe terminal subscription failure, when one has occurred."""

        return self._failure

    @property
    def failure_event(self) -> asyncio.Event:
        """Signal clients waiting for an event that the subscription has ended."""

        return self._failure_event

    def register(self, codes: set[str], periods: set[str]) -> RealtimeClient:
        """Add a client whose queue is only mutated on this asyncio event loop."""

        client = RealtimeClient(
            queue=asyncio.Queue(maxsize=self._max_client_queue),
            codes=frozenset(codes),
            periods=frozenset(periods),
        )
        self._clients.add(client)
        return client

    def unregister(self, client: RealtimeClient) -> None:
        """Stop retaining a disconnected websocket client."""

        self._clients.discard(client)

    def publish(self, event: MarketEvent) -> None:
        """Deliver an event to matching queues, dropping each full queue's oldest item."""

        for client in tuple(self._clients):
            if event.code not in client.codes or event.period not in client.periods:
                continue
            if client.queue.full():
                client.queue.get_nowait()
                client.dropped += 1
            client.queue.put_nowait(event)

    def fail(self, message: str) -> None:
        """Wake clients with a safe terminal failure instead of leaving queues idle."""

        self._failure = message
        self._failure_event.set()


class SubscriptionRunner:
    """Own the one daemon thread required for the SDK's blocking subscription run loop."""

    def __init__(
        self,
        gateway: AmazingDataGateway,
        codes: tuple[str, ...],
        periods: tuple[str, ...],
        hub: RealtimeHub,
        loop: asyncio.AbstractEventLoop,
        ingress_queue_size: int = DEFAULT_REALTIME_INGRESS_QUEUE_SIZE,
    ) -> None:
        if ingress_queue_size <= 0:
            raise ValueError("ingress_queue_size must be positive")
        self._gateway = gateway
        self._codes = codes
        self._periods = periods
        self._hub = hub
        self._loop = loop
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._active = threading.Event()
        self._failed = False
        self._failure: str | None = None
        self._ingress: Queue[MarketEvent] = Queue(maxsize=ingress_queue_size)
        self._ingress_dropped = 0
        self._wakeup_pending = False

    @property
    def ingress_dropped(self) -> int:
        """Count SDK ingress events evicted before reaching the asyncio dispatcher."""

        with self._lock:
            return self._ingress_dropped

    @property
    def ingress_queue_depth(self) -> int:
        """Expose current bounded ingress backlog separately from client queues."""

        return self._ingress.qsize()

    @property
    def failed(self) -> bool:
        """Whether the blocking SDK run loop ended with a terminal failure."""

        with self._lock:
            return self._failed

    @property
    def failure(self) -> str | None:
        """Return the public-safe terminal failure text, without SDK details."""

        with self._lock:
            return self._failure

    def start(self) -> None:
        """Start exactly one daemon thread and return without waiting for the SDK loop."""

        with self._lock:
            if self._thread is not None:
                return
            self._active.set()
            self._thread = threading.Thread(
                target=self._run,
                name="amazingdata-subscription",
                daemon=True,
            )
            self._thread.start()

    def stop(self) -> None:
        """Deactivate callback delivery without waiting for the non-stoppable SDK loop."""

        with self._lock:
            self._active.clear()
            while not self._ingress.empty():
                self._ingress.get_nowait()

    def _run(self) -> None:
        try:
            self._gateway.run_subscription(self._codes, self._periods, self._emit_from_sdk_thread)
        except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
            with self._lock:
                if not self._active.is_set():
                    return
                self._failed = True
                self._failure = "The market data subscription is unavailable."
                self._schedule_dispatch()
            logging.getLogger(__name__).warning("AmazingData subscription runner failed")

    def _emit_from_sdk_thread(self, event: MarketEvent) -> None:
        with self._lock:
            if not self._active.is_set():
                return
            if self._ingress.full():
                self._ingress.get_nowait()
                self._ingress_dropped += 1
            self._ingress.put_nowait(event)
            self._schedule_dispatch()

    def _schedule_dispatch(self) -> None:
        """Coalesce producer wakeups while holding the ingress state lock."""

        if not self._wakeup_pending:
            self._wakeup_pending = True
            try:
                self._loop.call_soon_threadsafe(self._dispatch)
            except RuntimeError:
                self._wakeup_pending = False
                self._active.clear()

    def _dispatch(self) -> None:
        """Move at most one bounded batch onto loop-owned client queues per wakeup."""

        with self._lock:
            self._wakeup_pending = False
            if not self._active.is_set():
                return
            batch = [self._ingress.get_nowait() for _ in range(self._ingress.qsize())]
            failure = self._failure
        for event in batch:
            self._hub.publish(event)
        if failure is not None:
            self._hub.fail(failure)


__all__ = ["RealtimeConfig", "RealtimeHub", "SubscriptionRunner", "load_realtime_config"]
