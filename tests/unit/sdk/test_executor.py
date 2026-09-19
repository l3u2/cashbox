"""Tests for serialized blocking SDK execution."""

from __future__ import annotations

import asyncio
import threading

import pytest


class BlockingGateway:
    def __init__(self) -> None:
        self.release = threading.Event()

    def get_calendar(self, market: str, data_type: str) -> list[str]:
        self.release.wait(timeout=1)
        return [market, data_type]


class SerialGateway:
    def __init__(self) -> None:
        self.release = threading.Event()
        self.started = threading.Event()
        self.running = 0
        self.max_running = 0
        self.lock = threading.Lock()

    def get_calendar(self, market: str, data_type: str) -> list[str]:
        with self.lock:
            self.running += 1
            self.max_running = max(self.max_running, self.running)
            self.started.set()
        self.release.wait(timeout=1)
        with self.lock:
            self.running -= 1
        return [market, data_type]


@pytest.mark.asyncio
async def test_timeout_marks_executor_degraded() -> None:
    from amazingdata_service.core.errors import SdkTimeoutError, SdkUnavailableError
    from amazingdata_service.sdk.executor import SerializedSdkExecutor

    gateway = BlockingGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=0.01)
    try:
        with pytest.raises(SdkTimeoutError):
            await executor.call("get_calendar", "SH", "str")
        assert executor.degraded is True
        with pytest.raises(SdkUnavailableError):
            await executor.call("get_calendar", "SH", "str")
    finally:
        gateway.release.set()
        executor.shutdown(wait=True)


@pytest.mark.asyncio
async def test_executor_runs_at_most_one_sdk_call_at_a_time() -> None:
    from amazingdata_service.sdk.executor import SerializedSdkExecutor

    gateway = SerialGateway()
    executor = SerializedSdkExecutor(gateway, timeout_seconds=1)
    try:
        first = asyncio.create_task(executor.call("get_calendar", "SH", "trade"))
        await asyncio.to_thread(gateway.started.wait, 1)
        second = asyncio.create_task(executor.call("get_calendar", "SZ", "trade"))
        await asyncio.sleep(0.02)
        assert gateway.max_running == 1
        gateway.release.set()
        assert await first == ["SH", "trade"]
        assert await second == ["SZ", "trade"]
        assert gateway.max_running == 1
    finally:
        gateway.release.set()
        executor.shutdown(wait=True)
