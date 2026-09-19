"""Single-worker execution for blocking AmazingData SDK calls."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any

from amazingdata_service.core.errors import (
    SdkError,
    SdkTimeoutError,
    SdkUnavailableError,
    SdkUpstreamError,
)
from amazingdata_service.sdk.ports import AmazingDataGateway


class SerializedSdkExecutor:
    """Serialize SDK work and degrade whenever a native call outlives its caller."""

    def __init__(self, gateway: AmazingDataGateway, timeout_seconds: float) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._gateway = gateway
        self._timeout_seconds = timeout_seconds
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="amazingdata-sdk")
        self._call_lock = asyncio.Lock()
        self._degraded = False
        self._closed = False
        self._pending: set[asyncio.Future] = set()

    @property
    def degraded(self) -> bool:
        """Whether unfinished native work has made further calls unsafe."""

        return self._degraded

    async def call(self, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """Await one gateway method, rejecting all later work after a timeout."""

        async with self._call_lock:
            if self._degraded or self._closed:
                raise SdkUnavailableError("AmazingData SDK is unavailable")
            method = getattr(self._gateway, method_name, None)
            if not isinstance(method, Callable):
                raise SdkUnavailableError("AmazingData SDK method is unavailable")
            loop = asyncio.get_running_loop()
            call = loop.run_in_executor(self._executor, partial(method, *args, **kwargs))
            self._pending.add(call)
            call.add_done_callback(self._consume_completion)
            try:
                return await asyncio.wait_for(asyncio.shield(call), timeout=self._timeout_seconds)
            except asyncio.CancelledError:
                if not call.done():
                    self._degraded = True
                raise
            except TimeoutError:
                self._degraded = True
                raise SdkTimeoutError("AmazingData SDK call timed out") from None
            except SdkError:
                raise
            except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
                raise SdkUpstreamError("AmazingData SDK request failed") from None

    def _consume_completion(self, future: asyncio.Future) -> None:
        self._pending.discard(future)
        if not future.cancelled():
            future.exception()

    def shutdown(self, wait: bool = False) -> None:
        """Reject submissions and never wait on potentially orphaned native work."""

        self._closed = True
        can_wait = wait and not self._degraded and not self._pending
        self._executor.shutdown(wait=can_wait, cancel_futures=True)
