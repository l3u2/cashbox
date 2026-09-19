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
    """Run blocking gateway methods one at a time and degrade permanently on timeout."""

    def __init__(self, gateway: AmazingDataGateway, timeout_seconds: float) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._gateway = gateway
        self._timeout_seconds = timeout_seconds
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="amazingdata-sdk")
        self._call_lock = asyncio.Lock()
        self._degraded = False

    @property
    def degraded(self) -> bool:
        """Whether a timed-out native call has made further work unsafe."""

        return self._degraded

    async def call(self, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """Await one gateway method, rejecting all later work after a timeout."""

        async with self._call_lock:
            if self._degraded:
                raise SdkUnavailableError("AmazingData SDK is degraded")
            method = getattr(self._gateway, method_name, None)
            if not isinstance(method, Callable):
                raise SdkUnavailableError("AmazingData SDK method is unavailable")
            loop = asyncio.get_running_loop()
            call = loop.run_in_executor(self._executor, partial(method, *args, **kwargs))
            try:
                return await asyncio.wait_for(call, timeout=self._timeout_seconds)
            except TimeoutError:
                self._degraded = True
                raise SdkTimeoutError("AmazingData SDK call timed out") from None
            except SdkError:
                raise
            except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
                raise SdkUpstreamError("AmazingData SDK request failed") from None

    def shutdown(self, wait: bool = True) -> None:
        """Release the owned worker after callers have stopped submitting work."""

        self._executor.shutdown(wait=wait, cancel_futures=True)
