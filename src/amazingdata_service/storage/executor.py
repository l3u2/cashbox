r"""One lifecycle-owned thread for coordinated DuckDB and Parquet access.

Run service: .\.venv\Scripts\python.exe -m amazingdata_service serve
Verify: .\.venv\Scripts\python.exe -m pytest tests/integration/test_collection_regressions.py -q
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from amazingdata_service.core.storage_health import (
    StorageComponent,
    StorageHealth,
    StorageUnavailableError,
)


class SerializedStorageExecutor:
    """Serialize archive reads, replacements, metadata writes, and final close."""

    def __init__(
        self,
        health: StorageHealth,
        on_failure: Callable[[StorageComponent], None],
    ) -> None:
        self._health = health
        self._on_failure = on_failure
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="amazingdata-storage")
        self.closed = False

    async def call(
        self,
        component: StorageComponent,
        operation: Callable[..., Any],
        *args: Any,
        recovery: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Check health in the serial thread, so queued work observes preceding failures."""

        if self.closed:
            raise StorageUnavailableError("Persistent K-line storage is unavailable")

        def execute():
            if self.closed:
                raise StorageUnavailableError("Persistent K-line storage is unavailable")
            if recovery:
                # Only the terminal failure record may use healthy DuckDB after a Parquet outage.
                if component != "duckdb" or not self._health.duckdb_ready:
                    raise StorageUnavailableError("Persistent K-line storage is unavailable")
            else:
                self._health.require_ready()
            try:
                return operation(*args, **kwargs)
            except (ValueError, TypeError, ArithmeticError, StorageUnavailableError):
                raise
            except Exception:
                self._on_failure(component)
                raise

        future = asyncio.get_running_loop().run_in_executor(self._executor, execute)
        future.add_done_callback(_consume_completion)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            if not future.done():
                # An unobserved operation may still mutate storage; stop all new work.
                self._on_failure(component)
            raise

    async def shutdown(self, close: Callable[[], None] | None, timeout_seconds: float) -> None:
        """Reject queued work and close on the same thread after any active operation.

        If an operation is stuck, return within the deadline and leave close queued behind it.
        Never close DuckDB concurrently with an in-flight query or join an unsafe thread.
        """

        if self.closed:
            return
        self.closed = True
        try:
            if close is not None:
                future = asyncio.get_running_loop().run_in_executor(self._executor, close)
                future.add_done_callback(_consume_completion)
                try:
                    await asyncio.wait_for(asyncio.shield(future), timeout=timeout_seconds)
                except Exception:  # noqa: BLE001,S110 - cleanup must remain bounded and masked.
                    pass
        finally:
            # Keep the final close queued; earlier guarded calls will reject after closed=True.
            self._executor.shutdown(wait=False, cancel_futures=False)


def _consume_completion(future: asyncio.Future) -> None:
    if not future.cancelled():
        future.exception()
