"""Runtime health state for lifecycle-owned persistent K-line storage."""

from __future__ import annotations

from typing import Literal

StorageComponent = Literal["duckdb", "parquet"]


class StorageUnavailableError(RuntimeError):
    """Raised when a persistent-storage operation cannot be safely served."""


class StorageHealth:
    """Track independently observable DuckDB and Parquet availability."""

    def __init__(self) -> None:
        self._duckdb_ready = False
        self._parquet_ready = False

    @property
    def duckdb_ready(self) -> bool:
        """Whether DuckDB operations may be attempted."""

        return self._duckdb_ready

    @property
    def parquet_ready(self) -> bool:
        """Whether the Parquet store is available for reads and writes."""

        return self._parquet_ready

    @property
    def ready(self) -> bool:
        """Whether all storage operations may be served."""

        return self._duckdb_ready and self._parquet_ready

    def mark_ready(self, component: StorageComponent) -> None:
        """Mark one successfully initialized storage component available."""

        if component == "duckdb":
            self._duckdb_ready = True
        else:
            self._parquet_ready = True

    def mark_unavailable(self, component: StorageComponent) -> None:
        """Downgrade one storage component after an operation failure or teardown."""

        if component == "duckdb":
            self._duckdb_ready = False
        else:
            self._parquet_ready = False

    def reset(self) -> None:
        """Mark both components unavailable before lifecycle initialization."""

        self._duckdb_ready = False
        self._parquet_ready = False

    def require_ready(self) -> None:
        """Reject submissions and claims whenever either storage component is unavailable."""

        if not self.ready:
            raise StorageUnavailableError("Persistent K-line storage is unavailable")
