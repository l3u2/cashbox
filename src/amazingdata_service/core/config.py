from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_REALTIME_CLIENT_QUEUE_SIZE = 100
DEFAULT_REALTIME_INGRESS_QUEUE_SIZE = 1000
SUPPORTED_REALTIME_PERIODS = frozenset(
    {
        "snapshot",
        "min1",
        "min3",
        "min5",
        "min10",
        "min15",
        "min30",
        "min60",
        "min120",
        "day",
        "week",
        "month",
        "season",
        "year",
    }
)


@dataclass(frozen=True, slots=True)
class RealtimeConfig:
    """The fixed set of SDK subscriptions exposed to websocket clients."""

    codes: tuple[str, ...]
    periods: tuple[str, ...]
    client_queue_size: int
    ingress_queue_size: int = DEFAULT_REALTIME_INGRESS_QUEUE_SIZE

    @property
    def enabled(self) -> bool:
        """Whether there is a non-empty configured subscription universe."""

        return bool(self.codes and self.periods)


def load_realtime_config(path: Path) -> RealtimeConfig:
    """Load and strictly validate the optional ``[realtime]`` collection settings."""

    if not path.exists():
        return RealtimeConfig((), (), DEFAULT_REALTIME_CLIENT_QUEUE_SIZE)

    with path.open("rb") as config_file:
        document = tomllib.load(config_file)
    table = document.get("realtime")
    if table is None:
        return RealtimeConfig((), (), DEFAULT_REALTIME_CLIENT_QUEUE_SIZE)
    if not isinstance(table, Mapping):
        raise TypeError("realtime configuration must be a table")

    unknown_keys = set(table) - {
        "enabled", "codes", "periods", "client_queue_size", "ingress_queue_size"
    }
    if unknown_keys:
        raise ValueError("realtime configuration contains unsupported keys")

    enabled = _require_boolean(table.get("enabled", False), "realtime enabled")
    codes = _require_unique_strings(table.get("codes", []), "realtime codes")
    periods = _require_unique_strings(table.get("periods", []), "realtime periods")
    unsupported_periods = set(periods) - SUPPORTED_REALTIME_PERIODS
    if unsupported_periods:
        raise ValueError("realtime configuration contains unsupported periods")

    queue_size = table.get("client_queue_size", DEFAULT_REALTIME_CLIENT_QUEUE_SIZE)
    if not isinstance(queue_size, int) or isinstance(queue_size, bool) or queue_size <= 0:
        raise ValueError("realtime client_queue_size must be positive")
    ingress_size = table.get("ingress_queue_size", DEFAULT_REALTIME_INGRESS_QUEUE_SIZE)
    if not isinstance(ingress_size, int) or isinstance(ingress_size, bool) or ingress_size <= 0:
        raise ValueError("realtime ingress_queue_size must be positive")
    if enabled and (not codes or not periods):
        raise ValueError("enabled realtime configuration requires codes and periods")
    if not enabled:
        return RealtimeConfig((), (), queue_size, ingress_size)
    return RealtimeConfig(codes, periods, queue_size, ingress_size)


def _require_boolean(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise TypeError(f"{name} must be a boolean")
    return value


def _require_unique_strings(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
        raise ValueError(f"{name} must be a list of non-empty strings")
    result = tuple(value)
    if len(result) != len(set(result)):
        raise ValueError(f"{name} must not contain duplicates")
    return result


class Settings(BaseSettings):
    """Runtime configuration loaded from the local environment."""

    model_config = SettingsConfigDict(env_file=".env", env_prefix="AMAZINGDATA_", extra="ignore")

    http_host: str = "127.0.0.1"
    http_port: int = 8000
    http_workers: int = 1
    username: str | None = None
    password: str | None = None
    endpoints: str = ""
    sdk_timeout_seconds: float = 30.0
    max_query_codes: int = 100
    max_query_days: int = 366
    collection_config_path: str = "config/collection.toml"
    data_root: str = "data"
    max_stored_query_rows: int = Field(default=10_000, gt=0)
    collection_worker_stop_timeout_seconds: float = Field(default=1.0, gt=0)
