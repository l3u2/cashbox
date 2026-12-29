from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from amazingdata_service.storage.parquet import KlinePeriod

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


@dataclass(frozen=True, slots=True)
class KlineSchedule:
    """The explicit daily K-line collection window and payload configuration."""

    enabled: bool
    hour: int
    minute: int
    timezone: str
    codes: tuple[str, ...]
    period: str
    lookback_days: int
    batch_size: int


@dataclass(frozen=True, slots=True)
class LimitUpScreenConfig:
    """Fixed close-time settings for the Shenzhen first-limit screen job."""

    enabled: bool
    hour: int
    minute: int
    timezone: str


@dataclass(frozen=True, slots=True)
class CollectionConfig:
    """Strict optional collection settings for realtime and scheduled work."""

    realtime: RealtimeConfig
    schedule: KlineSchedule
    limit_up_screen: LimitUpScreenConfig

    @classmethod
    def from_toml(cls, path: Path) -> CollectionConfig:
        """Load strict TOML settings, disabling collection modes when absent."""

        if not path.exists():
            return cls(_disabled_realtime(), _disabled_schedule(), _disabled_limit_up_screen())
        with path.open("rb") as config_file:
            document = tomllib.load(config_file)
        if not isinstance(document, Mapping):
            raise TypeError("collection configuration must be a TOML table")
        unknown_keys = set(document) - {"realtime", "schedule", "limit_up_screen"}
        if unknown_keys:
            raise ValueError("collection configuration contains unsupported tables")
        return cls(
            realtime=_parse_realtime(document.get("realtime")),
            schedule=_parse_schedule(document.get("schedule")),
            limit_up_screen=_parse_limit_up_screen(document.get("limit_up_screen")),
        )


def load_realtime_config(path: Path) -> RealtimeConfig:
    """Load the realtime portion of the strict collection configuration."""

    return CollectionConfig.from_toml(path).realtime


def _disabled_realtime() -> RealtimeConfig:
    return RealtimeConfig((), (), DEFAULT_REALTIME_CLIENT_QUEUE_SIZE)


def _parse_realtime(table: Any) -> RealtimeConfig:
    """Validate the optional ``[realtime]`` collection settings."""

    if table is None:
        return _disabled_realtime()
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


def _disabled_schedule() -> KlineSchedule:
    return KlineSchedule(False, 18, 0, "Asia/Shanghai", (), "day", 1, 50)


def _disabled_limit_up_screen() -> LimitUpScreenConfig:
    return LimitUpScreenConfig(False, 16, 10, "Asia/Shanghai")


def _parse_limit_up_screen(table: Any) -> LimitUpScreenConfig:
    """Validate the optional ``[limit_up_screen]`` close-job settings."""

    defaults = _disabled_limit_up_screen()
    if table is None:
        return defaults
    if not isinstance(table, Mapping):
        raise TypeError("limit_up_screen configuration must be a table")
    allowed_keys = {"enabled", "hour", "minute", "timezone"}
    unknown_keys = set(table) - allowed_keys
    if unknown_keys:
        raise ValueError("limit_up_screen configuration contains unsupported keys")
    enabled = _require_boolean(table.get("enabled", False), "limit_up_screen enabled")
    if not enabled:
        return defaults
    if allowed_keys - set(table):
        raise ValueError("enabled limit_up_screen configuration requires all fields")
    hour = _require_integer(table.get("hour"), "limit_up_screen hour", 0, 23)
    minute = _require_integer(table.get("minute"), "limit_up_screen minute", 0, 59)
    timezone = table.get("timezone")
    if hour != 16 or minute != 10 or timezone != "Asia/Shanghai":
        raise ValueError("limit_up_screen must use hour=16, minute=10, timezone=Asia/Shanghai")
    return LimitUpScreenConfig(True, 16, 10, "Asia/Shanghai")


def _parse_schedule(table: Any) -> KlineSchedule:
    """Validate the optional opt-in ``[schedule]`` collection settings."""

    defaults = _disabled_schedule()
    if table is None:
        return defaults
    if not isinstance(table, Mapping):
        raise TypeError("schedule configuration must be a table")
    allowed_keys = {
        "enabled", "hour", "minute", "timezone", "codes", "period", "lookback_days", "batch_size"
    }
    unknown_keys = set(table) - allowed_keys
    if unknown_keys:
        raise ValueError("schedule configuration contains unsupported keys")
    enabled = _require_boolean(table.get("enabled", False), "schedule enabled")
    if enabled and allowed_keys - set(table):
        raise ValueError("enabled schedule configuration requires all fields")
    hour = _require_integer(table.get("hour", defaults.hour), "schedule hour", 0, 23)
    minute = _require_integer(table.get("minute", defaults.minute), "schedule minute", 0, 59)
    timezone = table.get("timezone", defaults.timezone)
    if timezone != "Asia/Shanghai":
        raise ValueError("schedule timezone must be Asia/Shanghai")
    codes = _require_nonblank_unique_strings(table.get("codes", []), "schedule codes")
    period = table.get("period", defaults.period)
    try:
        KlinePeriod(period)
    except (TypeError, ValueError) as error:
        raise ValueError("schedule period is unsupported") from error
    lookback_days = _require_integer(
        table.get("lookback_days", defaults.lookback_days), "schedule lookback_days", 1
    )
    batch_size = _require_integer(
        table.get("batch_size", defaults.batch_size), "schedule batch_size", 1, 100
    )
    if enabled and not codes:
        raise ValueError("enabled schedule configuration requires codes")
    return KlineSchedule(enabled, hour, minute, timezone, codes, period, lookback_days, batch_size)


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


def _require_nonblank_unique_strings(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        raise ValueError(f"{name} must be a list of non-blank strings")
    result = tuple(value)
    if len(result) != len(set(result)):
        raise ValueError(f"{name} must not contain duplicates")
    return result


def _require_integer(value: Any, name: str, minimum: int, maximum: int | None = None) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")
    if value < minimum or (maximum is not None and value > maximum):
        raise ValueError(f"{name} is outside the supported range")
    return value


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
    dingtalk_webhook_url: str = ""
