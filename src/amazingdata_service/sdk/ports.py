"""Pure domain contracts used by the AmazingData gateway."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Protocol

from amazingdata_service.application.limit_up_screen import IndustryMembership, StockDay
from amazingdata_service.core.time import exchange_local_datetime


@dataclass(frozen=True, slots=True)
class Endpoint:
    host: str
    port: int


@dataclass(frozen=True, slots=True)
class GatewayStatus:
    available: bool
    logged_in: bool
    endpoint_index: int | None
    version: str | None
    detail: str | None


@dataclass(frozen=True, slots=True)
class KlineQuery:
    codes: tuple[str, ...]
    begin_date: date
    end_date: date
    period: str


@dataclass(frozen=True, slots=True)
class KlineRow:
    code: str
    kline_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    period: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "kline_time", exchange_local_datetime(self.kline_time))


@dataclass(frozen=True, slots=True)
class MarketEvent:
    """A JSON-safe market update emitted by a configured SDK subscription."""

    type: str
    code: str
    period: str
    timestamp: datetime
    data: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, "timestamp", exchange_local_datetime(self.timestamp))


class AmazingDataGateway(Protocol):
    def connect(self) -> GatewayStatus: ...

    def disconnect(self) -> None: ...

    def status(self) -> GatewayStatus: ...

    def get_securities(self, security_type: str) -> list[dict[str, Any]]: ...

    def get_calendar(self, market: str, data_type: str) -> list[str]: ...

    def query_klines(self, query: KlineQuery) -> list[KlineRow]: ...

    def run_subscription(
        self,
        codes: tuple[str, ...],
        periods: tuple[str, ...],
        emit: Callable[[MarketEvent], None],
    ) -> None: ...

    def get_shenzhen_stock_codes(self) -> tuple[str, ...]: ...

    def get_stock_days(
        self,
        codes: tuple[str, ...],
        begin_date: date,
        end_date: date,
    ) -> tuple[StockDay, ...]: ...

    def get_level2_memberships(self) -> tuple[IndustryMembership, ...]: ...

    def get_security_names(self, codes: tuple[str, ...]) -> dict[str, str]: ...
