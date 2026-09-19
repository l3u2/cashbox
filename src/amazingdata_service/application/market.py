"""Market-data use cases and SDK-independent input vocabulary."""

from __future__ import annotations

from amazingdata_service.core.config import Settings
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.ports import KlineQuery, KlineRow

SECURITY_TYPES = frozenset({"EXTRA_STOCK_A", "EXTRA_INDEX_A", "EXTRA_ETF"})
MARKETS = frozenset({"SH", "SZ", "BJ", "HK"})
CALENDAR_DATA_TYPES = frozenset({"str", "datetime"})
# Values documented by the local AmazingData 1.1.9 SDK. Keep this mapping outside routes.
KLINE_PERIODS = frozenset(
    {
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


class InvalidMarketRequest(ValueError):
    """Raised when a request exceeds a configured application boundary."""


class MarketService:
    """Invoke market operations through the single serialized SDK executor."""

    def __init__(self, executor: SerializedSdkExecutor, settings: Settings) -> None:
        self._executor = executor
        self._settings = settings

    async def securities(self, security_type: str) -> list[dict[str, object]]:
        """Return the selected supported security universe."""

        return await self._executor.call("get_securities", security_type)

    async def calendar(self, market: str, data_type: str) -> list[str]:
        """Return calendar values for the selected supported market."""

        return await self._executor.call("get_calendar", market, data_type)

    async def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        """Query K-lines while enforcing deployment-specific request limits."""

        if len(query.codes) > self._settings.max_query_codes:
            raise InvalidMarketRequest("Too many security codes")
        if (query.end_date - query.begin_date).days + 1 > self._settings.max_query_days:
            raise InvalidMarketRequest("Date range exceeds configured limit")
        return await self._executor.call("query_klines", query)
