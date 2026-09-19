"""Validated REST endpoints for reference data and historical K-lines."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field, model_validator

from amazingdata_service.api.dependencies import get_market_service
from amazingdata_service.application.market import (
    CALENDAR_DATA_TYPES,
    KLINE_PERIODS,
    MARKETS,
    SECURITY_TYPES,
    InvalidMarketRequest,
    MarketService,
)
from amazingdata_service.sdk.ports import KlineQuery, KlineRow

router = APIRouter(prefix="/api/v1")
_CODE_PATTERN = r"^[0-9A-Z]{5,8}\.(SH|SZ|BJ|HK|CFFEX)$"


class KlineRequest(BaseModel):
    """Public request form for a bounded historical K-line query."""

    codes: list[Annotated[str, Field(pattern=_CODE_PATTERN)]] = Field(min_length=1)
    begin_date: date
    end_date: date
    period: str

    @model_validator(mode="after")
    def validate_supported_values(self) -> KlineRequest:
        """Reject unsupported period values and ranges above the default API maximum."""

        if self.period not in KLINE_PERIODS:
            raise ValueError("period is unsupported")
        if self.end_date < self.begin_date:
            raise ValueError("end_date must not precede begin_date")
        if (self.end_date - self.begin_date).days + 1 > 366:
            raise ValueError("date range must not exceed 366 days")
        return self

    def to_query(self) -> KlineQuery:
        """Convert validated transport data into the SDK boundary DTO."""

        return KlineQuery(
            codes=tuple(self.codes),
            begin_date=self.begin_date,
            end_date=self.end_date,
            period=self.period,
        )


class KlineItem(BaseModel):
    """Stable JSON representation of a normalized K-line row."""

    code: str
    kline_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    period: str

    @classmethod
    def from_row(cls, row: KlineRow) -> KlineItem:
        """Map a domain DTO without exposing SDK frame details."""

        return cls(
            code=row.code,
            kline_time=row.kline_time,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
            amount=row.amount,
            period=row.period,
        )


class KlineResponse(BaseModel):
    """Envelope for K-line query results."""

    items: list[KlineItem]


def _require_supported(value: str, allowed: frozenset[str]) -> str:
    if value not in allowed:
        raise InvalidMarketRequest("Unsupported market request value")
    return value


@router.get("/securities")
async def securities(
    security_type: Annotated[str, Query()],
    service: Annotated[MarketService, Depends(get_market_service)],
) -> dict[str, list[dict[str, object]]]:
    """List supported securities by type."""

    return {"items": await service.securities(_require_supported(security_type, SECURITY_TYPES))}


@router.get("/calendar")
async def calendar(
    market: Annotated[str, Query()],
    data_type: Annotated[str, Query()],
    service: Annotated[MarketService, Depends(get_market_service)],
) -> dict[str, list[str]]:
    """Return supported market calendar values."""

    return {
        "items": await service.calendar(
            _require_supported(market, MARKETS),
            _require_supported(data_type, CALENDAR_DATA_TYPES),
        )
    }


@router.post("/klines/query", response_model=KlineResponse)
async def query_klines(
    request: KlineRequest,
    service: Annotated[MarketService, Depends(get_market_service)],
) -> KlineResponse:
    """Query normalized historical K-lines without persisting them."""

    rows = await service.query_klines(request.to_query())
    return KlineResponse(items=[KlineItem.from_row(row) for row in rows])
