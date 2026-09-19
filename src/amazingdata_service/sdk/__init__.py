"""SDK contracts and data normalization for the AmazingData gateway."""

from amazingdata_service.sdk.normalize import DataShapeError, normalize_kline_frames
from amazingdata_service.sdk.ports import (
    AmazingDataGateway,
    Endpoint,
    GatewayStatus,
    KlineQuery,
    KlineRow,
    MarketEvent,
)

__all__ = [
    "AmazingDataGateway",
    "DataShapeError",
    "Endpoint",
    "GatewayStatus",
    "KlineQuery",
    "KlineRow",
    "MarketEvent",
    "normalize_kline_frames",
]
