"""Lazy adapter around the private AmazingData SDK."""

from __future__ import annotations

import importlib
import inspect
import logging
import math
from collections.abc import Callable, Mapping
from datetime import date, datetime
from enum import Enum
from types import ModuleType
from typing import Any

from amazingdata_service.core.config import Settings
from amazingdata_service.core.errors import (
    SdkAuthenticationError,
    SdkUnavailableError,
    SdkUpstreamError,
)
from amazingdata_service.core.logging import configured_logger
from amazingdata_service.core.time import exchange_local_datetime
from amazingdata_service.sdk.normalize import normalize_kline_frames
from amazingdata_service.sdk.ports import (
    Endpoint,
    GatewayStatus,
    KlineQuery,
    KlineRow,
    MarketEvent,
)

_PERIOD_ATTRIBUTES = {
    "snapshot": "snapshot",
    "min1": "min1",
    "min3": "min3",
    "min5": "min5",
    "min10": "min10",
    "min15": "min15",
    "min30": "min30",
    "min60": "min60",
    "min120": "min120",
    "day": "day",
    "week": "week",
    "month": "month",
    "season": "season",
    "year": "year",
}
_SNAPSHOT_FIELD_NAMES = (
    "code",
    "trade_time",
    "pre_close",
    "open",
    "high",
    "low",
    "close",
    "last",
    "volume",
    "amount",
    "bid_price1",
    "bid_price2",
    "bid_price3",
    "bid_price4",
    "bid_price5",
    "ask_price1",
    "ask_price2",
    "ask_price3",
    "ask_price4",
    "ask_price5",
    "bid_volume1",
    "bid_volume2",
    "bid_volume3",
    "bid_volume4",
    "bid_volume5",
    "ask_volume1",
    "ask_volume2",
    "ask_volume3",
    "ask_volume4",
    "ask_volume5",
)
_KLINE_FIELD_NAMES = ("code", "kline_time", "open", "high", "low", "close", "volume", "amount")
_MISSING = object()
# AmazingData 1.1.9 accepts these keys and maps them internally to SSE/SZSE/NEEQ.
_CALENDAR_MARKETS = {"SH": "SH", "SZ": "SZ", "BJ": "BJ"}


def parse_endpoints(value: str) -> tuple[Endpoint, ...]:
    """Parse comma-separated ``host:port`` values without reordering them."""

    if not value.strip():
        return ()

    endpoints: list[Endpoint] = []
    for configured in value.split(","):
        host, separator, port_value = configured.strip().rpartition(":")
        if not separator or not host or not port_value:
            raise ValueError("endpoint configuration is invalid")
        try:
            port = int(port_value)
        except ValueError as error:
            raise ValueError("endpoint configuration is invalid") from error
        if not 1 <= port <= 65535:
            raise ValueError("endpoint configuration is invalid")
        endpoints.append(Endpoint(host=host, port=port))
    return tuple(endpoints)


def _load_amazingdata() -> ModuleType:
    """Import the private SDK only when a connection is actually requested."""

    return importlib.import_module("AmazingData")


class RealAmazingDataGateway:
    """Adapt the documented AmazingData 1.1.9 calls to domain contracts."""

    def __init__(
        self,
        settings: Settings,
        module_loader: Callable[[], ModuleType] = _load_amazingdata,
    ) -> None:
        self._settings = settings
        self._module_loader = module_loader
        self._module: ModuleType | None = None
        self._endpoint_index: int | None = None
        self._logged_in = False
        self._logger = configured_logger(
            secrets=(settings.username or "", settings.password or "", *_endpoint_hosts(settings.endpoints)),
            logger=logging.getLogger(__name__),
        )

    def connect(self) -> GatewayStatus:
        """Log in using configured endpoints in order, stopping at first success."""

        if self._logged_in:
            return self.status()
        if not self._settings.username or not self._settings.password:
            raise SdkAuthenticationError("AmazingData credentials are not configured")
        try:
            endpoints = parse_endpoints(self._settings.endpoints)
        except ValueError as error:
            raise SdkAuthenticationError("AmazingData endpoints are not configured") from error
        if not endpoints:
            raise SdkAuthenticationError("AmazingData endpoints are not configured")

        module = self._load_module()
        for index, endpoint in enumerate(endpoints):
            try:
                # The SDK documents successful login by completing without an exception.
                module.login(
                    username=self._settings.username,
                    password=self._settings.password,
                    host=endpoint.host,
                    port=endpoint.port,
                )
            except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
                self._logger.warning("AmazingData login failed for configured endpoint index %s", index)
                continue
            self._module = module
            self._endpoint_index = index
            self._logged_in = True
            return self.status()

        raise SdkAuthenticationError("AmazingData authentication failed")

    def disconnect(self) -> None:
        """Best-effort logout once, clearing local session state even on SDK failure."""

        if not self._logged_in:
            return
        module = self._module
        self._logged_in = False
        self._endpoint_index = None
        try:
            module.logout(self._settings.username)
        except Exception:  # noqa: BLE001 - SDK errors may contain private session details.
            raise SdkUpstreamError("AmazingData logout failed") from None

    def status(self) -> GatewayStatus:
        """Return state without revealing endpoint or account values."""

        return GatewayStatus(
            available=self._logged_in,
            logged_in=self._logged_in,
            endpoint_index=self._endpoint_index,
            version=self._version() if self._logged_in else None,
            detail=None if self._logged_in else "AmazingData is not connected",
        )

    def get_securities(self, security_type: str) -> list[dict[str, Any]]:
        """Fetch securities through the SDK's documented ``get_code_info`` method."""

        try:
            result = _call_with_supported_keywords(
                self._base_data().get_code_info, {"security_type": security_type}
            )
            return _as_records(result)
        except (SdkUnavailableError, SdkUpstreamError):
            raise
        except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
            raise SdkUpstreamError("AmazingData request failed") from None

    def get_calendar(self, market: str, data_type: str) -> list[str]:
        """Fetch calendar values using only keyword names advertised by the SDK signature."""

        try:
            result = _call_with_supported_keywords(
                self._base_data().get_calendar,
                {"market": _CALENDAR_MARKETS[market], "data_type": data_type},
            )
            return [_calendar_as_string(value) for value in result]
        except (SdkUnavailableError, SdkUpstreamError):
            raise
        except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
            raise SdkUpstreamError("AmazingData request failed") from None

    def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        """Query historical K-lines and normalize the SDK's per-code frames."""

        try:
            base_data = self._base_data()
            calendar = _call_without_arguments(base_data.get_calendar)
            market_data = self._require_module().MarketData(calendar)
            frames = _call_with_supported_keywords(
                market_data.query_kline,
                {
                    "code_list": list(query.codes),
                    "begin_date": int(query.begin_date.strftime("%Y%m%d")),
                    "end_date": int(query.end_date.strftime("%Y%m%d")),
                    "period": _sdk_period(self._require_module(), query.period),
                },
            )
            if not isinstance(frames, Mapping):
                raise TypeError("SDK K-line response is not a mapping")
            return normalize_kline_frames(frames, period=query.period)
        except (SdkUnavailableError, SdkUpstreamError):
            raise
        except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
            raise SdkUpstreamError("AmazingData request failed") from None

    def run_subscription(
        self,
        codes: tuple[str, ...],
        periods: tuple[str, ...],
        emit: Callable[[MarketEvent], None],
    ) -> None:
        """Register each configured callback and enter the SDK's one blocking run loop."""

        try:
            module = self._require_module()
            sub_data = module.SubscribeData()
            for period in periods:
                sdk_period = _sdk_period(module, period)
                decorator = sub_data.register(code_list=list(codes), period=sdk_period)
                decorator(_subscription_callback(period, emit))
            sub_data.run()
        except (SdkUnavailableError, SdkUpstreamError):
            raise
        except Exception:  # noqa: BLE001 - private SDK errors have no stable public hierarchy.
            raise SdkUpstreamError("AmazingData subscription failed") from None

    def _load_module(self) -> ModuleType:
        if self._module is not None:
            return self._module
        try:
            return self._module_loader()
        except Exception:  # noqa: BLE001 - private SDK import errors have no stable public hierarchy.
            raise SdkUnavailableError("AmazingData SDK is unavailable") from None

    def _require_module(self) -> ModuleType:
        if not self._logged_in:
            raise SdkUnavailableError("AmazingData is not connected")
        return self._load_module()

    def _base_data(self) -> Any:
        return self._require_module().BaseData()

    def _version(self) -> str | None:
        module = self._module
        version = getattr(module, "__version__", None) if module is not None else None
        return version if isinstance(version, str) else None


def _endpoint_hosts(value: str) -> tuple[str, ...]:
    """Extract potential hosts solely so they can be redacted before login."""

    return tuple(part.strip().rpartition(":")[0] for part in value.split(",") if part.strip())


def _call_with_supported_keywords(method: Callable[..., Any], values: Mapping[str, Any]) -> Any:
    signature = inspect.signature(method)
    parameters = signature.parameters
    accepts_kwargs = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )
    selected = {
        name: value
        for name, value in values.items()
        if name in parameters or accepts_kwargs
    }
    missing = [
        parameter.name
        for parameter in parameters.values()
        if parameter.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        and parameter.default is inspect.Parameter.empty
        and parameter.name not in selected
    ]
    if missing:
        raise SdkUpstreamError("AmazingData SDK signature is unsupported")
    return method(**selected)


def _call_without_arguments(method: Callable[..., Any]) -> Any:
    signature = inspect.signature(method)
    required = [
        parameter.name
        for parameter in signature.parameters.values()
        if parameter.kind
        in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        and parameter.default is inspect.Parameter.empty
    ]
    if required:
        raise SdkUpstreamError("AmazingData SDK signature is unsupported")
    return method()


def _as_records(value: Any) -> list[dict[str, Any]]:
    if hasattr(value, "to_dict"):
        records = value.to_dict(orient="records")
    else:
        records = value
    return [dict(record) for record in records]


def _calendar_as_string(value: Any) -> str:
    if isinstance(value, datetime):
        return exchange_local_datetime(value).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return date.fromisoformat(str(value)).strftime("%Y%m%d")


def _sdk_period(module: ModuleType, period: str) -> Any:
    attribute = _PERIOD_ATTRIBUTES.get(period)
    if attribute is None:
        raise SdkUpstreamError("AmazingData period is unsupported")
    try:
        return getattr(module.constant.Period, attribute).value
    except AttributeError:
        raise SdkUpstreamError("AmazingData SDK period is unsupported") from None


def _subscription_callback(
    configured_period: str, emit: Callable[[MarketEvent], None]
) -> Callable[[Any, Any], None]:
    def callback(data: Any, _: Any) -> None:
        try:
            event = _market_event_from_sdk(data, configured_period)
        except (SdkUpstreamError, TypeError, ValueError):
            logging.getLogger(__name__).warning("Skipping malformed AmazingData subscription event")
            return
        emit(event)

    return callback


def _market_event_from_sdk(data: Any, period: str) -> MarketEvent:
    field_names, timestamp_name = (
        (_SNAPSHOT_FIELD_NAMES, "trade_time")
        if period == "snapshot"
        else (_KLINE_FIELD_NAMES, "kline_time")
    )
    values = _documented_event_values(data, field_names)
    code = values.get("code")
    timestamp = _as_event_timestamp(values.get(timestamp_name))
    if not isinstance(code, str) or not code or timestamp is None:
        raise SdkUpstreamError("AmazingData subscription event is invalid")
    values[timestamp_name] = timestamp
    return MarketEvent(
        type="snapshot" if period == "snapshot" else "kline",
        code=code,
        period=period,
        timestamp=timestamp,
        data={name: _json_safe_value(value) for name, value in values.items()},
    )


def _documented_event_values(data: Any, field_names: tuple[str, ...]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for name in field_names:
        value = data.get(name, _MISSING) if isinstance(data, Mapping) else getattr(data, name, _MISSING)
        if value is not _MISSING:
            values[name] = value
    return values


def _json_safe_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, datetime):
        return _timestamp_as_json(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Enum):
        return _json_safe_value(value.value)
    if isinstance(value, Mapping):
        return {str(name): _json_safe_value(item) for name, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe_value(item) for item in value]
    raise SdkUpstreamError("AmazingData subscription event contains unsupported data")


def _as_event_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return exchange_local_datetime(value)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        return exchange_local_datetime(parsed)
    return None


def _timestamp_as_json(value: datetime) -> str:
    return exchange_local_datetime(value).isoformat()
