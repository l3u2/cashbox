"""Tests for the private SDK adapter boundary."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from math import inf, nan
from types import SimpleNamespace

import pytest

from amazingdata_service.core.config import Settings
from amazingdata_service.sdk.ports import KlineQuery
from tests.fakes.amazingdata_module import FakeAmazingDataModule


@pytest.fixture
def settings_factory():
    def factory(**overrides: object) -> Settings:
        values: dict[str, object] = {
            "username": "account-value",
            "password": "password-value",
            "endpoints": "primary.invalid:8600",
        }
        values.update(overrides)
        return Settings(_env_file=None, **values)

    return factory


def test_connect_tries_endpoints_in_order_without_exposing_addresses(settings_factory) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    module = FakeAmazingDataModule(login_failures=1)
    gateway = RealAmazingDataGateway(
        settings_factory(endpoints="primary.invalid:8600,backup.invalid:8600"),
        module_loader=lambda: module,
    )

    status = gateway.connect()

    assert [call["host"] for call in module.login_calls] == ["primary.invalid", "backup.invalid"]
    assert status.logged_in is True
    assert status.endpoint_index == 1
    assert "backup.invalid" not in repr(status)


def test_constructor_does_not_load_private_sdk(settings_factory) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    loaded = False

    def loader() -> object:
        nonlocal loaded
        loaded = True
        raise AssertionError("must stay lazy")

    RealAmazingDataGateway(settings_factory(), module_loader=loader)

    assert loaded is False


def test_default_loader_imports_private_sdk_only_during_connect(
    monkeypatch, settings_factory
) -> None:
    import importlib

    from amazingdata_service.sdk.real import RealAmazingDataGateway

    module = FakeAmazingDataModule()
    imported: list[str] = []

    def import_module(name: str) -> FakeAmazingDataModule:
        imported.append(name)
        return module

    monkeypatch.setattr(importlib, "import_module", import_module)
    gateway = RealAmazingDataGateway(settings_factory())

    assert imported == []
    gateway.connect()
    assert imported == ["AmazingData"]


def test_all_login_failures_raise_a_generic_authentication_error(settings_factory) -> None:
    from amazingdata_service.core.errors import SdkAuthenticationError
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    gateway = RealAmazingDataGateway(
        settings_factory(endpoints="primary.invalid:8600,backup.invalid:8600"),
        module_loader=lambda: FakeAmazingDataModule(login_failures=2),
    )

    with pytest.raises(SdkAuthenticationError) as error:
        gateway.connect()

    message = str(error.value)
    assert "primary.invalid" not in message
    assert "backup.invalid" not in message
    assert "account-value" not in message
    assert "password-value" not in message


def test_gateway_maps_documented_sdk_methods_to_domain_values(settings_factory) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    module = FakeAmazingDataModule()
    gateway = RealAmazingDataGateway(settings_factory(), module_loader=lambda: module)
    gateway.connect()

    securities = gateway.get_securities("stock")
    calendar = gateway.get_calendar("SZ", "str")
    rows = gateway.query_klines(
        KlineQuery(
            codes=("000001.SZ",),
            begin_date=date(2026, 9, 1),
            end_date=date(2026, 9, 18),
            period="day",
        )
    )

    assert securities == [{"code": "000001.SZ", "security_type": "stock"}]
    assert module.code_info_calls == ["stock"]
    assert calendar == ["20260918"]
    assert module.calendar_calls[0] == {"data_type": "str", "market": "SZ", "date": ""}
    assert module.kline_calls[0]["code_list"] == ["000001.SZ"]
    assert module.kline_calls[0]["begin_date"] == 20260901
    assert module.kline_calls[0]["end_date"] == 20260918
    assert module.kline_calls[0]["period"] == 1001
    assert rows[0].code == "000001.SZ"


def test_query_klines_does_not_pass_speculative_code_aliases(settings_factory) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    class MarketDataWithKwargs:
        def __init__(self) -> None:
            self.code_list: list[str] | None = None
            self.extra_keywords: dict[str, object] | None = None

        def query_kline(
            self,
            code_list: list[str],
            begin_date: int,
            end_date: int,
            period: int,
            **kwargs: object,
        ) -> object:
            self.code_list = code_list
            self.extra_keywords = kwargs
            return FakeAmazingDataModule().MarketData([20260918]).query_kline(
                code_list, begin_date, end_date, period
            )

    class ModuleWithKwargs(FakeAmazingDataModule):
        def __init__(self) -> None:
            super().__init__()
            self.market_data = MarketDataWithKwargs()

        def MarketData(self, calendar: object) -> MarketDataWithKwargs:
            return self.market_data

    module = ModuleWithKwargs()
    gateway = RealAmazingDataGateway(settings_factory(), module_loader=lambda: module)
    gateway.connect()
    gateway.query_klines(
        KlineQuery(
            codes=("000001.SZ",),
            begin_date=date(2026, 9, 1),
            end_date=date(2026, 9, 18),
            period="day",
        )
    )

    assert module.market_data.code_list == ["000001.SZ"]
    assert module.market_data.extra_keywords == {}


def test_parse_endpoints_preserves_configured_order() -> None:
    from amazingdata_service.sdk.real import parse_endpoints

    endpoints = parse_endpoints(" first.invalid:1, second.invalid:2 ")

    assert [(endpoint.host, endpoint.port) for endpoint in endpoints] == [
        ("first.invalid", 1),
        ("second.invalid", 2),
    ]


@dataclass
class SnapshotTick:
    """Mirror the documented Phase 1 public Snapshot fields."""

    code: str
    trade_time: datetime
    pre_close: float
    open: float
    high: float
    low: float
    close: float
    last: float
    volume: int
    amount: float
    bid_price1: float
    ask_price1: float
    unexpected_public_value: str = "must not be exposed"
    _private_value: str = "must not be exposed"


@dataclass
class KlineTick:
    """Mirror the documented Phase 1 Kline shape exactly."""

    code: str
    kline_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    unexpected_public_value: str = "must not be exposed"


class FakeSubscribeData:
    """Capture decorator registrations and synchronously invoke their callbacks."""

    def __init__(self, events_by_period: dict[str, list[object]]) -> None:
        self._events_by_period = events_by_period
        self.registrations: list[tuple[list[str], str, object]] = []
        self.run_calls = 0

    def register(self, *, code_list: list[str], period: str):
        def decorate(callback):
            self.registrations.append((code_list, period, callback))
            return callback

        return decorate

    def run(self) -> None:
        self.run_calls += 1
        for _, period, callback in self.registrations:
            for event in self._events_by_period[period]:
                callback(event, period)


def test_run_subscription_maps_documented_shapes_and_skips_malformed_records(settings_factory) -> None:
    """Bad SDK records must not prevent later Snapshot and Kline records from streaming."""

    from amazingdata_service.sdk.real import RealAmazingDataGateway

    class ModuleWithSubscriptions(FakeAmazingDataModule):
        constant = SimpleNamespace(
            Period=SimpleNamespace(
                snapshot=SimpleNamespace(value="sdk-snapshot"),
                min1=SimpleNamespace(value="sdk-min1"),
            )
        )

        def __init__(self) -> None:
            super().__init__()
            self.subscription = FakeSubscribeData(
                {
                    "sdk-snapshot": [
                        object(),
                        SnapshotTick(
                            code="600000.SH",
                            trade_time=datetime(2026, 9, 19, 9, 30, tzinfo=UTC),
                            pre_close=6.5,
                            open=6.7,
                            high=7.2,
                            low=6.6,
                            close=7.0,
                            last=7.0,
                            volume=123,
                            amount=456.0,
                            bid_price1=6.9,
                            ask_price1=7.1,
                        ),
                    ],
                    "sdk-min1": [
                        KlineTick(
                            code="600000.SH",
                            kline_time=datetime(2026, 9, 19, 9, 31, tzinfo=UTC),
                            open=6.7,
                            high=7.2,
                            low=6.6,
                            close=7.0,
                            volume=123,
                            amount=456.0,
                        )
                    ],
                }
            )

        def SubscribeData(self) -> FakeSubscribeData:
            return self.subscription

    module = ModuleWithSubscriptions()
    gateway = RealAmazingDataGateway(settings_factory(), module_loader=lambda: module)
    gateway.connect()
    events = []

    gateway.run_subscription(
        codes=("600000.SH",),
        periods=("snapshot", "min1"),
        emit=events.append,
    )

    assert [(codes, period) for codes, period, _ in module.subscription.registrations] == [
        (["600000.SH"], "sdk-snapshot"),
        (["600000.SH"], "sdk-min1"),
    ]
    assert module.subscription.run_calls == 1
    assert [(event.type, event.code, event.period, event.data) for event in events] == [
        (
            "snapshot",
            "600000.SH",
            "snapshot",
            {
                "code": "600000.SH",
                "trade_time": "2026-09-19T17:30:00",
                "pre_close": 6.5,
                "open": 6.7,
                "high": 7.2,
                "low": 6.6,
                "close": 7.0,
                "last": 7.0,
                "volume": 123,
                "amount": 456.0,
                "bid_price1": 6.9,
                "ask_price1": 7.1,
            },
        ),
        (
            "kline",
            "600000.SH",
            "min1",
            {
                "code": "600000.SH",
                "kline_time": "2026-09-19T17:31:00",
                "open": 6.7,
                "high": 7.2,
                "low": 6.6,
                "close": 7.0,
                "volume": 123,
                "amount": 456.0,
            },
        ),
    ]


def test_subscription_payload_normalizes_non_finite_numbers_recursively() -> None:
    """Subscription payloads must satisfy strict JSON even in nested SDK values."""

    from amazingdata_service.sdk.real import _json_safe_value

    payload = _json_safe_value(
        {"nan": nan, "nested": [inf, {"negative": -inf, "finite": 7.0}]}
    )

    assert payload == {"nan": None, "nested": [None, {"negative": None, "finite": 7.0}]}
    assert json.dumps(payload, allow_nan=False)


@pytest.mark.parametrize("value, expected", [
    (datetime(2026, 9, 19, 9, 30), datetime(2026, 9, 19, 9, 30)),  # noqa: DTZ001
    (datetime(2026, 9, 18, 18, tzinfo=UTC), datetime(2026, 9, 19, 2)),  # noqa: DTZ001
    ("2026-09-19T09:30:00", datetime(2026, 9, 19, 9, 30)),  # noqa: DTZ001
    ("2026-09-18T18:00:00+00:00", datetime(2026, 9, 19, 2)),  # noqa: DTZ001
])
def test_subscription_timestamp_preserves_exchange_trading_date(value, expected) -> None:
    from amazingdata_service.sdk.real import _market_event_from_sdk

    event = _market_event_from_sdk({"code": "600000.SH", "trade_time": value}, "snapshot")
    assert event.timestamp == expected
    assert event.timestamp.tzinfo is None
    assert event.data["trade_time"] == expected.isoformat()


@pytest.mark.parametrize("logout_fails", [False, True])
def test_disconnect_logs_out_once_and_clears_login_state(settings_factory, logout_fails) -> None:
    from amazingdata_service.core.errors import SdkUnavailableError, SdkUpstreamError
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    module = FakeAmazingDataModule()
    calls = []

    def logout(username):
        calls.append(username)
        if logout_fails:
            raise RuntimeError("private failure")

    module.logout = logout
    gateway = RealAmazingDataGateway(settings_factory(), module_loader=lambda: module)
    gateway.connect()
    if logout_fails:
        with pytest.raises(SdkUpstreamError, match="^AmazingData logout failed$"):
            gateway.disconnect()
    else:
        gateway.disconnect()
    gateway.disconnect()
    assert calls == ["account-value"]
    assert not gateway.status().logged_in
    assert gateway.status().endpoint_index is None
    with pytest.raises(SdkUnavailableError):
        gateway.get_calendar("SH", "str")


def test_disconnect_without_login_keeps_sdk_lazy(settings_factory) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    def loader():
        pytest.fail("disconnect must not load SDK")

    gateway = RealAmazingDataGateway(settings_factory(), module_loader=loader)
    gateway.disconnect()
    assert not gateway.status().logged_in
