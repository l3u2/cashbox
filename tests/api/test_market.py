"""Market REST contracts."""

from __future__ import annotations

from datetime import date, datetime

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

from amazingdata_service.core.config import Settings
from amazingdata_service.core.errors import SdkTimeoutError, SdkUpstreamError
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


def _client(
    *,
    max_query_codes: int = 100,
    max_query_days: int = 366,
    error: Exception | None = None,
    raise_server_exceptions: bool = True,
) -> TestClient:
    return TestClient(
        create_app(
            Settings(
                _env_file=None,
                max_query_codes=max_query_codes,
                max_query_days=max_query_days,
            ),
            FakeGateway(error=error),
        ),
        raise_server_exceptions=raise_server_exceptions,
    )


class RequiredResponse(BaseModel):
    value: int


def test_query_klines_uses_stable_response_shape() -> None:
    with _client() as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
            },
            headers={"X-Request-ID": "query-42"},
        )

    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == "query-42"
    assert response.json()["items"] == [
        {
            "code": "600000.SH",
            "kline_time": "2026-09-18T23:00:00",
            "open": 1.0,
            "high": 2.0,
            "low": 1.0,
            "close": 2.0,
            "volume": 3,
            "amount": 4.0,
            "period": "day",
        }
    ]


def test_query_rejects_more_than_configured_codes() -> None:
    with _client(max_query_codes=1) as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH", "000001.SZ"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_query_rejects_a_367_day_date_range() -> None:
    with _client() as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2025-09-17",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_query_allows_367_days_when_configured_limit_is_higher() -> None:
    with _client(max_query_days=400) as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2025-09-17",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

    assert response.status_code == 200
    assert response.json()["items"][0]["code"] == "600000.SH"


def test_query_rejects_invalid_code_format() -> None:
    with _client() as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_query_rejects_unsupported_time_fields_with_stable_error() -> None:
    with _client() as client:
        response = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "begin_time": "09:30",
                "end_time": "15:00",
                "period": "day",
            },
            headers={"X-Request-ID": "time-fields-42"},
        )

    assert response.status_code == 422
    assert response.headers["X-Request-ID"] == "time-fields-42"
    assert response.json()["error"] == {
        "code": "validation_error",
        "message": "Request validation failed.",
        "request_id": "time-fields-42",
    }


def test_securities_rejects_unsupported_security_type() -> None:
    with _client() as client:
        response = client.get("/api/v1/securities", params={"security_type": "bond"})

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_documented_security_type_and_period_values_are_accepted() -> None:
    with _client() as client:
        securities = client.get("/api/v1/securities", params={"security_type": "EXTRA_STOCK_A"})
        calendar = client.get(
            "/api/v1/calendar", params={"market": "SH", "data_type": "datetime"}
        )
        klines = client.post(
            "/api/v1/klines/query",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "min3",
            },
        )

    assert securities.status_code == 200
    assert securities.json()["items"][0]["security_type"] == "EXTRA_STOCK_A"
    assert calendar.status_code == 200
    assert calendar.json()["items"] == ["SH-datetime-20260918"]
    assert klines.status_code == 200
    assert klines.json()["items"][0]["period"] == "min3"


def test_sdk_timeout_returns_public_504_error_with_request_id() -> None:
    with _client(error=SdkTimeoutError("secret timeout detail")) as client:
        response = client.get("/api/v1/calendar", params={"market": "SH", "data_type": "str"})

    assert response.status_code == 504
    assert response.headers["X-Request-ID"]
    assert response.json()["error"] == {
        "code": "sdk_timeout",
        "message": "The market data request timed out.",
        "request_id": response.headers["X-Request-ID"],
    }


def test_sdk_upstream_failure_returns_public_502_error() -> None:
    with _client(error=SdkUpstreamError("secret upstream detail")) as client:
        response = client.get("/api/v1/calendar", params={"market": "SH", "data_type": "str"})

    assert response.status_code == 502
    assert response.json()["error"]["code"] == "sdk_upstream_error"
    assert "secret" not in response.text


@pytest.mark.parametrize("market", ["SH", "SZ", "BJ"])
@pytest.mark.parametrize("data_type, expected", [
    ("str", ["20260918"]), ("datetime", ["2026-09-18T00:00:00"]),
])
def test_real_adapter_calendar_types_through_rest(market, data_type, expected) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway
    from tests.fakes.amazingdata_module import FakeAmazingDataModule

    module = FakeAmazingDataModule()
    settings = Settings(_env_file=None, username="dummy", password="dummy",
                        endpoints="dummy.invalid:1234")
    gateway = RealAmazingDataGateway(settings, module_loader=lambda: module)
    with TestClient(create_app(settings, gateway)) as client:
        response = client.get("/api/v1/calendar", params={"market": market, "data_type": data_type})
    assert response.status_code == 200
    assert response.json() == {"items": expected}
    assert module.calendar_calls[0]["market"] == market


@pytest.mark.parametrize("values, expected", [
    ([20260918, "2026-09-19"], ["20260918", "20260919"]),
    ([date(2026, 9, 18), datetime(2026, 9, 19)], ["2026-09-18", "2026-09-19T00:00:00"]),  # noqa: DTZ001
])
def test_real_adapter_normalizes_calendar_variants_through_rest(values, expected) -> None:
    from types import SimpleNamespace

    from amazingdata_service.sdk.real import RealAmazingDataGateway
    from tests.fakes.amazingdata_module import FakeAmazingDataModule

    module = FakeAmazingDataModule()
    module.BaseData = lambda: SimpleNamespace(get_calendar=lambda **kwargs: values)
    settings = Settings(_env_file=None, username="dummy", password="dummy",
                        endpoints="dummy.invalid:1234")
    with TestClient(create_app(settings, RealAmazingDataGateway(settings, lambda: module))) as client:
        response = client.get("/api/v1/calendar", params={"market": "SH", "data_type": "str"})
    assert response.status_code == 200
    assert response.json() == {"items": expected}


def test_calendar_rejects_unsupported_hk_market() -> None:
    with _client() as client:
        response = client.get("/api/v1/calendar", params={"market": "HK", "data_type": "str"})
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_not_found_uses_stable_error_envelope_and_request_id() -> None:
    with _client(raise_server_exceptions=False) as client:
        response = client.get("/not-defined", headers={"X-Request-ID": "missing-42"})

    assert response.status_code == 404
    assert response.headers["X-Request-ID"] == "missing-42"
    assert response.json()["error"] == {
        "code": "http_error",
        "message": "Not found.",
        "request_id": "missing-42",
    }


def test_response_validation_failure_uses_safe_500_envelope_and_request_id() -> None:
    app = create_app(Settings(_env_file=None), FakeGateway())

    @app.get("/controlled-response-validation", response_model=RequiredResponse)
    async def controlled_response_validation() -> dict[str, str]:
        return {"wrong": "shape"}

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(
            "/controlled-response-validation", headers={"X-Request-ID": "response-42"}
        )

    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "response-42"
    assert response.json()["error"] == {
        "code": "internal_error",
        "message": "An internal server error occurred.",
        "request_id": "response-42",
    }


def test_unhandled_failure_uses_safe_500_envelope_and_request_id() -> None:
    app = create_app(Settings(_env_file=None), FakeGateway())

    @app.get("/controlled-failure")
    async def controlled_failure() -> None:
        raise RuntimeError("secret internal failure")

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/controlled-failure", headers={"X-Request-ID": "failure-42"})

    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "failure-42"
    assert response.json()["error"] == {
        "code": "internal_error",
        "message": "An internal server error occurred.",
        "request_id": "failure-42",
    }
    assert "secret" not in response.text
