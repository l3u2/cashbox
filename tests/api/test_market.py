"""Market REST contracts."""

from __future__ import annotations

from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.core.errors import SdkTimeoutError, SdkUpstreamError
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


def _client(*, max_query_codes: int = 100, error: Exception | None = None) -> TestClient:
    return TestClient(
        create_app(
            Settings(_env_file=None, max_query_codes=max_query_codes),
            FakeGateway(error=error),
        )
    )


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
            "kline_time": "2026-09-18T15:00:00Z",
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
