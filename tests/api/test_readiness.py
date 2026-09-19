"""Readiness endpoint contracts."""

from __future__ import annotations

from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


class FalseyGateway(FakeGateway):
    def __bool__(self) -> bool:
        return False


def test_readiness_reports_connected_gateway_without_endpoint_values() -> None:
    with TestClient(create_app(Settings(_env_file=None), FakeGateway())) as client:
        response = client.get("/health/ready", headers={"X-Request-ID": "request-42"})

    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == "request-42"
    assert response.json() == {
        "sdk_available": True,
        "sdk_logged_in": True,
        "sdk_version": "fake-1.1.9",
        "endpoint_index": 0,
        "degraded": False,
    }


def test_create_app_uses_an_injected_falsey_gateway() -> None:
    with TestClient(create_app(Settings(_env_file=None), FalseyGateway())) as client:
        response = client.get("/health/ready")

    assert response.status_code == 200
    assert response.json()["sdk_version"] == "fake-1.1.9"


def test_readiness_returns_503_when_gateway_is_not_logged_in() -> None:
    with TestClient(create_app(Settings(_env_file=None), FakeGateway(logged_in=False))) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["sdk_logged_in"] is False
    assert set(response.json()) == {
        "sdk_available",
        "sdk_logged_in",
        "sdk_version",
        "endpoint_index",
        "degraded",
    }
