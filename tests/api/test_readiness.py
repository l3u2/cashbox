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
        "duckdb": True,
        "parquet": True,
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
        "duckdb",
        "parquet",
    }


def test_readiness_returns_503_when_executor_is_degraded() -> None:
    app = create_app(Settings(_env_file=None), FakeGateway())
    app.state.sdk_executor._degraded = True

    with TestClient(app) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["sdk_logged_in"] is True
    assert response.json()["degraded"] is True


def test_liveness_starts_without_credentials_while_readiness_is_not_ready() -> None:
    with TestClient(create_app(Settings(_env_file=None))) as client:
        liveness = client.get("/health/live")
        readiness = client.get("/health/ready")

    assert liveness.status_code == 200
    assert liveness.json() == {"status": "ok"}
    assert readiness.status_code == 503


def test_storage_initialization_failure_keeps_liveness_available(
    monkeypatch, tmp_path
) -> None:
    from amazingdata_service.storage.duckdb import DuckDbRepository

    def fail_initialize(self) -> None:
        raise OSError(f"private path: {tmp_path}")

    monkeypatch.setattr(DuckDbRepository, "initialize", fail_initialize)
    settings = Settings(_env_file=None, data_root=str(tmp_path / "unavailable"))
    with TestClient(create_app(settings, FakeGateway())) as client:
        liveness = client.get("/health/live")
        readiness = client.get("/health/ready")
        collection = client.post(
            "/api/v1/collections/klines",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
                "batch_size": 50,
            },
        )

    assert liveness.status_code == 200
    assert readiness.status_code == 503
    assert readiness.json()["duckdb"] is False
    assert readiness.json()["parquet"] is True
    assert collection.status_code == 503
    assert str(tmp_path) not in readiness.text
    assert str(tmp_path) not in collection.text
