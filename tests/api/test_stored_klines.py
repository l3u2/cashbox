"""REST contracts for stored K-line reads."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from amazingdata_service.sdk.ports import KlineRow
from tests.fakes.gateway import FakeGateway


@pytest.fixture
def collection_client(tmp_path):
    settings = Settings(
        _env_file=None,
        data_root=str(tmp_path / "data"),
        max_stored_query_rows=1,
    )
    app = create_app(settings, FakeGateway())
    with TestClient(app) as client:
        yield client, app


def _params() -> dict[str, str]:
    return {
        "codes": "600000.SH",
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
    }


def test_stored_query_returns_empty_items_before_collection(collection_client) -> None:
    client, _ = collection_client
    response = client.get("/api/v1/klines", params=_params())

    assert response.status_code == 200
    assert response.json() == {"items": [], "count": 0}


def test_stored_query_uses_normalized_item_shape_and_server_cap(collection_client) -> None:
    client, app = collection_client
    app.state.parquet_store.upsert(
        [
            KlineRow(
                code="600000.SH",
                kline_time=datetime(2026, 9, 18, 15, 0, tzinfo=UTC),
                open=1.0,
                high=2.0,
                low=1.0,
                close=2.0,
                volume=3,
                amount=4.0,
                period="day",
            ),
            KlineRow(
                code="600000.SH",
                kline_time=datetime(2026, 9, 18, 15, 1, tzinfo=UTC),
                open=2.0,
                high=3.0,
                low=2.0,
                close=3.0,
                volume=4,
                amount=5.0,
                period="day",
            ),
        ]
    )

    response = client.get("/api/v1/klines", params=_params())

    assert response.status_code == 200
    assert response.json()["count"] == 1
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


def test_stored_query_storage_failure_downgrades_readiness(collection_client, monkeypatch, tmp_path) -> None:
    import duckdb

    client, app = collection_client

    def fail_query(**kwargs):
        raise duckdb.IOException(f"private storage path: {tmp_path}")

    monkeypatch.setattr(app.state.repository, "query_klines", fail_query)

    response = client.get("/api/v1/klines", params=_params())
    readiness = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "storage_unavailable"
    assert str(tmp_path) not in response.text
    assert readiness.status_code == 503
    assert readiness.json()["duckdb"] is False
    assert readiness.json()["parquet"] is True


@pytest.mark.parametrize(
    "params",
    [
        {**_params(), "codes": "injection' OR 1=1 --"},
        {**_params(), "begin_date": "2026-09-19", "end_date": "2026-09-18"},
        {**_params(), "period": "tick"},
    ],
)
def test_stored_query_rejects_invalid_public_input(collection_client, params) -> None:
    client, _ = collection_client
    response = client.get("/api/v1/klines", params=params)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
