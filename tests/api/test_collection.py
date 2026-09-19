"""REST contracts for durable K-line collection jobs."""

from __future__ import annotations

from datetime import date
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.jobs.models import CollectionRequest, JobStatus
from amazingdata_service.main import create_app
from amazingdata_service.storage.duckdb import DuckDbRepository
from tests.fakes.gateway import FakeGateway


@pytest.fixture
def collection_client(tmp_path):
    settings = Settings(_env_file=None, data_root=str(tmp_path / "data"))
    with TestClient(create_app(settings, FakeGateway())) as client:
        yield client


def _request_body() -> dict[str, object]:
    return {
        "codes": ["600000.SH"],
        "begin_date": "2026-09-18",
        "end_date": "2026-09-18",
        "period": "day",
        "batch_size": 50,
    }


def test_create_collection_returns_202_and_pending_job(collection_client) -> None:
    response = collection_client.post("/api/v1/collections/klines", json=_request_body())

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert body["job_id"]
    assert body["total_batches"] == 0
    assert body["completed_batches"] == 0
    assert body["stored_rows"] == 0
    assert body["started_at"] is None
    assert body["finished_at"] is None
    assert body["error_summary"] is None


def test_job_status_exposes_durable_progress_and_returns_404_for_unknown(collection_client) -> None:
    created = collection_client.post("/api/v1/collections/klines", json=_request_body()).json()
    response = collection_client.get(f"/api/v1/collections/{created['job_id']}")
    missing = collection_client.get(f"/api/v1/collections/{uuid4()}")

    assert response.status_code == 200
    assert response.json()["job_id"] == created["job_id"]
    assert response.json()["created_at"]
    assert missing.status_code == 404


@pytest.mark.parametrize(
    "body",
    [
        {**_request_body(), "unexpected": "no"},
        {**_request_body(), "codes": ["not-a-code"]},
        {**_request_body(), "begin_date": "2026-09-19", "end_date": "2026-09-18"},
        {**_request_body(), "period": "tick"},
        {**_request_body(), "batch_size": 0},
        {**_request_body(), "batch_size": 101},
    ],
)
def test_create_collection_rejects_invalid_public_input(collection_client, body) -> None:
    response = collection_client.post("/api/v1/collections/klines", json=body)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_collection_rejects_malformed_job_id(collection_client) -> None:
    response = collection_client.get("/api/v1/collections/not-a-uuid")

    assert response.status_code == 422


def test_startup_interrupts_stale_running_jobs(tmp_path) -> None:
    data_root = tmp_path / "data"
    parquet_root = data_root / "parquet" / "klines"
    data_root.mkdir()
    parquet_root.mkdir(parents=True)
    repository = DuckDbRepository(data_root / "catalog.duckdb", parquet_root)
    repository.initialize()
    stale = repository.create_job(
        CollectionRequest(("600000.SH",), date(2026, 9, 18), date(2026, 9, 18), "day", 50)
    )
    repository.claim_next_job()
    repository.close()

    settings = Settings(_env_file=None, data_root=str(data_root))
    with TestClient(create_app(settings, FakeGateway())) as client:
        response = client.get(f"/api/v1/collections/{stale.id}")

    assert response.status_code == 200
    assert response.json()["status"] == JobStatus.INTERRUPTED.value
    assert response.json()["finished_at"]


def test_lifespan_retains_collection_resource_references(tmp_path) -> None:
    app = create_app(Settings(_env_file=None, data_root=str(tmp_path / "data")), FakeGateway())

    with TestClient(app):
        assert app.state.repository is not None
        assert app.state.store is app.state.parquet_store
        assert app.state.service is app.state.collection_service
        assert app.state.worker is app.state.collection_worker
