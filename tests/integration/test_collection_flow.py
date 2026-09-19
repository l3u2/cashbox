r"""End-to-end collection through the production FastAPI lifespan.

Command:
    .\.venv\Scripts\python.exe -m pytest tests\integration\test_collection_flow.py -q
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from time import monotonic, sleep

from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from amazingdata_service.sdk.ports import KlineQuery, KlineRow
from tests.fakes.gateway import FakeGateway


class RecordingGateway(FakeGateway):
    """Record real worker fetches while retaining the deterministic fake response."""

    def __init__(self) -> None:
        super().__init__()
        self.kline_queries: list[KlineQuery] = []

    def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        self.kline_queries.append(query)
        return super().query_klines(query)


def test_collection_flow_persists_and_serves_klines(tmp_path: Path) -> None:
    """A lifespan worker fetches, writes Parquet, and serves the DuckDB-backed result."""

    data_root = tmp_path / "data"
    gateway = RecordingGateway()
    app = create_app(Settings(_env_file=None, data_root=str(data_root)), gateway)

    with TestClient(app) as client:
        created = client.post(
            "/api/v1/collections/klines",
            json={
                "codes": ["600000.SH"],
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
                "batch_size": 50,
            },
        )
        assert created.status_code == 202
        job_id = created.json()["job_id"]

        deadline = monotonic() + 2.0
        while True:
            status = client.get(f"/api/v1/collections/{job_id}")
            assert status.status_code == 200
            status_body = status.json()
            if status_body["status"] == "succeeded":
                break
            assert status_body["status"] in {"pending", "running"}, status_body
            assert monotonic() < deadline, status_body
            sleep(0.01)

        stored = client.get(
            "/api/v1/klines",
            params={
                "codes": "600000.SH",
                "begin_date": "2026-09-18",
                "end_date": "2026-09-18",
                "period": "day",
            },
        )

        assert status.json()["completed_batches"] == 1
        assert status.json()["stored_rows"] == 1
        assert gateway.kline_queries == [
            KlineQuery(
                codes=("600000.SH",),
                begin_date=date(2026, 9, 18),
                end_date=date(2026, 9, 18),
                period="day",
            )
        ]
        assert (data_root / "parquet" / "klines" / "period=day" / "trade_date=2026-09-18" / "data.parquet").is_file()
        assert stored.status_code == 200
        assert stored.json()["count"] == 1
        assert stored.json()["items"] == [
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
