"""Application ownership tests for opt-in scheduled collection."""

from __future__ import annotations

import pytest

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


@pytest.mark.asyncio
async def test_missing_schedule_does_not_create_a_scheduler_or_read_calendar(tmp_path) -> None:
    """The default application must not schedule work or call the calendar SDK endpoint."""

    class CalendarGateway(FakeGateway):
        def __init__(self) -> None:
            super().__init__()
            self.calendar_calls = 0

        def get_calendar(self, market: str, data_type: str) -> list[str]:
            self.calendar_calls += 1
            return ["20260918"]

    gateway = CalendarGateway()
    app = create_app(Settings(_env_file=None, data_root=str(tmp_path / "data")), gateway)

    async with app.router.lifespan_context(app):
        assert app.state.collection_scheduler is None
        assert gateway.calendar_calls == 0


@pytest.mark.asyncio
async def test_enabled_schedule_starts_after_collection_resources_are_ready(tmp_path) -> None:
    """The scheduler requires the service and worker before it can enqueue durable work."""

    path = tmp_path / "collection.toml"
    path.write_text(
        """[schedule]
enabled = true
codes = ["600000.SH"]
period = "day"
lookback_days = 1
batch_size = 50
hour = 18
minute = 0
timezone = "Asia/Shanghai"
""",
        encoding="utf-8",
    )
    app = create_app(
        Settings(_env_file=None, data_root=str(tmp_path / "data"), collection_config_path=str(path)),
        FakeGateway(),
    )

    async with app.router.lifespan_context(app):
        assert app.state.collection_service is not None
        assert app.state.collection_worker is not None
        assert app.state.collection_scheduler is not None
        assert len(app.state.collection_scheduler.jobs) == 1


@pytest.mark.asyncio
async def test_shutdown_stops_scheduler_before_collection_worker(tmp_path, monkeypatch) -> None:
    """A scheduler left active while stopping the worker could enqueue an orphaned job."""

    from amazingdata_service.jobs.scheduler import CollectionScheduler
    from amazingdata_service.jobs.worker import CollectionWorker

    events: list[str] = []
    scheduler_shutdown = CollectionScheduler.shutdown
    worker_stop = CollectionWorker.stop

    def shutdown(self) -> None:
        events.append("scheduler")
        scheduler_shutdown(self)

    async def stop(self, timeout_seconds: float) -> None:
        events.append("worker")
        await worker_stop(self, timeout_seconds)

    monkeypatch.setattr(CollectionScheduler, "shutdown", shutdown)
    monkeypatch.setattr(CollectionWorker, "stop", stop)
    path = tmp_path / "collection.toml"
    path.write_text(
        """[schedule]
enabled = true
codes = ["600000.SH"]
period = "day"
lookback_days = 1
batch_size = 50
hour = 18
minute = 0
timezone = "Asia/Shanghai"
""",
        encoding="utf-8",
    )
    app = create_app(
        Settings(_env_file=None, data_root=str(tmp_path / "data"), collection_config_path=str(path)),
        FakeGateway(),
    )

    async with app.router.lifespan_context(app):
        pass

    assert events.index("scheduler") < events.index("worker")
