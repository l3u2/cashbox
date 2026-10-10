"""Application ownership tests for the opt-in first-limit screen lifecycle."""

from __future__ import annotations

from pathlib import Path

import pytest

from amazingdata_service.core.config import Settings
from amazingdata_service.jobs.limit_up_scheduler import LimitUpScreenScheduler
from amazingdata_service.main import create_app
from tests.fakes.gateway import FakeGateway


def _settings_for(tmp_path: Path, *, enabled: bool) -> Settings:
    path = tmp_path / "collection.toml"
    if enabled:
        path.write_text(
            """[limit_up_screen]
enabled = true
hour = 16
minute = 10
timezone = "Asia/Shanghai"
""",
            encoding="utf-8",
        )
    else:
        path.write_text("", encoding="utf-8")
    return Settings(
        _env_file=None,
        data_root=str(tmp_path / "data"),
        collection_config_path=str(path),
    )


@pytest.mark.asyncio
async def test_enabled_screen_starts_after_storage_and_stops_before_sdk_logout(
    tmp_path, monkeypatch
) -> None:
    """Screen scheduler starts after storage, catch-up runs once, and stops before logout."""

    gateway = FakeGateway()
    original_init = LimitUpScreenScheduler.__init__
    original_catch_up = LimitUpScreenScheduler.catch_up
    original_shutdown = LimitUpScreenScheduler.shutdown

    def init(self, *args, **kwargs) -> None:
        original_init(self, *args, **kwargs)
        self.catch_up_calls = 0
        self.stopped_before_logout = False

    async def catch_up(self, now=None) -> None:
        self.catch_up_calls += 1
        await original_catch_up(self, now)

    def shutdown(self) -> None:
        self.stopped_before_logout = gateway.disconnect_calls == 0
        original_shutdown(self)

    monkeypatch.setattr(LimitUpScreenScheduler, "__init__", init)
    monkeypatch.setattr(LimitUpScreenScheduler, "catch_up", catch_up)
    monkeypatch.setattr(LimitUpScreenScheduler, "shutdown", shutdown)

    app = create_app(_settings_for(tmp_path, enabled=True), gateway)
    async with app.router.lifespan_context(app):
        scheduler = app.state.limit_up_screen_scheduler
        assert scheduler is not None
        assert scheduler.started is True
        assert scheduler.catch_up_calls == 1
    assert scheduler.stopped_before_logout is True


@pytest.mark.asyncio
async def test_disabled_screen_does_not_create_scheduler(tmp_path) -> None:
    """A missing or disabled screen table must not create a scheduler."""

    app = create_app(_settings_for(tmp_path, enabled=False), FakeGateway())
    async with app.router.lifespan_context(app):
        assert app.state.limit_up_screen_scheduler is None


@pytest.mark.asyncio
async def test_storage_initialize_failure_leaves_screen_scheduler_unset(
    tmp_path, monkeypatch
) -> None:
    """Repository construction alone must not start the screen when initialize fails."""

    from amazingdata_service.storage.duckdb import DuckDbRepository

    def fail_initialize(self) -> None:
        raise OSError("catalog initialize failed")

    monkeypatch.setattr(DuckDbRepository, "initialize", fail_initialize)
    app = create_app(_settings_for(tmp_path, enabled=True), FakeGateway())
    async with app.router.lifespan_context(app):
        assert app.state.limit_up_screen_scheduler is None
        assert app.state.duckdb_ready is False
