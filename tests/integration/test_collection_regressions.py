r"""Final collection review regressions using fake SDK and temporary storage only.

Run: .\.venv\Scripts\python.exe -m pytest tests/integration/test_collection_regressions.py -q
"""

from __future__ import annotations

import asyncio
import threading
from datetime import date, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from amazingdata_service.core.config import KlineSchedule, Settings
from amazingdata_service.core.storage_health import StorageUnavailableError
from amazingdata_service.jobs.models import CollectionRequest, JobStatus
from amazingdata_service.jobs.scheduler import CollectionScheduler
from amazingdata_service.jobs.worker import CollectionWorker
from amazingdata_service.main import create_app
from amazingdata_service.sdk.ports import KlineRow
from tests.fakes.gateway import FakeGateway


def request(*, days=1, codes=("600000.SH",), batch_size=1):
    begin = date(2026, 9, 1)
    return CollectionRequest(codes, begin, begin + timedelta(days=days - 1), "day", batch_size)


def params(*, end="2026-09-18"):
    return {"codes": "600000.SH", "begin_date": "2026-09-01", "end_date": end, "period": "day"}


def client_for(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver")


@pytest.fixture
def app(tmp_path, monkeypatch):
    monkeypatch.setattr(CollectionWorker, "start", lambda self: None)
    return create_app(
        Settings(_env_file=None, data_root=str(tmp_path), max_query_days=2), FakeGateway()
    )


@pytest.mark.asyncio
async def test_partition_mkdir_failure_stops_claims_and_downgrades_readiness(app, monkeypatch):
    async with app.router.lifespan_context(app):
        repository = app.state.repository
        first = repository.create_job(request())
        second = repository.create_job(request())
        original = Path.mkdir

        def fail_partition(path, *args, **kwargs):
            if path.name.startswith("trade_date="):
                raise PermissionError("private partition path")
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "mkdir", fail_partition)
        await app.state.worker.run_once()
        assert await app.state.worker.run_once() is False
        assert repository.get_job(second.id).status is JobStatus.PENDING
        assert repository.get_job(first.id).error_summary == "StorageWriteError: Collection failed."
        async with client_for(app) as client:
            response = await client.get("/health/ready")
        assert response.status_code == 503
        assert not app.state.storage_health.parquet_ready


@pytest.mark.asyncio
@pytest.mark.parametrize("component", ["duckdb", "parquet"])
async def test_shared_health_refuses_service_submissions_and_worker_claims(app, component):
    async with app.router.lifespan_context(app):
        pending = app.state.repository.create_job(request())
        app.state.storage_health.mark_unavailable(component)
        with pytest.raises(StorageUnavailableError):
            app.state.service.create_kline_job(request())
        assert await app.state.worker.run_once() is False
        assert app.state.repository.get_job(pending.id).status is JobStatus.PENDING


@pytest.mark.asyncio
async def test_api_reported_outage_prevents_background_claims(app, monkeypatch):
    async with app.router.lifespan_context(app):
        pending = app.state.repository.create_job(request())

        def fail_query(**kwargs):
            raise OSError("private database path")

        monkeypatch.setattr(app.state.repository, "query_klines", fail_query)
        async with client_for(app) as client:
            response = await client.get("/api/v1/klines", params=params())
        assert response.status_code == 503
        assert "private" not in response.text
        assert await app.state.worker.run_once() is False
        assert app.state.repository.get_job(pending.id).status is JobStatus.PENDING


@pytest.mark.asyncio
async def test_maximum_date_query_keeps_subsequent_queries_healthy(app):
    async with app.router.lifespan_context(app):
        app.state.store.upsert(app.state.gateway.query_klines(request()))
        async with client_for(app) as client:
            response = await client.get("/api/v1/klines", params=params(end=date.max.isoformat()))
            assert response.status_code == 200
            assert response.json()["count"] == 1
            ordinary = await client.get("/api/v1/klines", params=params())
            assert ordinary.status_code == 200
            assert (await client.get("/health/ready")).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "days,codes,batch_size,expected",
    [
        (2, ("600000.SH",), 1, [(1, 2)]),
        (3, ("600000.SH",), 1, [(1, 2), (3, 3)]),
        (5, ("600000.SH", "000001.SZ", "000002.SZ"), 2, [(1, 2), (3, 4), (5, 5)]),
    ],
)
async def test_date_windows_and_code_batches_persist_progress_before_next_call(
    app, days, codes, batch_size, expected, monkeypatch
):
    async with app.router.lifespan_context(app):
        job = app.state.repository.create_job(
            request(days=days, codes=codes, batch_size=batch_size)
        )
        observed = []

        def query(window):
            saved = app.state.repository.get_job(job.id)
            assert saved.completed_batches == len(observed)
            observed.append((window.codes, window.begin_date.day, window.end_date.day))
            return [
                KlineRow(
                    code,
                    datetime.combine(window.begin_date, datetime.min.time()),
                    1,
                    2,
                    1,
                    2,
                    3,
                    4,
                    "day",
                )
                for code in window.codes
            ]

        monkeypatch.setattr(app.state.gateway, "query_klines", query)
        await app.state.worker.run_once()
        code_batches = [
            codes[index : index + batch_size] for index in range(0, len(codes), batch_size)
        ]
        assert observed == [
            (batch, begin, end) for batch in code_batches for begin, end in expected
        ]
        saved = app.state.repository.get_job(job.id)
        assert saved.status is JobStatus.SUCCEEDED
        assert saved.total_batches == saved.completed_batches == len(code_batches) * len(expected)
        assert saved.stored_rows == len(codes) * len(expected)


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["create", "status", "query", "worker", "scheduler"])
async def test_storage_operations_do_not_block_event_loop(app, monkeypatch, operation):
    async with app.router.lifespan_context(app):
        job = app.state.repository.create_job(request())
        entered, release = threading.Event(), threading.Event()
        method = {
            "create": "create_job",
            "status": "get_job",
            "query": "query_klines",
            "worker": "claim_next_job",
            "scheduler": "create_job",
        }[operation]
        original = getattr(app.state.repository, method)

        def block(*args, **kwargs):
            entered.set()
            release.wait(2)
            return original(*args, **kwargs)

        monkeypatch.setattr(app.state.repository, method, block)
        monkeypatch.setattr(app.state.gateway, "get_calendar", lambda *args: ["20260918"])
        scheduler = CollectionScheduler(
            KlineSchedule(True, 18, 0, "Asia/Shanghai", ("600000.SH",), "day", 1, 1),
            app.state.service,
            market_service=app.state.market_service,
            storage_executor=app.state.storage_executor,
        )
        timer = threading.Timer(0.5, release.set)
        timer.start()
        async with client_for(app) as client:
            calls = {
                "create": lambda: client.post(
                    "/api/v1/collections/klines",
                    json={
                        "codes": ["600000.SH"],
                        "begin_date": "2026-09-01",
                        "end_date": "2026-09-01",
                        "period": "day",
                        "batch_size": 1,
                    },
                ),
                "status": lambda: client.get(f"/api/v1/collections/{job.id}"),
                "query": lambda: client.get("/api/v1/klines", params=params()),
                "worker": app.state.worker.run_once,
                "scheduler": scheduler._run_scheduled_collection,
            }
            task = asyncio.create_task(calls[operation]())
            try:
                while not entered.is_set():
                    await asyncio.sleep(0.001)
                # This heartbeat must run while the archive call is still blocked.
                await asyncio.sleep(0.01)
                assert not release.is_set(), "archive operation blocked the ASGI event loop"
            finally:
                release.set()
                timer.cancel()
                await task


@pytest.mark.asyncio
async def test_parquet_writes_and_duckdb_reads_share_one_serial_thread(app, monkeypatch):
    async with app.router.lifespan_context(app):
        app.state.repository.create_job(request())
        entered, release, read_started = threading.Event(), threading.Event(), threading.Event()
        threads = []
        original_write = app.state.store.upsert
        original_query = app.state.repository.query_klines

        def write(rows):
            threads.append(threading.get_ident())
            entered.set()
            release.wait(2)
            return original_write(rows)

        def read(**kwargs):
            threads.append(threading.get_ident())
            read_started.set()
            return original_query(**kwargs)

        monkeypatch.setattr(app.state.store, "upsert", write)
        monkeypatch.setattr(app.state.repository, "query_klines", read)
        timer = threading.Timer(0.5, release.set)
        timer.start()
        worker = asyncio.create_task(app.state.worker.run_once())
        async with client_for(app) as client:
            query = None
            try:
                while not entered.is_set():
                    await asyncio.sleep(0.001)
                query = asyncio.create_task(client.get("/api/v1/klines", params=params()))
                await asyncio.sleep(0.02)
                assert not release.is_set(), "write blocked the event loop"
                assert not read_started.is_set(), "DuckDB overlapped a Parquet replacement"
            finally:
                release.set()
                timer.cancel()
                await worker
                if query:
                    assert (await query).status_code == 200
        assert len(set(threads)) == 1
        assert threads[0] != threading.get_ident()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["cancel_connect", "scheduler_start"])
async def test_partial_startup_cleans_every_acquired_resource(tmp_path, monkeypatch, failure):
    from amazingdata_service.jobs.scheduler import CollectionScheduler

    path = tmp_path / "collection.toml"
    path.write_text(
        '[schedule]\nenabled = true\nhour = 18\nminute = 0\ntimezone = "Asia/Shanghai"\n'
        'codes = ["600000.SH"]\nperiod = "day"\nlookback_days = 1\nbatch_size = 1\n',
        encoding="utf-8",
    )
    started, release = threading.Event(), threading.Event()

    class Gateway(FakeGateway):
        def connect(self):
            started.set()
            release.wait(2)
            return super().connect()

    original_start = CollectionScheduler.start
    captured = {}

    def scheduler_start(self):
        captured["scheduler"] = self
        original_start(self)
        if failure == "scheduler_start":
            captured["worker"] = application.state.worker
            captured["repository"] = application.state.repository
            raise RuntimeError("private startup failure")

    monkeypatch.setattr(CollectionScheduler, "start", scheduler_start)
    application = create_app(
        Settings(
            _env_file=None, data_root=str(tmp_path / "data"), collection_config_path=str(path)
        ),
        Gateway(),
    )
    lifecycle = application.router.lifespan_context(application)
    startup = asyncio.create_task(lifecycle.__aenter__())
    try:
        if failure == "cancel_connect":
            assert await asyncio.to_thread(started.wait, 1)
            captured["worker"] = application.state.worker
            captured["repository"] = application.state.repository
            startup.cancel()
            with pytest.raises(asyncio.CancelledError):
                await startup
        else:
            with pytest.raises(RuntimeError, match="private startup failure"):
                await startup
        await asyncio.sleep(0)
        assert captured["worker"]._task.done()
        assert not captured["scheduler"]._scheduler.running
        assert captured["repository"]._closed
        assert application.state.sdk_executor._closed
        assert application.state.storage_executor.closed
        assert not application.state.storage_health.ready
        assert application.state.repository is None
        assert application.state.gateway.disconnect_calls == 0
    finally:
        release.set()
        # Also clean the intentionally failing baseline, so RED does not leak resources.
        scheduler = captured.get("scheduler")
        if scheduler is not None:
            scheduler.shutdown()
        worker = captured.get("worker")
        if worker is not None:
            await worker.stop(0.2)
        application.state.sdk_executor.shutdown()
        repository = captured.get("repository")
        if repository is not None:
            repository.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("component", ["duckdb", "parquet"])
async def test_scheduler_cannot_enqueue_after_shared_storage_outage(app, component, monkeypatch):
    async with app.router.lifespan_context(app):
        monkeypatch.setattr(app.state.gateway, "get_calendar", lambda *args: ["20260918"])
        scheduler = CollectionScheduler(
            KlineSchedule(True, 18, 0, "Asia/Shanghai", ("600000.SH",), "day", 1, 1),
            app.state.service,
            market_service=app.state.market_service,
            storage_executor=app.state.storage_executor,
        )
        app.state.storage_health.mark_unavailable(component)
        await scheduler._run_scheduled_collection()
        assert scheduler.last_error is not None
        assert app.state.repository.claim_next_job() is None


@pytest.mark.asyncio
async def test_sdk_failure_does_not_downgrade_archive_health(app):
    async with app.router.lifespan_context(app):
        app.state.gateway.error = RuntimeError("private upstream error")
        failed = app.state.repository.create_job(request())
        await app.state.worker.run_once()
        assert app.state.repository.get_job(failed.id).status is JobStatus.FAILED
        assert app.state.storage_health.ready
        app.state.gateway.error = None
        succeeding = app.state.repository.create_job(request())
        await app.state.worker.run_once()
        assert app.state.repository.get_job(succeeding.id).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_arithmetic_query_failure_is_validation_and_does_not_downgrade_health(
    app, monkeypatch
):
    async with app.router.lifespan_context(app):
        original = app.state.repository.query_klines

        def invalid(**kwargs):
            raise OverflowError("private arithmetic details")

        monkeypatch.setattr(app.state.repository, "query_klines", invalid)
        async with client_for(app) as client:
            response = await client.get("/api/v1/klines", params=params())
            assert response.status_code == 422
            assert "private" not in response.text
            assert app.state.storage_health.ready
            monkeypatch.setattr(app.state.repository, "query_klines", original)
            assert (await client.get("/api/v1/klines", params=params())).status_code == 200


@pytest.mark.asyncio
async def test_max_date_includes_last_microsecond(app):
    async with app.router.lifespan_context(app):
        latest = datetime.max  # noqa: DTZ901 - archive uses naive exchange-local wall time.
        app.state.store.upsert([KlineRow("600000.SH", latest, 1, 2, 1, 2, 3, 4, "day")])
        async with client_for(app) as client:
            response = await client.get("/api/v1/klines", params=params(end="9999-12-31"))
        assert response.status_code == 200
        assert response.json()["count"] == 1
        assert response.json()["items"][0]["kline_time"] == "9999-12-31T23:59:59.999999"


@pytest.mark.asyncio
async def test_outage_rejects_already_queued_submission(app, monkeypatch):
    async with app.router.lifespan_context(app):
        entered, release = threading.Event(), threading.Event()

        def broken_read(**kwargs):
            entered.set()
            release.wait(2)
            raise OSError("private storage failure")

        monkeypatch.setattr(app.state.repository, "query_klines", broken_read)
        async with client_for(app) as client:
            reading = asyncio.create_task(client.get("/api/v1/klines", params=params()))
            assert await asyncio.to_thread(entered.wait, 1)
            creating = asyncio.create_task(
                client.post(
                    "/api/v1/collections/klines",
                    json={
                        "codes": ["600000.SH"],
                        "begin_date": "2026-09-01",
                        "end_date": "2026-09-01",
                        "period": "day",
                        "batch_size": 1,
                    },
                )
            )
            try:
                await asyncio.sleep(0.01)
            finally:
                release.set()
            assert (await reading).status_code == 503
            assert (await creating).status_code == 503
        assert app.state.repository.claim_next_job() is None


@pytest.mark.asyncio
async def test_shutdown_does_not_wait_for_unsafe_storage_or_close_under_active_read(
    app, monkeypatch
):
    entered, release = threading.Event(), threading.Event()
    lifecycle = app.router.lifespan_context(app)
    await lifecycle.__aenter__()
    repository = app.state.repository
    app.state.settings.collection_worker_stop_timeout_seconds = 0.02
    original = repository.query_klines

    def blocked_read(**kwargs):
        entered.set()
        release.wait(2)
        assert not repository._closed
        return original(**kwargs)

    monkeypatch.setattr(repository, "query_klines", blocked_read)
    async with client_for(app) as client:
        reading = asyncio.create_task(client.get("/api/v1/klines", params=params()))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            await asyncio.wait_for(lifecycle.__aexit__(None, None, None), 0.3)
            assert app.state.storage_executor.closed
            assert not app.state.storage_health.ready
            assert not repository._closed
        finally:
            release.set()
            await reading
            await lifecycle.__aexit__(None, None, None)
        async with asyncio.timeout(1):
            while not repository._closed:
                await asyncio.sleep(0.001)


@pytest.mark.asyncio
async def test_stop_during_first_date_window_persists_only_the_active_combination(tmp_path):
    entered, release = threading.Event(), threading.Event()
    queries = []

    class Gateway(FakeGateway):
        def query_klines(self, query):
            queries.append(query)
            entered.set()
            release.wait(2)
            return super().query_klines(query)

    application = create_app(
        Settings(_env_file=None, data_root=str(tmp_path), max_query_days=2), Gateway()
    )
    async with application.router.lifespan_context(application):
        job = application.state.service.create_kline_job(request(days=3))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            stopping = asyncio.create_task(application.state.worker.stop(0.5))
            await asyncio.sleep(0)
            release.set()
            await stopping
            saved = application.state.repository.get_job(job.id)
            assert len(queries) == 1
            assert queries[0].end_date == date(2026, 9, 2)
            assert saved.status is JobStatus.RUNNING
            assert (saved.total_batches, saved.completed_batches, saved.stored_rows) == (2, 1, 1)
        finally:
            release.set()


@pytest.mark.asyncio
async def test_stop_rejects_a_claim_queued_behind_an_active_read(tmp_path, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    application = create_app(Settings(_env_file=None, data_root=str(tmp_path)), FakeGateway())
    async with application.router.lifespan_context(application):
        repository = application.state.repository
        original = repository.query_klines

        def blocked_read(**kwargs):
            entered.set()
            release.wait(2)
            return original(**kwargs)

        monkeypatch.setattr(repository, "query_klines", blocked_read)
        async with client_for(application) as client:
            reading = asyncio.create_task(client.get("/api/v1/klines", params=params()))
            try:
                assert await asyncio.to_thread(entered.wait, 1)
                job = repository.create_job(request())
                application.state.worker.notify()
                await asyncio.sleep(0.01)
                stopping = asyncio.create_task(application.state.worker.stop(0.5))
                await asyncio.sleep(0.01)
                release.set()
                await stopping
                assert (await reading).status_code == 200
                assert repository.get_job(job.id).status is JobStatus.PENDING
            finally:
                release.set()
                await reading
