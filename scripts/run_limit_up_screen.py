"""Run one Shenzhen first-limit screen and send the DingTalk notice.

    .\\.venv\\Scripts\\python.exe scripts\\run_limit_up_screen.py --date 2026-10-15
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import date
from pathlib import Path

from amazingdata_service.core.config import Settings
from amazingdata_service.core.storage_health import StorageHealth
from amazingdata_service.jobs.limit_up_screen import LimitUpScreenJob
from amazingdata_service.notify.dingtalk import DingTalkNotifier
from amazingdata_service.sdk.executor import SerializedSdkExecutor
from amazingdata_service.sdk.real import RealAmazingDataGateway
from amazingdata_service.storage.duckdb import DuckDbRepository
from amazingdata_service.storage.executor import SerializedStorageExecutor


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run one first-limit screen.")
    parser.add_argument("--date", required=True, help="Trade date as YYYY-MM-DD.")
    return parser


async def _run(trade_date: date) -> str:
    settings = Settings()
    gateway = RealAmazingDataGateway(settings)
    sdk = SerializedSdkExecutor(gateway, settings.sdk_timeout_seconds)
    health = StorageHealth()
    health.mark_ready("duckdb")
    health.mark_ready("parquet")
    storage = SerializedStorageExecutor(health, lambda _component: None)
    data_root = Path(settings.data_root)
    repository = DuckDbRepository(data_root / "catalog.duckdb", data_root / "parquet" / "klines")
    repository.initialize()
    job = LimitUpScreenJob(
        gateway,
        repository,
        batch_size=min(settings.max_query_codes, 100),
        sdk_executor=sdk,
        storage_executor=storage,
        notifier=DingTalkNotifier(settings.dingtalk_webhook_url),
    )
    try:
        await sdk.call("connect")
        return await job.run(trade_date)
    finally:
        try:
            await sdk.call("disconnect")
        except Exception:  # noqa: BLE001, S110 - best-effort disconnect during shutdown.
            pass
        sdk.shutdown()
        await storage.shutdown(repository.close, timeout_seconds=5)


def main() -> None:
    arguments = _parser().parse_args()
    trade_date = date.fromisoformat(arguments.date)
    status = asyncio.run(_run(trade_date))
    print(f"status={status}")


if __name__ == "__main__":
    main()
