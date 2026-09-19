r"""Verify an explicitly configured AmazingData SDK connection.

Run:
    $env:AMAZINGDATA_RUN_LIVE = "1"; .\.venv\Scripts\python.exe -m pytest -m live tests/live/test_sdk_connection_live.py -q
"""

from __future__ import annotations

import os

import pytest

from amazingdata_service.core.config import Settings
from amazingdata_service.sdk.real import RealAmazingDataGateway


@pytest.mark.live
def test_sdk_connects_and_reports_logged_in_status() -> None:
    if os.getenv("AMAZINGDATA_RUN_LIVE") != "1":
        pytest.skip("Set AMAZINGDATA_RUN_LIVE=1 to use licensed AmazingData data.")

    gateway = RealAmazingDataGateway(Settings())

    status = gateway.connect()

    assert status.available is True
    assert status.logged_in is True
