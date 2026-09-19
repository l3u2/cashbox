"""Regression coverage for inherited credentials and fail-closed test isolation."""

import importlib
import os
import socket
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app


def test_inherited_child_environment_is_safe() -> None:
    assert {
        name for name in os.environ if name.startswith("AMAZINGDATA_")
    } <= {"AMAZINGDATA_DATA_ROOT"}
    with TestClient(create_app(Settings(_env_file=None))) as client:
        assert client.get("/health/ready").status_code == 503
    assert "AmazingData" not in sys.modules


def test_default_tests_clear_dummy_inherited_credentials() -> None:
    environment = dict(os.environ)
    environment.update(
        AMAZINGDATA_USERNAME="dummy-account",
        AMAZINGDATA_PASSWORD="dummy-password",
        AMAZINGDATA_ENDPOINTS="dummy.invalid:1234",
        AMAZINGDATA_RUN_LIVE="1",
    )
    result = subprocess.run(
        [sys.executable, "-m", "pytest", __file__, "-k", "inherited_child", "-q"],
        env=environment, text=True, capture_output=True, timeout=20, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_default_tests_block_private_import_and_external_transport() -> None:
    with pytest.raises(pytest.fail.Exception, match="private SDK"):
        importlib.import_module("AmazingData")
    with socket.socket() as connection, pytest.raises(pytest.fail.Exception, match="external network"):
        connection.connect(("dummy.invalid", 1234))
