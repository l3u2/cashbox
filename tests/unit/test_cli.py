from __future__ import annotations

import subprocess
import sys

import pytest


def test_module_help_lists_serve_command() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "amazingdata_service", "--help"],
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0
    assert "serve" in result.stdout


def test_serve_rejects_an_unsafe_host_override() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "amazingdata_service", "serve", "--host", "0.0.0.0"],
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 2
    assert "unrecognized arguments" in result.stderr


def test_serve_uses_loopback_and_one_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    from amazingdata_service import __main__

    started: dict[str, object] = {}

    def fake_run(app: str, **kwargs: object) -> None:
        started["app"] = app
        started.update(kwargs)

    monkeypatch.setattr(__main__.uvicorn, "run", fake_run)

    __main__.main(["serve", "--port", "8100"])

    assert started == {
        "app": "amazingdata_service.main:create_app",
        "host": "127.0.0.1",
        "port": 8100,
        "workers": 1,
    }
