"""Pytest configuration for AmazingData service tests."""

import importlib.abc
import ipaddress
import os
import socket
import sys

import pytest


class _BlockPrivateSdk(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0].lower() in {"amazingdata", "tgw"}:
            pytest.fail("Non-live tests must not import the private SDK")


@pytest.fixture(autouse=True)
def isolate_non_live_tests(request, monkeypatch, tmp_path):
    """Erase inherited SDK configuration and fail before private imports or transport."""

    if request.node.get_closest_marker("live") and os.getenv("AMAZINGDATA_RUN_LIVE") == "1":
        yield
        return
    for name in tuple(os.environ):
        if name.upper().startswith("AMAZINGDATA_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("AMAZINGDATA_DATA_ROOT", str(tmp_path / "data"))
    assert not any(name.split(".")[0].lower() in {"amazingdata", "tgw"} for name in sys.modules)
    blocker = _BlockPrivateSdk()
    sys.meta_path.insert(0, blocker)

    def check_address(address):
        # Asyncio's Windows socketpair and the explicit transport test need loopback.
        if isinstance(address, tuple):
            try:
                if ipaddress.ip_address(address[0]).is_loopback:
                    return
            except ValueError:
                pass
        pytest.fail("Non-live tests must not use external network transport")

    def guarded(method):
        def call(connection, address, *args, **kwargs):
            check_address(address)
            return method(connection, address, *args, **kwargs)
        return call

    monkeypatch.setattr(socket.socket, "connect", guarded(socket.socket.connect))
    monkeypatch.setattr(socket.socket, "connect_ex", guarded(socket.socket.connect_ex))
    original_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, port, *args, **kwargs):
        check_address((host, port))
        return original_getaddrinfo(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    try:
        yield
    finally:
        sys.meta_path.remove(blocker)
