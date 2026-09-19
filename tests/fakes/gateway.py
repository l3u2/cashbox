"""Controllable in-memory gateway for HTTP contract tests."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from amazingdata_service.sdk.ports import GatewayStatus, KlineQuery, KlineRow


class FakeGateway:
    """Provide deterministic gateway responses without importing the private SDK."""

    def __init__(self, *, logged_in: bool = True, error: Exception | None = None) -> None:
        self.logged_in = logged_in
        self.error = error
        self.connect_calls = 0
        self.disconnect_calls = 0

    def connect(self) -> GatewayStatus:
        self.connect_calls += 1
        if self.error is not None:
            raise self.error
        return self.status()

    def status(self) -> GatewayStatus:
        return GatewayStatus(
            available=self.logged_in,
            logged_in=self.logged_in,
            endpoint_index=0 if self.logged_in else None,
            version="fake-1.1.9" if self.logged_in else None,
            detail=None,
        )

    def disconnect(self) -> None:
        if self.logged_in:
            self.disconnect_calls += 1
            self.logged_in = False

    def get_securities(self, security_type: str) -> list[dict[str, Any]]:
        self._raise_error()
        return [{"code": "600000.SH", "security_type": security_type}]

    def get_calendar(self, market: str, data_type: str) -> list[str]:
        self._raise_error()
        return [f"{market}-{data_type}-20260918"]

    def query_klines(self, query: KlineQuery) -> list[KlineRow]:
        self._raise_error()
        return [
            KlineRow(
                code=code,
                kline_time=datetime(2026, 9, 18, 15, 0, tzinfo=UTC),
                open=1.0,
                high=2.0,
                low=1.0,
                close=2.0,
                volume=3,
                amount=4.0,
                period=query.period,
            )
            for code in query.codes
        ]

    def _raise_error(self) -> None:
        if self.error is not None:
            raise self.error
