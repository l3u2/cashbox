"""In-memory stand-in for the private AmazingData module."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from types import SimpleNamespace
from typing import Any

import pandas as pd


class FakeAmazingDataModule:
    """Expose the documented SDK surface without any network activity."""

    __version__ = "fake-1.1.9"
    constant = SimpleNamespace(Period=Enum("Period", {
        "day": 1001, "min1": 1002, "min3": 1003, "min5": 1004,
        "min10": 1005, "min15": 1006, "min30": 1007, "min60": 1008,
        "min120": 1009, "week": 1010, "month": 1011, "season": 1012, "year": 1013,
    }))

    def __init__(self, login_failures: int = 0) -> None:
        self.login_failures = login_failures
        self.login_calls: list[dict[str, Any]] = []
        self.code_info_calls: list[str] = []
        self.calendar_calls: list[dict[str, str]] = []
        self.kline_calls: list[dict[str, Any]] = []
        self.logout_calls: list[str] = []

    def logout(self, username: str) -> None:
        self.logout_calls.append(username)

    def login(self, *, username: str, password: str, host: str, port: int) -> None:
        self.login_calls.append(
            {"username": username, "password": password, "host": host, "port": port}
        )
        if len(self.login_calls) <= self.login_failures:
            raise RuntimeError(f"login failed at {host} for {username} with {password}")

    def BaseData(self) -> FakeBaseData:
        return FakeBaseData(self)

    def MarketData(self, calendar: object) -> FakeMarketData:
        return FakeMarketData(self, calendar)


class FakeBaseData:
    def __init__(self, module: FakeAmazingDataModule) -> None:
        self._module = module

    def get_code_info(self, security_type: str) -> list[dict[str, str]]:
        self._module.code_info_calls.append(security_type)
        return [{"code": "000001.SZ", "security_type": security_type}]

    def get_calendar(
        self, data_type: str = "str", market: str = "SH", date: str | None = None
    ) -> list[int] | list[datetime]:
        assert market in {"SH", "SZ", "BJ"}
        self._module.calendar_calls.append(
            {"data_type": data_type, "market": market, "date": date or ""}
        )
        return [datetime(2026, 9, 18)] if data_type == "datetime" else [20260918]  # noqa: DTZ001


class FakeMarketData:
    def __init__(self, module: FakeAmazingDataModule, calendar: object) -> None:
        self._module = module
        self._calendar = calendar

    def query_kline(
        self, code_list: list[str], begin_date: int, end_date: int, period: int
    ) -> dict[str, pd.DataFrame]:
        assert type(begin_date) is int and type(end_date) is int
        assert type(period) is int and period in {item.value for item in self._module.constant.Period}
        assert all(type(value) is int for value in self._calendar)
        self._module.kline_calls.append(
            {
                "code_list": code_list,
                "begin_date": begin_date,
                "end_date": end_date,
                "period": period,
                "calendar": self._calendar,
            }
        )
        return {
            code: pd.DataFrame(
                [
                    {
                        "open": 1,
                        "high": 2,
                        "low": 1,
                        "close": 2,
                        "volume": 3,
                        "amount": 4,
                    }
                ],
                index=pd.to_datetime([datetime(2026, 9, 18, 15, 0)]),  # noqa: DTZ001
            )
            for code in code_list
        }
