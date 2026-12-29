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
        self.code_list_calls: list[str] = []
        self.calendar_calls: list[dict[str, str]] = []
        self.kline_calls: list[dict[str, Any]] = []
        self.logout_calls: list[str] = []
        self.history_status_calls: list[dict[str, Any]] = []
        self.industry_base_calls: list[dict[str, Any]] = []
        self.industry_constituent_calls: list[dict[str, Any]] = []
        self.stock_basic_calls: list[list[str]] = []
        self.industry_local_flags: list[bool] = []
        self.industry_local_paths: list[str] = []
        self.universe_codes: list[str] | None = None
        self.stock_rows: list[dict[str, Any]] = []
        self.stock_status_by_code = False
        self.industry_rows: list[dict[str, Any]] = []
        self.constituent_rows: list[dict[str, Any]] = []
        self.name_rows: list[dict[str, Any]] = []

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

    def InfoData(self) -> FakeInfoData:
        return FakeInfoData(self)


class FakeBaseData:
    def __init__(self, module: FakeAmazingDataModule) -> None:
        self._module = module

    def get_code_info(self, security_type: str) -> list[dict[str, str]]:
        self._module.code_info_calls.append(security_type)
        return [{"code": "000001.SZ", "security_type": security_type}]

    def get_code_list(self, security_type: str = "EXTRA_STOCK_A") -> list[str]:
        self._module.code_list_calls.append(security_type)
        if self._module.universe_codes is not None:
            return list(self._module.universe_codes)
        codes: list[str] = []
        for row in self._module.stock_rows:
            code = row.get("MARKET_CODE") or row.get("code")
            if isinstance(code, str) and code and code not in codes:
                codes.append(code)
        return codes or ["000001.SZ"]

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
        if self._module.stock_rows:
            frames: dict[str, pd.DataFrame] = {}
            for code in code_list:
                rows = []
                times = []
                for row in self._module.stock_rows:
                    row_code = row.get("MARKET_CODE") or row.get("code")
                    if row_code != code:
                        continue
                    trade_date = int(str(row["TRADE_DATE"]))
                    if trade_date < begin_date or trade_date > end_date:
                        continue
                    year = trade_date // 10000
                    month = (trade_date % 10000) // 100
                    day = trade_date % 100
                    times.append(datetime(year, month, day, 15, 0))  # noqa: DTZ001
                    rows.append(
                        {
                            "open": float(row.get("open", row["close"])),
                            "high": float(row.get("high", row["close"])),
                            "low": float(row.get("low", row["close"])),
                            "close": float(row["close"]),
                            "volume": int(row["volume"]),
                            "amount": float(row.get("amount", row["volume"])),
                        }
                    )
                if rows:
                    frames[code] = pd.DataFrame(rows, index=pd.to_datetime(times))
            return frames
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


class FakeInfoData:
    def __init__(self, module: FakeAmazingDataModule) -> None:
        self._module = module

    def get_history_stock_status(
        self,
        code_list: list[str],
        *,
        local_path: str | None = None,
        is_local: bool = True,
        begin_date: int | None = None,
        end_date: int | None = None,
    ) -> pd.DataFrame:
        self._module.history_status_calls.append(
            {
                "code_list": list(code_list),
                "local_path": local_path,
                "is_local": is_local,
                "begin_date": begin_date,
                "end_date": end_date,
            }
        )
        records: list[dict[str, Any]] = []
        for row in self._module.stock_rows:
            code = row.get("MARKET_CODE") or row.get("code")
            if code not in code_list:
                continue
            trade_date = int(str(row["TRADE_DATE"]))
            if begin_date is not None and trade_date < begin_date:
                continue
            if end_date is not None and trade_date > end_date:
                continue
            records.append(
                {
                    "MARKET_CODE": code,
                    "TRADE_DATE": row["TRADE_DATE"],
                    "PRECLOSE": row["PRECLOSE"],
                    "HIGH_LIMITED": row["HIGH_LIMITED"],
                    "IS_ST_SEC": row.get("IS_ST_SEC", "0"),
                    "IS_SUSP_SEC": row.get("IS_SUSP_SEC", "0"),
                }
            )
        frame = pd.DataFrame(records)
        if self._module.stock_status_by_code:
            return {code: frame[frame["MARKET_CODE"] == code] for code in code_list}
        return frame

    def get_industry_base_info(
        self,
        *,
        local_path: str,
        is_local: bool = True,
    ) -> pd.DataFrame:
        self._module.industry_base_calls.append(
            {"local_path": local_path, "is_local": is_local}
        )
        self._module.industry_local_flags.append(is_local)
        self._module.industry_local_paths.append(local_path)
        return pd.DataFrame(self._module.industry_rows)

    def get_industry_constituent(
        self,
        code_list: list[str],
        *,
        local_path: str,
        is_local: bool = True,
    ) -> pd.DataFrame:
        self._module.industry_constituent_calls.append(
            {"code_list": list(code_list), "local_path": local_path, "is_local": is_local}
        )
        self._module.industry_local_flags.append(is_local)
        self._module.industry_local_paths.append(local_path)
        records = [
            row
            for row in self._module.constituent_rows
            if row.get("INDEX_CODE") in code_list
        ]
        return pd.DataFrame(records)

    def get_stock_basic(self, code_list: list[str]) -> pd.DataFrame:
        self._module.stock_basic_calls.append(list(code_list))
        records = [
            row for row in self._module.name_rows if row.get("MARKET_CODE") in code_list
        ]
        return pd.DataFrame(records)
