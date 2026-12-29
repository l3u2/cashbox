"""Tests for first-limit screen SDK adapter methods."""

from __future__ import annotations

from datetime import date

import pytest

from amazingdata_service.core.config import Settings
from tests.fakes.amazingdata_module import FakeAmazingDataModule


@pytest.fixture
def settings_factory():
    def factory(**overrides: object) -> Settings:
        values: dict[str, object] = {
            "username": "account-value",
            "password": "password-value",
            "endpoints": "primary.invalid:8600",
        }
        values.update(overrides)
        return Settings(_env_file=None, **values)

    return factory


def status_row(
    code: str,
    trade_date: str,
    close: float,
    preclose: float,
    limit_price: float,
    *,
    volume: int = 100,
    is_st: str = "0",
    is_susp: str = "0",
) -> dict[str, object]:
    return {
        "MARKET_CODE": code,
        "TRADE_DATE": trade_date,
        "PRECLOSE": preclose,
        "HIGH_LIMITED": limit_price,
        "IS_ST_SEC": is_st,
        "IS_SUSP_SEC": is_susp,
        "close": close,
        "volume": volume,
    }


def industry_row(index_code: str, name: str, *, level: int) -> dict[str, object]:
    return {
        "INDEX_CODE": index_code,
        "INDUSTRY_CODE": index_code,
        "LEVEL_TYPE": level,
        "LEVEL1_NAME": name if level == 1 else "",
        "LEVEL2_NAME": name if level == 2 else "",
        "LEVEL3_NAME": name if level == 3 else "",
    }


def constituent_row(
    index_code: str,
    code: str,
    in_date: str,
    out_date: str | None,
) -> dict[str, object]:
    return {
        "INDEX_CODE": index_code,
        "CON_CODE": code,
        "INDATE": in_date,
        "OUTDATE": out_date,
        "INDEX_NAME": index_code,
    }


def name_row(code: str, name: str | None) -> dict[str, object]:
    return {"MARKET_CODE": code, "SECURITY_NAME": name}


def test_screen_gateway_normalizes_status_industry_and_names(settings_factory, tmp_path) -> None:
    from amazingdata_service.sdk.real import RealAmazingDataGateway

    module = FakeAmazingDataModule()
    module.universe_codes = ["000001.SZ", "600000.SH"]
    module.stock_rows = [status_row("000001.SZ", "20260930", 11, 10, 11, volume=100)]
    module.industry_rows = [
        industry_row("801010.SI", "电池", level=2),
        industry_row("801000.SI", "能源", level=1),
    ]
    module.constituent_rows = [constituent_row("801010.SI", "000001.SZ", "20200101", None)]
    module.name_rows = [
        name_row("000001.SZ", "平安银行"),
        name_row("000002.SZ", None),
    ]
    gateway = RealAmazingDataGateway(
        settings_factory(data_root=str(tmp_path)),
        module_loader=lambda: module,
    )
    gateway.connect()

    assert gateway.get_shenzhen_stock_codes() == ("000001.SZ",)
    assert "600000.SH" not in gateway.get_shenzhen_stock_codes()

    days = gateway.get_stock_days(("000001.SZ",), date(2026, 9, 29), date(2026, 9, 30))
    assert days[0].close == 11
    assert days[0].preclose == 10
    assert days[0].limit_price == 11
    assert days[0].volume == 100
    assert days[0].trade_date == date(2026, 9, 30)
    assert days[0].is_st is False
    assert days[0].is_suspended is False
    assert days[0].name is None

    module.stock_status_by_code = True
    grouped = gateway.get_stock_days(("000001.SZ",), date(2026, 9, 29), date(2026, 9, 30))
    assert len(grouped) == 1
    assert grouped[0].code == "000001.SZ"
    assert grouped[0].preclose == 10
    assert grouped[0].limit_price == 11

    memberships = gateway.get_level2_memberships()
    assert len(memberships) == 1
    assert memberships[0].industry_name == "电池"
    assert memberships[0].industry_code == "801010.SI"
    assert memberships[0].code == "000001.SZ"
    assert memberships[0].in_date == date(2020, 1, 1)
    assert memberships[0].out_date is None

    assert gateway.get_security_names(("000001.SZ", "000002.SZ")) == {"000001.SZ": "平安银行"}
    assert module.industry_local_flags == [False, False]
    assert all(path.endswith("sdk_cache") for path in module.industry_local_paths)
