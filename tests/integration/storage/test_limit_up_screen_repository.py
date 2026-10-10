from datetime import date
from pathlib import Path

from amazingdata_service.application.limit_up_screen import (
    FirstLimit,
    IndustryRank,
    Pick,
    ScreenResult,
)
from amazingdata_service.storage.duckdb import DuckDbRepository, ScreenRunStatus


def successful_result() -> ScreenResult:
    industry_a = IndustryRank(
        industry_code="I001",
        industry_name="Alpha",
        first_limit_count=1,
        shenzhen_constituent_count=10,
        ratio=0.1,
    )
    industry_b = IndustryRank(
        industry_code="I002",
        industry_name="Beta",
        first_limit_count=1,
        shenzhen_constituent_count=5,
        ratio=0.2,
    )
    first_limit = FirstLimit(
        code="000001.SZ",
        close=11.0,
        limit_price=11.0,
        gain=0.1,
    )
    pick = Pick(
        code="000002.SZ",
        name="Pick One",
        close=10.5,
        gain=0.06,
        rank=1,
    )
    return ScreenResult(
        winner=industry_a,
        first_limits=(
            (first_limit, industry_a),
            (first_limit, industry_b),
        ),
        picks=(pick,),
        status="succeeded",
    )


def test_replace_overwrites_details_and_failed_rerun_removes_them(tmp_path: Path) -> None:
    repository = DuckDbRepository(tmp_path / "catalog.duckdb", tmp_path / "parquet")
    repository.initialize()
    trade_date = date(2026, 9, 30)
    repository.replace_limit_up_screen(
        trade_date,
        ScreenRunStatus.SUCCEEDED,
        successful_result(),
        None,
    )

    repository.replace_limit_up_screen(trade_date, ScreenRunStatus.FAILED, None, "Screen failed.")

    assert repository.get_limit_up_screen_run(trade_date) == ("failed", "Screen failed.")
    assert repository.count_limit_up_screen_rows(trade_date) == {
        "industries": 0,
        "first_limits": 0,
        "picks": 0,
    }
    repository.close()


def test_replace_persists_multi_industry_first_limit_and_pick(tmp_path: Path) -> None:
    repository = DuckDbRepository(tmp_path / "catalog.duckdb", tmp_path / "parquet")
    repository.initialize()
    trade_date = date(2026, 9, 30)
    result = successful_result()

    repository.replace_limit_up_screen(
        trade_date,
        ScreenRunStatus.SUCCEEDED,
        result,
        None,
    )

    assert repository.get_limit_up_screen_run(trade_date) == ("succeeded", None)
    assert repository.count_limit_up_screen_rows(trade_date) == {
        "industries": 2,
        "first_limits": 2,
        "picks": 1,
    }
    assert repository.get_limit_up_screen_first_limit_count(trade_date) == 1
    repository.close()
