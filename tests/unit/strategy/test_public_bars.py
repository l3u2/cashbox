from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from amazingdata_service.strategy.public_bars import (
    DailyBar,
    SecurityMatch,
    eastmoney_secid,
    infer_code,
    parse_eastmoney_klines,
    parse_eastmoney_suggest,
    parse_tencent_klines,
    parse_xueqiu_klines,
    select_security,
    split_code,
    tencent_symbol,
    xueqiu_symbol,
)


def test_eastmoney_secid_maps_exchange_suffix() -> None:
    assert eastmoney_secid("510300.SH") == "1.510300"
    assert eastmoney_secid("159928.SZ") == "0.159928"


def test_parse_eastmoney_kline_uses_the_close_field() -> None:
    payload = {"data": {"klines": ["2020-01-31,1.0,4.2,4.3,3.9,100"]}}

    assert parse_eastmoney_klines(payload) == ((date(2020, 1, 31), 4.2),)


def test_parse_eastmoney_kline_rejects_a_missing_payload() -> None:
    with pytest.raises(ValueError, match="kline"):
        parse_eastmoney_klines({"data": None})


def test_split_code_and_tencent_symbol_cover_three_exchanges() -> None:
    assert split_code("600000.SH") == ("600000", "SH")
    assert tencent_symbol("300450.SZ") == "sz300450"
    assert tencent_symbol("600000.sh") == "sh600000"
    assert tencent_symbol("830799.BJ") == "bj830799"


def test_xueqiu_symbol_uses_the_exchange_prefix() -> None:
    assert xueqiu_symbol("300450.SZ") == "SZ300450"
    assert xueqiu_symbol("600000.SH") == "SH600000"
    assert xueqiu_symbol("830799.BJ") == "BJ830799"


def test_split_code_rejects_malformed_values() -> None:
    with pytest.raises(ValueError, match="six digits"):
        split_code("60000.SH")
    with pytest.raises(ValueError, match="unsupported"):
        split_code("600000.HK")


def test_infer_code_maps_bare_symbols_and_keeps_suffixes() -> None:
    assert infer_code("300450") == "300450.SZ"
    assert infer_code("600000") == "600000.SH"
    assert infer_code("830799") == "830799.BJ"
    assert infer_code("300450.sz") == "300450.SZ"
    assert infer_code("先导智能") is None
    assert infer_code("12345") is None


def test_parse_tencent_klines_reads_forward_adjusted_rows() -> None:
    payload = {
        "code": 0,
        "data": {
            "sz300450": {
                "qfqday": [
                    ["2024-01-02", "25.119", "24.249", "25.159", "24.229", "185280.0"],
                    ["2024-01-03", "24.279", "24.209", "24.469", "23.919", "129045.0"],
                ]
            }
        },
    }

    bars = parse_tencent_klines(payload, "sz300450")

    assert bars == (
        DailyBar(date(2024, 1, 2), 25.119, 24.249, 25.159, 24.229, 185280.0),
        DailyBar(date(2024, 1, 3), 24.279, 24.209, 24.469, 23.919, 129045.0),
    )


def test_parse_tencent_klines_prefers_backward_adjusted_rows() -> None:
    payload = {
        "code": 0,
        "data": {
            "sz300450": {
                "hfqday": [["2024-01-02", "30.0", "31.0", "32.0", "29.0", "10"]],
                "qfqday": [["2024-01-02", "20.0", "21.0", "22.0", "19.0", "10"]],
            }
        },
    }

    assert parse_tencent_klines(payload, "sz300450")[0].close == 31.0


def test_parse_tencent_klines_falls_back_to_unadjusted_day_key() -> None:
    payload = {"code": 0, "data": {"sh600000": {"day": [["2024-01-02", "7", "7.1", "7.2", "6.9", "1"]]}}}

    assert parse_tencent_klines(payload, "sh600000")[0].close == 7.1


def test_parse_tencent_klines_returns_empty_outside_the_span() -> None:
    assert parse_tencent_klines({"code": 0, "data": []}, "sz300450") == ()
    assert parse_tencent_klines({"code": 0, "data": {}}, "sz300450") == ()


def test_parse_tencent_klines_surfaces_provider_errors() -> None:
    with pytest.raises(ValueError, match="param error"):
        parse_tencent_klines({"code": 0, "msg": "param error", "data": []}, "sz300450")


def test_parse_tencent_klines_rejects_bad_prices() -> None:
    payload = {"code": 0, "data": {"sz300450": {"qfqday": [["2024-01-02", "1", "0", "1", "1", "1"]]}}}

    with pytest.raises(ValueError, match="positive"):
        parse_tencent_klines(payload, "sz300450")


def test_parse_xueqiu_klines_reads_named_columns_and_shanghai_dates() -> None:
    timestamp = int(datetime(2024, 1, 2, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    payload = {
        "data": {
            "symbol": "SZ300450",
            "column": ["close", "timestamp", "open", "low", "high", "volume", "amount"],
            "item": [[10.5, timestamp, 10.0, 9.0, 11.0, 1000, 123]],
        }
    }

    bars = parse_xueqiu_klines(payload)

    assert bars == (DailyBar(date(2024, 1, 2), 10.0, 10.5, 11.0, 9.0, 1000.0),)


def test_parse_xueqiu_klines_handles_empty_and_incomplete_payloads() -> None:
    assert parse_xueqiu_klines({"data": None}) == ()
    assert parse_xueqiu_klines({"data": {"column": [], "item": []}}) == ()
    with pytest.raises(ValueError, match="missing columns"):
        parse_xueqiu_klines({"data": {"column": ["timestamp"], "item": [[1]]}})


def test_parse_xueqiu_klines_rejects_bad_prices() -> None:
    timestamp = int(datetime(2024, 1, 2, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    payload = {
        "data": {
            "column": ["timestamp", "volume", "open", "high", "low", "close"],
            "item": [[timestamp, 1000, 10.0, 11.0, 9.0, 0.0]],
        }
    }

    with pytest.raises(ValueError, match="positive"):
        parse_xueqiu_klines(payload)


def test_parse_eastmoney_suggest_keeps_a_share_markets() -> None:
    payload = {
        "QuotationCodeTable": {
            "Data": [
                {
                    "Code": "300450",
                    "Name": "先导智能",
                    "QuoteID": "0.300450",
                    "SecurityTypeName": "深A",
                    "Classify": "AStock",
                },
                {
                    "Code": "600000",
                    "Name": "浦发银行",
                    "QuoteID": "1.600000",
                    "SecurityTypeName": "沪A",
                    "Classify": "AStock",
                },
                {
                    "Code": "920799",
                    "Name": "艾融软件",
                    "QuoteID": "0.920799",
                    "SecurityTypeName": "京A",
                    "Classify": "NEEQ",
                },
                {
                    "Code": "899050",
                    "Name": "北证50",
                    "QuoteID": "0.899050",
                    "SecurityTypeName": "指数",
                    "Classify": "34",
                },
            ]
        }
    }

    matches = parse_eastmoney_suggest(payload)

    assert [match.code for match in matches] == ["300450.SZ", "600000.SH", "920799.BJ"]


def test_select_security_prefers_an_exact_name_or_code() -> None:
    matches = (
        SecurityMatch("300450.SZ", "先导智能", "SZ"),
        SecurityMatch("300457.SZ", "赢合科技", "SZ"),
    )

    assert select_security(matches, "先导智能").code == "300450.SZ"
    assert select_security(matches, "300457").code == "300457.SZ"


def test_select_security_accepts_a_single_fuzzy_hit() -> None:
    matches = (SecurityMatch("300450.SZ", "先导智能", "SZ"),)

    assert select_security(matches, "先导").code == "300450.SZ"


def test_select_security_rejects_ambiguity_and_no_match() -> None:
    matches = (
        SecurityMatch("300450.SZ", "先导智能", "SZ"),
        SecurityMatch("300457.SZ", "赢合科技", "SZ"),
    )

    with pytest.raises(LookupError, match="ambiguous"):
        select_security(matches, "先导")
    with pytest.raises(LookupError, match="no A-share"):
        select_security((), "不存在")
