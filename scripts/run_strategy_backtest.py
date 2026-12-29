"""Run the pre-registered cashbox combo and report the 5% research hurdle.

The hurdle is a property of this sample after the fixed rules and costs. It is
not a forecast and this script does not place orders.

Default, using the cached public close file:
    .\\.venv\\Scripts\\python.exe scripts\\run_strategy_backtest.py

Refresh public ETF closes, then backtest:
    .\\.venv\\Scripts\\python.exe scripts\\run_strategy_backtest.py --refresh

Use stored gateway Parquet instead of the research cache:
    .\\.venv\\Scripts\\python.exe scripts\\run_strategy_backtest.py --parquet data\\parquet\\klines
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.parse
import urllib.request
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from amazingdata_service.strategy.combo import load_close_panel, load_parquet_closes, run_backtest
from amazingdata_service.strategy.preset import cashbox_combo_v1
from amazingdata_service.strategy.public_bars import eastmoney_secid, parse_eastmoney_klines

_NAMES = {
    "510300.SH": "沪深300ETF",
    "510500.SH": "中证500ETF",
    "511010.SH": "5年国债ETF",
    "518880.SH": "黄金ETF",
    "512010.SH": "医药ETF",
    "159928.SZ": "消费ETF",
    "512880.SH": "证券ETF",
    "512660.SH": "军工ETF",
    "512400.SH": "有色ETF",
    "512800.SH": "银行ETF",
    "CASH": "现金",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backtest the pre-registered cashbox combo.")
    parser.add_argument("--refresh", action="store_true", help="Download public ETF closes first.")
    parser.add_argument("--cache", type=Path, default=Path("data/research/etf_closes.csv"))
    parser.add_argument("--parquet", type=Path, default=None)
    parser.add_argument("--catalog", type=Path, default=Path("data/catalog.duckdb"))
    parser.add_argument("--begin", default="20100101")
    parser.add_argument(
        "--end",
        default=datetime.now(ZoneInfo("Asia/Shanghai")).date().strftime("%Y%m%d"),
    )
    args = parser.parse_args(argv)

    spec = cashbox_combo_v1()
    codes = tuple(dict.fromkeys(code for sleeve in spec.sleeves for code in sleeve.codes))
    if args.refresh:
        _refresh_cache(args.cache, codes, args.begin, args.end)
    panel = _load_panel(args.cache, args.parquet, codes)
    report = run_backtest(panel, spec)
    cashless = run_backtest(panel, replace(spec, cash_annual_rate=0.0))
    _print_report(panel, report, cashless)
    _print_screen_satellite(args.catalog)
    return 0 if report.hurdle_status == "cleared" else 2


def _load_panel(cache: Path, parquet_root: Path | None, codes: tuple[str, ...]):
    if parquet_root is not None:
        panel = load_parquet_closes(parquet_root)
    else:
        if not cache.exists():
            raise SystemExit(f"missing close cache: {cache}. Run with --refresh first.")
        panel = load_close_panel(cache)
    missing = [code for code in codes if code not in panel]
    if missing:
        raise SystemExit(f"close panel is missing {', '.join(missing)}")
    return {code: panel[code] for code in codes}


def _refresh_cache(cache: Path, codes: tuple[str, ...], begin: str, end: str) -> None:
    rows = ["trade_date,code,close"]
    for code in codes:
        points = _fetch_eastmoney_closes(code, begin, end)
        rows.extend(f"{trade_date.isoformat()},{code},{close:.6f}" for trade_date, close in points)
        print(f"downloaded {code} {_NAMES.get(code, code)} {len(points)} bars", file=sys.stderr)
    cache.parent.mkdir(parents=True, exist_ok=True)
    temporary = cache.with_suffix(".csv.tmp")
    temporary.write_text("\n".join(rows) + "\n", encoding="utf-8")
    temporary.replace(cache)


def _fetch_eastmoney_closes(code: str, begin: str, end: str) -> tuple[tuple[date, float], ...]:
    query = urllib.parse.urlencode(
        {
            "secid": eastmoney_secid(code),
            "ut": "fa5fd1943c7b386f172d6893dbfba10b",
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            "klt": "101",
            "fqt": "1",
            "beg": begin,
            "end": end,
        }
    )
    request = urllib.request.Request(
        f"https://push2his.eastmoney.com/api/qt/stock/kline/get?{query}",
        headers={"User-Agent": "cashbox-research/0.1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return parse_eastmoney_klines(payload)


def _print_report(panel, report, cashless) -> None:
    first = min(series[0][0] for series in panel.values())
    last = max(series[-1][0] for series in panel.values())
    peak_day, trough_day = _drawdown_window(report.equity_curve)
    benchmark_cagr, benchmark_drawdown = _price_path_stats(panel["510300.SH"])
    print(f"sample {first.isoformat()} -> {last.isoformat()} ({report.years:.2f} years)")
    print(
        "combo  "
        f"CAGR {report.cagr:.2%}  max_drawdown {report.max_drawdown:.2%}  "
        f"volatility {report.volatility:.2%}  ending {report.equity:.3f}  "
        f"hurdle {report.hurdle_status}"
    )
    print(f"drawdown_window {peak_day.isoformat()} -> {trough_day.isoformat()}")
    print(
        "benchmark 510300.SH "
        f"CAGR {benchmark_cagr:.2%}  max_drawdown {benchmark_drawdown:.2%}"
    )
    print(
        "cash0  "
        f"CAGR {cashless.cagr:.2%}  max_drawdown {cashless.max_drawdown:.2%}  "
        f"hurdle {cashless.hurdle_status}"
    )
    print("pending next-session weights, not an order:")
    for code, weight in sorted(report.pending_weights.items(), key=lambda item: (-item[1], item[0])):
        print(f"  {code} {_NAMES.get(code, code)} {weight:.1%}")


def _drawdown_window(curve: tuple[tuple[date, float], ...]) -> tuple[date, date]:
    peak_equity = curve[0][1]
    peak_day = curve[0][0]
    worst = (0.0, peak_day, peak_day)
    for day, equity in curve:
        if equity >= peak_equity:
            peak_equity = equity
            peak_day = day
        drawdown = (peak_equity - equity) / peak_equity if peak_equity else 0.0
        if drawdown > worst[0]:
            worst = (drawdown, peak_day, day)
    return worst[1], worst[2]


def _price_path_stats(series: tuple[tuple[date, float], ...]) -> tuple[float, float]:
    equity = 1.0
    peak = 1.0
    max_drawdown = 0.0
    previous = series[0][1]
    for _day, price in series[1:]:
        equity *= price / previous
        previous = price
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, (peak - equity) / peak if peak else 0.0)
    years = (series[-1][0] - series[0][0]).days / 365.25
    cagr = equity ** (1 / years) - 1 if years > 0 and equity > 0 else 0.0
    return cagr, max_drawdown


def _print_screen_satellite(catalog: Path) -> None:
    print("screen satellite is manual and is excluded from the hurdle:")
    if not catalog.exists():
        print("  no catalog")
        return
    connection = duckdb.connect(str(catalog), read_only=True)
    try:
        tables = {row[0] for row in connection.execute("show tables").fetchall()}
        if "limit_up_screen_picks" not in tables:
            print("  no screen picks")
            return
        rows = connection.execute(
            """
            select trade_date, rank, code, coalesce(name, ''), gain
            from limit_up_screen_picks
            where trade_date = (select max(trade_date) from limit_up_screen_picks)
            order by rank
            """
        ).fetchall()
    except duckdb.Error as exc:
        print(f"  screen read failed: {type(exc).__name__}")
        return
    finally:
        connection.close()
    if not rows:
        print("  no screen picks")
        return
    for trade_date, rank, code, name, gain in rows:
        print(f"  {trade_date} #{rank} {code} {name} gain {gain:.2%}")


if __name__ == "__main__":
    raise SystemExit(main())
