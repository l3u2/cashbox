"""Screen the classic daily-bar strategy pool and optionally record signals.

Strategies (rules live in amazingdata_service.strategy.classic_screens):
    momentum_60d, reversal_5d, low_vol_60d, volume_breakout_20d, ma_trend_20d

Default full-market run (first run downloads ~3600 stocks, a few minutes):

    .\\.venv\\Scripts\\python.exe scripts\\run_classic_strategies.py

Fast smoke test on the 100 largest stocks:

    .\\.venv\\Scripts\\python.exe scripts\\run_classic_strategies.py --limit 100

Also record each strategy's top 5 into the validation ledger (entry next open):

    .\\.venv\\Scripts\\python.exe scripts\\run_classic_strategies.py --record --signal-date 2026-12-29

Skip network refresh and reuse cached bars:

    .\\.venv\\Scripts\\python.exe scripts\\run_classic_strategies.py --no-fetch
"""

from __future__ import annotations

import argparse
import csv
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import httpx

from amazingdata_service.strategy.classic_screens import (
    STRATEGIES,
    ClassicPick,
)
from amazingdata_service.strategy.public_bars import DailyBar

SINA_KLINE_URL = "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
SINA_REFERER = "https://finance.sina.com.cn/"
SHANGHAI = ZoneInfo("Asia/Shanghai")
CLOSE_TIME = time(15, 0)
BAR_COLUMNS = ("trade_date", "open", "high", "low", "close", "volume")
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0 Safari/537.36"

STRATEGY_PARAMS = {
    "momentum_60d": "ret=close[-6]/close[-61]-1>0;close>MA20;rank=ret60_skip5",
    "reversal_5d": "ret5=close/lag5-1;close>MA60;last_day>-9.5%;rank=-ret5",
    "low_vol_60d": "vol20_annualized;close>MA60;rank=-vol20",
    "volume_breakout_20d": "close>max(close[-21:-1]);vol5/vol20>=1.5;0<=chg<=9.5%;rank=breakout*volratio",
    "ma_trend_20d": "MA5>MA10>MA20>MA60;close>MA5;0<=gain20<=25%;rank=ma_strength",
}


def _symbol(code: str) -> str:
    number, market = code.upper().split(".")
    return f"{market.lower()}{number}"


def _now() -> datetime:
    return datetime.now(SHANGHAI)


def _read_universe(path: Path, min_cap: float, min_listed_days: int, limit: int) -> tuple[list[dict[str, object]], dict[str, str]]:
    now = _now().date()
    rows: list[dict[str, object]] = []
    names: dict[str, str] = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            code = str(row.get("code") or "").strip()
            name = str(row.get("name") or "").strip()
            if not code or "." not in code:
                continue
            if "ST" in name.upper() or "退" in name:
                continue
            try:
                cap = float(row.get("float_market_cap") or 0.0)
                issue_ts = int(float(row.get("issue_ts") or 0.0))
            except ValueError:
                continue
            if cap < min_cap:
                continue
            if min_listed_days > 0 and issue_ts > 0:
                seconds = issue_ts / 1000 if issue_ts > 100_000_000_000 else float(issue_ts)
                try:
                    issued = datetime.fromtimestamp(seconds, tz=SHANGHAI).date()
                except (OverflowError, OSError, ValueError):
                    issued = None
                if issued is not None and (now - issued).days < min_listed_days:
                    continue
            rows.append({"code": code, "name": name, "float_market_cap": cap})
            names[code] = name
    rows.sort(key=lambda item: float(item["float_market_cap"]), reverse=True)
    if limit > 0:
        rows = rows[:limit]
    return rows, names


def _read_cache(path: Path) -> list[DailyBar]:
    if not path.exists():
        return []
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != BAR_COLUMNS:
                return []
            return [
                DailyBar(
                    trade_date=date.fromisoformat(row["trade_date"]),
                    open=float(row["open"]),
                    close=float(row["close"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    volume=float(row["volume"]),
                )
                for row in reader
            ]
    except (OSError, ValueError, KeyError):
        return []


def _write_cache(path: Path, bars: list[DailyBar]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(BAR_COLUMNS)
        for bar in bars:
            writer.writerow(
                [
                    bar.trade_date.isoformat(),
                    f"{bar.open:.4f}",
                    f"{bar.high:.4f}",
                    f"{bar.low:.4f}",
                    f"{bar.close:.4f}",
                    f"{bar.volume:.2f}",
                ]
            )
    temporary.replace(path)


def _fetch_bars(symbol: str, datalen: int, client: httpx.Client) -> list[DailyBar]:
    last: Exception | None = None
    for attempt in range(3):
        try:
            response = client.get(
                SINA_KLINE_URL,
                params={"symbol": symbol, "scale": 240, "ma": "no", "datalen": datalen},
                headers={"Referer": SINA_REFERER},
            )
            if response.status_code in {429, 500, 502, 503, 504}:
                raise httpx.HTTPStatusError(
                    f"HTTP {response.status_code}", request=response.request, response=response
                )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                raise ValueError(f"{symbol} 返回了非数组日线")
            bars: list[DailyBar] = []
            for row in payload:
                try:
                    bars.append(
                        DailyBar(
                            trade_date=date.fromisoformat(str(row["day"])),
                            open=float(row["open"]),
                            close=float(row["close"]),
                            high=float(row["high"]),
                            low=float(row["low"]),
                            volume=float(row.get("volume") or 0.0),
                        )
                    )
                except (KeyError, TypeError, ValueError):
                    continue
            return sorted(bars, key=lambda bar: bar.trade_date)
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            last = exc
            sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"抓取日线失败 {symbol}: {last}")


def _load_one(
    code: str, cache_dir: Path, client: httpx.Client, *, fetch: bool, refresh: bool, ttl_hours: float
) -> list[DailyBar]:
    path = cache_dir / f"{code}.csv"
    cached = [] if refresh else _read_cache(path)
    fresh = False
    if cached:
        age = _now().timestamp() - path.stat().st_mtime
        fresh = ttl_hours > 0 and age < ttl_hours * 3600
    if cached and fresh and not refresh:
        return cached
    if not fetch and cached:
        return cached
    if not fetch:
        return []
    datalen = 30 if len(cached) >= 120 else 200
    fetched = _fetch_bars(_symbol(code), datalen, client)
    merged = {bar.trade_date: bar for bar in cached}
    for bar in fetched:
        merged[bar.trade_date] = bar
    bars = [merged[key] for key in sorted(merged)]
    if bars and (fetched or not path.exists()):
        _write_cache(path, bars)
    return bars


def _drop_incomplete(bars: list[DailyBar], now: datetime) -> list[DailyBar]:
    if bars and bars[-1].trade_date >= now.date() and now.time() < CLOSE_TIME:
        return bars[:-1]
    return bars


def _write_picks(path: Path, picks: tuple[ClassicPick, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["code", "name", "score", "quant_score", "close", "detail", "last_date"])
        for pick in picks:
            writer.writerow(
                [
                    pick.code,
                    pick.name,
                    f"{pick.score:.6f}",
                    f"{pick.score:.6f}",
                    f"{pick.close:.2f}",
                    pick.detail,
                    pick.last_date.isoformat(),
                ]
            )


def _record_signals(
    picks_dir: Path,
    signal_date: str,
    data_cutoff: str,
    top_n: int,
) -> None:
    import strategy_tracker as tracker  # same scripts directory

    for strategy_id in STRATEGIES:
        picks_file = picks_dir / f"{strategy_id}_{signal_date}.csv"
        if not picks_file.exists():
            continue
        args = argparse.Namespace(
            strategy_id=strategy_id,
            strategy_version="v1",
            signal_date=signal_date,
            data_cutoff=data_cutoff,
            picks_file=picks_file,
            top=top_n,
            params=STRATEGY_PARAMS.get(strategy_id, ""),
            cost_bps=0.0,
        )
        tracker.cmd_record(args)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the classic daily-bar strategy pool.")
    parser.add_argument("--universe", type=Path, default=Path("data/research/universe_all.csv"))
    parser.add_argument("--min-float-cap", type=float, default=3_000_000_000.0)
    parser.add_argument("--min-listed-days", type=int, default=365)
    parser.add_argument("--limit", type=int, default=0, help="只扫描市值前 N 只，0 为全部")
    parser.add_argument("--bar-cache-dir", type=Path, default=Path("data/research/bars_sina"))
    parser.add_argument("--picks-dir", type=Path, default=Path("data/research/classic_picks"))
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--top", type=int, default=5)
    parser.add_argument("--cache-ttl-hours", type=float, default=6.0)
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument("--no-fetch", action="store_true", help="只用本地缓存，不联网")
    parser.add_argument("--record", action="store_true", help="把结果登记到 strategy_tracker")
    parser.add_argument("--signal-date", default=None, help="登记用信号日期，默认今天")
    args = parser.parse_args(argv)

    universe, names = _read_universe(
        args.universe, args.min_float_cap, args.min_listed_days, args.limit
    )
    if not universe:
        print("错误: 股票池为空", file=sys.stderr)
        return 1
    print(f"股票池: {len(universe)} 只", file=sys.stderr)
    now = _now()
    bars_by_code: dict[str, list[DailyBar]] = {}
    failures = 0
    with httpx.Client(timeout=20, headers={"User-Agent": USER_AGENT}) as client:
        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as executor:
            futures = {
                executor.submit(
                    _load_one,
                    str(row["code"]),
                    args.bar_cache_dir,
                    client,
                    fetch=not args.no_fetch,
                    refresh=args.refresh,
                    ttl_hours=args.cache_ttl_hours,
                ): str(row["code"])
                for row in universe
            }
            done = 0
            for future in as_completed(futures):
                code = futures[future]
                try:
                    series = _drop_incomplete(future.result(), now)
                except (httpx.HTTPError, RuntimeError, OSError, ValueError) as exc:
                    failures += 1
                    series = []
                if series:
                    bars_by_code[code] = series
                done += 1
                if done % 100 == 0 or done == len(futures):
                    print(f"加载日线: {done}/{len(futures)}", file=sys.stderr, flush=True)
    print(
        f"有效日线 {len(bars_by_code)} 只，失败/无数据 {failures} 只",
        file=sys.stderr,
    )
    signal_date = args.signal_date or now.date().isoformat()
    latest_dates = [series[-1].trade_date for series in bars_by_code.values() if series]
    data_cutoff = max(latest_dates).isoformat() if latest_dates else signal_date
    print(f"信号日期 {signal_date} | 数据截止 {data_cutoff}")

    for strategy_id, screen in STRATEGIES.items():
        picks = screen(bars_by_code, names, top_n=args.top)
        _write_picks(args.picks_dir / f"{strategy_id}_{signal_date}.csv", picks)
        print(f"\n=== {strategy_id} ({len(picks)} 只) ===")
        for index, pick in enumerate(picks, start=1):
            print(
                f"{index}. {pick.code} {pick.name} 收盘={pick.close:.2f} "
                f"{pick.detail} ({pick.last_date})"
            )
        if not picks:
            print("无命中")
    if args.record:
        _record_signals(args.picks_dir, signal_date, data_cutoff, args.top)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
