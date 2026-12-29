"""Record strategy signals and forward-validate them across fixed horizons.

Workflow for any strategy (immutable, out-of-sample paper tracking):

    # 1. Freeze today's picks BEFORE the outcome is known (refuses to overwrite)
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py record ^
        --strategy-id main_inflow_quant --signal-date 2026-12-29 ^
        --data-cutoff 2026-12-28 --picks-file data/research/sustained_inflow_top5.csv ^
        --params "rank=score;days=7;min_days=5"

    # 2. After each close, settle matured horizons (1/3/5/7/10 trading days)
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py settle

    # 3. Compare strategies on identical rules, benchmarks and horizons
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py report

    # Daily automation (settle + report; scheduled by scripts/run_strategy_tracker.cmd)
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py daily

    # Optional: filter one strategy, or force-refresh price cache
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py report --strategy-id main_inflow_quant
    .\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py settle --refresh

Rules enforced by this tool:
* A signal is stored once under data/strategies/signals/<strategy>/<date>.json and
  never overwritten; re-recording an identical payload is a no-op, a different
  payload is rejected (prevents retroactive editing of picks).
* entry = open of the first trading day after signal_date;
  horizon X return = close of the X-th trading day (entry day counts as day 1)
  divided by entry open - 1. Same entry/exit rule for every strategy.
* Benchmark returns use the index open on the entry day and close on the exit
  day (SZSE 300 = sh000300, CSI 1000 = sh000852). Costs are not deducted by
  default; pass --cost-bps to report net returns.
* Price cache lives in data/strategies/prices/<symbol>.csv (Sina daily kline).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import httpx

ROOT = Path("data/strategies")
SIGNAL_DIR = ROOT / "signals"
OUTCOME_FILE = ROOT / "outcomes.jsonl"
PRICE_DIR = ROOT / "prices"
HORIZONS = (1, 3, 5, 7, 10)
BENCHMARKS = {"沪深300": "000300.SH", "中证1000": "000852.SH"}
SINA_KLINE_URL = "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
SINA_REFERER = "https://finance.sina.com.cn/"
SHANGHAI = ZoneInfo("Asia/Shanghai")
CLOSE_TIME = time(15, 0)
PRICE_COLUMNS = ("trade_date", "open", "high", "low", "close")


@dataclass(frozen=True)
class Bar:
    trade_date: date
    open: float
    high: float
    low: float
    close: float


def _symbol(code: str) -> str:
    number, market = code.upper().split(".")
    return f"{market.lower()}{number}"


def _now() -> datetime:
    return datetime.now(SHANGHAI)


def _last_complete_date(calendar: list[date], now: datetime) -> date:
    if not calendar:
        return date.min
    cutoff = now.date()
    if cutoff in calendar and now.time() < CLOSE_TIME:
        return calendar[-2] if len(calendar) > 1 else date.min
    return calendar[-1]


def _fetch_bars(symbol: str, client: httpx.Client, days: int = 160) -> list[Bar]:
    params = {"symbol": symbol, "scale": 240, "ma": "no", "datalen": days}
    last: Exception | None = None
    for attempt in range(3):
        try:
            response = client.get(
                SINA_KLINE_URL,
                params=params,
                headers={"Referer": SINA_REFERER},
            )
            if response.status_code in {429, 500, 502, 503, 504}:
                raise httpx.HTTPStatusError(
                    f"HTTP {response.status_code}",
                    request=response.request,
                    response=response,
                )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                raise ValueError(f"{symbol} 返回了非数组日线")
            bars = []
            for row in payload:
                try:
                    bars.append(
                        Bar(
                            trade_date=date.fromisoformat(str(row["day"])),
                            open=float(row["open"]),
                            high=float(row["high"]),
                            low=float(row["low"]),
                            close=float(row["close"]),
                        )
                    )
                except (KeyError, TypeError, ValueError):
                    continue
            return sorted(bars, key=lambda bar: bar.trade_date)
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            last = exc
            sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"抓取日线失败 {symbol}: {last}")


def _read_price_cache(path: Path) -> list[Bar]:
    if not path.exists():
        return []
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != PRICE_COLUMNS:
                return []
            return [
                Bar(
                    trade_date=date.fromisoformat(row["trade_date"]),
                    open=float(row["open"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    close=float(row["close"]),
                )
                for row in reader
            ]
    except (OSError, ValueError, KeyError):
        return []


def _write_price_cache(path: Path, bars: list[Bar]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(PRICE_COLUMNS)
        for bar in bars:
            writer.writerow(
                [
                    bar.trade_date.isoformat(),
                    f"{bar.open:.4f}",
                    f"{bar.high:.4f}",
                    f"{bar.low:.4f}",
                    f"{bar.close:.4f}",
                ]
            )
    temporary.replace(path)


def _load_bars(
    code: str, cache: Path, client: httpx.Client, *, refresh: bool
) -> list[Bar]:
    path = cache / f"{code}.csv"
    cached = [] if refresh else _read_price_cache(path)
    if cached:
        last_age = _now().timestamp() - path.stat().st_mtime
        if last_age < 3600:
            return cached
    fetched = _fetch_bars(_symbol(code), client)
    if fetched:
        merged = {bar.trade_date: bar for bar in cached}
        for bar in fetched:
            merged[bar.trade_date] = bar
        bars = [merged[key] for key in sorted(merged)]
        _write_price_cache(path, bars)
        return bars
    return cached


def _read_picks(path: Path, top: int) -> list[dict[str, object]]:
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
    if not rows:
        raise ValueError(f"信号文件为空: {path}")
    picks: list[dict[str, object]] = []
    for index, row in enumerate(rows[: max(1, top)], start=1):
        code = str(row.get("code") or "").strip()
        if "." not in code:
            raise ValueError(f"信号文件缺少交易所后缀代码: {code!r}")
        score = row.get("quant_score") or row.get("score") or row.get("total_intensity")
        picks.append(
            {
                "rank": index,
                "code": code,
                "name": row.get("name", ""),
                "score": float(score) if score not in (None, "") else None,
            }
        )
    return picks


def _signal_id(strategy_id: str, signal_date: str) -> str:
    return f"{strategy_id}_{signal_date}"


def _signal_path(strategy_id: str, signal_date: str) -> Path:
    return SIGNAL_DIR / strategy_id / f"{signal_date}.json"


def cmd_record(args: argparse.Namespace) -> int:
    picks = _read_picks(args.picks_file, args.top)
    payload = {
        "signal_id": _signal_id(args.strategy_id, args.signal_date),
        "strategy_id": args.strategy_id,
        "strategy_version": args.strategy_version,
        "signal_date": args.signal_date,
        "data_cutoff": args.data_cutoff,
        "created_at": _now().isoformat(timespec="seconds"),
        "recorded_by": "strategy_tracker",
        "params": args.params or "",
        "rules": {
            "entry": "next_trading_day_open",
            "exit": "close_of_Xth_trading_day_entry_day_is_day_1",
            "horizons": list(HORIZONS),
            "benchmarks": BENCHMARKS,
            "cost_bps": args.cost_bps,
        },
        "picks": picks,
    }
    path = _signal_path(args.strategy_id, args.signal_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        existing = json.loads(path.read_text(encoding="utf-8"))
        if existing == payload:
            print(f"信号已存在且完全一致，未改动: {path}")
            return 0
        print(f"错误: 信号已存在且内容不同，禁止覆盖: {path}", file=sys.stderr)
        return 1
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"已记录信号 {payload['signal_id']}: {len(picks)} 只 -> {path}")
    return 0


def _load_outcomes() -> dict[str, dict[str, object]]:
    if not OUTCOME_FILE.exists():
        return {}
    outcomes: dict[str, dict[str, object]] = {}
    for line in OUTCOME_FILE.read_text(encoding="utf-8").splitlines():
        if line.strip():
            record = json.loads(line)
            outcomes[str(record["signal_id"])] = record
    return outcomes


def _save_outcomes(outcomes: dict[str, dict[str, object]]) -> None:
    OUTCOME_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary = OUTCOME_FILE.with_name(f"{OUTCOME_FILE.name}.tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        for key in sorted(outcomes):
            handle.write(json.dumps(outcomes[key], ensure_ascii=False) + "\n")
    temporary.replace(OUTCOME_FILE)


def _signal_files(strategy_id: str | None) -> list[Path]:
    if not SIGNAL_DIR.exists():
        return []
    pattern = f"{strategy_id}/*.json" if strategy_id else "*/*.json"
    return sorted(SIGNAL_DIR.glob(pattern))


def _evaluate_signal(
    signal: dict[str, object],
    price_cache: Path,
    client: httpx.Client,
    *,
    refresh: bool,
    cost_bps: float,
) -> dict[str, object]:
    now = _now()
    picks = signal["picks"]
    assert isinstance(picks, list)
    benchmark_codes = list(BENCHMARKS.values())
    benchmark_bars: dict[str, list[Bar]] = {}
    benchmark_calendar: list[date] = []
    for name, code in BENCHMARKS.items():
        bars = _load_bars(code, price_cache, client, refresh=refresh)
        benchmark_bars[name] = bars
        if len(bars) > len(benchmark_calendar):
            benchmark_calendar = [bar.trade_date for bar in bars]
    signal_date = date.fromisoformat(str(signal["signal_date"]))
    trading_days = [day for day in benchmark_calendar if day > signal_date]
    if not trading_days:
        return {
            "signal_id": signal["signal_id"],
            "strategy_id": signal["strategy_id"],
            "signal_date": signal["signal_date"],
            "status": "pending_entry",
            "updated_at": now.isoformat(timespec="seconds"),
            "horizons": {},
        }
    entry_date = trading_days[0]
    last_complete = _last_complete_date(benchmark_calendar, now)
    pick_bars: dict[str, dict[date, Bar]] = {}
    for pick in picks:
        bars = _load_bars(str(pick["code"]), price_cache, client, refresh=refresh)
        pick_bars[str(pick["code"])] = {bar.trade_date: bar for bar in bars}
    horizons: dict[str, dict[str, object]] = {}
    for horizon in HORIZONS:
        target_index = benchmark_calendar.index(entry_date) + horizon - 1
        if target_index >= len(benchmark_calendar):
            horizons[str(horizon)] = {"status": "pending"}
            continue
        target_date = benchmark_calendar[target_index]
        if target_date > last_complete:
            horizons[str(horizon)] = {"status": "pending", "target_date": target_date.isoformat()}
            continue
        stock_returns: list[float] = []
        max_gains: list[float] = []
        max_drawdowns: list[float] = []
        missing: list[str] = []
        for pick in picks:
            code = str(pick["code"])
            bars = pick_bars[code]
            entry_bar = bars.get(entry_date)
            exit_bar = bars.get(target_date)
            if entry_bar is None or exit_bar is None or entry_bar.open <= 0:
                missing.append(code)
                continue
            cost = 2.0 * cost_bps / 10_000.0
            stock_returns.append(exit_bar.close / entry_bar.open - 1.0 - cost)
            window = [
                bars[day].close
                for day in benchmark_calendar[
                    benchmark_calendar.index(entry_date) : target_index + 1
                ]
                if day in bars
            ]
            if window:
                max_gains.append(max(window) / entry_bar.open - 1.0)
                max_drawdowns.append(min(window) / entry_bar.open - 1.0)
        if not stock_returns:
            horizons[str(horizon)] = {
                "status": "pending_prices",
                "target_date": target_date.isoformat(),
                "missing": missing,
            }
            continue
        portfolio_return = sum(stock_returns) / len(stock_returns)
        benchmark_returns: dict[str, float] = {}
        for name, bars in benchmark_bars.items():
            by_date = {bar.trade_date: bar for bar in bars}
            entry_bar = by_date.get(entry_date)
            exit_bar = by_date.get(target_date)
            if entry_bar and exit_bar and entry_bar.open > 0:
                benchmark_returns[name] = exit_bar.close / entry_bar.open - 1.0
        excess = {
            name: portfolio_return - value
            for name, value in benchmark_returns.items()
            if name == "中证1000" or len(benchmark_returns) == 1
        }
        horizons[str(horizon)] = {
            "status": "complete",
            "entry_date": entry_date.isoformat(),
            "target_date": target_date.isoformat(),
            "portfolio_return": portfolio_return,
            "stock_returns": [round(value, 6) for value in stock_returns],
            "win_rate": sum(1 for value in stock_returns if value > 0) / len(stock_returns),
            "avg_max_gain": sum(max_gains) / len(max_gains) if max_gains else None,
            "avg_max_drawdown": sum(max_drawdowns) / len(max_drawdowns) if max_drawdowns else None,
            "benchmark_returns": benchmark_returns,
            "excess_return": excess,
            "missing": missing,
        }
    all_done = all(
        isinstance(value, dict) and value.get("status") == "complete"
        for value in horizons.values()
    )
    return {
        "signal_id": signal["signal_id"],
        "strategy_id": signal["strategy_id"],
        "signal_date": signal["signal_date"],
        "entry_date": entry_date.isoformat(),
        "updated_at": now.isoformat(timespec="seconds"),
        "status": "complete" if all_done else "tracking",
        "horizons": horizons,
    }


def cmd_settle(args: argparse.Namespace) -> int:
    outcomes = _load_outcomes()
    files = _signal_files(args.strategy_id)
    with httpx.Client(timeout=20, headers={"User-Agent": "Mozilla/5.0"}) as client:
        for index, path in enumerate(files, start=1):
            signal = json.loads(path.read_text(encoding="utf-8"))
            signal_id = str(signal["signal_id"])
            if (
                not args.force
                and signal_id in outcomes
                and outcomes[signal_id].get("status") == "complete"
            ):
                continue
            try:
                outcomes[signal_id] = _evaluate_signal(
                    signal,
                    PRICE_DIR,
                    client,
                    refresh=args.refresh,
                    cost_bps=args.cost_bps,
                )
            except (httpx.HTTPError, RuntimeError, ValueError, TypeError) as exc:
                print(f"警告: 结算失败 {signal_id}: {exc}", file=sys.stderr)
                continue
            print(f"结算 {index}/{len(files)}: {signal_id} -> {outcomes[signal_id]['status']}", file=sys.stderr)
    _save_outcomes(outcomes)
    print(f"结果已更新: {OUTCOME_FILE}")
    return 0


def _t_stat(values: list[float]) -> float | None:
    if len(values) < 2:
        return None
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / (len(values) - 1)
    if variance <= 0:
        return None
    return mean / math.sqrt(variance / len(values))


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def cmd_report(args: argparse.Namespace) -> int:
    outcomes = _load_outcomes()
    signals = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in _signal_files(args.strategy_id)
    ]
    if not signals:
        print("还没有任何信号记录。先用 record 命令记录策略信号。")
        return 1
    strategies = sorted({str(signal["strategy_id"]) for signal in signals})
    print(f"策略数量: {len(strategies)} | 信号数量: {len(signals)}")
    for strategy_id in strategies:
        strategy_signals = [s for s in signals if s["strategy_id"] == strategy_id]
        print(f"\n=== {strategy_id} (版本 {strategy_signals[0].get('strategy_version', '-')}, {len(strategy_signals)} 条信号) ===")
        print(f"样本: {', '.join(sorted(str(s['signal_date']) for s in strategy_signals))}")
        for horizon in HORIZONS:
            returns: list[float] = []
            excess_1000: list[float] = []
            excess_300: list[float] = []
            win_rates: list[float] = []
            drawdowns: list[float] = []
            pending = 0
            for signal in strategy_signals:
                record = outcomes.get(str(signal["signal_id"]))
                if not record:
                    pending += 1
                    continue
                outcome = (record.get("horizons") or {}).get(str(horizon)) or {}
                if outcome.get("status") != "complete":
                    pending += 1
                    continue
                returns.append(float(outcome["portfolio_return"]))
                win_rates.append(float(outcome["win_rate"]))
                excess = outcome.get("excess_return") or {}
                if "中证1000" in excess:
                    excess_1000.append(float(excess["中证1000"]))
                if "沪深300" in excess:
                    excess_300.append(float(excess["沪深300"]))
                if outcome.get("avg_max_drawdown") is not None:
                    drawdowns.append(float(outcome["avg_max_drawdown"]))
            if not returns:
                print(f"  {horizon:>2}日: 已完成 0 | 待结算 {pending}")
                continue
            avg_ret = _mean(returns)
            assert avg_ret is not None
            t_stat = _t_stat(excess_1000 or returns)
            parts = [
                f"已完成 {len(returns)}",
                f"待结算 {pending}",
                f"平均收益 {avg_ret * 100:+.2f}%",
                f"个股胜率 {_mean(win_rates) * 100:.0f}%",
            ]
            if excess_1000:
                parts.append(f"超额(中证1000) {_mean(excess_1000) * 100:+.2f}%")
                parts.append(f"跑赢基准 {sum(1 for v in excess_1000 if v > 0)}/{len(excess_1000)}")
            if excess_300:
                parts.append(f"超额(沪深300) {_mean(excess_300) * 100:+.2f}%")
            if drawdowns:
                parts.append(f"最大回撤(avg) {_mean(drawdowns) * 100:+.2f}%")
            if t_stat is not None:
                parts.append(f"t={t_stat:.2f}")
            print(f"  {horizon:>2}日: " + " | ".join(parts))
    print("\n说明: 收益按信号次日开盘买入、持有第 X 个交易日收盘卖出计算；默认未扣成本，可用 --cost-bps 指定双边成本。")
    print("      样本 <20 条时只作跟踪观察，不足以判断策略优劣。")
    return 0


def cmd_daily(args: argparse.Namespace) -> int:
    """Daily entry point: settle matured horizons, then print the report."""

    print(f"[{_now().isoformat(timespec='seconds')}] 每日策略追踪开始")
    settle_args = argparse.Namespace(
        strategy_id=args.strategy_id,
        refresh=args.refresh,
        force=False,
        cost_bps=args.cost_bps,
    )
    code = cmd_settle(settle_args)
    report_args = argparse.Namespace(strategy_id=args.strategy_id)
    cmd_report(report_args)
    print(f"[{_now().isoformat(timespec='seconds')}] 每日策略追踪结束")
    return code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="策略信号记录与前瞻验证工具")
    sub = parser.add_subparsers(dest="command", required=True)
    record = sub.add_parser("record", help="记录一条不可篡改的策略信号")
    record.add_argument("--strategy-id", required=True)
    record.add_argument("--strategy-version", default="v1")
    record.add_argument("--signal-date", required=True, help="信号生成日期 YYYY-MM-DD")
    record.add_argument("--data-cutoff", required=True, help="信号使用的数据截止交易日 YYYY-MM-DD")
    record.add_argument("--picks-file", type=Path, required=True, help="含 code,name,quant_score 的 CSV")
    record.add_argument("--top", type=int, default=5, help="只记录前 N 只，默认 5")
    record.add_argument("--params", default="", help="策略参数/规则说明")
    record.add_argument("--cost-bps", type=float, default=0.0)
    record.set_defaults(func=cmd_record)
    settle = sub.add_parser("settle", help="抓取行情并结算已到期窗口")
    settle.add_argument("--strategy-id", default=None)
    settle.add_argument("--refresh", action="store_true", help="忽略价格缓存")
    settle.add_argument("--force", action="store_true", help="重新结算已完成信号")
    settle.add_argument("--cost-bps", type=float, default=0.0)
    settle.set_defaults(func=cmd_settle)
    report = sub.add_parser("report", help="按策略×持有期汇总对比")
    report.add_argument("--strategy-id", default=None)
    report.set_defaults(func=cmd_report)
    daily = sub.add_parser("daily", help="每日任务：结算所有到期窗口并输出成绩单")
    daily.add_argument("--strategy-id", default=None)
    daily.add_argument("--refresh", action="store_true", help="忽略价格缓存")
    daily.add_argument("--cost-bps", type=float, default=0.0)
    daily.set_defaults(func=cmd_daily)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
