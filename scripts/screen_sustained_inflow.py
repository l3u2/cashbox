"""Screen A-shares whose main funds were net buyers on most recent days.

Definition used here: 主力净流入 (Tencent money-flow ``mainNetIn``, 主力 = 超大单 +
大单) is positive on at least 5 of the last 7 trading days, the stock did not close
at limit-up on either of the last two trading days, and candidates are ranked by
capital intensity (window net inflow divided by float market capitalisation).
Stocks with float capitalisation below 30 亿 or listed for less than 365 days
are dropped by default; every filter and the ranking metric can be changed on
the command line. The universe is every Shanghai/Shenzhen A-share returned by
Xueqiu's public screener, refreshed once a day and cached.

Run the full market scan and print the best 5 by quant score (first run
downloads ~3600 stocks, about 2-4 minutes):

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py

Faster smoke test on the 50 largest stocks:

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --limit 50 --top 10

Stricter intensity pool and no chasing a falling window:

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --min-intensity 1 --min-window-gain -5

Legacy absolute-amount ranking:

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --rank amount

Stricter rule, machine-readable output and a CSV copy:

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --days 7 --min-days 6 --min-amount 10000000 --json --csv out.csv

Scan a custom pool (one exchange-suffixed code per line, optional name):

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --universe-file my_pool.txt

Keep limit-up stocks (disable the default two-day exclusion):

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --no-limit-up-days 0

Force a refresh of cached flows and of the universe:

    .\\.venv\\Scripts\\python.exe scripts\\screen_sustained_inflow.py --refresh --refresh-universe

The script only reads public, credential-free data, never calls AmazingData and
does not place orders. Exit code 0 means at least one stock matched, 2 means
none matched, 1 means the run failed.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict
from datetime import date, datetime, time
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import httpx

from amazingdata_service.strategy.fund_flow import (
    FundFlowDay,
    SustainedInflow,
    build_trading_calendar,
    parse_tencent_flow_history,
    screen_sustained_inflow,
)
from amazingdata_service.strategy.inflow_score import InflowScore, rank_sustained_inflows
from amazingdata_service.strategy.pooled_forecast import (
    UniverseRow,
    parse_screener_payload,
)
from amazingdata_service.strategy.public_bars import infer_code, split_code

_SCREENER_URL = "https://stock.xueqiu.com/v5/stock/screener/quote/list.json"
_XUEQIU_HOME = "https://xueqiu.com/"
_TENCENT_FLOW_URL = "https://proxy.finance.qq.com/cgi/cgi-bin/fundflow/hsfundtab"
_SINA_KLINE_URL = (
    "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
)
_SINA_REFERER = "https://finance.sina.com.cn/"
_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_CLOSE_TIME = time(15, 0)
_PAGE_SIZE = 100
_MAX_PAGES = 60
_FLOW_COLUMNS = (
    "trade_date",
    "close",
    "change_ratio",
    "turnover",
    "net_amount",
    "super_large_net",
    "super_large_ratio",
)
_UNIVERSE_COLUMNS = (
    "code",
    "name",
    "market_cap",
    "float_market_cap",
    "amount",
    "issue_ts",
)
_CLOSE_COLUMNS = ("trade_date", "close")
_KLINE_COLUMNS = ("trade_date", "close", "amount")


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    now = datetime.now(_SHANGHAI)
    headers = {"User-Agent": _USER_AGENT, "Referer": _SINA_REFERER}
    limits = httpx.Limits(max_connections=max(1, args.workers), max_keepalive_connections=args.workers)
    with httpx.Client(
        timeout=20,
        headers=headers,
        follow_redirects=True,
        limits=limits,
    ) as client:
        try:
            universe = _load_universe(args, client)
            if args.limit:
                universe = universe[: args.limit]
            universe = _filter_universe(universe, args, now)
            if not universe:
                raise ValueError("股票池为空")
            flows, failures = _load_flows(args, universe, client, now)
            filtered = {
                code: _drop_incomplete_last_day(flow, now)
                for code, flow in flows.items()
            }
            names = {row.code: row.name for row in universe}
            caps = {row.code: row.float_market_cap for row in universe}
            candidates = screen_sustained_inflow(
                filtered,
                names,
                window=args.days,
                min_days=args.min_days,
                threshold=args.min_amount,
                float_caps=caps,
                min_intensity=args.min_intensity / 100.0,
            )
            need_closes = args.no_limit_up_days > 0 or args.min_window_gain is not None
            if need_closes and candidates:
                print(f"候选 {len(candidates)} 只，补充真实收盘价…", file=sys.stderr)
                closes = _load_closes({item.code for item in candidates}, args, client)
            else:
                closes = {}
            score_map: dict[str, InflowScore] = {}
            if args.rank == "score" and candidates:
                print(f"候选 {len(candidates)} 只，补充60日量价并量化打分…", file=sys.stderr)
                kline_stats = _load_kline_stats({item.code for item in candidates}, args, client)
                score_closes: dict[str, dict[date, float]] = {}
                score_amounts: dict[str, dict[date, float]] = {}
                for item in candidates:
                    flow = filtered.get(item.code, ())
                    if not flow:
                        continue
                    end = flow[-1].trade_date
                    stats = kline_stats.get(item.code, {})
                    score_closes[item.code] = {
                        day: value[0] for day, value in stats.items() if day <= end
                    }
                    score_amounts[item.code] = {
                        day: value[1] for day, value in stats.items() if day <= end
                    }
                ranked = rank_sustained_inflows(
                    filtered,
                    score_closes,
                    score_amounts,
                    caps,
                    [item.code for item in candidates],
                )
                score_map = {item.code: item for item in ranked}
                candidates = tuple(
                    sorted(
                        (item for item in candidates if item.code in score_map),
                        key=lambda item: score_map[item.code].score,
                        reverse=True,
                    )
                )
                print(f"量化过滤+打分后 {len(candidates)} 只", file=sys.stderr)
        except (LookupError, ValueError, TypeError, httpx.HTTPError, OSError) as exc:
            print(f"错误: {exc}", file=sys.stderr)
            return 1
    try:
        results = screen_sustained_inflow(
            filtered,
            names,
            window=args.days,
            min_days=args.min_days,
            threshold=args.min_amount,
            avoid_limit_up_days=args.no_limit_up_days,
            float_caps=caps,
            min_intensity=args.min_intensity / 100.0,
            min_window_gain=(
                None if args.min_window_gain is None else args.min_window_gain / 100.0
            ),
            rank_by=args.rank if args.rank != "score" else "intensity",
            closes=closes,
        )
    except ValueError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    if args.rank == "score":
        results = tuple(
            sorted(
                (item for item in results if item.code in score_map),
                key=lambda item: score_map[item.code].score,
                reverse=True,
            )
        )
    calendar = build_trading_calendar(filtered, window=args.days)
    if args.json:
        print(
            json.dumps(
                _as_json(results, calendar, failures, args, score_map),
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        _print_report(results, calendar, args, len(flows), failures, score_map)
    if args.csv:
        _write_csv(args.csv, results, score_map)
    return 0 if results else 2


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "按腾讯主力净流入筛选最近 N 个交易日中至少 M 天为正的沪深 A 股，"
            "并用量化多因子综合评分排名。"
        )
    )
    parser.add_argument("--days", type=int, default=7, help="窗口交易日数，默认 7")
    parser.add_argument("--min-days", type=int, default=5, help="至少多少天净流入，默认 5")
    parser.add_argument(
        "--no-limit-up-days",
        type=int,
        default=2,
        help="剔除最近 N 个交易日内收盘涨停的股票，默认 2，0 表示不剔除",
    )
    parser.add_argument(
        "--min-float-cap",
        type=float,
        default=3_000_000_000.0,
        help="流通市值下限（元），默认 30 亿，0 表示不过滤",
    )
    parser.add_argument(
        "--min-listed-days",
        type=int,
        default=365,
        help="上市天数下限（自然日），默认 365（约 250 个交易日），0 表示不过滤",
    )
    parser.add_argument(
        "--min-amount-today",
        type=float,
        default=0.0,
        help="当日成交额下限（万元），默认 0",
    )
    parser.add_argument(
        "--min-intensity",
        type=float,
        default=0.0,
        help="累计资金强度下限（%%），例如 1 表示累计净流入达到流通市值的 1%%，默认 0",
    )
    parser.add_argument(
        "--min-window-gain",
        type=float,
        default=None,
        help="窗口涨幅下限（%%），例如 -5 表示不低于 -5%%，默认不启用",
    )
    parser.add_argument(
        "--rank",
        choices=("score", "intensity", "amount"),
        default="score",
        help="排序口径：score=量化综合评分（默认），intensity=累计净流入/流通市值，amount=累计净流入",
    )
    parser.add_argument(
        "--min-amount",
        type=float,
        default=0.0,
        help="单日主力净流入门槛（元），默认 0，即只要为正",
    )
    parser.add_argument("--workers", type=int, default=6, help="并发抓取线程数，默认 6")
    parser.add_argument(
        "--limit", type=int, default=0, help="只扫描股票池前 N 只，0 表示全部"
    )
    parser.add_argument(
        "--top", type=int, default=5, help="终端只显示前 N 条，默认 5，0 表示全部"
    )
    parser.add_argument(
        "--universe-file",
        type=Path,
        default=None,
        help="自定义股票池文件，每行一个代码（可附名称），跳过联网取股票池",
    )
    parser.add_argument(
        "--universe-cache",
        type=Path,
        default=Path("data/research/universe_all.csv"),
        help="全市场股票池缓存",
    )
    parser.add_argument(
        "--refresh-universe",
        action="store_true",
        help="强制重新拉取全市场股票池",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path("data/research/fund_flow_main"),
        help="每股主力资金流缓存目录",
    )
    parser.add_argument(
        "--close-cache-dir",
        type=Path,
        default=Path("data/research/closes"),
        help="候选股真实收盘价缓存目录",
    )
    parser.add_argument(
        "--kline-cache-dir",
        type=Path,
        default=Path("data/research/kline60"),
        help="候选股60日量价缓存目录（量化打分使用）",
    )
    parser.add_argument(
        "--cache-ttl-hours",
        type=float,
        default=6.0,
        help="资金流缓存有效期（小时），默认 6",
    )
    parser.add_argument("--refresh", action="store_true", help="忽略缓存重新抓取资金流")
    parser.add_argument("--json", action="store_true", help="输出 JSON")
    parser.add_argument("--csv", type=Path, default=None, help="另外写入 CSV 结果")
    return parser


def _load_universe(args: argparse.Namespace, client: httpx.Client) -> tuple[UniverseRow, ...]:
    if args.universe_file:
        return _read_universe_file(args.universe_file)
    if not args.refresh_universe and args.universe_cache.exists():
        age = datetime.now(_SHANGHAI).timestamp() - args.universe_cache.stat().st_mtime
        if age < 24 * 3600:
            cached = _read_universe_csv(args.universe_cache)
            if cached:
                print(f"股票池: 使用缓存 {args.universe_cache}（{len(cached)} 只）", file=sys.stderr)
                return cached
    rows = _fetch_universe(client)
    _write_universe_csv(args.universe_cache, rows)
    return rows


def _filter_universe(
    universe: tuple[UniverseRow, ...], args: argparse.Namespace, now: datetime
) -> tuple[UniverseRow, ...]:
    """Apply size, liquidity and listing-age filters before downloading flows."""

    amount_floor = args.min_amount_today * 10_000
    kept: list[UniverseRow] = []
    for row in universe:
        if args.min_float_cap and row.float_market_cap and row.float_market_cap < args.min_float_cap:
            continue
        if args.min_amount_today and row.amount and row.amount < amount_floor:
            continue
        if args.min_listed_days:
            issued = _issue_date(row.issue_date_ts)
            if issued is not None and (now.date() - issued).days < args.min_listed_days:
                continue
        kept.append(row)
    conditions = []
    if args.min_float_cap:
        conditions.append(f"流通市值 ≥ {args.min_float_cap / 1e8:.0f} 亿")
    if args.min_listed_days:
        conditions.append(f"上市 ≥ {args.min_listed_days} 天")
    if args.min_amount_today:
        conditions.append(f"当日成交额 ≥ {args.min_amount_today:.0f} 万")
    print(
        f"股票池: 过滤后 {len(kept)} 只"
        + (f"（{'；'.join(conditions)}）" if conditions else ""),
        file=sys.stderr,
    )
    return tuple(kept)


def _issue_date(issue_ts: int) -> date | None:
    if issue_ts <= 0:
        return None
    seconds = issue_ts / 1000 if issue_ts > 100_000_000_000 else float(issue_ts)
    try:
        return datetime.fromtimestamp(seconds, tz=_SHANGHAI).date()
    except (OverflowError, OSError, ValueError):
        return None


def _fetch_universe(client: httpx.Client) -> tuple[UniverseRow, ...]:
    _prime_xueqiu(client)
    rows: list[UniverseRow] = []
    seen: set[str] = set()
    for page in range(1, _MAX_PAGES + 1):
        params = {
            "page": page,
            "size": _PAGE_SIZE,
            "order": "desc",
            "order_by": "market_capital",
            "market": "CN",
            "type": "sh_sz",
        }
        payload = _get_json(client, _SCREENER_URL, params, label="雪球股票池")
        data = payload.get("data")
        raw = data.get("list") if isinstance(data, dict) else None
        page_rows = parse_screener_payload(payload, start_rank=len(rows) + 1)
        for row in page_rows:
            if row.code not in seen:
                seen.add(row.code)
                rows.append(row)
        if not isinstance(raw, list) or len(raw) < _PAGE_SIZE:
            break
        sleep(0.25)
    if not rows:
        raise ValueError("雪球股票池为空")
    print(f"股票池: 已拉取 {len(rows)} 只", file=sys.stderr)
    return tuple(rows)


def _read_universe_file(path: Path) -> tuple[UniverseRow, ...]:
    if not path.exists():
        raise ValueError(f"股票池文件不存在: {path}")
    rows: list[UniverseRow] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        parts = [part for part in re.split(r"[\s,]+", text) if part]
        code = infer_code(parts[0])
        if code is None:
            raise ValueError(f"股票池文件里的代码无法识别: {text!r}")
        name = parts[1] if len(parts) > 1 else code
        rows.append(UniverseRow(code=code, name=name, rank=len(rows) + 1, market_cap=0.0))
    if not rows:
        raise ValueError(f"股票池文件为空: {path}")
    return tuple(rows)


def _read_universe_csv(path: Path) -> tuple[UniverseRow, ...]:
    rows: list[UniverseRow] = []
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != _UNIVERSE_COLUMNS:
                return ()
            for row in reader:
                rows.append(
                    UniverseRow(
                        code=row["code"],
                        name=row["name"],
                        rank=len(rows) + 1,
                        market_cap=float(row["market_cap"] or 0.0),
                        float_market_cap=float(row["float_market_cap"] or 0.0),
                        amount=float(row["amount"] or 0.0),
                        issue_date_ts=int(float(row["issue_ts"] or 0.0)),
                    )
                )
    except (OSError, ValueError, KeyError):
        return ()
    return tuple(rows)


def _write_universe_csv(path: Path, rows: tuple[UniverseRow, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_UNIVERSE_COLUMNS)
        for row in rows:
            writer.writerow(
                [
                    row.code,
                    row.name,
                    f"{row.market_cap:.2f}",
                    f"{row.float_market_cap:.2f}",
                    f"{row.amount:.2f}",
                    row.issue_date_ts,
                ]
            )
    temporary.replace(path)


def _load_flows(
    args: argparse.Namespace,
    universe: tuple[UniverseRow, ...],
    client: httpx.Client,
    now: datetime,
) -> tuple[dict[str, tuple[FundFlowDay, ...]], int]:
    flows: dict[str, tuple[FundFlowDay, ...]] = {}
    failures = 0
    total = len(universe)
    done = 0
    num = min(max(args.days + 5, 25), 50)
    interactive = sys.stderr.isatty()
    step = 1 if interactive else max(1, total // 20)
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as executor:
        futures = {
            executor.submit(
                _load_one_flow, args, row.code, num, client
            ): row.code
            for row in universe
        }
        for future in as_completed(futures):
            code = futures[future]
            try:
                flows[code] = future.result()
            except (ValueError, TypeError, httpx.HTTPError, OSError) as exc:
                failures += 1
                print(f"\n警告: 跳过 {code}: {exc}", file=sys.stderr)
            done += 1
            _progress("抓取资金流", done, total, interactive, step)
    print(file=sys.stderr)
    return flows, failures


def _load_closes(
    codes: set[str], args: argparse.Namespace, client: httpx.Client
) -> dict[str, dict[date, float]]:
    """Fetch real daily closes for the candidates that need a limit-up check."""

    closes: dict[str, dict[date, float]] = {}
    total = len(codes)
    done = 0
    interactive = sys.stderr.isatty()
    step = 1 if interactive else max(1, total // 20)
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as executor:
        futures = {
            executor.submit(_load_one_close, args, code, client): code for code in codes
        }
        for future in as_completed(futures):
            code = futures[future]
            try:
                closes[code] = future.result()
            except (ValueError, TypeError, httpx.HTTPError, OSError) as exc:
                print(f"\n警告: 跳过 {code} 的日线: {exc}", file=sys.stderr)
            done += 1
            _progress("补充收盘价", done, total, interactive, step)
    print(file=sys.stderr)
    return closes


def _progress(
    label: str, done: int, total: int, interactive: bool, step: int
) -> None:
    if interactive:
        print(f"\r{label}: [{done}/{total}]", end="", file=sys.stderr, flush=True)
    elif done % step == 0 or done == total:
        print(f"{label}: {done}/{total}", file=sys.stderr, flush=True)


def _load_one_close(
    args: argparse.Namespace, code: str, client: httpx.Client
) -> dict[date, float]:
    path = args.close_cache_dir / f"{code}.csv"
    cached = {} if args.refresh else _read_close_csv(path)
    if cached and _is_fresh(path, args.cache_ttl_hours):
        return cached
    fetched = _fetch_closes(_sina_symbol(code), max(args.days + 10, 21), client)
    merged = {**cached, **fetched}
    if merged and (fetched or not path.exists()):
        _write_close_csv(path, merged)
    return merged


def _fetch_closes(symbol: str, datalen: int, client: httpx.Client) -> dict[date, float]:
    params = {"symbol": symbol, "scale": 240, "ma": "no", "datalen": datalen}
    response = _get(client, _SINA_KLINE_URL, params, label=f"Sina 日线 {symbol}")
    try:
        payload = response.json()
    except ValueError as exc:
        raise ValueError(f"Sina 日线 {symbol} 返回了非 JSON 内容") from exc
    if not isinstance(payload, list):
        raise TypeError(f"Sina 日线 {symbol} 返回了非数组")
    closes: dict[date, float] = {}
    for row in payload:
        if not isinstance(row, dict):
            continue
        try:
            closes[date.fromisoformat(str(row["day"]))] = float(row["close"])
        except (KeyError, ValueError):
            continue
    return closes


def _read_close_csv(path: Path) -> dict[date, float]:
    if not path.exists():
        return {}
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != _CLOSE_COLUMNS:
                return {}
            return {
                date.fromisoformat(row["trade_date"]): float(row["close"])
                for row in reader
            }
    except (OSError, ValueError, KeyError):
        return {}


def _write_close_csv(path: Path, closes: dict[date, float]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_CLOSE_COLUMNS)
        for day in sorted(closes):
            writer.writerow([day.isoformat(), f"{closes[day]:.4f}"])
    temporary.replace(path)


def _load_kline_stats(
    codes: set[str], args: argparse.Namespace, client: httpx.Client
) -> dict[str, dict[date, tuple[float, float]]]:
    """Fetch 60-day close and amount proxy for the candidates that need scoring."""

    stats: dict[str, dict[date, tuple[float, float]]] = {}
    total = len(codes)
    done = 0
    interactive = sys.stderr.isatty()
    step = 1 if interactive else max(1, total // 20)
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as executor:
        futures = {
            executor.submit(_load_one_kline, args, code, client): code for code in codes
        }
        for future in as_completed(futures):
            code = futures[future]
            try:
                stats[code] = future.result()
            except (ValueError, TypeError, httpx.HTTPError, OSError) as exc:
                print(f"\n警告: 跳过 {code} 的60日量价: {exc}", file=sys.stderr)
            done += 1
            _progress("补充量价", done, total, interactive, step)
    print(file=sys.stderr)
    return stats


def _load_one_kline(
    args: argparse.Namespace, code: str, client: httpx.Client
) -> dict[date, tuple[float, float]]:
    path = args.kline_cache_dir / f"{code}.csv"
    cached = {} if args.refresh else _read_kline_csv(path)
    if cached and _is_fresh(path, args.cache_ttl_hours):
        return cached
    fetched = _fetch_kline_stats(_sina_symbol(code), client)
    merged = {**cached, **fetched}
    if merged and (fetched or not path.exists()):
        _write_kline_csv(path, merged)
    return merged


def _fetch_kline_stats(
    symbol: str, client: httpx.Client
) -> dict[date, tuple[float, float]]:
    params = {"symbol": symbol, "scale": 240, "ma": "no", "datalen": 60}
    response = _get(client, _SINA_KLINE_URL, params, label=f"Sina 日线 {symbol}")
    try:
        payload = response.json()
    except ValueError as exc:
        raise ValueError(f"Sina 日线 {symbol} 返回了非 JSON 内容") from exc
    if not isinstance(payload, list):
        raise TypeError(f"Sina 日线 {symbol} 返回了非数组")
    stats: dict[date, tuple[float, float]] = {}
    for row in payload:
        if not isinstance(row, dict):
            continue
        try:
            day = date.fromisoformat(str(row["day"]))
            close = float(row["close"])
            volume = float(row.get("volume") or 0.0)
        except (KeyError, TypeError, ValueError):
            continue
        if close <= 0:
            continue
        stats[day] = (close, volume * close)
    return stats


def _read_kline_csv(path: Path) -> dict[date, tuple[float, float]]:
    if not path.exists():
        return {}
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != _KLINE_COLUMNS:
                return {}
            return {
                date.fromisoformat(row["trade_date"]): (
                    float(row["close"]),
                    float(row["amount"]),
                )
                for row in reader
            }
    except (OSError, ValueError, KeyError):
        return {}


def _write_kline_csv(
    path: Path, stats: dict[date, tuple[float, float]]
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_KLINE_COLUMNS)
        for day in sorted(stats):
            writer.writerow([day.isoformat(), f"{stats[day][0]:.4f}", f"{stats[day][1]:.2f}"])
    temporary.replace(path)


def _load_one_flow(
    args: argparse.Namespace,
    code: str,
    num: int,
    client: httpx.Client,
) -> tuple[FundFlowDay, ...]:
    path = args.cache_dir / f"{code}.csv"
    cached = () if args.refresh else _read_flow_csv(path)
    if cached and _is_fresh(path, args.cache_ttl_hours) and len(cached) >= num:
        return cached
    symbol = _sina_symbol(code)
    try:
        fetched = _fetch_flow(symbol, num, client)
    except (ValueError, TypeError, httpx.HTTPError, OSError):
        if cached:
            print(f"\n警告: {code} 抓取失败，使用本地缓存", file=sys.stderr)
            return cached
        raise
    merged = _merge_flows(cached, fetched)
    if merged and (fetched or not path.exists()):
        _write_flow_csv(path, merged)
    return merged if merged else cached


def _fetch_flow(symbol: str, num: int, client: httpx.Client) -> tuple[FundFlowDay, ...]:
    params = {
        "code": symbol,
        "type": "historyFundFlow",
        "klineNeedDay": min(max(num, 1), 50),
    }
    response = _get(client, _TENCENT_FLOW_URL, params, label=f"腾讯资金流 {symbol}")
    if not response.content.strip():
        return ()
    try:
        payload = response.json()
    except ValueError as exc:
        raise ValueError(f"腾讯资金流 {symbol} 返回了非 JSON 内容") from exc
    if isinstance(payload, dict) and payload.get("code") not in {0, "0"}:
        raise ValueError(f"腾讯资金流 {symbol} 返回错误: {payload.get('msg')}")
    return parse_tencent_flow_history(payload)


def _get(
    client: httpx.Client, url: str, params: dict[str, object], *, label: str
) -> httpx.Response:
    last: Exception | None = None
    # Xueqiu rejects requests whose Referer is not its own; Sina is primed below.
    headers = {"Referer": _XUEQIU_HOME} if "xueqiu.com" in url else None
    for attempt in range(3):
        try:
            response = client.get(url, params=params, headers=headers)
            if response.status_code in {429, 500, 502, 503, 504}:
                raise httpx.HTTPStatusError(
                    f"{label} HTTP {response.status_code}",
                    request=response.request,
                    response=response,
                )
            response.raise_for_status()
            return response
        except httpx.HTTPError as exc:
            last = exc
            sleep(0.6 * (attempt + 1))
    assert last is not None
    raise last


def _get_json(
    client: httpx.Client, url: str, params: dict[str, object], *, label: str
) -> dict[str, object]:
    response = _get(client, url, params, label=label)
    if "json" not in response.headers.get("content-type", "").lower():
        raise ValueError(f"{label}返回了非 JSON 响应")
    payload = response.json()
    if not isinstance(payload, dict):
        raise TypeError(f"{label}返回了非对象 JSON")
    return payload


def _prime_xueqiu(client: httpx.Client) -> None:
    response = client.get(_XUEQIU_HOME, headers={"Referer": _XUEQIU_HOME})
    response.raise_for_status()


def _sina_symbol(code: str) -> str:
    symbol, market = split_code(code)
    return f"{market.lower()}{symbol}"


def _is_fresh(path: Path, ttl_hours: float) -> bool:
    if ttl_hours <= 0 or not path.exists():
        return False
    return datetime.now(_SHANGHAI).timestamp() - path.stat().st_mtime < ttl_hours * 3600


def _drop_incomplete_last_day(
    flow: tuple[FundFlowDay, ...], now: datetime
) -> tuple[FundFlowDay, ...]:
    if flow and flow[-1].trade_date >= now.date() and now.time() < _CLOSE_TIME:
        return flow[:-1]
    return flow


def _merge_flows(
    cached: tuple[FundFlowDay, ...], fetched: tuple[FundFlowDay, ...]
) -> tuple[FundFlowDay, ...]:
    by_date = {day.trade_date: day for day in cached}
    for day in fetched:
        by_date[day.trade_date] = day
    return tuple(by_date[key] for key in sorted(by_date))


def _read_flow_csv(path: Path) -> tuple[FundFlowDay, ...]:
    if not path.exists():
        return ()
    days: list[FundFlowDay] = []
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != _FLOW_COLUMNS:
                return ()
            for row in reader:
                days.append(
                    FundFlowDay(
                        trade_date=date.fromisoformat(row["trade_date"]),
                        close=float(row["close"]),
                        change_ratio=float(row["change_ratio"]),
                        turnover=float(row["turnover"]),
                        net_amount=float(row["net_amount"]),
                        super_large_net=float(row["super_large_net"]),
                        super_large_ratio=float(row["super_large_ratio"]),
                    )
                )
    except (OSError, ValueError, KeyError):
        return ()
    return tuple(sorted(days, key=lambda day: day.trade_date))


def _write_flow_csv(path: Path, days: tuple[FundFlowDay, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_FLOW_COLUMNS)
        for day in days:
            writer.writerow(
                [
                    day.trade_date.isoformat(),
                    f"{day.close:.6f}",
                    f"{day.change_ratio:.8f}",
                    f"{day.turnover:.4f}",
                    f"{day.net_amount:.2f}",
                    f"{day.super_large_net:.2f}",
                    f"{day.super_large_ratio:.8f}",
                ]
            )
    temporary.replace(path)


def _print_report(
    results: tuple[SustainedInflow, ...],
    calendar: tuple[date, ...],
    args: argparse.Namespace,
    scanned: int,
    failures: int,
    score_map: dict[str, InflowScore] | None = None,
) -> None:
    window = "、".join(day.isoformat() for day in (calendar[0], calendar[-1])) if calendar else "无"
    print(f"筛选: 最近 {args.days} 个交易日中，主力净流入 > "
          f"{_yuan(args.min_amount)} 的天数 ≥ {args.min_days}")
    print(f"窗口: {window}; 成功扫描 {scanned} 只, 失败 {failures} 只")
    if args.no_limit_up_days:
        print(f"剔除: 最近 {args.no_limit_up_days} 个交易日收盘涨停的股票")
    print(
        "排序: "
        + (
            "累计资金强度（累计主力净流入 / 流通市值）"
            if args.rank == "intensity"
            else "累计主力净流入（绝对金额）"
            if args.rank == "amount"
            else "量化综合评分（资金占比30%+强度25%+持续性20%+稳定性15%+低拥挤10%）"
        )
    )
    print(f"命中: {len(results)} 只")
    if not results:
        print("没有股票满足条件。")
        return
    shown = results if args.top <= 0 else results[: args.top]
    if score_map:
        header = (
            f"\n{'代码':<11}{'名称':<10}{'得分':>6}{'命中':>5}{'资金占比':>8}"
            f"{'20日正':>7}{'20日涨':>8}{'累计主力':>11}{'最新主力':>11}"
            f"{'收盘':>9}{'涨幅':>8}"
        )
        print(header)
        print("-" * 110)
        for item in shown:
            score = score_map[item.code]
            print(
                f"{item.code:<11}{_pad(item.name, 10)}"
                f"{score.score:>6.1f}{item.inflow_days:>3}/{item.days_in_window:<2}"
                f"{score.flow_ratio * 100:>7.1f}%"
                f"{score.positive_days_20:>5}/20"
                f"{score.gain_20 * 100:>7.1f}%"
                f"{_money(item.total_super_large_net):>11}"
                f"{_money(item.latest_super_large_net):>11}"
                f"{item.close:>9.2f}{item.change_ratio * 100:>7.2f}%"
            )
    else:
        header = (
            f"\n{'代码':<11}{'名称':<10}{'命中':>5}{'强度':>9}{'流通市值':>12}"
            f"{'累计净额':>12}{'最新净额':>12}{'收盘':>9}{'涨幅':>8}{'窗口涨幅':>10}"
        )
        print(header)
        print("-" * 128)
        for item in shown:
            print(
                f"{item.code:<11}{_pad(item.name, 10)}"
                f"{item.inflow_days:>3}/{item.days_in_window:<2}"
                f"{item.total_intensity * 100:>8.2f}%"
                f"{_cap(item.float_market_cap):>12}"
                f"{_money(item.total_super_large_net):>12}"
                f"{_money(item.latest_super_large_net):>12}"
                f"{item.close:>9.2f}{item.change_ratio * 100:>7.2f}%"
                f"{item.window_gain * 100:>9.2f}%"
            )
    if len(shown) < len(results):
        print(f"... 另有 {len(results) - len(shown)} 只，用 --top 0 查看全部")
    if score_map:
        print("\n说明: 数据来自腾讯财经（主力=超大单+大单）；得分=资金占比30%+资金强度25%+持续性20%+稳定性15%+低拥挤10%；")
        print("      量化过滤=5/10/20日主力净流入均为正、20日中≥12日为正、单日占比≤50%、5日涨幅≤10%、20日涨幅≤25%。")
        print("      历史资金流不代表未来收益，未计入停牌、公告和交易成本。")
    else:
        print("\n说明: 数据来自腾讯财经公开资金流（主力口径=超大单+大单），强度=窗口累计主力净流入/流通市值；")
        print("      流通市值取当日快照；历史资金流不代表未来收益，未计入停牌、公告和交易成本。")


def _as_json(
    results: tuple[SustainedInflow, ...],
    calendar: tuple[date, ...],
    failures: int,
    args: argparse.Namespace,
    score_map: dict[str, InflowScore] | None = None,
) -> dict[str, object]:
    return {
        "window": {
            "trading_days": len(calendar),
            "start": calendar[0].isoformat() if calendar else None,
            "end": calendar[-1].isoformat() if calendar else None,
        },
        "rank_by": args.rank,
        "exclude_limit_up_days": args.no_limit_up_days,
        "filters": {
            "min_float_cap": args.min_float_cap,
            "min_listed_days": args.min_listed_days,
            "min_amount_today": args.min_amount_today * 10_000,
            "min_intensity": args.min_intensity / 100.0,
            "min_window_gain": (
                None if args.min_window_gain is None else args.min_window_gain / 100.0
            ),
        },
        "failures": failures,
        "count": len(results),
        "stocks": [
            {
                **asdict(item),
                "window_start": item.window_start.isoformat(),
                "window_end": item.window_end.isoformat(),
                "latest_date": item.latest_date.isoformat(),
                **(
                    {
                        "quant_score": round(score_map[item.code].score, 2),
                        "flow_ratio": score_map[item.code].flow_ratio,
                        "positive_days_20": score_map[item.code].positive_days_20,
                        "gain_20": score_map[item.code].gain_20,
                    }
                    if score_map and item.code in score_map
                    else {}
                ),
            }
            for item in results
        ],
    }


def _write_csv(
    path: Path,
    results: tuple[SustainedInflow, ...],
    score_map: dict[str, InflowScore] | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "code",
        "name",
        "window_start",
        "window_end",
        "days_in_window",
        "inflow_days",
        "streak_days",
        "total_super_large_net",
        "latest_super_large_net",
        "latest_date",
        "float_market_cap",
        "total_intensity",
        "daily_intensity",
        "flow_ratio_mean",
        "window_gain",
        "close",
        "change_ratio",
    ]
    if score_map:
        fields += ["quant_score", "flow_ratio", "positive_days_20", "gain_20"]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(fields)
        for item in results:
            row = asdict(item)
            for key in ("window_start", "window_end", "latest_date"):
                row[key] = row[key].isoformat()
            if score_map and item.code in score_map:
                score = score_map[item.code]
                row.update(
                    quant_score=score.score,
                    flow_ratio=score.flow_ratio,
                    positive_days_20=score.positive_days_20,
                    gain_20=score.gain_20,
                )
            writer.writerow([row[field] for field in fields])
    print(f"CSV 已写入 {path}", file=sys.stderr)


def _money(value: float) -> str:
    if abs(value) >= 1e8:
        return f"{value / 1e8:+.2f}亿"
    return f"{value / 1e4:+.0f}万"


def _cap(value: float) -> str:
    if value <= 0:
        return "未知"
    return f"{value / 1e8:.1f}亿"


def _yuan(value: float) -> str:
    return f"{value:,.0f} 元"


def _pad(text: str, width: int) -> str:
    """Pad a CJK name to a visual width; terminals usually render CJK as 2 cells."""

    visual = sum(2 if ord(char) > 0x2E7F else 1 for char in text)
    return text + " " * max(0, width - visual)


if __name__ == "__main__":
    raise SystemExit(main())
