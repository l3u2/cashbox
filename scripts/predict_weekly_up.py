"""Predict the probability that a stock closes higher after N trading days.

Default runs both the single-stock and pooled cross-sectional models:
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 先导智能

Fast single-stock-only run:
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 先导智能 --mode single

Pooled-only run with a larger size-stratified universe:
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 先导智能 --mode pooled --universe-size 200

Use a custom universe file (one exchange-suffixed code per line, optional name):
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 先导智能 --universe-file my_universe.txt

Use an exchange-suffixed code with a 10-day horizon and JSON output:
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 300450.SZ --horizon 10 --json

Force a full refresh of cached public bars and the universe:
    .\\.venv\\Scripts\\python.exe scripts\\predict_weekly_up.py 先导智能 --refresh --refresh-universe

The script reads backward-adjusted public daily bars (Xueqiu) and the CSI 300
index, trains only on data before each test block, and prints a calibrated
out-of-sample probability. The pooled model uses a size-stratified universe and
cross-sectional rank/breadth features. The first pooled run downloads around
100 stocks and can take several minutes; later runs reuse the local cache.
Exit code 0 means the primary calibrated point estimate is above 60%, 2 means
it is not, and 1 means the run failed.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import httpx

from amazingdata_service.strategy.pooled_forecast import (
    PooledForecast,
    UniverseRow,
    build_pooled_dataset,
    forecast_pooled,
    parse_screener_payload,
    sample_universe,
)
from amazingdata_service.strategy.public_bars import (
    DailyBar,
    SecurityMatch,
    infer_code,
    parse_eastmoney_suggest,
    parse_xueqiu_klines,
    select_security,
    xueqiu_symbol,
)
from amazingdata_service.strategy.weekly_forecast import (
    DEFAULT_BOOTSTRAP,
    DEFAULT_HORIZON,
    DEFAULT_MIN_TRAIN,
    Forecast,
    Metrics,
    build_features,
    forecast,
)

_SUGGEST_URL = "https://searchapi.eastmoney.com/api/suggest/get"
_SUGGEST_TOKEN = "D43BF722C8E33BDC906FB84D85E326E8"
_XUEQIU_HOME = "https://xueqiu.com/"
_XUEQIU_URL = "https://stock.xueqiu.com/v5/stock/chart/kline.json"
_XUEQIU_PAGE = 1000
_SCREENER_URL = "https://stock.xueqiu.com/v5/stock/screener/quote/list.json"
_UNIVERSE_PAGE_SIZE = 100
_UNIVERSE_PAGE_COUNT = 10
_MARKET_CODE = "000300.SH"
_MARKET_NAME = "沪深300"
_CLOSE_TIME = time(15, 0)
_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_CACHE_COLUMNS = ("trade_date", "open", "high", "low", "close", "volume")
_UNIVERSE_COLUMNS = ("rank", "code", "name", "market_cap")


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    now = datetime.now(_SHANGHAI)
    headers = {"User-Agent": _USER_AGENT, "Referer": _XUEQIU_HOME}
    single_result: Forecast | None = None
    pooled_result: PooledForecast | None = None
    with httpx.Client(timeout=30, headers=headers, follow_redirects=True) as client:
        try:
            match = _resolve_query(args.query, client)
            stock_bars = _load_bars(
                match.code, args.start, now.date(), args.cache_dir, args.refresh, client
            )
            stock_bars = drop_incomplete_last_bar(stock_bars, now)
            market_bars = _load_bars(
                _MARKET_CODE, args.start, now.date(), args.cache_dir, args.refresh, client
            )
            market_bars = drop_incomplete_last_bar(market_bars, now)
            if not market_bars:
                raise ValueError("沪深300 大盘日线为空")
            if args.mode in {"single", "both"}:
                try:
                    single_result = forecast(
                        stock_bars,
                        market_bars,
                        horizon=args.horizon,
                        min_train=args.min_train,
                        bootstrap=args.bootstrap,
                        seed=args.seed,
                    )
                except (LookupError, ValueError, httpx.HTTPError, OSError) as exc:
                    if args.mode == "single":
                        raise
                    print(f"警告: 单股模型不可用: {exc}", file=sys.stderr)
            if args.mode in {"pooled", "both"}:
                try:
                    pooled_result = _run_pooled(
                        args, match, stock_bars, market_bars, client
                    )
                except (LookupError, ValueError, httpx.HTTPError, OSError) as exc:
                    if args.mode == "pooled":
                        raise
                    print(f"警告: 池化模型不可用，回退单股模型: {exc}", file=sys.stderr)
        except (LookupError, ValueError, httpx.HTTPError, OSError) as exc:
            print(f"错误: {exc}", file=sys.stderr)
            return 1
    primary = pooled_result.probability if pooled_result is not None else None
    if primary is None and single_result is not None:
        primary = single_result.probability
    if primary is None:
        print("错误: 没有可用的预测结果", file=sys.stderr)
        return 1
    if args.json:
        print(
            json.dumps(
                _as_json(match, single_result, pooled_result),
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        if single_result is not None:
            _print_report(match, single_result, args.features)
        if pooled_result is not None:
            if single_result is not None:
                print()
            _print_pooled_report(match, pooled_result, args.features)
        if single_result is not None and pooled_result is not None:
            _print_comparison(single_result, pooled_result)
    return 0 if primary > 0.60 else 2


def _run_pooled(
    args: argparse.Namespace,
    match: SecurityMatch,
    stock_bars: tuple[DailyBar, ...],
    market_bars: tuple[DailyBar, ...],
    client: httpx.Client,
) -> PooledForecast:
    universe = _load_universe(args, match.code, client)
    market_end = market_bars[-1].trade_date
    panels = {}
    bars_by_code = {match.code: stock_bars}
    total = len(universe)
    print(f"池化: 准备 {total} 只股票的横截面样本", file=sys.stderr)
    for index, entry in enumerate(universe, 1):
        print(
            f"\r池化: [{index}/{total}] {entry.code} {entry.name}",
            end="",
            file=sys.stderr,
            flush=True,
        )
        try:
            bars = bars_by_code.get(entry.code)
            if bars is None:
                bars = _load_bars(
                    entry.code,
                    args.start,
                    market_end,
                    args.cache_dir,
                    args.refresh,
                    client,
                    skip_fresh=True,
                )
                bars_by_code[entry.code] = bars
            panels[entry.code] = build_features(bars, market_bars)
        except (LookupError, ValueError, httpx.HTTPError, OSError) as exc:
            print(f"\n警告: 跳过 {entry.code} {entry.name}: {exc}", file=sys.stderr)
        sleep(0.2)
    print(file=sys.stderr)
    if match.code not in panels:
        raise ValueError(f"目标股 {match.code} 没有可用的池化特征")
    if len(panels) < args.min_cross_section:
        raise ValueError(
            f"可用股票只有 {len(panels)} 只，少于 min_cross_section="
            f"{args.min_cross_section}"
        )
    dataset = build_pooled_dataset(
        panels,
        bars_by_code,
        args.horizon,
        min_cross_section=args.min_cross_section,
    )
    return forecast_pooled(
        dataset,
        match.code,
        horizon=args.horizon,
        min_train_dates=args.min_train_dates,
        test_dates=args.test_dates,
        embargo_dates=args.embargo_dates,
        prior_strength=args.prior_strength,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Estimate the probability that a stock closes higher after N trading days."
    )
    parser.add_argument("query", help="A-share name or code, for example 先导智能 or 300450.SZ")
    parser.add_argument(
        "--mode",
        choices=("single", "pooled", "both"),
        default="both",
        help="single-stock model, pooled cross-sectional model, or both",
    )
    parser.add_argument("--horizon", type=int, default=DEFAULT_HORIZON, help="Forward trading days")
    parser.add_argument(
        "--min-train",
        type=int,
        default=DEFAULT_MIN_TRAIN,
        help="Single-stock: minimum labelled rows before the first test block",
    )
    parser.add_argument(
        "--bootstrap",
        type=int,
        default=DEFAULT_BOOTSTRAP,
        help="Single-stock: block bootstrap replicates for the interval",
    )
    parser.add_argument("--seed", type=int, default=42, help="Single-stock bootstrap seed")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2012, 1, 1))
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path("data/research/bars"),
        help="Directory for cached public daily bars",
    )
    parser.add_argument(
        "--universe-size",
        type=int,
        default=100,
        help="Pooled: number of stocks taken from the cached top 1000 by market cap",
    )
    parser.add_argument(
        "--universe-mode",
        choices=("top", "stratified"),
        default="top",
        help="Pooled: take the top N by market cap or a size-stratified sample",
    )
    parser.add_argument(
        "--universe-file",
        type=Path,
        default=None,
        help="Pooled: custom universe file, one exchange-suffixed code per line",
    )
    parser.add_argument(
        "--universe-cache",
        type=Path,
        default=Path("data/research/universe.csv"),
        help="Pooled: cached full screener universe",
    )
    parser.add_argument(
        "--refresh-universe",
        action="store_true",
        help="Pooled: refresh the cached screener universe",
    )
    parser.add_argument(
        "--min-cross-section",
        type=int,
        default=20,
        help="Pooled: minimum stocks on a date to include that date",
    )
    parser.add_argument(
        "--min-train-dates",
        type=int,
        default=750,
        help="Pooled: minimum cross-sectional dates before the first test block",
    )
    parser.add_argument(
        "--test-dates",
        type=int,
        default=20,
        help="Pooled: test block width in cross-sectional dates",
    )
    parser.add_argument(
        "--embargo-dates",
        type=int,
        default=5,
        help="Pooled: dates between training label end and test start",
    )
    parser.add_argument(
        "--prior-strength",
        type=float,
        default=50.0,
        help="Pooled: target model penalty toward the pooled coefficients",
    )
    parser.add_argument("--refresh", action="store_true", help="Re-download the full history")
    parser.add_argument("--json", action="store_true", help="Print a machine-readable report")
    parser.add_argument("--features", action="store_true", help="Print every current feature")
    return parser


def _resolve_query(query: str, client: httpx.Client) -> SecurityMatch:
    inferred = infer_code(query)
    if inferred is not None:
        market = inferred.split(".")[1]
        return SecurityMatch(code=inferred, name=query.strip().upper(), market=market)
    response = client.get(
        _SUGGEST_URL,
        params={"input": query, "type": "14", "token": _SUGGEST_TOKEN},
    )
    response.raise_for_status()
    payload = json.loads(response.content.decode("utf-8"))
    matches = parse_eastmoney_suggest(payload)
    return select_security(matches, query)


def _load_bars(
    code: str,
    start: date,
    end: date,
    cache_dir: Path,
    refresh: bool,
    client: httpx.Client,
    *,
    skip_fresh: bool = False,
) -> tuple[DailyBar, ...]:
    if code.endswith(".BJ"):
        raise ValueError("北交所行情暂不支持雪球公开日线接口，请使用沪深股票")
    symbol = xueqiu_symbol(code)
    path = cache_dir / f"{symbol}.csv"
    cached = () if refresh else read_bars_csv(path)
    if skip_fresh and cached and cached[-1].trade_date >= end:
        return cached
    if cached:
        fetch_start = max(start, cached[-1].trade_date - timedelta(days=10))
    else:
        fetch_start = start
    try:
        fetched = fetch_bars(symbol, fetch_start, end, client)
    except (httpx.HTTPError, ValueError):
        if cached:
            print(f"警告: 公共行情请求失败，使用本地缓存 {path}", file=sys.stderr)
            return cached
        raise
    merged = merge_bars(cached, fetched)
    merged = tuple(bar for bar in merged if bar.trade_date >= start)
    if not merged:
        raise ValueError(f"{code} 在 {start.isoformat()} 之后没有公共日线")
    if fetched:
        write_bars_csv(path, merged)
    return merged


def _load_universe(
    args: argparse.Namespace, target_code: str, client: httpx.Client
) -> tuple[UniverseRow, ...]:
    if args.universe_file is not None:
        rows = read_universe_file(args.universe_file)
    else:
        cache = args.universe_cache
        rows: tuple[UniverseRow, ...] = ()
        if cache.exists() and not args.refresh_universe and _is_fresh(cache, days=7):
            rows = read_universe_csv(cache)
        if not rows:
            try:
                rows = _fetch_universe(client)
            except (httpx.HTTPError, ValueError, OSError):
                if not cache.exists():
                    raise
                print("警告: 股票池刷新失败，使用本地缓存", file=sys.stderr)
                rows = read_universe_csv(cache)
            else:
                write_universe_csv(cache, rows)
    return sample_universe(
        rows,
        args.universe_size,
        target_code,
        mode=args.universe_mode,
    )


def _fetch_universe(client: httpx.Client) -> tuple[UniverseRow, ...]:
    _prime_xueqiu(client)
    rows: list[UniverseRow] = []
    for page in range(1, _UNIVERSE_PAGE_COUNT + 1):
        params = {
            "page": page,
            "size": _UNIVERSE_PAGE_SIZE,
            "order": "desc",
            "order_by": "market_capital",
            "market": "CN",
            "type": "sh_sz",
        }
        response = client.get(_SCREENER_URL, params=params)
        if response.status_code in {429, 500, 502, 503, 504}:
            sleep(1.0)
            response = client.get(_SCREENER_URL, params=params)
        response.raise_for_status()
        payload = _json_response(response, "股票池")
        data = payload.get("data")
        raw_rows = data.get("list") if isinstance(data, dict) else None
        page_rows = parse_screener_payload(
            payload,
            start_rank=(page - 1) * _UNIVERSE_PAGE_SIZE + 1,
        )
        rows.extend(page_rows)
        if not isinstance(raw_rows, list) or len(raw_rows) < _UNIVERSE_PAGE_SIZE:
            break
        sleep(0.3)
    if not rows:
        raise ValueError("股票池为空")
    return tuple(rows)


def _is_fresh(path: Path, days: int) -> bool:
    return datetime.now(_SHANGHAI).timestamp() - path.stat().st_mtime < days * 86_400


def read_universe_csv(path: Path) -> tuple[UniverseRow, ...]:
    if not path.exists():
        return ()
    rows: list[UniverseRow] = []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != _UNIVERSE_COLUMNS:
            raise ValueError(f"股票池缓存列不匹配: {path}")
        for row in reader:
            rows.append(
                UniverseRow(
                    code=str(row["code"]),
                    name=str(row["name"]),
                    rank=int(row["rank"]),
                    market_cap=float(row["market_cap"]),
                )
            )
    return tuple(rows)


def write_universe_csv(path: Path, rows: tuple[UniverseRow, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_UNIVERSE_COLUMNS)
        for row in rows:
            writer.writerow([row.rank, row.code, row.name, f"{row.market_cap:.2f}"])
    temporary.replace(path)


def read_universe_file(path: Path) -> tuple[UniverseRow, ...]:
    rows: list[UniverseRow] = []
    seen: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        fields = [part.strip() for part in text.split(",", 1)]
        code = infer_code(fields[0])
        if code is None:
            raise ValueError(f"无法解析股票池代码: {text}")
        if code in seen:
            continue
        seen.add(code)
        name = fields[1] if len(fields) > 1 and fields[1] else code
        rows.append(UniverseRow(code, name, len(rows) + 1, 0.0))
    if not rows:
        raise ValueError(f"股票池文件为空: {path}")
    return tuple(rows)


def fetch_bars(
    symbol: str,
    start: date,
    end: date,
    client: httpx.Client,
) -> tuple[DailyBar, ...]:
    """Page backward through Xueqiu's adjusted daily chart endpoint."""

    _prime_xueqiu(client)
    cursor = _midnight_ms(end)
    bars: list[DailyBar] = []
    previous_earliest: date | None = None
    while True:
        payload = _xueqiu_page(symbol, cursor, client)
        page = parse_xueqiu_klines(payload)
        if not page:
            break
        bars.extend(page)
        earliest = min(bar.trade_date for bar in page)
        if earliest <= start:
            break
        if len(page) < _XUEQIU_PAGE:
            break
        if previous_earliest is not None and earliest >= previous_earliest:
            break
        previous_earliest = earliest
        next_cursor = _midnight_ms(earliest) - 86_400_000
        if next_cursor >= cursor:
            break
        cursor = next_cursor
        sleep(0.3)
    return merge_bars(bars)


def _prime_xueqiu(client: httpx.Client) -> None:
    response = client.get(_XUEQIU_HOME)
    response.raise_for_status()


def _xueqiu_page(symbol: str, cursor: int, client: httpx.Client) -> dict[str, object]:
    params = {
        "symbol": symbol,
        "begin": cursor,
        "period": "day",
        "type": "after",
        "count": -_XUEQIU_PAGE,
        "indicator": "kline",
    }
    response = client.get(_XUEQIU_URL, params=params)
    if response.status_code in {400, 401, 403}:
        _prime_xueqiu(client)
        response = client.get(_XUEQIU_URL, params=params)
    if response.status_code in {429, 500, 502, 503, 504}:
        sleep(1.0)
        response = client.get(_XUEQIU_URL, params=params)
    response.raise_for_status()
    return _json_response(response, "雪球")


def _json_response(response: httpx.Response, label: str) -> dict[str, object]:
    if "json" not in response.headers.get("content-type", "").lower():
        raise ValueError(f"{label}返回了非 JSON 响应")
    payload = response.json()
    if not isinstance(payload, dict):
        raise TypeError(f"{label}返回了非对象 JSON")
    return payload


def _midnight_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=_SHANGHAI).timestamp() * 1000)


def chunk_date_range(start: date, end: date, days: int) -> tuple[tuple[date, date], ...]:
    """Split an inclusive date span into non-overlapping chunks."""

    if days < 1:
        raise ValueError("days must be positive")
    if start > end:
        return ()
    chunks: list[tuple[date, date]] = []
    cursor = start
    while cursor <= end:
        finish = min(end, cursor + timedelta(days=days - 1))
        chunks.append((cursor, finish))
        cursor = finish + timedelta(days=1)
    return tuple(chunks)


def merge_bars(*groups: tuple[DailyBar, ...]) -> tuple[DailyBar, ...]:
    """Merge bar groups by date; later groups win and output is sorted."""

    by_date: dict[date, DailyBar] = {}
    for group in groups:
        for bar in group:
            by_date[bar.trade_date] = bar
    return tuple(by_date[key] for key in sorted(by_date))


def drop_incomplete_last_bar(
    bars: tuple[DailyBar, ...], now: datetime
) -> tuple[DailyBar, ...]:
    """Drop today's still-forming bar when the session has not closed."""

    if not bars:
        return bars
    last = bars[-1]
    if last.trade_date >= now.date() and now.time() < _CLOSE_TIME:
        return bars[:-1]
    return bars


def read_bars_csv(path: Path) -> tuple[DailyBar, ...]:
    if not path.exists():
        return ()
    bars: list[DailyBar] = []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != _CACHE_COLUMNS:
            raise ValueError(f"缓存列不匹配: {path}")
        for row in reader:
            bars.append(
                DailyBar(
                    trade_date=date.fromisoformat(row["trade_date"]),
                    open=float(row["open"]),
                    close=float(row["close"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    volume=float(row["volume"]),
                )
            )
    return merge_bars(tuple(bars))


def write_bars_csv(path: Path, bars: tuple[DailyBar, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(_CACHE_COLUMNS)
        for bar in bars:
            writer.writerow(
                [
                    bar.trade_date.isoformat(),
                    f"{bar.open:.6f}",
                    f"{bar.high:.6f}",
                    f"{bar.low:.6f}",
                    f"{bar.close:.6f}",
                    f"{bar.volume:.2f}",
                ]
            )
    temporary.replace(path)


def _print_report(match: SecurityMatch, result: Forecast, show_features: bool) -> None:
    metrics = result.metrics
    print(f"标的: {match.name} ({match.code}, {match.market})")
    print(
        f"数据: {result.history_start.isoformat()} ~ {result.history_end.isoformat()}, "
        f"{result.bar_count} 根日线; 大盘 {_MARKET_NAME} {_MARKET_CODE}"
    )
    print(f"标签: 未来 {result.horizon} 个交易日收盘价高于当日收盘价")
    print(
        f"有效样本: {result.sample_count} 条, 基准上涨率 {result.base_rate:.2%}; "
        f"重叠标签, 独立样本约 {result.effective_samples} 条"
    )
    print(
        f"滚动回测: {result.fold_count} 折, 样本外 {result.oos_count} 条 "
        f"({result.oos_start.isoformat()} ~ {result.oos_end.isoformat()})"
    )
    print(
        f"  准确率 {metrics.accuracy:.2%} | AUC {metrics.auc:.3f} | "
        f"Brier {metrics.brier:.3f} | LogLoss {metrics.log_loss:.3f}"
    )
    for stat in metrics.thresholds:
        if stat.count:
            independent = max(1, -(-stat.count // result.horizon))
            print(
                f"  模型概率>={stat.threshold:.0%}: {stat.count} 次 "
                f"(独立约 {independent}), 实际上涨 {stat.hit_rate:.2%} "
                f"(基准 {stat.base_rate:.2%})"
            )
        else:
            print(f"  模型概率>={stat.threshold:.0%}: 样本外没有触发")
    print(f"当前特征截至 {result.as_of.isoformat()}")
    print(f"  原始模型概率: {result.raw_probability:.2%}")
    print(
        f"  校准后概率: {result.probability:.2%} "
        f"(95% 区间 {result.interval_low:.2%} ~ {result.interval_high:.2%})"
    )
    if result.calibration_status == "active":
        print("  校准: 使用样本外 Platt 缩放")
    else:
        print("  校准: 样本外无稳定优势, 概率收缩到基准上涨率")
    print(f"结论: {result.conclusion}")
    if show_features:
        print("当前特征:")
        for name, value in result.latest_features.items():
            print(f"  {name}: {value:.6f}")
    print("说明: 历史统计不是收益保证; 分阈值命中率受重叠标签影响; 未计入交易成本、公告、涨跌停和流动性冲击。")


def _print_pooled_report(
    match: SecurityMatch, result: PooledForecast, show_features: bool
) -> None:
    metrics = result.metrics
    pooled = metrics.pooled
    print(
        f"池化模型: {result.universe_size} 只股票, "
        f"{result.history_start.isoformat()} ~ {result.history_end.isoformat()}"
    )
    print(
        f"目标: {match.name} ({match.code}, {match.market}); "
        f"截至 {result.as_of.isoformat()}"
    )
    print(f"标签: 未来 {result.horizon} 个交易日收盘价高于当日收盘价")
    print(
        f"训练行: {result.training_rows}; 特征: {result.feature_count}; "
        f"滚动 {result.fold_count} 折; 样本外 {result.oos_count} 行"
    )
    print(
        f"池化样本外: 准确率 {pooled.accuracy:.2%} | AUC {pooled.auc:.3f} | "
        f"Brier {pooled.brier:.3f} | LogLoss {pooled.log_loss:.3f}"
    )
    print(
        f"日截面 AUC: {metrics.daily_auc_mean:.3f} ± {metrics.daily_auc_std:.3f}; "
        f"正值日期 {metrics.daily_auc_positive_rate:.1%} ({metrics.daily_dates} 日)"
    )
    target = metrics.target
    if target is not None:
        print(
            f"目标股样本外: {target.count} 行; 准确率 {target.accuracy:.2%} | "
            f"AUC {target.auc:.3f} | Brier {target.brier:.3f}"
        )
        for stat in target.thresholds:
            if stat.count:
                independent = max(1, -(-stat.count // result.horizon))
                print(
                    f"  目标股概率>={stat.threshold:.0%}: {stat.count} 次 "
                    f"(独立约 {independent}), 实际上涨 {stat.hit_rate:.2%}"
                )
            else:
                print(f"  目标股概率>={stat.threshold:.0%}: 样本外没有触发")
    transfer = metrics.transfer
    if transfer is not None:
        print(
            f"迁移模型样本外: {transfer.count} 行; 准确率 {transfer.accuracy:.2%} | "
            f"AUC {transfer.auc:.3f} | Brier {transfer.brier:.3f}"
        )
        for stat in transfer.thresholds:
            if stat.count:
                independent = max(1, -(-stat.count // result.horizon))
                print(
                    f"  迁移概率>={stat.threshold:.0%}: {stat.count} 次 "
                    f"(独立约 {independent}), 实际上涨 {stat.hit_rate:.2%}"
                )
            else:
                print(f"  迁移概率>={stat.threshold:.0%}: 样本外没有触发")
    if metrics.recent is not None:
        print(
            f"近 250 日池化: AUC {metrics.recent.auc:.3f} | "
            f"准确率 {metrics.recent.accuracy:.2%}"
        )
    if metrics.recent_target is not None:
        print(
            f"近 250 日目标股: AUC {metrics.recent_target.auc:.3f} | "
            f"准确率 {metrics.recent_target.accuracy:.2%}"
        )
    for regime in (
        metrics.transfer_regimes if result.transfer_available else metrics.regimes
    ):
        print(
            f"波动区间 {regime.label}: {regime.count} 行, AUC {regime.auc:.3f}, "
            f"基准上涨率 {regime.base_rate:.2%}"
        )
    regime_auc = (
        "n/a" if result.current_regime_auc is None else f"{result.current_regime_auc:.3f}"
    )
    print(
        f"当前波动区间: {result.current_regime} "
        f"(AUC {regime_auc}, n={result.current_regime_count})"
    )
    print(f"原始模型概率: {result.raw_probability:.2%}")
    print(
        f"校准后概率: {result.probability:.2%} "
        f"(聚类稳健 95% 区间 {result.interval_low:.2%} ~ {result.interval_high:.2%})"
    )
    print(f"校准: {result.calibration_scope} / {result.calibration_status}")
    if result.transfer_available:
        print(
            f"模型: 目标股 {result.transfer_feature_count} 个基础特征 + "
            f"池化基础模型先验（prior={result.prior_strength:g}）"
        )
        print(
            f"池化基线: {result.baseline_probability:.2%} "
            f"(区间 {result.baseline_interval_low:.2%} ~ "
            f"{result.baseline_interval_high:.2%})"
        )
    else:
        print("模型: 池化横截面（目标股迁移样本不足，未启用先验）")
    if result.feature_drift:
        rendered = ", ".join(
            f"{name} z={value:.2f}" for name, value in result.feature_drift[:5]
        )
        print(f"特征漂移警告: {rendered}")
    print(f"结论: {result.conclusion}")
    if show_features:
        print("当前特征:")
        for name, value in result.latest_features.items():
            print(f"  {name}: {value:.6f}")
    print("说明: 横截面模型使用当前股票池历史，存在幸存者偏差；历史统计不是收益保证。")


def _print_comparison(single: Forecast, pooled: PooledForecast) -> None:
    target = pooled.metrics.target
    transfer = pooled.metrics.transfer
    target_auc = "n/a" if target is None else f"{target.auc:.3f}"
    transfer_auc = "n/a" if transfer is None else f"{transfer.auc:.3f}"
    print("模型对比:")
    print(f"  单股: AUC {single.metrics.auc:.3f}, 概率 {single.probability:.2%}")
    print(
        f"  池化: 目标股 AUC {target_auc}, 迁移 AUC {transfer_auc}, "
        f"概率 {pooled.probability:.2%}"
    )


def _metrics_json(metrics: Metrics | None) -> dict[str, object] | None:
    if metrics is None:
        return None
    return {
        "count": metrics.count,
        "base_rate": metrics.base_rate,
        "accuracy": metrics.accuracy,
        "auc": metrics.auc,
        "brier": metrics.brier,
        "log_loss": metrics.log_loss,
        "thresholds": [
            {
                "threshold": stat.threshold,
                "count": stat.count,
                "hit_rate": None if stat.hit_rate != stat.hit_rate else stat.hit_rate,
                "base_rate": stat.base_rate,
            }
            for stat in metrics.thresholds
        ],
    }


def _as_json(
    match: SecurityMatch,
    single: Forecast | None,
    pooled: PooledForecast | None,
) -> dict[str, object]:
    if pooled is None:
        if single is None:
            raise ValueError("no result to serialize")
        return _as_json_single(match, single)
    pooled_payload = _as_json_pooled(match, pooled)
    if single is None:
        return pooled_payload
    return {
        "security": {"code": match.code, "name": match.name, "market": match.market},
        "mode": "both",
        "probability": pooled.probability,
        "conclusion": pooled.conclusion,
        "single": _as_json_single(match, single),
        "pooled": pooled_payload,
    }


def _as_json_pooled(match: SecurityMatch, result: PooledForecast) -> dict[str, object]:
    metrics = result.metrics
    return {
        "security": {"code": match.code, "name": match.name, "market": match.market},
        "model": "pooled",
        "market": {"code": _MARKET_CODE, "name": _MARKET_NAME},
        "as_of": result.as_of.isoformat(),
        "history": {
            "start": result.history_start.isoformat(),
            "end": result.history_end.isoformat(),
            "universe_size": result.universe_size,
        },
        "horizon": result.horizon,
        "training_rows": result.training_rows,
        "feature_count": result.feature_count,
        "walk_forward": {
            "folds": result.fold_count,
            "oos_count": result.oos_count,
            "pooled": _metrics_json(metrics.pooled),
            "daily": {
                "dates": metrics.daily_dates,
                "auc_mean": metrics.daily_auc_mean,
                "auc_std": metrics.daily_auc_std,
                "positive_rate": metrics.daily_auc_positive_rate,
            },
            "target": _metrics_json(metrics.target),
            "transfer": _metrics_json(metrics.transfer),
            "recent": _metrics_json(metrics.recent),
            "recent_target": _metrics_json(metrics.recent_target),
            "recent_transfer": _metrics_json(metrics.recent_transfer),
            "transfer_regimes": [
                {
                    "label": regime.label,
                    "count": regime.count,
                    "auc": regime.auc,
                    "base_rate": regime.base_rate,
                }
                for regime in metrics.transfer_regimes
            ],
            "regimes": [
                {
                    "label": regime.label,
                    "count": regime.count,
                    "auc": regime.auc,
                    "base_rate": regime.base_rate,
                }
                for regime in metrics.regimes
            ],
        },
        "calibration_scope": result.calibration_scope,
        "calibration_status": result.calibration_status,
        "raw_probability": result.raw_probability,
        "probability": result.probability,
        "interval": {"low": result.interval_low, "high": result.interval_high},
        "baseline_probability": result.baseline_probability,
        "baseline_interval": {
            "low": result.baseline_interval_low,
            "high": result.baseline_interval_high,
        },
        "baseline_calibration_status": result.baseline_calibration_status,
        "transfer_available": result.transfer_available,
        "prior_strength": result.prior_strength,
        "transfer_feature_count": result.transfer_feature_count,
        "current_regime": result.current_regime,
        "current_regime_auc": result.current_regime_auc,
        "current_regime_count": result.current_regime_count,
        "feature_drift": [
            {"name": name, "z": value} for name, value in result.feature_drift
        ],
        "conclusion": result.conclusion,
        "latest_features": result.latest_features,
    }


def _as_json_single(match: SecurityMatch, result: Forecast) -> dict[str, object]:
    metrics = result.metrics
    return {
        "security": {"code": match.code, "name": match.name, "market": match.market},
        "market": {"code": _MARKET_CODE, "name": _MARKET_NAME},
        "as_of": result.as_of.isoformat(),
        "history": {
            "start": result.history_start.isoformat(),
            "end": result.history_end.isoformat(),
            "bars": result.bar_count,
        },
        "horizon": result.horizon,
        "samples": {
            "labelled": result.sample_count,
            "effective_independent": result.effective_samples,
            "base_rate": result.base_rate,
        },
        "walk_forward": {
            "folds": result.fold_count,
            "oos_count": result.oos_count,
            "oos_start": result.oos_start.isoformat(),
            "oos_end": result.oos_end.isoformat(),
            "accuracy": metrics.accuracy,
            "auc": metrics.auc,
            "brier": metrics.brier,
            "log_loss": metrics.log_loss,
            "thresholds": [
                {
                    "threshold": stat.threshold,
                    "count": stat.count,
                    "hit_rate": None if stat.hit_rate != stat.hit_rate else stat.hit_rate,
                    "base_rate": stat.base_rate,
                }
                for stat in metrics.thresholds
            ],
        },
        "calibration": [
            {
                "lower": row.lower,
                "upper": row.upper,
                "count": row.count,
                "mean_probability": row.mean_probability,
                "observed_rate": row.observed_rate,
            }
            for row in result.calibration
        ],
        "calibration_status": result.calibration_status,
        "raw_probability": result.raw_probability,
        "probability": result.probability,
        "interval": {"low": result.interval_low, "high": result.interval_high},
        "conclusion": result.conclusion,
        "latest_features": result.latest_features,
    }


if __name__ == "__main__":
    raise SystemExit(main())
