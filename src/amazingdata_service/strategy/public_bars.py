"""Parse public daily bars used only by the research tooling.

The research scripts deliberately use public, credential-free endpoints so that
they never consume AmazingData quota. Parsing is kept separate from network
access so the default test suite can cover it without opening a socket.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

_SUPPORTED_MARKETS = frozenset({"SH", "SZ", "BJ"})
_SHANGHAI = ZoneInfo("Asia/Shanghai")


@dataclass(frozen=True, slots=True)
class DailyBar:
    """One adjusted daily bar from a public quote endpoint."""

    trade_date: date
    open: float
    close: float
    high: float
    low: float
    volume: float


@dataclass(frozen=True, slots=True)
class SecurityMatch:
    """One A-share search result resolved to an exchange-suffixed code."""

    code: str
    name: str
    market: str


def split_code(code: str) -> tuple[str, str]:
    """Split an exchange-suffixed A-share code into symbol and market."""

    parts = code.strip().upper().split(".")
    if len(parts) != 2:
        raise ValueError(f"code must look like 600000.SH: {code!r}")
    symbol, market = parts
    if len(symbol) != 6 or not symbol.isdigit():
        raise ValueError(f"code must contain six digits: {code!r}")
    if market not in _SUPPORTED_MARKETS:
        raise ValueError(f"unsupported exchange suffix: {market!r}")
    return symbol, market


def infer_code(query: str) -> str | None:
    """Return an exchange-suffixed code when the query is already a stock code."""

    text = query.strip().upper()
    if "." in text:
        split_code(text)
        return text
    if len(text) == 6 and text.isdigit():
        if text.startswith("6"):
            return f"{text}.SH"
        if text.startswith(("0", "3")):
            return f"{text}.SZ"
        if text.startswith(("4", "8", "920")):
            return f"{text}.BJ"
    return None


def eastmoney_secid(code: str) -> str:
    """Map an exchange-suffixed code to the public Eastmoney security id."""

    symbol, market = split_code(code)
    if market == "SH":
        return f"1.{symbol}"
    if market == "SZ":
        return f"0.{symbol}"
    raise ValueError(f"unsupported Eastmoney market: {market}")


def tencent_symbol(code: str) -> str:
    """Map an exchange-suffixed code to the Tencent quote symbol."""

    symbol, market = split_code(code)
    return f"{market.lower()}{symbol}"


def xueqiu_symbol(code: str) -> str:
    """Map an exchange-suffixed code to the Xueqiu quote symbol."""

    symbol, market = split_code(code)
    return f"{market}{symbol}"


def parse_eastmoney_klines(payload: dict[str, Any]) -> tuple[tuple[date, float], ...]:
    """Read date and close from an Eastmoney daily kline payload.

    The close is the third comma-separated field. That is the adjusted close
    when the request asked for forward adjustment.
    """

    data = payload.get("data")
    klines = None if not isinstance(data, dict) else data.get("klines")
    if not isinstance(klines, list) or not klines:
        raise ValueError("kline payload is empty")
    points: list[tuple[date, float]] = []
    for row in klines:
        fields = str(row).split(",")
        if len(fields) < 3:
            raise ValueError("kline row is missing the close field")
        close = float(fields[2])
        if close <= 0:
            raise ValueError("close must be positive")
        points.append((date.fromisoformat(fields[0]), close))
    return tuple(points)


def parse_tencent_klines(payload: dict[str, Any], symbol: str) -> tuple[DailyBar, ...]:
    """Read adjusted daily bars from a Tencent kline payload.

    ``symbol`` is the Tencent form, for example ``sz300450``. An empty result
    is valid: Tencent returns an empty ``data`` list outside the listing span.
    """

    code = payload.get("code")
    if code not in (0, "0", None):
        message = str(payload.get("msg") or "unknown error")
        raise ValueError(f"Tencent kline error: {message}")
    data = payload.get("data")
    if data in (None, [], {}):
        message = str(payload.get("msg") or "")
        if message:
            raise ValueError(f"Tencent kline error: {message}")
        return ()
    if not isinstance(data, dict):
        raise TypeError("Tencent kline data is not an object")
    entry = data.get(symbol)
    if entry is None:
        return ()
    if not isinstance(entry, dict):
        raise TypeError("Tencent kline entry is not an object")
    rows = entry.get("hfqday")
    if rows is None:
        rows = entry.get("qfqday")
    if rows is None:
        rows = entry.get("day")
    if not isinstance(rows, list):
        raise TypeError("Tencent kline rows are missing")
    bars: list[DailyBar] = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            raise ValueError("Tencent kline row is malformed")
        trade_date = date.fromisoformat(str(row[0]))
        open_price = float(row[1])
        close = float(row[2])
        high = float(row[3])
        low = float(row[4])
        volume = float(row[5])
        if min(open_price, close, high, low) <= 0:
            raise ValueError("Tencent kline price must be positive")
        if high < low:
            raise ValueError("Tencent kline high is below low")
        if volume < 0:
            raise ValueError("Tencent kline volume must not be negative")
        bars.append(DailyBar(trade_date, open_price, close, high, low, volume))
    return tuple(bars)


def parse_xueqiu_klines(payload: dict[str, Any]) -> tuple[DailyBar, ...]:
    """Read adjusted daily bars from a Xueqiu chart payload.

    Xueqiu timestamps are Beijing-midnight instants, so the trade date must be
    read in Asia/Shanghai rather than UTC. Column names are used instead of
    hard-coded positions because Xueqiu adds optional indicator columns.
    """

    data = payload.get("data")
    if data is None:
        return ()
    if not isinstance(data, dict):
        raise TypeError("Xueqiu kline data is not an object")
    columns = data.get("column")
    items = data.get("item")
    if not isinstance(columns, list) or not isinstance(items, list):
        raise TypeError("Xueqiu kline columns or rows are not lists")
    if not items:
        return ()
    index = {str(name): position for position, name in enumerate(columns)}
    required = ("timestamp", "volume", "open", "high", "low", "close")
    missing = [name for name in required if name not in index]
    if missing:
        raise ValueError(f"Xueqiu kline is missing columns: {', '.join(missing)}")
    width = max(index[name] for name in required) + 1
    bars: list[DailyBar] = []
    for row in items:
        if not isinstance(row, (list, tuple)) or len(row) < width:
            raise ValueError("Xueqiu kline row is malformed")
        timestamp = int(row[index["timestamp"]])
        trade_date = datetime.fromtimestamp(timestamp / 1000, tz=_SHANGHAI).date()
        open_price = float(row[index["open"]])
        high = float(row[index["high"]])
        low = float(row[index["low"]])
        close = float(row[index["close"]])
        volume = float(row[index["volume"]])
        if min(open_price, high, low, close) <= 0:
            raise ValueError("Xueqiu kline price must be positive")
        if high < low:
            raise ValueError("Xueqiu kline high is below low")
        if volume < 0:
            raise ValueError("Xueqiu kline volume must not be negative")
        bars.append(DailyBar(trade_date, open_price, close, high, low, volume))
    return tuple(bars)


def parse_eastmoney_suggest(payload: dict[str, Any]) -> tuple[SecurityMatch, ...]:
    """Read A-share matches from an Eastmoney suggest payload."""

    table = payload.get("QuotationCodeTable")
    rows = None if not isinstance(table, dict) else table.get("Data")
    if not isinstance(rows, list):
        return ()
    matches: list[SecurityMatch] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        symbol = str(row.get("Code") or "").strip()
        name = str(row.get("Name") or "").strip()
        if len(symbol) != 6 or not symbol.isdigit() or not name:
            continue
        market = _suggest_market(row)
        if market is None:
            continue
        code = f"{symbol}.{market}"
        if code in seen:
            continue
        seen.add(code)
        matches.append(SecurityMatch(code, name, market))
    return tuple(matches)


def select_security(matches: tuple[SecurityMatch, ...], query: str) -> SecurityMatch:
    """Choose an exact name/code match, falling back only to an unambiguous hit."""

    text = query.strip()
    exact = [
        match
        for match in matches
        if match.name == text or match.code == text or match.code.split(".")[0] == text
    ]
    if len(exact) == 1:
        return exact[0]
    if not exact and len(matches) == 1:
        return matches[0]
    candidates = exact or list(matches)
    if not candidates:
        raise LookupError(f"no A-share match for {query!r}")
    rendered = ", ".join(f"{match.name}({match.code})" for match in candidates[:8])
    raise LookupError(f"ambiguous query {query!r}; candidates: {rendered}")


def _suggest_market(row: dict[str, Any]) -> str | None:
    type_name = str(row.get("SecurityTypeName") or "")
    if type_name == "沪A":
        return "SH"
    if type_name == "深A":
        return "SZ"
    if type_name == "京A":
        return "BJ"
    return None
