"""Pure Shenzhen first-limit industry screening rules."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal


def _round_fen(value: float) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@dataclass(frozen=True, slots=True)
class StockDay:
    code: str
    name: str | None
    trade_date: date
    close: float | None
    preclose: float | None
    volume: int | None
    limit_price: float | None
    is_st: bool
    is_suspended: bool


@dataclass(frozen=True, slots=True)
class IndustryMembership:
    industry_code: str
    industry_name: str
    code: str
    in_date: date
    out_date: date | None


@dataclass(frozen=True, slots=True)
class FirstLimit:
    code: str
    close: float
    limit_price: float
    gain: float


@dataclass(frozen=True, slots=True)
class IndustryRank:
    industry_code: str
    industry_name: str
    first_limit_count: int
    shenzhen_constituent_count: int
    ratio: float


@dataclass(frozen=True, slots=True)
class Pick:
    code: str
    name: str | None
    close: float
    gain: float
    rank: int


@dataclass(frozen=True, slots=True)
class ScreenResult:
    winner: IndustryRank | None
    first_limits: tuple[tuple[FirstLimit, IndustryRank], ...]
    picks: tuple[Pick, ...]
    status: str


def _is_eligible_quote(day: StockDay) -> bool:
    if day.is_suspended or day.is_st:
        return False
    if day.volume is None or day.volume < 1:
        return False
    if day.close is None or day.preclose is None or day.limit_price is None:
        return False
    return day.preclose > 0


def _reached_limit(close: float, limit_price: float) -> bool:
    return _round_fen(close) >= _round_fen(limit_price)


def _prior_below_limit(close: float, limit_price: float) -> bool:
    return _round_fen(close) < _round_fen(limit_price)


def _gain(close: float, preclose: float) -> float:
    return (close - preclose) / preclose


def _is_current_membership(membership: IndustryMembership, trade_date: date) -> bool:
    if membership.in_date > trade_date:
        return False
    if membership.out_date is None:
        return True
    return membership.out_date > trade_date


def find_first_limits(
    today: Sequence[StockDay],
    previous: Sequence[StockDay],
) -> tuple[FirstLimit, ...]:
    previous_by_code = {row.code: row for row in previous}
    results: list[FirstLimit] = []
    for day in today:
        if not day.code.endswith(".SZ"):
            continue
        if not _is_eligible_quote(day):
            continue
        assert day.close is not None and day.preclose is not None and day.limit_price is not None
        if not _reached_limit(day.close, day.limit_price):
            continue
        prior = previous_by_code.get(day.code)
        if prior is None:
            continue
        if prior.close is None or prior.limit_price is None:
            continue
        if prior.close <= 0:
            continue
        if not _prior_below_limit(prior.close, prior.limit_price):
            continue
        results.append(
            FirstLimit(
                code=day.code,
                close=day.close,
                limit_price=day.limit_price,
                gain=_gain(day.close, day.preclose),
            )
        )
    return tuple(results)


def rank_industries(
    first_limits: Sequence[FirstLimit],
    memberships: Sequence[IndustryMembership],
    trade_date: date,
) -> tuple[IndustryRank, ...]:
    current = [m for m in memberships if _is_current_membership(m, trade_date)]
    first_limit_codes = {item.code for item in first_limits}

    industry_meta: dict[str, tuple[str, str]] = {}
    constituents: dict[str, set[str]] = {}
    for membership in current:
        industry_meta[membership.industry_code] = (
            membership.industry_code,
            membership.industry_name,
        )
        constituents.setdefault(membership.industry_code, set()).add(membership.code)

    ranks: list[IndustryRank] = []
    for industry_code, codes in constituents.items():
        first_limit_count = sum(1 for code in codes if code in first_limit_codes)
        if first_limit_count == 0:
            continue
        shenzhen_count = sum(1 for code in codes if code.endswith(".SZ"))
        ratio = float(first_limit_count) / float(shenzhen_count) if shenzhen_count else 0.0
        _, industry_name = industry_meta[industry_code]
        ranks.append(
            IndustryRank(
                industry_code=industry_code,
                industry_name=industry_name,
                first_limit_count=first_limit_count,
                shenzhen_constituent_count=shenzhen_count,
                ratio=ratio,
            )
        )

    ranks.sort(key=lambda item: (-item.first_limit_count, -item.ratio, item.industry_name))
    return tuple(ranks)


def select_picks(candidates: Sequence[StockDay], limit: int = 3) -> tuple[Pick, ...]:
    eligible: list[tuple[float, str, StockDay]] = []
    for day in candidates:
        if not _is_eligible_quote(day):
            continue
        assert day.close is not None and day.preclose is not None and day.limit_price is not None
        if _reached_limit(day.close, day.limit_price):
            continue
        gain = _gain(day.close, day.preclose)
        if gain <= 0.05:
            continue
        eligible.append((gain, day.code, day))

    eligible.sort(key=lambda item: (-item[0], item[1]))
    picks: list[Pick] = []
    for index, (gain, _code, day) in enumerate(eligible[:limit], start=1):
        assert day.close is not None
        picks.append(
            Pick(
                code=day.code,
                name=day.name,
                close=day.close,
                gain=gain,
                rank=index,
            )
        )
    return tuple(picks)


def build_screen(
    today: Sequence[StockDay],
    previous: Sequence[StockDay],
    memberships: Sequence[IndustryMembership],
    trade_date: date,
) -> ScreenResult:
    first_limits = find_first_limits(today, previous)
    ranks = rank_industries(first_limits, memberships, trade_date)
    rank_by_code = {item.industry_code: item for item in ranks}

    first_limit_pairs: list[tuple[FirstLimit, IndustryRank]] = []
    first_by_code = {item.code: item for item in first_limits}
    current = [m for m in memberships if _is_current_membership(m, trade_date)]
    for membership in current:
        stock = first_by_code.get(membership.code)
        industry = rank_by_code.get(membership.industry_code)
        if stock is None or industry is None:
            continue
        first_limit_pairs.append((stock, industry))

    winner = ranks[0] if ranks else None
    picks: tuple[Pick, ...] = ()
    if winner is not None:
        winner_codes = {
            m.code
            for m in current
            if m.industry_code == winner.industry_code
        }
        candidates = [day for day in today if day.code in winner_codes]
        picks = select_picks(candidates)

    status = "succeeded" if len(picks) >= 2 else "incomplete"
    return ScreenResult(
        winner=winner,
        first_limits=tuple(first_limit_pairs),
        picks=picks,
        status=status,
    )
