"""Outbound DingTalk text messages for the daily first-limit screen."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import date

from amazingdata_service.application.limit_up_screen import ScreenResult
from amazingdata_service.storage.duckdb import ScreenRunStatus

_LOGGER = logging.getLogger(__name__)
_KEYWORD = "首板"
_TIMEOUT_SECONDS = 5.0
_ATTEMPTS = 3


class DingTalkNotifier:
    """Post one keyword-bearing text message to a DingTalk custom robot."""

    def __init__(
        self,
        webhook_url: str,
        *,
        transport: Callable[[str, str], None] | None = None,
        timeout_seconds: float = _TIMEOUT_SECONDS,
    ) -> None:
        self._webhook_url = webhook_url
        self._transport = transport or _post_text
        self._timeout_seconds = timeout_seconds

    @property
    def enabled(self) -> bool:
        return bool(self._webhook_url.strip())

    def send(self, text: str) -> None:
        """Deliver ``text``. Raise the last transport error after three attempts."""

        if not self.enabled:
            return
        last_error: Exception | None = None
        for _attempt in range(_ATTEMPTS):
            try:
                self._transport(self._webhook_url, text)
            except Exception as error:  # noqa: BLE001 - retry any transport failure, then surface it.
                last_error = error
                continue
            return
        assert last_error is not None
        raise last_error


def format_screen_message(
    trade_date: date,
    status: ScreenRunStatus,
    result: ScreenResult | None,
    *,
    updated: bool = False,
) -> str | None:
    """Build a keyword-bearing text, or ``None`` when the run should stay silent."""

    if status is ScreenRunStatus.SKIPPED:
        return None
    title = f"【{_KEYWORD}策略】{trade_date.isoformat()}"
    if updated:
        title += " 更新"
    if status is ScreenRunStatus.FAILED or result is None:
        return f"{title}\n筛选失败，请查看本机服务日志。\n不构成投资建议。"
    if status is ScreenRunStatus.INCOMPLETE:
        title += " 不完整"
    lines = [title]
    if result.winner is None:
        lines.append("行业：无")
    else:
        winner = result.winner
        ratio = f"{winner.ratio:.1%}"
        lines.append(
            f"行业：{winner.industry_name}（{winner.first_limit_count}/"
            f"{winner.shenzhen_constituent_count}，占比 {ratio}）"
        )
    if result.first_limits:
        stocks = "、".join(item.code for item, _industry in result.first_limits)
        lines.append(f"首板：{stocks}")
    else:
        lines.append("首板：无")
    if result.picks:
        lines.append("关注：")
        for pick in result.picks:
            name = pick.name or pick.code
            lines.append(f"{pick.rank}. {pick.code} {name}  收盘 {pick.close:.2f}  {pick.gain:+.1%}")
    else:
        lines.append("关注：无")
    lines.append("不构成投资建议。")
    return "\n".join(lines)


def _post_text(webhook_url: str, text: str) -> None:
    payload = json.dumps(
        {"msgtype": "text", "text": {"content": text}},
        ensure_ascii=False,
    ).encode("utf-8")
    request = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_SECONDS) as response:
            body = response.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as error:
        raise TimeoutError("DingTalk request failed") from error
    if '"errcode":0' not in body.replace(" ", ""):
        raise TimeoutError("DingTalk request failed")
    _LOGGER.info("dingtalk notification sent")
