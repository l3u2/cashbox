"""Unit tests for DingTalk keyword messages and retry."""

from __future__ import annotations

from datetime import date

import pytest

from amazingdata_service.application.limit_up_screen import (
    FirstLimit,
    IndustryRank,
    Pick,
    ScreenResult,
)
from amazingdata_service.notify.dingtalk import DingTalkNotifier, format_screen_message
from amazingdata_service.storage.duckdb import ScreenRunStatus


def test_format_includes_keyword_and_omits_skipped() -> None:
    industry = IndustryRank("I001", "电池", 1, 10, 0.1)
    result = ScreenResult(
        winner=industry,
        first_limits=((FirstLimit("000001.SZ", 11.0, 11.0, 0.1), industry),),
        picks=(Pick("000002.SZ", "二号", 10.6, 0.06, 1),),
        status="succeeded",
    )

    text = format_screen_message(date(2026, 9, 30), ScreenRunStatus.SUCCEEDED, result)

    assert text is not None
    assert text.startswith("【首板策略】2026-09-30")
    assert "电池" in text
    assert "000001.SZ" in text
    assert "000002.SZ" in text
    assert format_screen_message(date(2026, 9, 30), ScreenRunStatus.SKIPPED, None) is None


def test_notifier_retries_three_times_then_raises() -> None:
    attempts = 0

    def transport(_url: str, _text: str) -> None:
        nonlocal attempts
        attempts += 1
        raise TimeoutError("timed out")

    notifier = DingTalkNotifier("https://oapi.dingtalk.com/robot/send", transport=transport)

    with pytest.raises(TimeoutError):
        notifier.send("首板策略测试")

    assert attempts == 3


def test_empty_webhook_does_not_call_transport() -> None:
    def transport(_url: str, _text: str) -> None:
        raise AssertionError("disabled notifier must not send")

    DingTalkNotifier("  ", transport=transport).send("首板策略测试")
