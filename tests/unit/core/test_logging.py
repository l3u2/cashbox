"""Tests for safe application logging."""

from __future__ import annotations

import logging


def test_log_filter_redacts_all_configured_secrets(caplog) -> None:
    from amazingdata_service.core.logging import configured_logger

    logger = configured_logger(
        secrets=["account-value", "password-value", "private-host"],
        logger=logging.getLogger("amazingdata_service.test_redaction"),
    )
    logger.error("account-value password-value private-host")

    assert "account-value" not in caplog.text
    assert "password-value" not in caplog.text
    assert "private-host" not in caplog.text
    assert caplog.text.count("[REDACTED]") == 3


def test_log_filter_redacts_exception_text(caplog) -> None:
    from amazingdata_service.core.logging import configured_logger

    logger = configured_logger(
        secrets=["password-value"],
        logger=logging.getLogger("amazingdata_service.test_exception_redaction"),
    )
    try:
        raise RuntimeError("password-value")
    except RuntimeError:
        logger.exception("SDK request failed")

    assert "password-value" not in caplog.text
    assert "[REDACTED]" in caplog.text


def test_configured_logger_installs_redaction_on_ancestor_handlers() -> None:
    from amazingdata_service.core.logging import SecretRedactionFilter, configured_logger

    ancestor = logging.getLogger("amazingdata_service.test_ancestor")
    handler = logging.NullHandler()
    ancestor.addHandler(handler)
    try:
        configured_logger(
            secrets=["password-value"],
            logger=logging.getLogger("amazingdata_service.test_ancestor.child"),
        )

        assert any(isinstance(log_filter, SecretRedactionFilter) for log_filter in handler.filters)
    finally:
        ancestor.removeHandler(handler)
