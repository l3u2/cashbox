"""Logging helpers that protect SDK credentials and endpoint details."""

from __future__ import annotations

import logging
import traceback
from collections.abc import Iterable


class SecretRedactionFilter(logging.Filter):
    """Replace configured secret values in messages and exception output."""

    def __init__(self, secrets: Iterable[str]) -> None:
        super().__init__()
        self._secrets = tuple(sorted({secret for secret in secrets if secret}, key=len, reverse=True))

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = self._redact(record.getMessage())
        record.args = ()

        if record.exc_info:
            record.exc_text = self._redact("".join(traceback.format_exception(*record.exc_info)))
            record.exc_info = None
        elif record.exc_text:
            record.exc_text = self._redact(record.exc_text)
        return True

    def _redact(self, value: str) -> str:
        for secret in self._secrets:
            value = value.replace(secret, "[REDACTED]")
        return value


def configured_logger(*, secrets: Iterable[str], logger: logging.Logger | None = None) -> logging.Logger:
    """Return a logger whose direct and propagating handlers redact supplied secrets."""

    configured = logger or logging.getLogger("amazingdata_service")
    redaction_filter = SecretRedactionFilter(secrets)
    configured.addFilter(redaction_filter)

    handlers: list[logging.Handler] = []
    current: logging.Logger | None = configured
    while current is not None:
        handlers.extend(current.handlers)
        if not current.propagate:
            break
        current = current.parent
    for handler in handlers:
        handler.addFilter(redaction_filter)
    return configured
