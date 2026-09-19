"""Exchange wall-clock convention shared by SDK and transport contracts."""

from datetime import datetime
from zoneinfo import ZoneInfo

_EXCHANGE_TIMEZONE = ZoneInfo("Asia/Shanghai")


def exchange_local_datetime(value: datetime) -> datetime:
    """Keep naive exchange time; convert aware instants to naive Asia/Shanghai."""

    if value.tzinfo is not None:
        return value.astimezone(_EXCHANGE_TIMEZONE).replace(tzinfo=None)
    return value
