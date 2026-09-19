"""WebSocket transport for configured realtime market events."""

from __future__ import annotations

import asyncio
from datetime import UTC
from typing import Annotated

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from amazingdata_service.application.realtime import RealtimeClient, RealtimeHub
from amazingdata_service.core.config import RealtimeConfig
from amazingdata_service.sdk.ports import MarketEvent

router = APIRouter()
_CODE_PATTERN = r"^[0-9A-Z]{5,8}\.(SH|SZ|BJ|HK|CFFEX)$"
_FIRST_FRAME_TIMEOUT_SECONDS = 10


class SubscriptionRequest(BaseModel):
    """The first and only client-selected subset of the configured universe."""

    model_config = ConfigDict(extra="forbid")

    codes: list[Annotated[str, Field(pattern=_CODE_PATTERN)]] = Field(min_length=1)
    periods: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def reject_duplicates(self) -> SubscriptionRequest:
        """Reject ambiguous duplicate filters rather than normalizing client input."""

        if len(self.codes) != len(set(self.codes)) or len(self.periods) != len(set(self.periods)):
            raise ValueError("subscription values must not contain duplicates")
        return self


def _error(code: str, message: str) -> dict[str, dict[str, str]]:
    return {"error": {"code": code, "message": message}}


def _event_message(event: MarketEvent) -> dict[str, object]:
    timestamp = event.timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return {
        "type": event.type,
        "code": event.code,
        "period": event.period,
        "timestamp": timestamp,
        "data": dict(event.data),
    }


async def _send_error_and_close(websocket: WebSocket, code: str, message: str) -> None:
    await websocket.send_json(_error(code, message))
    await websocket.close(code=1008)


@router.websocket("/ws/v1/market")
async def market_events(websocket: WebSocket) -> None:
    """Stream only the configured code/period subset selected in the first client frame."""

    await websocket.accept()
    client: RealtimeClient | None = None
    try:
        try:
            frame = await asyncio.wait_for(
                websocket.receive_json(), timeout=_FIRST_FRAME_TIMEOUT_SECONDS
            )
            request = SubscriptionRequest.model_validate(frame)
        except TimeoutError:
            await _send_error_and_close(
                websocket, "subscription_timeout", "The subscription request timed out."
            )
            return
        except (ValidationError, ValueError):
            await _send_error_and_close(
                websocket, "validation_error", "The subscription request is invalid."
            )
            return

        config: RealtimeConfig = websocket.app.state.realtime_config
        if not set(request.codes).issubset(config.codes) or not set(request.periods).issubset(
            config.periods
        ):
            await _send_error_and_close(
                websocket,
                "subscription_not_configured",
                "The requested subscription is not configured.",
            )
            return

        hub: RealtimeHub = websocket.app.state.realtime_hub
        client = hub.register(set(request.codes), set(request.periods))
        while True:
            event = await client.queue.get()
            await websocket.send_json(_event_message(event))
    except WebSocketDisconnect:
        return
    finally:
        if client is not None:
            websocket.app.state.realtime_hub.unregister(client)
