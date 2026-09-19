"""WebSocket transport for configured realtime market events."""

from __future__ import annotations

import asyncio
import json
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


async def _receive_subscription_request(websocket: WebSocket) -> SubscriptionRequest:
    message = await asyncio.wait_for(websocket.receive(), timeout=_FIRST_FRAME_TIMEOUT_SECONDS)
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code", 1000))
    text = message.get("text") if message["type"] == "websocket.receive" else None
    if not isinstance(text, str):
        raise TypeError("subscription request must be a text JSON frame")
    frame = json.loads(text)
    if not isinstance(frame, dict):
        raise TypeError("subscription request must be a JSON object")
    return SubscriptionRequest.model_validate(frame)


async def _wait_for_event_or_disconnect(
    websocket: WebSocket, client: RealtimeClient, hub: RealtimeHub
) -> tuple[str, MarketEvent | None]:
    event_task = asyncio.create_task(client.queue.get())
    receive_task = asyncio.create_task(websocket.receive())
    failure_task = asyncio.create_task(hub.failure_event.wait())
    tasks = (event_task, receive_task, failure_task)
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if failure_task in done:
            return "failure", None
        if receive_task in done:
            message = receive_task.result()
            if message["type"] == "websocket.disconnect":
                return "disconnect", None
            return "invalid_frame", None
        return "event", event_task.result()
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _send_event_or_disconnect(
    websocket: WebSocket, event: MarketEvent, hub: RealtimeHub
) -> str:
    send_task = asyncio.create_task(websocket.send_json(_event_message(event)))
    receive_task = asyncio.create_task(websocket.receive())
    failure_task = asyncio.create_task(hub.failure_event.wait())
    tasks = (send_task, receive_task, failure_task)
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if failure_task in done:
            return "failure"
        if receive_task in done:
            message = receive_task.result()
            return "disconnect" if message["type"] == "websocket.disconnect" else "invalid_frame"
        send_task.result()
        return "sent"
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@router.websocket("/ws/v1/market")
async def market_events(websocket: WebSocket) -> None:
    """Stream only the configured code/period subset selected in the first client frame."""

    await websocket.accept()
    client: RealtimeClient | None = None
    try:
        try:
            request = await _receive_subscription_request(websocket)
        except TimeoutError:
            await _send_error_and_close(
                websocket, "subscription_timeout", "The subscription request timed out."
            )
            return
        except (TypeError, ValidationError, ValueError):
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
        if hub.failure is not None:
            await _send_error_and_close(websocket, "subscription_unavailable", hub.failure)
            return
        client = hub.register(set(request.codes), set(request.periods))
        while True:
            state, event = await _wait_for_event_or_disconnect(websocket, client, hub)
            if state == "disconnect":
                return
            if state == "failure":
                await _send_error_and_close(
                    websocket,
                    "subscription_unavailable",
                    hub.failure or "The market data subscription is unavailable.",
                )
                return
            if state == "invalid_frame":
                await _send_error_and_close(
                    websocket, "validation_error", "The subscription request is invalid."
                )
                return
            assert event is not None
            state = await _send_event_or_disconnect(websocket, event, hub)
            if state == "disconnect":
                return
            if state == "failure":
                await _send_error_and_close(
                    websocket,
                    "subscription_unavailable",
                    hub.failure or "The market data subscription is unavailable.",
                )
                return
            if state == "invalid_frame":
                await _send_error_and_close(
                    websocket, "validation_error", "The subscription request is invalid."
                )
                return
    except WebSocketDisconnect:
        return
    finally:
        if client is not None:
            websocket.app.state.realtime_hub.unregister(client)
