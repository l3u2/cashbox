"""FastAPI dependencies backed by application state."""

from fastapi import Request

from amazingdata_service.application.market import MarketService


def get_market_service(request: Request) -> MarketService:
    """Resolve the application service configured by the app factory."""

    return request.app.state.market_service
