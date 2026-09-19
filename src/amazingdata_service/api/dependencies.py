"""FastAPI dependencies backed by application state."""

from fastapi import Request

from amazingdata_service.application.collection import CollectionService
from amazingdata_service.application.market import MarketService
from amazingdata_service.storage.duckdb import DuckDbRepository


class StorageUnavailableError(RuntimeError):
    """Raised when persistent K-line storage did not initialize successfully."""


def get_market_service(request: Request) -> MarketService:
    """Resolve the application service configured by the app factory."""

    return request.app.state.market_service


def get_collection_service(request: Request) -> CollectionService:
    """Resolve collection operations only while durable storage is healthy."""

    if not getattr(request.app.state, "storage_ready", False):
        raise StorageUnavailableError("Persistent K-line storage is unavailable")
    return request.app.state.collection_service


def get_duckdb_repository(request: Request) -> DuckDbRepository:
    """Resolve stored K-line reads only while durable storage is healthy."""

    if not getattr(request.app.state, "storage_ready", False):
        raise StorageUnavailableError("Persistent K-line storage is unavailable")
    return request.app.state.repository


def get_stored_query_max_rows(request: Request) -> int:
    """Read the server-owned stored-query cap from application settings."""

    return request.app.state.settings.max_stored_query_rows
