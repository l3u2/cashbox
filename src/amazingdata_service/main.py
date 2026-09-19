from fastapi import FastAPI

from amazingdata_service.api.health import router as health_router
from amazingdata_service.core.config import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create the HTTP application without constructing the SDK."""

    app = FastAPI()
    app.state.settings = settings or Settings()
    app.include_router(health_router)
    return app
