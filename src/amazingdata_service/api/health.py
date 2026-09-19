from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from amazingdata_service.sdk.ports import GatewayStatus

router = APIRouter()


@router.get("/health/live")
def live() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/health/ready")
def ready(request: Request) -> JSONResponse:
    """Report SDK readiness without exposing configured endpoint values."""

    try:
        status: GatewayStatus = request.app.state.gateway.status()
    except Exception:  # noqa: BLE001 - readiness must remain safe if an adapter misbehaves.
        status = GatewayStatus(
            available=False,
            logged_in=False,
            endpoint_index=None,
            version=None,
            detail=None,
        )
    degraded = request.app.state.sdk_executor.degraded
    body = {
        "sdk_available": status.available,
        "sdk_logged_in": status.logged_in,
        "sdk_version": status.version,
        "endpoint_index": status.endpoint_index,
        "degraded": degraded,
        "duckdb": getattr(request.app.state, "duckdb_ready", False),
        "parquet": getattr(request.app.state, "parquet_ready", False),
    }
    storage_ready = getattr(request.app.state, "storage_ready", False)
    return JSONResponse(
        status_code=200 if status.logged_in and not degraded and storage_ready else 503,
        content=body,
    )
