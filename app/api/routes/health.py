from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse

from app.api.deps import get_app_settings, get_hospital_client
from app.api.schemas import HealthResponse
from app.clients.hospital_api import HospitalDirectoryClient
from app.config import Settings

router = APIRouter(tags=["Health"])


@router.get("/health", response_model=HealthResponse)
async def health_check(
    check_upstream: bool = Query(
        default=False,
        description="When true, also probes the upstream Hospital Directory API health endpoint.",
    ),
    settings: Settings = Depends(get_app_settings),
    client: HospitalDirectoryClient = Depends(get_hospital_client),
) -> HealthResponse | JSONResponse:
    upstream_ok: bool | None = None
    if check_upstream:
        upstream_ok = await client.health_check()

    payload = HealthResponse(
        status="ok" if upstream_ok is not False else "degraded",
        service=settings.app_name,
        version=settings.app_version,
        upstream_healthy=upstream_ok,
    )
    if upstream_ok is False:
        return JSONResponse(status_code=503, content=payload.model_dump())
    return payload
