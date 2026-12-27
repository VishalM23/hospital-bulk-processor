import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.routes.bulk import router as bulk_router
from app.api.routes.health import router as health_router
from app.clients.hospital_api import HospitalDirectoryClient
from app.config import Settings, get_settings
from app.domain.exceptions import AppError
from app.services.csv_validator import CSVValidator
from app.services.orchestrator import BatchOrchestrator
from app.storage.memory import InMemoryBatchStore


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )


def create_app(
    settings: Settings | None = None,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    cfg = settings or get_settings()
    _configure_logging(cfg.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        owns_client = http_client is None
        client = http_client or httpx.AsyncClient(
            base_url=cfg.upstream_base_url.rstrip("/"),
            timeout=httpx.Timeout(
                connect=cfg.upstream_connect_timeout_seconds,
                read=cfg.upstream_read_timeout_seconds,
                write=cfg.upstream_write_timeout_seconds,
                pool=cfg.upstream_pool_timeout_seconds,
            ),
            limits=httpx.Limits(
                max_connections=max(30, cfg.global_max_concurrency + 10),
                max_keepalive_connections=max(20, cfg.global_max_concurrency),
                keepalive_expiry=30.0,
            ),
        )

        store = InMemoryBatchStore(
            max_batches=cfg.max_stored_batches,
            ttl_seconds=cfg.batch_ttl_seconds,
        )
        hospital_client = HospitalDirectoryClient(
            client,
            max_retries=cfg.upstream_max_retries,
            retry_base_delay=cfg.upstream_retry_base_delay_seconds,
        )
        csv_validator = CSVValidator(
            max_hospitals=cfg.max_hospitals_per_batch,
            max_size_bytes=cfg.max_csv_size_bytes,
        )
        orchestrator = BatchOrchestrator(
            store=store,
            client=hospital_client,
            max_concurrency=cfg.upstream_max_concurrency,
            global_max_concurrency=cfg.global_max_concurrency,
            max_retries=cfg.upstream_max_retries,
            retry_base_delay=cfg.upstream_retry_base_delay_seconds,
        )

        app.state.settings = cfg
        app.state.store = store
        app.state.hospital_client = hospital_client
        app.state.csv_validator = csv_validator
        app.state.orchestrator = orchestrator

        try:
            yield
        finally:
            await orchestrator.shutdown()
            if owns_client:
                await client.aclose()

    app = FastAPI(
        title=cfg.app_name,
        version=cfg.app_version,
        description=(
            "Bulk CSV hospital upload, validation, bounded-concurrency creation, "
            "all-or-nothing batch activation, real-time progress tracking, resume, and rollback."
        ),
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_allow_origins,
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    req_logger = logging.getLogger("app.http")

    @app.middleware("http")
    async def request_id_and_timing_middleware(request: Request, call_next) -> Response:
        request_id = request.headers.get("X-Request-ID") or str(uuid4())
        t0 = time.perf_counter()
        response = await call_next(request)
        duration_ms = round((time.perf_counter() - t0) * 1000, 1)
        response.headers["X-Request-ID"] = request_id
        req_logger.info(
            "request_id=%s method=%s path=%s status=%s duration_ms=%.1f",
            request_id,
            request.method,
            request.url.path,
            response.status_code,
            duration_ms,
        )
        return response

    @app.exception_handler(AppError)
    async def handle_app_error(_request: Request, exc: AppError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.get("/", include_in_schema=False)
    async def root() -> dict[str, str]:
        return {
            "service": cfg.app_name,
            "version": cfg.app_version,
            "docs": "/docs",
            "health": "/health",
        }

    app.include_router(health_router)
    app.include_router(bulk_router)
    return app


app = create_app()
