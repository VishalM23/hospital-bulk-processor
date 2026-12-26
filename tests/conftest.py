from collections.abc import AsyncIterator

import httpx
import pytest

from app.config import Settings
from app.main import create_app

UPSTREAM_URL = "https://hospital-directory.test"


@pytest.fixture
def test_settings() -> Settings:
    return Settings(
        upstream_base_url=UPSTREAM_URL,
        upstream_max_concurrency=5,
        global_max_concurrency=10,
        upstream_max_retries=3,
        upstream_retry_base_delay_seconds=0.0,
        max_hospitals_per_batch=20,
        max_csv_size_bytes=1_048_576,
    )


@pytest.fixture
async def api_client(test_settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    upstream_http = httpx.AsyncClient(base_url=UPSTREAM_URL)
    app = create_app(test_settings, http_client=upstream_http)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client
    await upstream_http.aclose()
