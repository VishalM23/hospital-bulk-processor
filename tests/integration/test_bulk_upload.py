import json

import httpx
import respx

from tests.conftest import UPSTREAM_URL


@respx.mock
async def test_health_endpoints(api_client: httpx.AsyncClient) -> None:
    resp = await api_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

    respx.get(f"{UPSTREAM_URL}/").mock(return_value=httpx.Response(200, json={"status": "OK"}))
    resp_up = await api_client.get("/health?check_upstream=true")
    assert resp_up.status_code == 200
    assert resp_up.json()["upstream_healthy"] is True

    respx.get(f"{UPSTREAM_URL}/").mock(return_value=httpx.Response(503))
    resp_down = await api_client.get("/health?check_upstream=true")
    assert resp_down.status_code == 503
    assert resp_down.json()["upstream_healthy"] is False


async def test_validate_csv_endpoint(api_client: httpx.AsyncClient) -> None:
    valid_csv = b"name,address,phone\nGeneral Hospital,123 Main St,555-0100\n"
    resp = await api_client.post(
        "/hospitals/bulk/validate",
        files={"file": ("hospitals.csv", valid_csv, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["valid"] is True
    assert body["total_hospitals"] == 1
    assert body["errors"] == []

    bad_csv = b"name,address\n,123 Main St\n"
    resp_bad = await api_client.post(
        "/hospitals/bulk/validate",
        files={"file": ("bad.csv", bad_csv, "text/csv")},
    )
    assert resp_bad.status_code == 200
    assert resp_bad.json()["valid"] is False
    assert resp_bad.json()["errors"][0]["field"] == "name"


@respx.mock
async def test_bulk_upload_20_hospitals_happy_path(api_client: httpx.AsyncClient) -> None:
    next_id = 100

    def handle_create(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        next_id += 1
        data = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "id": next_id,
                "name": data["name"],
                "address": data["address"],
                "phone": data.get("phone"),
                "creation_batch_id": data["creation_batch_id"],
                "active": False,
            },
        )

    create_route = respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    activate_route = respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 20, "message": "Activated 20"})
    )

    lines = ["name,address,phone"] + [
        f"Hospital {i},{i} Main St,555-01{i:02d}" for i in range(1, 21)
    ]
    csv_bytes = "\n".join(lines).encode("utf-8")

    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("hospitals.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "completed"
    assert body["total_hospitals"] == 20
    assert body["processed_hospitals"] == 20
    assert body["failed_hospitals"] == 0
    assert body["batch_activated"] is True
    assert len(body["hospitals"]) == 20
    assert all(h["status"] == "created_and_activated" for h in body["hospitals"])
    assert create_route.call_count == 20
    assert activate_route.call_count == 1


@respx.mock
async def test_bulk_upload_invalid_csv_makes_zero_upstream_calls(
    api_client: httpx.AsyncClient,
) -> None:
    create_route = respx.post(f"{UPSTREAM_URL}/hospitals/").mock(return_value=httpx.Response(200))
    lines = ["name,address"] + [f"H{i},{i} St" for i in range(1, 22)]
    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("too_many.csv", "\n".join(lines).encode("utf-8"), "text/csv")},
    )
    assert resp.status_code == 400
    assert create_route.call_count == 0


@respx.mock
async def test_ambiguous_timeout_reconciles_without_duplicate_post(
    api_client: httpx.AsyncClient,
) -> None:
    created_upstream: list[dict] = []
    call_count = 0

    def handle_create(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        data = json.loads(request.content)
        record = {
            "id": 500 + call_count,
            "name": data["name"],
            "address": data["address"],
            "phone": data.get("phone"),
            "creation_batch_id": data["creation_batch_id"],
            "active": False,
        }
        created_upstream.append(record)
        if data["name"] == "Timeout Hospital":
            # Simulate server committing the row, then response timing out before client reads it.
            raise httpx.ReadTimeout("read timed out")
        return httpx.Response(200, json=record)

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    respx.get(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        side_effect=lambda _req: httpx.Response(200, json=created_upstream)
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    csv_bytes = (
        b"name,address,phone\n"
        b"Normal Hospital,1 Main St,555-0001\n"
        b"Timeout Hospital,2 Main St,555-0002\n"
    )
    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("timeout.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "completed"
    assert body["batch_activated"] is True
    assert body["processed_hospitals"] == 2
    # Crucially, only 2 POSTs were ever made — reconciliation recovered
    # Timeout Hospital without duplicating it.
    assert call_count == 2


@respx.mock
async def test_bounded_concurrency_respects_semaphore_limit() -> None:
    import asyncio

    from app.config import Settings
    from app.main import create_app

    in_flight = 0
    peak_in_flight = 0
    next_id = 900

    async def slow_create(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak_in_flight, next_id
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        try:
            await asyncio.sleep(0.02)
            next_id += 1
            data = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "id": next_id,
                    "name": data["name"],
                    "address": data["address"],
                    "phone": data.get("phone"),
                    "creation_batch_id": data["creation_batch_id"],
                    "active": False,
                },
            )
        finally:
            in_flight -= 1

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=slow_create)
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 12, "message": "Activated 12"})
    )

    cfg = Settings(
        upstream_base_url=UPSTREAM_URL,
        upstream_max_concurrency=3,
        global_max_concurrency=10,
        upstream_retry_base_delay_seconds=0.0,
    )
    upstream_http = httpx.AsyncClient(base_url=UPSTREAM_URL)
    app = create_app(cfg, http_client=upstream_http)
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as cli:
                lines = ["name,address"] + [f"Conc {i},{i} St" for i in range(1, 13)]
                resp = await cli.post(
                    "/hospitals/bulk",
                    files={"file": ("conc.csv", "\n".join(lines).encode("utf-8"), "text/csv")},
                )
                assert resp.status_code == 200
                assert resp.json()["processed_hospitals"] == 12
                assert 1 < peak_in_flight <= 3
    finally:
        await upstream_http.aclose()


@respx.mock
async def test_duplicate_sibling_ambiguous_timeout_reconciles_distinct_ids(
    api_client: httpx.AsyncClient,
) -> None:
    import asyncio

    created_upstream: list[dict] = []
    post_calls = 0

    async def handle_create(request: httpx.Request) -> httpx.Response:
        nonlocal post_calls
        post_calls += 1
        call_num = post_calls
        data = json.loads(request.content)
        rec = {
            "id": 600 + call_num,
            "name": data["name"],
            "address": data["address"],
            "phone": data.get("phone"),
            "creation_batch_id": data["creation_batch_id"],
            "active": False,
        }
        created_upstream.append(rec)
        if call_num == 1:
            # Sibling 1 stays in-flight slightly longer while sibling 2 hits ReadTimeout.
            await asyncio.sleep(0.03)
            return httpx.Response(200, json=rec)
        raise httpx.ReadTimeout("timed out after commit")

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    respx.get(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        side_effect=lambda _req: httpx.Response(200, json=created_upstream)
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    csv_bytes = (
        b"name,address,phone\n"
        b"Twin Hospital,100 Twin St,555-0000\n"
        b"Twin Hospital,100 Twin St,555-0000\n"
    )
    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("twins.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "completed"
    assert body["batch_activated"] is True
    assert post_calls == 2
    ids = {h["hospital_id"] for h in body["hospitals"]}
    assert ids == {601, 602}


async def test_payload_too_large_413_and_request_id_and_cors() -> None:
    from app.config import Settings
    from app.main import create_app

    cfg = Settings(upstream_base_url=UPSTREAM_URL, max_csv_size_bytes=1024)
    upstream_http = httpx.AsyncClient(base_url=UPSTREAM_URL)
    app = create_app(cfg, http_client=upstream_http)
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as cli:
                big_csv = b"name,address\n" + (b"Hospital,123 Main St\n" * 100)
                r1 = await cli.post(
                    "/hospitals/bulk",
                    files={"file": ("big.csv", big_csv, "text/csv")},
                    headers={"X-Request-ID": "req-123", "Origin": "https://example.com"},
                )
                assert r1.status_code == 413
                assert r1.headers["x-request-id"] == "req-123"
                assert r1.headers["access-control-allow-origin"] == "*"

                r2 = await cli.post(
                    "/hospitals/bulk/validate",
                    files={"file": ("big.csv", big_csv, "text/csv")},
                )
                assert r2.status_code == 413
    finally:
        await upstream_http.aclose()
