import json
from uuid import uuid4

import httpx
import respx

from tests.conftest import UPSTREAM_URL


@respx.mock
async def test_partial_failure_then_resume_succeeds(api_client: httpx.AsyncClient) -> None:
    fail_second = True
    created_upstream: list[dict] = []
    next_id = 200

    def handle_create(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        data = json.loads(request.content)
        if data["name"] == "Flaky Hospital" and fail_second:
            return httpx.Response(503, json={"detail": "Temporary outage"})
        next_id += 1
        rec = {
            "id": next_id,
            "name": data["name"],
            "address": data["address"],
            "phone": data.get("phone"),
            "creation_batch_id": data["creation_batch_id"],
            "active": False,
        }
        created_upstream.append(rec)
        return httpx.Response(200, json=rec)

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    respx.get(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        side_effect=lambda _req: httpx.Response(200, json=created_upstream)
    )
    activate_route = respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    csv_bytes = b"name,address\nGood Hospital,1 Main St\nFlaky Hospital,2 Main St\n"
    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("partial.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "partial_failure"
    assert body["processed_hospitals"] == 1
    assert body["failed_hospitals"] == 1
    assert body["batch_activated"] is False
    assert activate_route.call_count == 0

    batch_id = body["batch_id"]

    # Upstream recovers -> resume should only create Flaky Hospital and activate the batch.
    fail_second = False
    resume_resp = await api_client.post(f"/hospitals/bulk/{batch_id}/resume")
    assert resume_resp.status_code == 200
    resumed = resume_resp.json()
    assert resumed["status"] == "completed"
    assert resumed["processed_hospitals"] == 2
    assert resumed["failed_hospitals"] == 0
    assert resumed["batch_activated"] is True
    assert activate_route.call_count == 1
    assert len(created_upstream) == 2

    # Resuming an already completed batch returns 409 Conflict.
    conflict_resp = await api_client.post(f"/hospitals/bulk/{batch_id}/resume")
    assert conflict_resp.status_code == 409

    # Rolling back an already activated batch returns 409 Conflict.
    rb_conflict = await api_client.delete(f"/hospitals/bulk/{batch_id}")
    assert rb_conflict.status_code == 409


@respx.mock
async def test_activation_failure_then_resume_activates_without_recreating(
    api_client: httpx.AsyncClient,
) -> None:
    created_upstream: list[dict] = []
    create_route = respx.post(f"{UPSTREAM_URL}/hospitals/").mock(
        side_effect=lambda req: (
            created_upstream.append(
                {
                    "id": 301,
                    "name": json.loads(req.content)["name"],
                    "address": json.loads(req.content)["address"],
                    "phone": None,
                    "creation_batch_id": json.loads(req.content)["creation_batch_id"],
                    "active": False,
                }
            )
            or httpx.Response(200, json=created_upstream[-1])
        )
    )
    respx.get(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        side_effect=lambda _req: httpx.Response(200, json=created_upstream)
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(503),
            httpx.Response(503),
            httpx.Response(200, json={"activated_count": 1, "message": "Activated 1"}),
        ]
    )

    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("act_fail.csv", b"name,address\nSolo Hospital,1 Way\n", "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "activation_failed"
    assert body["batch_activated"] is False
    assert create_route.call_count == 1

    resume_resp = await api_client.post(f"/hospitals/bulk/{body['batch_id']}/resume")
    assert resume_resp.status_code == 200
    assert resume_resp.json()["status"] == "completed"
    assert resume_resp.json()["batch_activated"] is True
    # Zero additional POSTs during resume!
    assert create_route.call_count == 1


@respx.mock
async def test_rollback_on_failure_and_explicit_rollback(api_client: httpx.AsyncClient) -> None:
    def handle_create(request: httpx.Request) -> httpx.Response:
        data = json.loads(request.content)
        if data["name"] == "Bad Hospital":
            return httpx.Response(422, json={"detail": "Invalid"})
        return httpx.Response(
            200,
            json={
                "id": 401,
                "name": data["name"],
                "address": data["address"],
                "phone": None,
                "creation_batch_id": data["creation_batch_id"],
                "active": False,
            },
        )

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    delete_route = respx.delete(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        return_value=httpx.Response(200, json={"deleted_count": 1, "message": "Deleted 1"})
    )

    csv_bytes = b"name,address\nGood Hospital,1 Main St\nBad Hospital,2 Main St\n"

    # 1) Auto-rollback on failure
    resp = await api_client.post(
        "/hospitals/bulk?rollback_on_failure=true",
        files={"file": ("rb.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "rolled_back"
    assert body["rolled_back"] is True
    assert body["batch_activated"] is False
    assert delete_route.call_count == 1

    # 2) Explicit rollback via DELETE /hospitals/bulk/{batch_id}
    resp2 = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("rb2.csv", csv_bytes, "text/csv")},
    )
    batch_id = resp2.json()["batch_id"]
    assert resp2.json()["status"] == "partial_failure"

    del_resp = await api_client.delete(f"/hospitals/bulk/{batch_id}")
    assert del_resp.status_code == 200
    assert del_resp.json()["status"] == "rolled_back"
    assert del_resp.json()["deleted_count"] == 1

    # Unknown batch returns 404
    missing = await api_client.get(f"/hospitals/bulk/{uuid4()}")
    assert missing.status_code == 404


@respx.mock
async def test_concurrent_resume_requests_are_serialized_by_batch_lock(
    api_client: httpx.AsyncClient,
) -> None:
    import asyncio

    fail_second = True
    created_upstream: list[dict] = []
    next_id = 850

    async def handle_create(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        data = json.loads(request.content)
        if data["name"] == "Flaky" and fail_second:
            return httpx.Response(503, json={"detail": "down"})
        await asyncio.sleep(0.03)
        next_id += 1
        rec = {
            "id": next_id,
            "name": data["name"],
            "address": data["address"],
            "phone": None,
            "creation_batch_id": data["creation_batch_id"],
            "active": False,
        }
        created_upstream.append(rec)
        return httpx.Response(200, json=rec)

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=handle_create)
    respx.get(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+").mock(
        side_effect=lambda _req: httpx.Response(200, json=created_upstream)
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    resp = await api_client.post(
        "/hospitals/bulk",
        files={"file": ("race.csv", b"name,address\nGood,1 St\nFlaky,2 St\n", "text/csv")},
    )
    batch_id = resp.json()["batch_id"]
    assert resp.json()["status"] == "partial_failure"

    fail_second = False
    r1, r2 = await asyncio.gather(
        api_client.post(f"/hospitals/bulk/{batch_id}/resume"),
        api_client.post(f"/hospitals/bulk/{batch_id}/resume"),
    )
    assert sorted([r1.status_code, r2.status_code]) == [200, 409]
    assert len(created_upstream) == 2
