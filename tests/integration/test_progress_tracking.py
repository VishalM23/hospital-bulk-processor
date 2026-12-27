import asyncio
import json
from uuid import uuid4

import httpx
import respx
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from tests.conftest import UPSTREAM_URL


@respx.mock
async def test_async_mode_and_polling_and_list(api_client: httpx.AsyncClient) -> None:
    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(
        side_effect=lambda req: httpx.Response(
            200,
            json={
                "id": 701,
                "name": json.loads(req.content)["name"],
                "address": json.loads(req.content)["address"],
                "phone": None,
                "creation_batch_id": json.loads(req.content)["creation_batch_id"],
                "active": False,
            },
        )
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    csv_bytes = b"name,address\nAsync One,1 St\nAsync Two,2 St\n"
    resp = await api_client.post(
        "/hospitals/bulk?async_mode=true",
        files={"file": ("async.csv", csv_bytes, "text/csv")},
    )
    assert resp.status_code == 202
    accepted = resp.json()
    batch_id = accepted["batch_id"]
    assert accepted["status_url"] == f"/hospitals/bulk/{batch_id}"

    # Poll until terminal state
    final_body = None
    for _ in range(30):
        poll = await api_client.get(f"/hospitals/bulk/{batch_id}")
        assert poll.status_code == 200
        final_body = poll.json()
        if final_body["status"] == "completed":
            break
        await asyncio.sleep(0.02)

    assert final_body is not None
    assert final_body["status"] == "completed"
    assert final_body["batch_activated"] is True

    list_resp = await api_client.get("/hospitals/bulk")
    assert list_resp.status_code == 200
    assert any(item["batch_id"] == batch_id for item in list_resp.json())


@respx.mock
def test_websocket_progress_stream_and_unknown_batch(test_settings: Settings) -> None:
    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(
        side_effect=lambda req: httpx.Response(
            200,
            json={
                "id": 801,
                "name": json.loads(req.content)["name"],
                "address": json.loads(req.content)["address"],
                "phone": None,
                "creation_batch_id": json.loads(req.content)["creation_batch_id"],
                "active": False,
            },
        )
    )
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 1, "message": "Activated 1"})
    )

    app = create_app(test_settings)
    with TestClient(app) as client:
        # Unknown batch gets error + close 4404
        with client.websocket_connect(f"/hospitals/bulk/{uuid4()}/ws") as ws:
            msg = ws.receive_json()
            assert msg["event_type"] == "error"

        # Completed batch sends snapshot and closes cleanly
        resp = client.post(
            "/hospitals/bulk",
            files={"file": ("ws.csv", b"name,address\nWS Hospital,1 St\n", "text/csv")},
        )
        assert resp.status_code == 200
        batch_id = resp.json()["batch_id"]

        with client.websocket_connect(f"/hospitals/bulk/{batch_id}/ws") as ws:
            snapshot = ws.receive_json()
            assert snapshot["event_type"] == "snapshot"
            assert snapshot["status"] == "completed"
            assert snapshot["batch_activated"] is True


@respx.mock
def test_websocket_streams_live_incremental_events(test_settings: Settings) -> None:
    async def delayed_create(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.05)
        data = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "id": 901,
                "name": data["name"],
                "address": data["address"],
                "phone": None,
                "creation_batch_id": data["creation_batch_id"],
                "active": False,
            },
        )

    respx.post(f"{UPSTREAM_URL}/hospitals/").mock(side_effect=delayed_create)
    respx.patch(url__regex=rf"{UPSTREAM_URL}/hospitals/batch/.+/activate").mock(
        return_value=httpx.Response(200, json={"activated_count": 2, "message": "Activated 2"})
    )

    app = create_app(test_settings)
    with TestClient(app) as client:
        resp = client.post(
            "/hospitals/bulk?async_mode=true",
            files={"file": ("live.csv", b"name,address\nLive 1,1 St\nLive 2,2 St\n", "text/csv")},
        )
        assert resp.status_code == 202
        batch_id = resp.json()["batch_id"]

        events: list[str] = []
        with client.websocket_connect(f"/hospitals/bulk/{batch_id}/ws") as ws:
            while True:
                msg = ws.receive_json()
                events.append(msg["event_type"])
                if msg["event_type"] == "batch_completed":
                    break

        assert events[0] == "snapshot"
        assert "row_created" in events
        assert "batch_activating" in events
        assert events[-1] == "batch_completed"
