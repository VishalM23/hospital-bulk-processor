from uuid import uuid4

import httpx
import pytest
import respx

from app.clients.hospital_api import HospitalDirectoryClient
from app.domain.exceptions import UpstreamAPIError

BASE_URL = "https://hospital-directory.test"


@respx.mock
async def test_create_hospital_success_and_error_classification() -> None:
    batch_id = uuid4()
    respx.post(f"{BASE_URL}/hospitals/").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "id": 10,
                    "name": "General",
                    "address": "123 St",
                    "phone": None,
                    "creation_batch_id": str(batch_id),
                    "active": False,
                },
            ),
            httpx.Response(422, json={"detail": "Validation failed"}),
            httpx.Response(503, json={"detail": "Service unavailable"}),
            httpx.ReadTimeout("timed out reading response"),
            httpx.ConnectError("connection refused"),
        ]
    )

    async with httpx.AsyncClient(base_url=BASE_URL) as http_client:
        client = HospitalDirectoryClient(http_client, max_retries=3, retry_base_delay=0.0)

        h = await client.create_hospital(
            name="General", address="123 St", phone=None, batch_id=batch_id
        )
        assert h.id == 10
        assert h.active is False

        with pytest.raises(UpstreamAPIError) as e422:
            await client.create_hospital(name="Bad", address="X", phone=None, batch_id=batch_id)
        assert e422.value.retryable is False
        assert e422.value.ambiguous is False

        with pytest.raises(UpstreamAPIError) as e503:
            await client.create_hospital(name="Retry", address="X", phone=None, batch_id=batch_id)
        assert e503.value.retryable is True
        assert e503.value.ambiguous is False

        with pytest.raises(UpstreamAPIError) as eto:
            await client.create_hospital(name="Slow", address="X", phone=None, batch_id=batch_id)
        assert eto.value.retryable is True
        assert eto.value.ambiguous is True

        with pytest.raises(UpstreamAPIError) as econn:
            await client.create_hospital(name="Conn", address="X", phone=None, batch_id=batch_id)
        assert econn.value.retryable is True
        assert econn.value.ambiguous is False


@respx.mock
async def test_batch_get_activate_delete_behaviors() -> None:
    batch_id = uuid4()
    respx.get(f"{BASE_URL}/hospitals/batch/{batch_id}").mock(
        return_value=httpx.Response(404, json={"detail": "No hospitals found"})
    )
    respx.patch(f"{BASE_URL}/hospitals/batch/{batch_id}/activate").mock(
        side_effect=[
            httpx.Response(503, text="busy"),
            httpx.Response(200, json={"activated_count": 3, "message": "Activated 3"}),
        ]
    )
    respx.delete(f"{BASE_URL}/hospitals/batch/{batch_id}").mock(
        return_value=httpx.Response(404, json={"detail": "Not found"})
    )

    async with httpx.AsyncClient(base_url=BASE_URL) as http_client:
        client = HospitalDirectoryClient(http_client, max_retries=3, retry_base_delay=0.0)
        assert await client.get_batch_hospitals(batch_id) == []

        act = await client.activate_batch(batch_id)
        assert act.activated_count == 3

        deleted = await client.delete_batch(batch_id)
        assert deleted.deleted_count == 0
