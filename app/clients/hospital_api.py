import asyncio
import logging
import random
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx

from app.domain.exceptions import UpstreamAPIError

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 502, 503, 504})


@dataclass(frozen=True)
class UpstreamHospital:
    id: int
    name: str
    address: str
    phone: str | None
    creation_batch_id: str | None
    active: bool
    created_at: str | None = None

    def fingerprint(self) -> tuple[str, str, str | None]:
        normalized_phone = self.phone.strip() if isinstance(self.phone, str) else None
        if normalized_phone == "":
            normalized_phone = None
        return (self.name.strip(), self.address.strip(), normalized_phone)


@dataclass(frozen=True)
class ActivationResult:
    activated_count: int | None
    message: str | None
    raw: dict[str, Any]


@dataclass(frozen=True)
class DeletionResult:
    deleted_count: int | None
    message: str | None
    raw: dict[str, Any]


def _extract_error_message(response: httpx.Response) -> str:
    try:
        data = response.json()
        if isinstance(data, dict) and "detail" in data:
            return str(data["detail"])
    except ValueError:
        pass
    text = response.text.strip()
    return text[:300] if text else f"HTTP {response.status_code}"


def _parse_hospital(payload: dict[str, Any]) -> UpstreamHospital:
    return UpstreamHospital(
        id=int(payload["id"]),
        name=str(payload["name"]),
        address=str(payload["address"]),
        phone=payload.get("phone"),
        creation_batch_id=payload.get("creation_batch_id"),
        active=bool(payload.get("active", False)),
        created_at=payload.get("created_at"),
    )


class HospitalDirectoryClient:
    """Async client for the upstream Hospital Directory API."""

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        *,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
    ) -> None:
        self._client = http_client
        self._max_retries = max_retries
        self._retry_base_delay = retry_base_delay

    def _backoff_seconds(self, attempt: int) -> float:
        if self._retry_base_delay <= 0:
            return 0.0
        base = self._retry_base_delay * (2 ** (attempt - 1))
        jitter = random.uniform(0.0, base * 0.25)
        return base + jitter

    async def health_check(self) -> bool:
        try:
            response = await self._client.get("/")
            return 200 <= response.status_code < 300
        except httpx.HTTPError:
            return False

    async def create_hospital(
        self,
        *,
        name: str,
        address: str,
        phone: str | None,
        batch_id: UUID,
    ) -> UpstreamHospital:
        """Create a single hospital record tagged with creation_batch_id.

        Raises UpstreamAPIError with `retryable` and `ambiguous` metadata so the
        caller can decide whether to retry directly or reconcile first.
        """
        payload: dict[str, Any] = {
            "name": name,
            "address": address,
            "phone": phone,
            "creation_batch_id": str(batch_id),
        }

        try:
            response = await self._client.post("/hospitals/", json=payload)
        except (
            httpx.ConnectTimeout,
            httpx.ConnectError,
            httpx.PoolTimeout,
            httpx.WriteTimeout,
        ) as exc:
            raise UpstreamAPIError(
                f"Connection error while creating hospital: {exc}",
                retryable=True,
                ambiguous=False,
            ) from exc
        except (httpx.ReadTimeout, httpx.RemoteProtocolError, httpx.ReadError) as exc:
            raise UpstreamAPIError(
                f"Ambiguous timeout/read error while creating hospital: {exc}",
                retryable=True,
                ambiguous=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise UpstreamAPIError(
                f"HTTP client error while creating hospital: {exc}",
                retryable=True,
                ambiguous=True,
            ) from exc

        if 200 <= response.status_code < 300:
            try:
                return _parse_hospital(response.json())
            except (ValueError, KeyError, TypeError) as exc:
                raise UpstreamAPIError(
                    f"Malformed response body from upstream create: {exc}",
                    status_code=response.status_code,
                    retryable=False,
                    ambiguous=True,
                ) from exc

        detail = _extract_error_message(response)
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise UpstreamAPIError(
                f"Upstream transient error ({response.status_code}): {detail}",
                status_code=response.status_code,
                retryable=True,
                ambiguous=False,
            )
        if response.status_code >= 500:
            raise UpstreamAPIError(
                f"Upstream server error ({response.status_code}): {detail}",
                status_code=response.status_code,
                retryable=True,
                ambiguous=True,
            )
        raise UpstreamAPIError(
            f"Upstream rejected hospital ({response.status_code}): {detail}",
            status_code=response.status_code,
            retryable=False,
            ambiguous=False,
        )

    async def get_batch_hospitals(self, batch_id: UUID) -> list[UpstreamHospital]:
        """Fetch all hospitals for a batch ID; treats upstream 404 as an empty list."""
        last_error: UpstreamAPIError | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                response = await self._client.get(f"/hospitals/batch/{batch_id}")
                if response.status_code == 404:
                    return []
                if 200 <= response.status_code < 300:
                    items = response.json()
                    if not isinstance(items, list):
                        return []
                    return [_parse_hospital(item) for item in items]
                detail = _extract_error_message(response)
                retryable = (
                    response.status_code in RETRYABLE_STATUS_CODES or response.status_code >= 500
                )
                last_error = UpstreamAPIError(
                    f"Failed to fetch batch {batch_id} ({response.status_code}): {detail}",
                    status_code=response.status_code,
                    retryable=retryable,
                )
            except httpx.HTTPError as exc:
                last_error = UpstreamAPIError(
                    f"Network error fetching batch {batch_id}: {exc}",
                    retryable=True,
                )

            if not last_error.retryable or attempt >= self._max_retries:
                raise last_error
            await asyncio.sleep(self._backoff_seconds(attempt))

        assert last_error is not None
        raise last_error

    async def activate_batch(self, batch_id: UUID) -> ActivationResult:
        """Activate all hospitals in a batch via PATCH /hospitals/batch/{batch_id}/activate."""
        last_error: UpstreamAPIError | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                response = await self._client.patch(f"/hospitals/batch/{batch_id}/activate")
                if 200 <= response.status_code < 300:
                    raw = response.json() if response.content else {}
                    if not isinstance(raw, dict):
                        raw = {"raw": raw}
                    return ActivationResult(
                        activated_count=raw.get("activated_count"),
                        message=raw.get("message"),
                        raw=raw,
                    )
                detail = _extract_error_message(response)
                retryable = (
                    response.status_code in RETRYABLE_STATUS_CODES or response.status_code >= 500
                )
                last_error = UpstreamAPIError(
                    f"Failed to activate batch {batch_id} ({response.status_code}): {detail}",
                    status_code=response.status_code,
                    retryable=retryable,
                )
            except httpx.HTTPError as exc:
                last_error = UpstreamAPIError(
                    f"Network error activating batch {batch_id}: {exc}",
                    retryable=True,
                )

            if not last_error.retryable or attempt >= self._max_retries:
                raise last_error
            await asyncio.sleep(self._backoff_seconds(attempt))

        assert last_error is not None
        raise last_error

    async def delete_batch(self, batch_id: UUID) -> DeletionResult:
        """Delete all hospitals in a batch via DELETE /hospitals/batch/{batch_id}.

        Treats 404 as idempotent success (nothing left to delete).
        """
        last_error: UpstreamAPIError | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                response = await self._client.delete(f"/hospitals/batch/{batch_id}")
                if response.status_code == 404:
                    return DeletionResult(
                        deleted_count=0,
                        message="No hospitals found for batch (already clean)",
                        raw={},
                    )
                if 200 <= response.status_code < 300:
                    raw = response.json() if response.content else {}
                    if not isinstance(raw, dict):
                        raw = {"raw": raw}
                    return DeletionResult(
                        deleted_count=raw.get("deleted_count"),
                        message=raw.get("message"),
                        raw=raw,
                    )
                detail = _extract_error_message(response)
                retryable = (
                    response.status_code in RETRYABLE_STATUS_CODES or response.status_code >= 500
                )
                last_error = UpstreamAPIError(
                    f"Failed to delete batch {batch_id} ({response.status_code}): {detail}",
                    status_code=response.status_code,
                    retryable=retryable,
                )
            except httpx.HTTPError as exc:
                last_error = UpstreamAPIError(
                    f"Network error deleting batch {batch_id}: {exc}",
                    retryable=True,
                )

            if not last_error.retryable or attempt >= self._max_retries:
                raise last_error
            await asyncio.sleep(self._backoff_seconds(attempt))

        assert last_error is not None
        raise last_error
