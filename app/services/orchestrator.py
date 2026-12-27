import asyncio
import logging
import time
from collections import defaultdict
from typing import Any
from uuid import UUID, uuid4

from app.clients.hospital_api import HospitalDirectoryClient, UpstreamHospital
from app.clients.retry import compute_backoff_seconds
from app.domain.exceptions import (
    BatchNotFoundError,
    BatchStateConflictError,
    UpstreamAPIError,
)
from app.domain.models import (
    RESUMABLE_BATCH_STATUSES,
    ROLLBACKABLE_BATCH_STATUSES,
    BatchRecord,
    BatchStatus,
    HospitalRowState,
    ParsedHospitalRow,
    ProgressEvent,
    RowStatus,
)
from app.storage.base import BatchStore

logger = logging.getLogger(__name__)


class BatchOrchestrator:
    """Orchestrates concurrent hospital creation, reconciliation, activation, resume, & rollback."""

    def __init__(
        self,
        *,
        store: BatchStore,
        client: HospitalDirectoryClient,
        max_concurrency: int = 10,
        global_max_concurrency: int = 20,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
    ) -> None:
        self._store = store
        self._client = client
        self._max_concurrency = max_concurrency
        self._global_semaphore = asyncio.Semaphore(global_max_concurrency)
        self._max_retries = max_retries
        self._retry_base_delay = retry_base_delay
        self._background_tasks: set[asyncio.Task[Any]] = set()

    def _publish(
        self,
        batch: BatchRecord,
        event_type: str,
        latest_row: HospitalRowState | None = None,
    ) -> None:
        row_payload = None
        if latest_row is not None:
            row_payload = {
                "row": latest_row.row,
                "hospital_id": latest_row.hospital_id,
                "name": latest_row.name,
                "status": latest_row.status.value,
                "error": latest_row.error,
            }
        event = ProgressEvent(
            event_type=event_type,
            batch_id=str(batch.batch_id),
            status=batch.status.value,
            total_hospitals=batch.total_hospitals,
            processed_hospitals=batch.processed_hospitals,
            failed_hospitals=batch.failed_hospitals,
            batch_activated=batch.batch_activated,
            progress_percent=batch.progress_percent,
            processing_time_seconds=batch.processing_time_seconds,
            latest_row=row_payload,
        )
        self._store.publish(batch.batch_id, event)

    def create_batch(
        self,
        rows: list[ParsedHospitalRow],
        *,
        rollback_on_failure: bool = False,
    ) -> BatchRecord:
        batch_id = uuid4()
        row_states = [
            HospitalRowState(
                row=r.row,
                name=r.name,
                address=r.address,
                phone=r.phone,
            )
            for r in rows
        ]
        batch = BatchRecord(
            batch_id=batch_id,
            rows=row_states,
            status=BatchStatus.PENDING,
            rollback_on_failure=rollback_on_failure,
        )
        self._store.create(batch)
        return batch

    def get_batch(self, batch_id: UUID) -> BatchRecord:
        batch = self._store.get(batch_id)
        if batch is None:
            raise BatchNotFoundError(str(batch_id))
        return batch

    def list_batches(self, limit: int = 50) -> list[BatchRecord]:
        return self._store.list_recent(limit=limit)

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        self._background_tasks.add(task)

        def _on_done(t: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(t)
            if not t.cancelled() and (exc := t.exception()) is not None:
                logger.exception("Unhandled error in background batch task", exc_info=exc)

        task.add_done_callback(_on_done)

    async def shutdown(self) -> None:
        if not self._background_tasks:
            return
        for task in list(self._background_tasks):
            task.cancel()
        await asyncio.gather(*self._background_tasks, return_exceptions=True)
        self._background_tasks.clear()

    def start_batch_async(self, batch_id: UUID) -> None:
        batch = self.get_batch(batch_id)
        batch.status = BatchStatus.PROCESSING
        self._store.update(batch)
        self._publish(batch, "batch_started")
        task = asyncio.create_task(self.process_batch(batch_id))
        self._track_task(task)

    async def process_batch(self, batch_id: UUID) -> BatchRecord:
        batch = self.get_batch(batch_id)
        lock = self._store.get_lock(batch_id)
        async with lock:
            return await self._run_batch_locked(batch, reconcile_first=False)

    async def resume_batch(self, batch_id: UUID, *, async_mode: bool = False) -> BatchRecord:
        batch = self.get_batch(batch_id)
        lock = self._store.get_lock(batch_id)

        if async_mode:
            async with lock:
                if batch.status not in RESUMABLE_BATCH_STATUSES:
                    raise BatchStateConflictError(
                        f"Batch '{batch_id}' is in status '{batch.status.value}' "
                        "and cannot be resumed"
                    )
                batch.status = BatchStatus.PROCESSING
                self._store.update(batch)
                self._publish(batch, "batch_resumed")
            task = asyncio.create_task(self._resume_background(batch_id))
            self._track_task(task)
            return batch

        async with lock:
            if batch.status not in RESUMABLE_BATCH_STATUSES:
                raise BatchStateConflictError(
                    f"Batch '{batch_id}' is in status '{batch.status.value}' and cannot be resumed"
                )
            return await self._run_batch_locked(batch, reconcile_first=True)

    async def _resume_background(self, batch_id: UUID) -> None:
        batch = self.get_batch(batch_id)
        lock = self._store.get_lock(batch_id)
        async with lock:
            await self._run_batch_locked(batch, reconcile_first=True)

    async def rollback_batch(self, batch_id: UUID) -> tuple[BatchRecord, int]:
        batch = self.get_batch(batch_id)
        lock = self._store.get_lock(batch_id)
        async with lock:
            if batch.status not in ROLLBACKABLE_BATCH_STATUSES:
                raise BatchStateConflictError(
                    f"Batch '{batch_id}' is in status '{batch.status.value}' "
                    "and cannot be rolled back"
                )
            result = await self._client.delete_batch(batch_id)
            for row in batch.rows:
                if row.status in {RowStatus.CREATED, RowStatus.CREATED_AND_ACTIVATED}:
                    row.status = RowStatus.ROLLED_BACK
            batch.rolled_back = True
            batch.batch_activated = False
            batch.status = BatchStatus.ROLLED_BACK
            self._store.update(batch)
            self._publish(batch, "batch_rolled_back")
            return batch, int(result.deleted_count or 0)

    def _has_inflight_duplicate_sibling(
        self, batch: BatchRecord, target_row: HospitalRowState
    ) -> bool:
        fp = target_row.fingerprint()
        return any(
            other is not target_row
            and other.status == RowStatus.CREATING
            and other.fingerprint() == fp
            for other in batch.rows
        )

    async def _reconcile_with_upstream(
        self,
        batch: BatchRecord,
        *,
        target_row: HospitalRowState | None = None,
    ) -> int:
        """Sync local row state with upstream records to prevent duplicate creations.

        When `target_row` is specified (mid-flight reconciliation), only that row is
        reconciled and only when no sibling row with the same fingerprint is in-flight.
        """
        if target_row is not None and self._has_inflight_duplicate_sibling(batch, target_row):
            return 0

        upstream_items = await self._client.get_batch_hospitals(batch.batch_id)
        if not upstream_items:
            return 0

        claimed_ids: set[int] = {r.hospital_id for r in batch.rows if r.hospital_id is not None}
        unclaimed_by_fp: dict[tuple[str, str, str | None], list[UpstreamHospital]] = defaultdict(
            list
        )
        for item in upstream_items:
            if item.id not in claimed_ids:
                unclaimed_by_fp[item.fingerprint()].append(item)

        rows_to_check = [target_row] if target_row is not None else batch.rows
        recovered = 0
        for row in rows_to_check:
            if row.hospital_id is not None:
                continue
            if target_row is None and row.status == RowStatus.CREATING:
                continue
            candidates = unclaimed_by_fp.get(row.fingerprint())
            if candidates:
                matched = candidates.pop(0)
                row.hospital_id = matched.id
                row.status = (
                    RowStatus.CREATED_AND_ACTIVATED if matched.active else RowStatus.CREATED
                )
                row.error = None
                claimed_ids.add(matched.id)
                recovered += 1
        return recovered

    async def _process_single_row(
        self,
        batch: BatchRecord,
        row: HospitalRowState,
        batch_semaphore: asyncio.Semaphore,
        reconcile_lock: asyncio.Lock,
        deferred_ambiguous: set[int],
    ) -> None:
        row.status = RowStatus.CREATING
        row.error = None

        for attempt in range(1, self._max_retries + 1):
            row.attempts += 1
            try:
                async with batch_semaphore, self._global_semaphore:
                    created = await self._client.create_hospital(
                        name=row.name,
                        address=row.address,
                        phone=row.phone,
                        batch_id=batch.batch_id,
                    )
                row.hospital_id = created.id
                row.status = RowStatus.CREATED
                row.error = None
                self._store.update(batch)
                self._publish(batch, "row_created", latest_row=row)
                return
            except UpstreamAPIError as exc:
                if exc.ambiguous:
                    async with reconcile_lock:
                        if self._has_inflight_duplicate_sibling(batch, row):
                            # Defer until in-flight duplicate siblings finish to avoid stealing IDs.
                            row.status = RowStatus.PENDING
                            row.error = exc.message
                            deferred_ambiguous.add(row.row)
                            return
                        if row.hospital_id is None:
                            try:
                                await self._reconcile_with_upstream(batch, target_row=row)
                            except UpstreamAPIError as rec_exc:
                                logger.warning(
                                    "Reconciliation failed for batch %s row %d: %s",
                                    batch.batch_id,
                                    row.row,
                                    rec_exc.message,
                                )
                    if row.hospital_id is not None:
                        self._store.update(batch)
                        self._publish(batch, "row_created", latest_row=row)
                        return

                if not exc.retryable or attempt >= self._max_retries:
                    row.status = RowStatus.FAILED
                    row.error = exc.message
                    self._store.update(batch)
                    self._publish(batch, "row_failed", latest_row=row)
                    return

                delay = compute_backoff_seconds(
                    self._retry_base_delay,
                    attempt,
                    retry_after=exc.retry_after,
                )
                logger.info(
                    "Retrying batch %s row %d (attempt %d/%d) after %.2fs: %s",
                    batch.batch_id,
                    row.row,
                    attempt + 1,
                    self._max_retries,
                    delay,
                    exc.message,
                )
                if delay > 0:
                    await asyncio.sleep(delay)

    async def _run_batch_locked(
        self,
        batch: BatchRecord,
        *,
        reconcile_first: bool,
    ) -> BatchRecord:
        t0 = time.perf_counter()
        batch.status = BatchStatus.PROCESSING
        batch.activation_error = None
        self._store.update(batch)
        self._publish(batch, "batch_processing")

        reconcile_lock = asyncio.Lock()

        if reconcile_first:
            try:
                recovered = await self._reconcile_with_upstream(batch)
                if recovered > 0:
                    self._store.update(batch)
                    self._publish(batch, "batch_reconciled")
            except UpstreamAPIError as exc:
                logger.warning(
                    "Pre-resume reconciliation failed for batch %s: %s",
                    batch.batch_id,
                    exc.message,
                )

        rows_to_process = [
            row
            for row in batch.rows
            if row.status in {RowStatus.PENDING, RowStatus.FAILED, RowStatus.CREATING}
        ]

        if rows_to_process:
            batch_semaphore = asyncio.Semaphore(self._max_concurrency)
            deferred_ambiguous: set[int] = set()
            await asyncio.gather(
                *(
                    self._process_single_row(
                        batch, row, batch_semaphore, reconcile_lock, deferred_ambiguous
                    )
                    for row in rows_to_process
                )
            )

            # Safe post-gather reconciliation for any duplicate siblings that timed out mid-flight.
            if deferred_ambiguous:
                try:
                    recovered = await self._reconcile_with_upstream(batch)
                    if recovered > 0:
                        self._store.update(batch)
                        self._publish(batch, "batch_reconciled")
                except UpstreamAPIError as exc:
                    logger.warning(
                        "Post-gather reconciliation failed for batch %s: %s",
                        batch.batch_id,
                        exc.message,
                    )
                still_pending = [
                    r for r in batch.rows if r.row in deferred_ambiguous and r.hospital_id is None
                ]
                if still_pending:
                    # Process any still-uncreated duplicate rows sequentially so they never race.
                    seq_sem = asyncio.Semaphore(1)
                    noop_deferred: set[int] = set()
                    for row in still_pending:
                        await self._process_single_row(
                            batch, row, seq_sem, reconcile_lock, noop_deferred
                        )

        if batch.failed_hospitals == 0 and batch.processed_hospitals == batch.total_hospitals:
            batch.status = BatchStatus.ACTIVATING
            self._store.update(batch)
            self._publish(batch, "batch_activating")
            try:
                await self._client.activate_batch(batch.batch_id)
                for row in batch.rows:
                    row.status = RowStatus.CREATED_AND_ACTIVATED
                batch.batch_activated = True
                batch.activation_error = None
                batch.status = BatchStatus.COMPLETED
            except UpstreamAPIError as exc:
                batch.batch_activated = False
                batch.activation_error = exc.message
                batch.status = BatchStatus.ACTIVATION_FAILED
        else:
            batch.batch_activated = False
            if batch.rollback_on_failure:
                try:
                    await self._client.delete_batch(batch.batch_id)
                    for row in batch.rows:
                        if row.status == RowStatus.CREATED:
                            row.status = RowStatus.ROLLED_BACK
                    batch.rolled_back = True
                    batch.status = BatchStatus.ROLLED_BACK
                except UpstreamAPIError as exc:
                    batch.rolled_back = False
                    batch.activation_error = f"Auto-rollback failed: {exc.message}"
                    batch.status = BatchStatus.PARTIAL_FAILURE
            else:
                batch.status = BatchStatus.PARTIAL_FAILURE

        elapsed = time.perf_counter() - t0
        batch.processing_time_seconds = round(batch.processing_time_seconds + elapsed, 2)
        self._store.update(batch)
        self._publish(batch, f"batch_{batch.status.value}")
        return batch
