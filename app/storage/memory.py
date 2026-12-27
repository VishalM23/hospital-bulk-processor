import asyncio
import contextlib
from collections import OrderedDict
from datetime import timedelta
from uuid import UUID

from app.domain.models import (
    TERMINAL_BATCH_STATUSES,
    BatchRecord,
    ProgressEvent,
    utc_now,
)


class InMemoryBatchStore:
    """Asyncio-safe (single event loop) in-memory batch store with LRU/TTL eviction & WS pub/sub."""

    def __init__(self, max_batches: int = 500, ttl_seconds: int = 86400) -> None:
        self._max_batches = max_batches
        self._ttl = timedelta(seconds=ttl_seconds)
        self._batches: OrderedDict[UUID, BatchRecord] = OrderedDict()
        self._locks: dict[UUID, asyncio.Lock] = {}
        self._subscribers: dict[UUID, set[asyncio.Queue[ProgressEvent]]] = {}

    def _evict_expired_and_overflow(self) -> None:
        now = utc_now()
        expired = [
            bid
            for bid, rec in self._batches.items()
            if rec.status in TERMINAL_BATCH_STATUSES and (now - rec.updated_at) > self._ttl
        ]
        for bid in expired:
            self._remove(bid)

        while len(self._batches) >= self._max_batches:
            evicted = False
            for bid, rec in list(self._batches.items()):
                if rec.status in TERMINAL_BATCH_STATUSES:
                    self._remove(bid)
                    evicted = True
                    break
            if not evicted:
                # All entries are active; evict oldest to guarantee memory bound.
                oldest_id = next(iter(self._batches))
                self._remove(oldest_id)

    def _remove(self, batch_id: UUID) -> None:
        self._batches.pop(batch_id, None)
        self._locks.pop(batch_id, None)
        self._subscribers.pop(batch_id, None)

    def create(self, batch: BatchRecord) -> None:
        self._evict_expired_and_overflow()
        self._batches[batch.batch_id] = batch
        self._batches.move_to_end(batch.batch_id)
        self._locks.setdefault(batch.batch_id, asyncio.Lock())

    def get(self, batch_id: UUID) -> BatchRecord | None:
        rec = self._batches.get(batch_id)
        if rec is None:
            return None
        if rec.status in TERMINAL_BATCH_STATUSES and (utc_now() - rec.updated_at) > self._ttl:
            self._remove(batch_id)
            return None
        self._batches.move_to_end(batch_id)
        return rec

    def list_recent(self, limit: int = 50) -> list[BatchRecord]:
        self._evict_expired_and_overflow()
        records = list(reversed(self._batches.values()))
        return records[:limit]

    def update(self, batch: BatchRecord) -> None:
        batch.updated_at = utc_now()
        self._batches[batch.batch_id] = batch
        self._batches.move_to_end(batch.batch_id)

    def get_lock(self, batch_id: UUID) -> asyncio.Lock:
        return self._locks.setdefault(batch_id, asyncio.Lock())

    def subscribe(self, batch_id: UUID) -> asyncio.Queue[ProgressEvent]:
        queue: asyncio.Queue[ProgressEvent] = asyncio.Queue(maxsize=100)
        self._subscribers.setdefault(batch_id, set()).add(queue)
        return queue

    def unsubscribe(self, batch_id: UUID, queue: asyncio.Queue[ProgressEvent]) -> None:
        subs = self._subscribers.get(batch_id)
        if subs is not None:
            subs.discard(queue)
            if not subs:
                self._subscribers.pop(batch_id, None)

    def publish(self, batch_id: UUID, event: ProgressEvent) -> None:
        subs = self._subscribers.get(batch_id)
        if not subs:
            return
        for queue in list(subs):
            if queue.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(event)
