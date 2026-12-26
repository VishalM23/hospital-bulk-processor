from datetime import timedelta
from uuid import uuid4

from app.domain.models import BatchRecord, BatchStatus, HospitalRowState, ProgressEvent, utc_now
from app.storage.memory import InMemoryBatchStore


def _make_batch(status: BatchStatus = BatchStatus.COMPLETED) -> BatchRecord:
    return BatchRecord(
        batch_id=uuid4(),
        rows=[HospitalRowState(row=1, name="H1", address="A1")],
        status=status,
    )


def test_store_crud_and_recent_ordering() -> None:
    store = InMemoryBatchStore(max_batches=10, ttl_seconds=3600)
    b1 = _make_batch()
    b2 = _make_batch()
    store.create(b1)
    store.create(b2)

    assert store.get(b1.batch_id) is b1
    recent = store.list_recent()
    # Accessing b1 moved it to most-recently-used.
    assert recent[0].batch_id == b1.batch_id


def test_store_ttl_expiration() -> None:
    store = InMemoryBatchStore(max_batches=10, ttl_seconds=60)
    old_batch = _make_batch(status=BatchStatus.COMPLETED)
    old_batch.updated_at = utc_now() - timedelta(seconds=120)
    store.create(old_batch)

    assert store.get(old_batch.batch_id) is None


def test_store_evicts_terminal_batches_when_full() -> None:
    store = InMemoryBatchStore(max_batches=2, ttl_seconds=3600)
    active_batch = _make_batch(status=BatchStatus.PROCESSING)
    done_batch = _make_batch(status=BatchStatus.COMPLETED)
    new_batch = _make_batch(status=BatchStatus.PENDING)

    store.create(active_batch)
    store.create(done_batch)
    store.create(new_batch)

    assert store.get(active_batch.batch_id) is not None
    assert store.get(done_batch.batch_id) is None
    assert store.get(new_batch.batch_id) is not None


def test_store_pubsub_publish_and_unsubscribe() -> None:
    store = InMemoryBatchStore()
    bid = uuid4()
    q = store.subscribe(bid)
    event = ProgressEvent(
        event_type="row_created",
        batch_id=str(bid),
        status="processing",
        total_hospitals=1,
        processed_hospitals=1,
        failed_hospitals=0,
        batch_activated=False,
        progress_percent=100.0,
        processing_time_seconds=0.1,
    )
    store.publish(bid, event)
    assert q.get_nowait() == event

    store.unsubscribe(bid, q)
    store.publish(bid, event)
    assert q.empty()
