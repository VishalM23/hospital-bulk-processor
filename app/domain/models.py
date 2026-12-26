from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import UUID


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BatchStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    ACTIVATING = "activating"
    COMPLETED = "completed"
    PARTIAL_FAILURE = "partial_failure"
    ACTIVATION_FAILED = "activation_failed"
    ROLLED_BACK = "rolled_back"


class RowStatus(str, Enum):
    PENDING = "pending"
    CREATING = "creating"
    CREATED = "created"
    CREATED_AND_ACTIVATED = "created_and_activated"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


TERMINAL_BATCH_STATUSES: frozenset[BatchStatus] = frozenset(
    {
        BatchStatus.COMPLETED,
        BatchStatus.PARTIAL_FAILURE,
        BatchStatus.ACTIVATION_FAILED,
        BatchStatus.ROLLED_BACK,
    }
)

RESUMABLE_BATCH_STATUSES: frozenset[BatchStatus] = frozenset(
    {
        BatchStatus.PARTIAL_FAILURE,
        BatchStatus.ACTIVATION_FAILED,
    }
)

ROLLBACKABLE_BATCH_STATUSES: frozenset[BatchStatus] = frozenset(
    {
        BatchStatus.PENDING,
        BatchStatus.PARTIAL_FAILURE,
        BatchStatus.ACTIVATION_FAILED,
    }
)


@dataclass(frozen=True)
class ParsedHospitalRow:
    row: int
    name: str
    address: str
    phone: str | None = None


@dataclass
class HospitalRowState:
    row: int
    name: str
    address: str
    phone: str | None = None
    hospital_id: int | None = None
    status: RowStatus = RowStatus.PENDING
    error: str | None = None
    attempts: int = 0

    def fingerprint(self) -> tuple[str, str, str | None]:
        """Normalized key used for duplicate-safe upstream reconciliation."""
        return (self.name, self.address, self.phone)


@dataclass
class BatchRecord:
    batch_id: UUID
    rows: list[HospitalRowState]
    status: BatchStatus = BatchStatus.PENDING
    batch_activated: bool = False
    rolled_back: bool = False
    rollback_on_failure: bool = False
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    processing_time_seconds: float = 0.0
    activation_error: str | None = None

    @property
    def total_hospitals(self) -> int:
        return len(self.rows)

    @property
    def processed_hospitals(self) -> int:
        return sum(
            1 for r in self.rows if r.status in {RowStatus.CREATED, RowStatus.CREATED_AND_ACTIVATED}
        )

    @property
    def failed_hospitals(self) -> int:
        return sum(1 for r in self.rows if r.status == RowStatus.FAILED)

    @property
    def pending_hospitals(self) -> int:
        return sum(1 for r in self.rows if r.status in {RowStatus.PENDING, RowStatus.CREATING})

    @property
    def progress_percent(self) -> float:
        if not self.rows:
            return 100.0
        if self.status in {BatchStatus.COMPLETED, BatchStatus.ROLLED_BACK}:
            return 100.0
        done = sum(
            1
            for r in self.rows
            if r.status
            in {
                RowStatus.CREATED,
                RowStatus.CREATED_AND_ACTIVATED,
                RowStatus.FAILED,
                RowStatus.ROLLED_BACK,
            }
        )
        return round((done / len(self.rows)) * 100.0, 1)


@dataclass(frozen=True)
class ProgressEvent:
    event_type: str
    batch_id: str
    status: str
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    batch_activated: bool
    progress_percent: float
    processing_time_seconds: float
    latest_row: dict[str, Any] | None = None
    timestamp: str = field(default_factory=lambda: utc_now().isoformat())

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "batch_id": self.batch_id,
            "status": self.status,
            "total_hospitals": self.total_hospitals,
            "processed_hospitals": self.processed_hospitals,
            "failed_hospitals": self.failed_hospitals,
            "batch_activated": self.batch_activated,
            "progress_percent": self.progress_percent,
            "processing_time_seconds": self.processing_time_seconds,
            "latest_row": self.latest_row,
            "timestamp": self.timestamp,
        }
