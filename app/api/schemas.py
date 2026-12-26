from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from app.domain.models import BatchRecord, BatchStatus, RowStatus


class HospitalResultItem(BaseModel):
    row: int
    hospital_id: int | None = None
    name: str
    status: RowStatus
    error: str | None = None


class BulkProcessResponse(BaseModel):
    batch_id: UUID
    status: BatchStatus
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    processing_time_seconds: float
    batch_activated: bool
    rolled_back: bool = False
    activation_error: str | None = None
    progress_percent: float = 100.0
    hospitals: list[HospitalResultItem]

    @classmethod
    def from_record(cls, record: BatchRecord) -> "BulkProcessResponse":
        return cls(
            batch_id=record.batch_id,
            status=record.status,
            total_hospitals=record.total_hospitals,
            processed_hospitals=record.processed_hospitals,
            failed_hospitals=record.failed_hospitals,
            processing_time_seconds=record.processing_time_seconds,
            batch_activated=record.batch_activated,
            rolled_back=record.rolled_back,
            activation_error=record.activation_error,
            progress_percent=record.progress_percent,
            hospitals=[
                HospitalResultItem(
                    row=r.row,
                    hospital_id=r.hospital_id,
                    name=r.name,
                    status=r.status,
                    error=r.error,
                )
                for r in record.rows
            ],
        )


class BulkAcceptedResponse(BaseModel):
    batch_id: UUID
    status: BatchStatus
    total_hospitals: int
    status_url: str
    ws_url: str


class BatchSummaryItem(BaseModel):
    batch_id: UUID
    status: BatchStatus
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    batch_activated: bool
    rolled_back: bool
    progress_percent: float
    processing_time_seconds: float
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_record(cls, record: BatchRecord) -> "BatchSummaryItem":
        return cls(
            batch_id=record.batch_id,
            status=record.status,
            total_hospitals=record.total_hospitals,
            processed_hospitals=record.processed_hospitals,
            failed_hospitals=record.failed_hospitals,
            batch_activated=record.batch_activated,
            rolled_back=record.rolled_back,
            progress_percent=record.progress_percent,
            processing_time_seconds=record.processing_time_seconds,
            created_at=record.created_at,
            updated_at=record.updated_at,
        )


class RollbackResponse(BaseModel):
    batch_id: UUID
    status: BatchStatus
    deleted_count: int
    message: str


class CSVValidationErrorItem(BaseModel):
    row: int
    field: str
    message: str


class CSVPreviewRow(BaseModel):
    row: int
    name: str
    address: str
    phone: str | None = None


class CSVValidateResponse(BaseModel):
    valid: bool
    total_hospitals: int
    rows: list[CSVPreviewRow] = []
    errors: list[CSVValidationErrorItem] = []


class HealthResponse(BaseModel):
    status: str
    service: str
    version: str
    upstream_healthy: bool | None = None
    details: dict[str, Any] | None = None
