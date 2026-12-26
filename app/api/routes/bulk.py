import asyncio
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    File,
    Query,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.responses import JSONResponse

from app.api.deps import get_csv_validator, get_orchestrator
from app.api.schemas import (
    BatchSummaryItem,
    BulkAcceptedResponse,
    BulkProcessResponse,
    CSVPreviewRow,
    CSVValidateResponse,
    CSVValidationErrorItem,
    RollbackResponse,
)
from app.domain.exceptions import PayloadTooLargeError
from app.domain.models import TERMINAL_BATCH_STATUSES, BatchStatus, ProgressEvent
from app.services.csv_validator import CSVValidator
from app.services.orchestrator import BatchOrchestrator
from app.storage.base import BatchStore

router = APIRouter(prefix="/hospitals/bulk", tags=["Hospital Bulk Processing"])


async def _read_upload_bounded(upload: UploadFile, max_bytes: int) -> bytes:
    """Read an uploaded file in chunks while enforcing a hard size cap."""
    chunks: list[bytes] = []
    total = 0
    chunk_size = 64 * 1024
    while True:
        chunk = await upload.read(chunk_size)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise PayloadTooLargeError(
                f"CSV file exceeds maximum allowed size of {max_bytes} bytes"
            )
        chunks.append(chunk)
    return b"".join(chunks)


@router.post(
    "/validate",
    response_model=CSVValidateResponse,
    summary="Pre-flight validate a hospital CSV without calling upstream",
)
async def validate_csv(
    file: UploadFile = File(
        ..., description="CSV file with columns: name, address, phone (optional)"
    ),
    validator: CSVValidator = Depends(get_csv_validator),
) -> CSVValidateResponse:
    content = await _read_upload_bounded(file, validator.max_size_bytes)
    result = validator.validate_bytes(content)
    return CSVValidateResponse(
        valid=result.valid,
        total_hospitals=result.total_hospitals,
        rows=[
            CSVPreviewRow(row=r.row, name=r.name, address=r.address, phone=r.phone)
            for r in result.rows
        ],
        errors=[CSVValidationErrorItem(**err) for err in result.errors],
    )


@router.post(
    "",
    response_model=BulkProcessResponse | BulkAcceptedResponse,
    responses={
        200: {"model": BulkProcessResponse, "description": "Synchronous bulk processing result"},
        202: {"model": BulkAcceptedResponse, "description": "Async bulk processing accepted"},
        400: {"description": "CSV validation failed"},
        413: {"description": "CSV file too large"},
    },
    summary="Upload a CSV and bulk-create + activate hospitals",
)
async def bulk_create_hospitals(
    file: UploadFile = File(..., description="CSV file with up to 20 hospitals"),
    rollback_on_failure: bool = Query(
        default=False,
        description="If true, automatically delete upstream batch records when any row fails.",
    ),
    async_mode: bool = Query(
        default=False,
        description="If true, returns 202 Accepted immediately and processes in the background.",
    ),
    validator: CSVValidator = Depends(get_csv_validator),
    orchestrator: BatchOrchestrator = Depends(get_orchestrator),
) -> BulkProcessResponse | JSONResponse:
    content = await _read_upload_bounded(file, validator.max_size_bytes)
    parsed_rows = validator.parse_or_raise(content)

    batch = orchestrator.create_batch(parsed_rows, rollback_on_failure=rollback_on_failure)

    if async_mode:
        orchestrator.start_batch_async(batch.batch_id)
        accepted = BulkAcceptedResponse(
            batch_id=batch.batch_id,
            status=batch.status,
            total_hospitals=batch.total_hospitals,
            status_url=f"/hospitals/bulk/{batch.batch_id}",
            ws_url=f"/hospitals/bulk/{batch.batch_id}/ws",
        )
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content=accepted.model_dump(mode="json"),
        )

    processed = await orchestrator.process_batch(batch.batch_id)
    return BulkProcessResponse.from_record(processed)


@router.get(
    "",
    response_model=list[BatchSummaryItem],
    summary="List recent bulk batches",
)
async def list_batches(
    limit: int = Query(default=50, ge=1, le=200),
    orchestrator: BatchOrchestrator = Depends(get_orchestrator),
) -> list[BatchSummaryItem]:
    records = orchestrator.list_batches(limit=limit)
    return [BatchSummaryItem.from_record(rec) for rec in records]


@router.get(
    "/{batch_id}",
    response_model=BulkProcessResponse,
    summary="Get live progress and detailed status for a batch",
)
async def get_batch_status(
    batch_id: UUID,
    orchestrator: BatchOrchestrator = Depends(get_orchestrator),
) -> BulkProcessResponse:
    record = orchestrator.get_batch(batch_id)
    return BulkProcessResponse.from_record(record)


@router.post(
    "/{batch_id}/resume",
    response_model=BulkProcessResponse | BulkAcceptedResponse,
    responses={
        200: {"model": BulkProcessResponse},
        202: {"model": BulkAcceptedResponse},
        404: {"description": "Batch not found"},
        409: {"description": "Batch is not in a resumable state"},
    },
    summary="Resume a failed or unactivated bulk batch",
)
async def resume_batch(
    batch_id: UUID,
    async_mode: bool = Query(
        default=False,
        description="If true, resumes in the background and returns 202 Accepted.",
    ),
    orchestrator: BatchOrchestrator = Depends(get_orchestrator),
) -> BulkProcessResponse | JSONResponse:
    record = await orchestrator.resume_batch(batch_id, async_mode=async_mode)
    if async_mode:
        accepted = BulkAcceptedResponse(
            batch_id=record.batch_id,
            status=record.status,
            total_hospitals=record.total_hospitals,
            status_url=f"/hospitals/bulk/{record.batch_id}",
            ws_url=f"/hospitals/bulk/{record.batch_id}/ws",
        )
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content=accepted.model_dump(mode="json"),
        )
    return BulkProcessResponse.from_record(record)


@router.delete(
    "/{batch_id}",
    response_model=RollbackResponse,
    responses={
        200: {"model": RollbackResponse},
        404: {"description": "Batch not found"},
        409: {"description": "Batch cannot be rolled back"},
    },
    summary="Rollback a non-activated batch by deleting its upstream records",
)
async def rollback_batch(
    batch_id: UUID,
    orchestrator: BatchOrchestrator = Depends(get_orchestrator),
) -> RollbackResponse:
    record, deleted_count = await orchestrator.rollback_batch(batch_id)
    return RollbackResponse(
        batch_id=record.batch_id,
        status=record.status,
        deleted_count=deleted_count,
        message=f"Rolled back batch {batch_id} ({deleted_count} upstream record(s) deleted)",
    )


@router.websocket("/{batch_id}/ws")
async def batch_progress_websocket(
    websocket: WebSocket,
    batch_id: UUID,
) -> None:
    """Stream real-time progress events for a batch until it reaches a terminal state."""
    store: BatchStore = websocket.app.state.store
    await websocket.accept()

    record = store.get(batch_id)
    if record is None:
        await websocket.send_json(
            {"event_type": "error", "detail": f"Batch '{batch_id}' not found"}
        )
        await websocket.close(code=4404)
        return

    queue = store.subscribe(batch_id)
    try:
        snapshot = ProgressEvent(
            event_type="snapshot",
            batch_id=str(record.batch_id),
            status=record.status.value,
            total_hospitals=record.total_hospitals,
            processed_hospitals=record.processed_hospitals,
            failed_hospitals=record.failed_hospitals,
            batch_activated=record.batch_activated,
            progress_percent=record.progress_percent,
            processing_time_seconds=record.processing_time_seconds,
        )
        await websocket.send_json(snapshot.to_dict())

        if record.status in TERMINAL_BATCH_STATUSES:
            await websocket.close(code=1000)
            return

        while True:
            try:
                event = await asyncio.wait_for(queue.get(), timeout=30.0)
            except asyncio.TimeoutError:
                await websocket.send_json({"event_type": "heartbeat", "batch_id": str(batch_id)})
                current = store.get(batch_id)
                if current is None or current.status in TERMINAL_BATCH_STATUSES:
                    await websocket.close(code=1000)
                    return
                continue

            await websocket.send_json(event.to_dict())
            if BatchStatus(event.status) in TERMINAL_BATCH_STATUSES:
                await websocket.close(code=1000)
                return
    except WebSocketDisconnect:
        pass
    finally:
        store.unsubscribe(batch_id, queue)
