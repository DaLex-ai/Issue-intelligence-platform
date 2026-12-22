"""Asynchronous task admission; legacy /process is not a synchronous inference API."""

import asyncio
from math import ceil
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from asyncpg.exceptions import PostgresError
from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from issue_intelligence_platform.core.config import settings
from issue_intelligence_platform.db.database import session_factory
from issue_intelligence_platform.pipeline.admission import submit
from issue_intelligence_platform.pipeline.rabbit import PublishUncertain, QueueFull
from issue_intelligence_platform.pipeline.schemas import TaskCreate
from issue_intelligence_platform.pipeline.store import IdempotencyConflict, TaskStore

router = APIRouter(tags=["tasks"])


def overloaded_response() -> JSONResponse:
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": str(retry_after_seconds())},
        content={"detail": "Inference capacity unavailable; retry later"},
    )


def retry_after_seconds() -> int:
    # Conservative estimate to clear a FULL queue with one deployed worker:
    # queue depth / (worker_concurrency / duration per inference).
    # Override only when measured workload/backlog warrants it.
    if settings.api_retry_after_seconds > 0:
        return settings.api_retry_after_seconds
    return max(
        1,
        ceil(
            settings.rabbit_max_length
            * max(settings.inference_delay_seconds, 0.01)
            / max(settings.worker_concurrency, 1)
        ),
    )


store = TaskStore(session_factory)


@router.post("/api/v1/tasks", status_code=status.HTTP_202_ACCEPTED)
async def create_task(payload: TaskCreate, request: Request):
    key = request.headers.get("Idempotency-Key")
    if key is not None and (not key or len(key) > 128 or not key.isascii()):
        raise HTTPException(status_code=400, detail="Invalid Idempotency-Key")
    # Fast shedding before touching SQL/AMQP also bounds HTTP publish futures.
    slots = request.app.state.admission_slots
    try:
        slots.get_nowait()
    except asyncio.QueueEmpty:
        return overloaded_response()
    identity = getattr(request.state, "identity", None)
    owner = identity.owner if identity else None
    scope = f"iip:task:{owner}:" if owner else "iip:task:"
    task_id = uuid5(NAMESPACE_URL, scope + key) if key else uuid4()
    request.state.task_id = str(task_id)
    task_status = "PENDING"
    try:
        try:
            accepted = await asyncio.wait_for(
                submit(
                    store,
                    request.app.state.publisher,
                    task_id,
                    payload.summary,
                    payload.description,
                    **({"owner": owner} if owner else {}),
                ),
                timeout=settings.api_operation_timeout_seconds,
            )
            if accepted is False:
                existing = await asyncio.wait_for(
                    store.get(task_id, **({"owner": owner} if owner else {})),
                    timeout=settings.api_operation_timeout_seconds,
                )
                if existing:
                    task_status = existing["status"]
        except IdempotencyConflict as exc:
            raise HTTPException(
                status_code=409, detail="Idempotency key conflict"
            ) from exc
        except (QueueFull, PublishUncertain):
            response = overloaded_response()
            if key:
                response.headers["Location"] = f"/api/v1/tasks/{task_id}"
            return response
        except (SQLAlchemyError, PostgresError, OSError, TimeoutError):
            # A SQL commit may have succeeded even if its response was lost.
            # Expose the stable ID so clients can check before submitting anew.
            url = f"/api/v1/tasks/{task_id}"
            return JSONResponse(
                status_code=503,
                headers={"Retry-After": str(retry_after_seconds()), "Location": url},
                content={
                    "detail": "Admission outcome unknown; check task status before retrying",
                    "task_id": str(task_id),
                    "status_url": url,
                },
            )
    finally:
        slots.put_nowait(None)
    return JSONResponse(
        status_code=202,
        headers={"Location": f"/api/v1/tasks/{task_id}"},
        content={
            "task_id": str(task_id),
            "status": task_status,
            "status_url": f"/api/v1/tasks/{task_id}",
        },
    )


@router.get("/api/v1/tasks/{task_id}")
async def get_task(task_id: UUID, request: Request):
    identity = getattr(request.state, "identity", None)
    owner = identity.owner if identity and "admin" not in identity.roles else None
    try:
        record = await asyncio.wait_for(
            store.get(task_id, **({"owner": owner} if owner else {})),
            timeout=settings.api_operation_timeout_seconds,
        )
    except (SQLAlchemyError, PostgresError, OSError, TimeoutError) as exc:
        raise HTTPException(
            status_code=503,
            detail="Task storage unavailable; retry status lookup",
            headers={"Retry-After": str(retry_after_seconds())},
        ) from exc
    if record is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return record


@router.post("/process", include_in_schema=False)
async def legacy_process(payload: TaskCreate, request: Request):
    """Existing clients must migrate from synchronous 200 to asynchronous 202."""
    return await create_task(payload, request)
