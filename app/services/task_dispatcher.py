"""Async-safe Celery task enqueueing helpers with correlation header propagation."""

import asyncio
from typing import Any
from uuid import UUID

from app.celery_app import celery_app


def _send_task_sync(
    task_name: str,
    *,
    kwargs: dict[str, Any],
    queue: str,
    correlation_id: str,
    countdown: float | None = None,
) -> str:
    options: dict[str, Any] = {
        "queue": queue,
        "headers": {"correlation_id": correlation_id},
    }
    if countdown is not None and countdown > 0:
        options["countdown"] = countdown
    result = celery_app.send_task(task_name, kwargs=kwargs, **options)
    return str(result.id)


async def enqueue_qualify_lead(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
) -> str:
    """Publish a small, idempotent qualification job without blocking the event loop."""
    return await asyncio.to_thread(
        _send_task_sync,
        "app.tasks.qualify_lead",
        kwargs={
            "lead_id": str(lead_id),
            "tenant_id": str(tenant_id),
            "correlation_id": correlation_id,
        },
        queue="qualification",
        correlation_id=correlation_id,
    )


async def enqueue_crm_dispatch(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    countdown: float | None = None,
) -> str:
    """Publish a CRM outbox dispatch job without blocking the event loop."""
    return await asyncio.to_thread(
        _send_task_sync,
        "app.tasks.dispatch_crm_lead",
        kwargs={
            "lead_id": str(lead_id),
            "tenant_id": str(tenant_id),
            "correlation_id": correlation_id,
        },
        queue="crm_dispatch",
        correlation_id=correlation_id,
        countdown=countdown,
    )


def enqueue_crm_dispatch_sync(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    countdown: float | None = None,
) -> str:
    """Synchronous variant for Celery workers and Beat sweeps."""
    return _send_task_sync(
        "app.tasks.dispatch_crm_lead",
        kwargs={
            "lead_id": str(lead_id),
            "tenant_id": str(tenant_id),
            "correlation_id": correlation_id,
        },
        queue="crm_dispatch",
        correlation_id=correlation_id,
        countdown=countdown,
    )


def enqueue_dead_letter_sync(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    stage: str,
    error_type: str,
    error_detail: str,
    attempt_count: int,
) -> str:
    """Publish a permanently poisoned payload diagnostic record to the DLQ queue."""
    return _send_task_sync(
        "app.tasks.dead_letter_lead",
        kwargs={
            "lead_id": str(lead_id),
            "tenant_id": str(tenant_id),
            "correlation_id": correlation_id,
            "stage": stage,
            "error_type": error_type,
            "error_detail": error_detail,
            "attempt_count": attempt_count,
        },
        queue="dlq",
        correlation_id=correlation_id,
    )
