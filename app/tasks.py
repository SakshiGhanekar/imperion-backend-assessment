"""Celery tasks for AI lead qualification, CRM outbox delivery, and Beat reconciliation."""

import asyncio
from collections.abc import Coroutine
import logging
from typing import Any, TypeVar
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.celery_app import celery_app
from app.config import settings
from app.db import create_app_engine
from app.services.llm_qualifier import LLMTransientError, compute_backoff_with_jitter
from app.services.outbox_dispatcher import (
    run_crm_outbox_dispatch,
    run_lead_qualification,
    run_outbox_reconciliation_sweep,
)
from app.services.task_dispatcher import (
    enqueue_crm_dispatch_sync,
    enqueue_dead_letter_sync,
)

logger = logging.getLogger(__name__)

T = TypeVar("T")


def _run_with_worker_db(
    coro_factory,
) -> Any:
    """Execute an async worker routine on an isolated event loop with NullPool asyncpg."""

    async def _runner() -> Any:
        worker_engine = create_app_engine(use_null_pool=True)
        worker_factory = async_sessionmaker(
            bind=worker_engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
        try:
            coro: Coroutine[Any, Any, Any] = coro_factory(worker_factory)
            return await coro
        finally:
            await worker_engine.dispose()

    return asyncio.run(_runner())


@celery_app.task(
    bind=True,
    name="app.tasks.qualify_lead",
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=settings.LLM_MAX_TRANSIENT_RETRIES,
)
def qualify_lead(
    self,
    *,
    lead_id: str,
    tenant_id: str,
    correlation_id: str,
) -> dict[str, Any]:
    """Qualify a lead asynchronously under explicit tenant RLS context and enqueue CRM dispatch."""
    lead_uuid = UUID(lead_id)
    tenant_uuid = UUID(tenant_id)

    try:
        result = _run_with_worker_db(
            lambda factory: run_lead_qualification(
                lead_id=lead_uuid,
                tenant_id=tenant_uuid,
                correlation_id=correlation_id,
                session_factory=factory,
            )
        )
    except LLMTransientError as exc:
        retry_num = self.request.retries + 1
        countdown = compute_backoff_with_jitter(retry_num, base_delay=0.5)
        logger.warning(
            "Transient LLM failure; scheduling exponential backoff retry",
            extra={
                "event": "llm.transient_retry",
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "correlation_id": correlation_id,
                "retry": retry_num,
                "countdown": countdown,
            },
        )
        raise self.retry(exc=exc, countdown=countdown)

    if result["status"] == "dispatch_pending":
        enqueue_crm_dispatch_sync(
            lead_id=lead_uuid,
            tenant_id=tenant_uuid,
            correlation_id=correlation_id,
        )
    elif result["status"] == "failed_permanent":
        enqueue_dead_letter_sync(
            lead_id=lead_uuid,
            tenant_id=tenant_uuid,
            correlation_id=correlation_id,
            stage="llm_qualification",
            error_type=result["error_type"],
            error_detail=result["error_detail"],
            attempt_count=result["attempt_count"],
        )

    return result


@celery_app.task(
    bind=True,
    name="app.tasks.dispatch_crm_lead",
    acks_late=True,
    reject_on_worker_lost=True,
)
def dispatch_crm_lead(
    self,
    *,
    lead_id: str,
    tenant_id: str,
    correlation_id: str,
) -> dict[str, Any]:
    """Claim and dispatch a single tenant outbox event to downstream CRM with X-Delivery-ID."""
    lead_uuid = UUID(lead_id)
    tenant_uuid = UUID(tenant_id)
    worker_id = f"{self.request.hostname or 'worker'}:{self.request.id or 'inline'}"

    result = _run_with_worker_db(
        lambda factory: run_crm_outbox_dispatch(
            lead_id=lead_uuid,
            tenant_id=tenant_uuid,
            correlation_id=correlation_id,
            worker_id=worker_id,
            session_factory=factory,
        )
    )

    if result["status"] == "retry_scheduled" and result.get("retry_countdown") is not None:
        enqueue_crm_dispatch_sync(
            lead_id=lead_uuid,
            tenant_id=tenant_uuid,
            correlation_id=correlation_id,
            countdown=float(result["retry_countdown"]),
        )

    return result


@celery_app.task(
    bind=True,
    name="app.tasks.reconcile_stuck_outbox_events",
    acks_late=True,
)
def reconcile_stuck_outbox_events(
    self,
    sla_seconds: int | None = None,
    lease_seconds: int | None = None,
) -> dict[str, Any]:
    """Periodic Celery Beat sweep recovering stuck DISPATCH_PENDING or expired PROCESSING rows."""
    recovered = _run_with_worker_db(
        lambda factory: run_outbox_reconciliation_sweep(
            session_factory=factory,
            sla_seconds=sla_seconds,
            lease_seconds=lease_seconds,
        )
    )

    for item in recovered:
        enqueue_crm_dispatch_sync(
            lead_id=UUID(item["lead_id"]),
            tenant_id=UUID(item["tenant_id"]),
            correlation_id=item["correlation_id"],
        )

    return {"recovered_count": len(recovered), "recovered": recovered}


@celery_app.task(
    name="app.tasks.dead_letter_lead",
    acks_late=True,
)
def dead_letter_lead(**payload: Any) -> dict[str, Any]:
    """Dead-letter diagnostic sink task routed to the durable `dlq` queue."""
    logger.error(
        "Dead-lettered lead payload recorded",
        extra={
            "event": "lead.dlq_recorded",
            "tenant_id": payload.get("tenant_id"),
            "lead_id": payload.get("lead_id"),
            "correlation_id": payload.get("correlation_id"),
        },
    )
    return payload
