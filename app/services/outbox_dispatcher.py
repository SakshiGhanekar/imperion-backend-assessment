"""Transactional AI qualification commit, two-phase CRM outbox dispatcher, and Beat reconciler."""

from datetime import datetime, timedelta, timezone
import logging
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.db import system_session, tenant_transaction
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxStatus,
    QualificationResult,
    Tenant,
)
from app.services.legacy_processor import (
    CRMDuplicateConflictError,
    CRMPermanentError,
    CRMTransientError,
    build_crm_payload,
    compute_delivery_id,
    forward_lead_to_crm,
    validate_crm_url,
)
from app.services.llm_qualifier import (
    LLMPermanentValidationError,
    compute_backoff_with_jitter,
    qualify_lead_with_llm,
)

logger = logging.getLogger(__name__)


async def run_lead_qualification(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> dict[str, Any]:
    """Qualify a lead with LLM and atomically commit QualificationResult + OutboxEvent."""
    # Phase 1: Short tenant-scoped read (no DB lock held during external LLM I/O)
    async with system_session(session_factory=session_factory) as sys_sess:
        tenant = (
            await sys_sess.execute(select(Tenant).where(Tenant.id == tenant_id))
        ).scalar_one_or_none()
        if tenant is None:
            return {"status": "skipped", "reason": "tenant_not_found"}
        target_crm_url = validate_crm_url(tenant.crm_webhook_url or settings.MOCK_CRM_URL)

    async with tenant_transaction(tenant_id, session_factory=session_factory) as session:
        lead = (
            await session.execute(
                select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
            )
        ).scalar_one_or_none()
        if lead is None:
            return {"status": "skipped", "reason": "lead_not_found"}
        if lead.status != LeadStatus.INGESTED.value:
            return {"status": "skipped", "reason": f"already_{lead.status}"}

        lead_snapshot = {
            "name": lead.name,
            "company": lead.company,
            "email": lead.email,
            "message": lead.message,
            "source_metadata": dict(lead.source_metadata or {}),
        }

    # Phase 2: External LLM call (raises LLMTransientError for Celery retry)
    try:
        envelope = await qualify_lead_with_llm(
            lead_id=lead_id,
            tenant_id=tenant_id,
            name=lead_snapshot["name"],
            company=lead_snapshot["company"],
            email=lead_snapshot["email"],
            message=lead_snapshot["message"],
            source_metadata=lead_snapshot["source_metadata"],
            correlation_id=correlation_id,
        )
    except LLMPermanentValidationError as exc:
        now = datetime.now(timezone.utc)
        diagnostics = {
            "stage": "llm_qualification",
            "error_type": "LLMPermanentValidationError",
            "error_detail": exc.last_error,
            "attempt_count": exc.attempt_count,
            "raw_snippet": exc.raw_snippet,
            "correlation_id": correlation_id,
        }
        async with tenant_transaction(
            tenant_id, session_factory=session_factory
        ) as session:
            lead = (
                await session.execute(
                    select(Lead)
                    .where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if lead is not None and lead.status == LeadStatus.INGESTED.value:
                lead.status = LeadStatus.FAILED_PERMANENT.value
                lead.failure_reason = str(exc)
                lead.failure_diagnostics = diagnostics
                lead.updated_at = now

        logger.error(
            "Lead qualification permanently failed after validation retries; routing to DLQ",
            extra={
                "event": "lead.failed_permanent",
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
                "correlation_id": correlation_id,
            },
        )
        return {
            "status": "failed_permanent",
            "error_type": "LLMPermanentValidationError",
            "error_detail": exc.last_error,
            "attempt_count": exc.attempt_count,
        }

    # Phase 3: Atomic dual-write commit (QualificationResult + Lead state + OutboxEvent)
    now = datetime.now(timezone.utc)
    delivery_id = compute_delivery_id(tenant_id, lead_id)

    async with tenant_transaction(tenant_id, session_factory=session_factory) as session:
        lead = (
            await session.execute(
                select(Lead)
                .where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if lead is None or lead.status != LeadStatus.INGESTED.value:
            return {"status": "skipped", "reason": "concurrently_processed"}

        qual_insert = (
            pg_insert(QualificationResult)
            .values(
                id=uuid4(),
                tenant_id=tenant_id,
                lead_id=lead_id,
                score=envelope.output.score,
                tier=envelope.output.tier.value,
                intent_category=envelope.output.intent_category,
                reasoning=envelope.output.reasoning,
                model_used=envelope.model_used,
                attempt_count=envelope.attempt_count,
                raw_response=envelope.raw_response,
            )
            .on_conflict_do_nothing(index_elements=["lead_id"])
        )
        await session.execute(qual_insert)

        # Record explicit SCORED transition before staging DISPATCH_PENDING atomically
        lead.status = LeadStatus.SCORED.value
        lead.scored_at = now
        lead.updated_at = now
        await session.flush()

        outbound_payload = await build_crm_payload(
            session,
            tenant_id=tenant_id,
            lead_id=lead_id,
            qualification_data={
                "score": envelope.output.score,
                "tier": envelope.output.tier.value,
                "intent_category": envelope.output.intent_category,
                "reasoning": envelope.output.reasoning,
                "model_used": envelope.model_used,
            },
        )

        outbox_insert = (
            pg_insert(OutboxEvent)
            .values(
                id=uuid4(),
                tenant_id=tenant_id,
                lead_id=lead_id,
                delivery_id=delivery_id,
                event_type="CRM_LEAD_DISPATCH",
                target_url=target_crm_url,
                payload=outbound_payload,
                correlation_id=correlation_id,
                status=OutboxStatus.DISPATCH_PENDING.value,
                attempt_count=0,
                max_attempts=settings.CRM_MAX_ATTEMPTS,
                next_attempt_at=now,
            )
            .on_conflict_do_nothing(index_elements=["lead_id"])
        )
        await session.execute(outbox_insert)

        lead.status = LeadStatus.DISPATCH_PENDING.value
        lead.updated_at = now

    logger.info(
        "Lead scored and outbox event committed atomically",
        extra={
            "event": "lead.scored_and_staged",
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "correlation_id": correlation_id,
            "score": envelope.output.score,
            "tier": envelope.output.tier.value,
        },
    )
    return {
        "status": "dispatch_pending",
        "delivery_id": delivery_id,
        "score": envelope.output.score,
        "tier": envelope.output.tier.value,
        "attempt_count": envelope.attempt_count,
    }


async def run_crm_outbox_dispatch(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    correlation_id: str,
    worker_id: str,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> dict[str, Any]:
    """Two-phase lease-claimed CRM delivery preventing concurrent double-dispatch."""
    now = datetime.now(timezone.utc)
    lease_cutoff = now - timedelta(seconds=settings.OUTBOX_LEASE_SECONDS)

    # Phase 1: Atomically claim outbox row using FOR UPDATE SKIP LOCKED
    async with tenant_transaction(tenant_id, session_factory=session_factory) as session:
        claim_stmt = (
            select(OutboxEvent)
            .where(
                OutboxEvent.lead_id == lead_id,
                OutboxEvent.tenant_id == tenant_id,
                or_(
                    and_(
                        OutboxEvent.status == OutboxStatus.DISPATCH_PENDING.value,
                        OutboxEvent.next_attempt_at <= now,
                    ),
                    and_(
                        OutboxEvent.status == OutboxStatus.PROCESSING.value,
                        OutboxEvent.locked_at <= lease_cutoff,
                    ),
                ),
            )
            .with_for_update(skip_locked=True)
        )
        outbox = (await session.execute(claim_stmt)).scalar_one_or_none()
        if outbox is None:
            return {"status": "skipped", "reason": "not_claimable_or_already_locked"}

        outbox.status = OutboxStatus.PROCESSING.value
        outbox.locked_at = now
        outbox.locked_by = worker_id[:128]
        outbox.updated_at = now

        outbox_id = outbox.id
        delivery_id = outbox.delivery_id
        target_url = outbox.target_url
        payload = dict(outbox.payload)
        outbound_correlation_id = correlation_id or outbox.correlation_id

    # Phase 2: Async HTTP POST to downstream CRM (zero DB lock held!)
    crm_result = None
    crm_error: Exception | None = None
    try:
        crm_result = await forward_lead_to_crm(
            target_crm_url=target_url,
            outbound_payload=payload,
            delivery_id=delivery_id,
            correlation_id=outbound_correlation_id,
        )
    except Exception as exc:  # noqa: BLE001 — classified explicitly below
        crm_error = exc

    # Phase 3: Short finalize transaction recording DeliveryAttempt & next state
    finished_at = datetime.now(timezone.utc)
    retry_countdown: float | None = None
    outcome_status = "dispatched"

    async with tenant_transaction(tenant_id, session_factory=session_factory) as session:
        # Canonical lock order (parent Lead -> child OutboxEvent) matches PostgreSQL
        # ON DELETE CASCADE and replay_lead_delivery to prevent AB-BA deadlocks.
        lead = (
            await session.execute(
                select(Lead)
                .where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if lead is None:
            return {
                "status": "skipped",
                "reason": "lead_deleted_during_dispatch",
                "delivery_id": delivery_id,
            }
        outbox = (
            await session.execute(
                select(OutboxEvent)
                .where(OutboxEvent.id == outbox_id, OutboxEvent.tenant_id == tenant_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if outbox is None:
            return {
                "status": "skipped",
                "reason": "outbox_deleted_during_dispatch",
                "delivery_id": delivery_id,
            }

        outbox.attempt_count += 1
        attempt_number = outbox.attempt_count
        outbox.locked_at = None
        outbox.locked_by = None
        outbox.updated_at = finished_at

        if crm_result is not None:
            session.add(
                DeliveryAttempt(
                    id=uuid4(),
                    tenant_id=tenant_id,
                    outbox_event_id=outbox.id,
                    lead_id=lead.id,
                    delivery_id=delivery_id,
                    attempt_number=attempt_number,
                    http_status=crm_result.status_code,
                    response_body=crm_result.body,
                    duration_ms=crm_result.duration_ms,
                )
            )
            outbox.status = OutboxStatus.DISPATCHED.value
            outbox.last_http_status = crm_result.status_code
            outbox.last_error = None
            outbox.crm_record_id = crm_result.body.get("crm_record_id")
            outbox.dispatched_at = finished_at

            lead.status = LeadStatus.DISPATCHED.value
            lead.failure_reason = None
            lead.updated_at = finished_at
            outcome_status = "dispatched"

        elif isinstance(crm_error, CRMDuplicateConflictError):
            session.add(
                DeliveryAttempt(
                    id=uuid4(),
                    tenant_id=tenant_id,
                    outbox_event_id=outbox.id,
                    lead_id=lead.id,
                    delivery_id=delivery_id,
                    attempt_number=attempt_number,
                    http_status=409,
                    response_body=crm_error.response_body,
                    error_message=str(crm_error),
                    duration_ms=crm_error.duration_ms,
                )
            )
            outbox.status = OutboxStatus.DISPATCHED.value
            outbox.last_http_status = 409
            outbox.last_error = None
            outbox.dispatched_at = finished_at
            lead.status = LeadStatus.DISPATCHED.value
            lead.failure_reason = None
            lead.updated_at = finished_at
            outcome_status = "dispatched_idempotent_409"

        elif isinstance(crm_error, CRMTransientError):
            session.add(
                DeliveryAttempt(
                    id=uuid4(),
                    tenant_id=tenant_id,
                    outbox_event_id=outbox.id,
                    lead_id=lead.id,
                    delivery_id=delivery_id,
                    attempt_number=attempt_number,
                    http_status=crm_error.status_code,
                    response_body=crm_error.response_body,
                    error_message=str(crm_error),
                    duration_ms=crm_error.duration_ms,
                )
            )
            outbox.last_http_status = crm_error.status_code
            outbox.last_error = str(crm_error)

            if attempt_number < outbox.max_attempts:
                retry_countdown = compute_backoff_with_jitter(
                    attempt_number,
                    base_delay=settings.CRM_RETRY_BASE_DELAY_SECONDS,
                )
                outbox.status = OutboxStatus.DISPATCH_PENDING.value
                outbox.next_attempt_at = finished_at + timedelta(seconds=retry_countdown)
                outcome_status = "retry_scheduled"
            else:
                outbox.status = OutboxStatus.DISPATCH_FAILED.value
                lead.status = LeadStatus.DISPATCH_FAILED.value
                lead.failure_reason = (
                    f"CRM delivery failed after {attempt_number} attempts: {crm_error}"
                )
                lead.updated_at = finished_at
                outcome_status = "dispatch_failed"

        else:
            status_code = (
                crm_error.status_code
                if isinstance(crm_error, CRMPermanentError)
                else None
            )
            response_body = (
                crm_error.response_body
                if isinstance(crm_error, CRMPermanentError)
                else None
            )
            duration_ms = (
                crm_error.duration_ms
                if isinstance(crm_error, CRMPermanentError)
                else None
            )
            session.add(
                DeliveryAttempt(
                    id=uuid4(),
                    tenant_id=tenant_id,
                    outbox_event_id=outbox.id,
                    lead_id=lead.id,
                    delivery_id=delivery_id,
                    attempt_number=attempt_number,
                    http_status=status_code,
                    response_body=response_body,
                    error_message=str(crm_error),
                    duration_ms=duration_ms,
                )
            )
            outbox.status = OutboxStatus.DISPATCH_FAILED.value
            outbox.last_http_status = status_code
            outbox.last_error = str(crm_error)
            lead.status = LeadStatus.DISPATCH_FAILED.value
            lead.failure_reason = str(crm_error)
            lead.updated_at = finished_at
            outcome_status = "dispatch_failed"

    logger.info(
        "CRM outbox dispatch attempt finalized",
        extra={
            "event": f"crm.{outcome_status}",
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "correlation_id": outbound_correlation_id,
            "attempt": attempt_number,
            "delivery_id": delivery_id,
        },
    )

    return {
        "status": outcome_status,
        "attempt_count": attempt_number,
        "delivery_id": delivery_id,
        "retry_countdown": retry_countdown,
    }


async def run_outbox_reconciliation_sweep(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    sla_seconds: int | None = None,
    lease_seconds: int | None = None,
    batch_size: int = 50,
) -> list[dict[str, str]]:
    """RLS-preserving Beat sweep that claims stuck DISPATCH_PENDING / expired PROCESSING rows."""
    now = datetime.now(timezone.utc)
    sla_cutoff = now - timedelta(
        seconds=settings.OUTBOX_SLA_SECONDS if sla_seconds is None else sla_seconds
    )
    lease_cutoff = now - timedelta(
        seconds=settings.OUTBOX_LEASE_SECONDS if lease_seconds is None else lease_seconds
    )

    async with system_session(session_factory=session_factory) as sys_sess:
        tenant_ids = (await sys_sess.execute(select(Tenant.id))).scalars().all()

    recovered: list[dict[str, str]] = []
    for tenant_id in tenant_ids:
        async with tenant_transaction(
            tenant_id, session_factory=session_factory
        ) as session:
            stuck_stmt = (
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_id == tenant_id,
                    or_(
                        and_(
                            OutboxEvent.status == OutboxStatus.DISPATCH_PENDING.value,
                            OutboxEvent.next_attempt_at <= now,
                            OutboxEvent.updated_at <= sla_cutoff,
                        ),
                        and_(
                            OutboxEvent.status == OutboxStatus.PROCESSING.value,
                            OutboxEvent.locked_at <= lease_cutoff,
                        ),
                    ),
                )
                .order_by(OutboxEvent.next_attempt_at.asc())
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
            rows = (await session.execute(stuck_stmt)).scalars().all()
            for row in rows:
                row.status = OutboxStatus.DISPATCH_PENDING.value
                row.locked_at = None
                row.locked_by = None
                row.next_attempt_at = now
                row.updated_at = now
                recovered.append(
                    {
                        "lead_id": str(row.lead_id),
                        "tenant_id": str(row.tenant_id),
                        "correlation_id": row.correlation_id,
                        "delivery_id": row.delivery_id,
                    }
                )

    if recovered:
        logger.info(
            "Reconciliation sweep recovered stuck outbox events",
            extra={
                "event": "outbox.reconciled",
                "recovered_count": len(recovered),
            },
        )
    return recovered
