"""Tenant-scoped lead query and failed CRM delivery replay endpoints."""

from datetime import datetime, timezone
import logging
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import func, select
from sqlalchemy.orm import selectinload

from app.config import settings
from app.dependencies import TenantContext, get_tenant_context
from app.models import (
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxStatus,
    QualificationResult,
    QualificationTier,
)
from app.schemas import (
    LeadDetailResponse,
    LeadListResponse,
    LeadNoteResponse,
    LeadSummaryResponse,
    OutboxSummaryResponse,
    QualificationResponse,
    ReplayResponse,
)
from app.services.task_dispatcher import enqueue_crm_dispatch

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1/leads", tags=["leads"])


@router.get("", response_model=LeadListResponse)
async def list_leads(
    response: Response,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    lead_status: LeadStatus | None = Query(default=None, alias="status"),
    tier: QualificationTier | None = Query(default=None),
    ctx: TenantContext = Depends(get_tenant_context),
) -> LeadListResponse:
    """List leads for the authenticated tenant with pagination and status/tier filters."""
    response.headers["X-Correlation-ID"] = ctx.correlation_id

    base_filters = [Lead.tenant_id == ctx.tenant.id]
    if lead_status is not None:
        base_filters.append(Lead.status == lead_status.value)

    count_stmt = select(func.count(Lead.id)).where(*base_filters)
    items_stmt = (
        select(Lead)
        .options(selectinload(Lead.qualification))
        .where(*base_filters)
        .order_by(Lead.created_at.desc(), Lead.id.desc())
        .limit(limit)
        .offset(offset)
    )

    if tier is not None:
        count_stmt = count_stmt.join(
            QualificationResult, QualificationResult.lead_id == Lead.id
        ).where(QualificationResult.tier == tier.value)
        items_stmt = items_stmt.join(
            QualificationResult, QualificationResult.lead_id == Lead.id
        ).where(QualificationResult.tier == tier.value)

    total = (await ctx.session.execute(count_stmt)).scalar_one()
    leads = (await ctx.session.execute(items_stmt)).scalars().all()

    items = [LeadSummaryResponse.model_validate(lead) for lead in leads]
    return LeadListResponse(
        items=items,
        total=total,
        limit=limit,
        offset=offset,
        has_more=(offset + len(items)) < total,
    )


@router.get("/{lead_id}", response_model=LeadDetailResponse)
async def get_lead(
    lead_id: UUID,
    response: Response,
    ctx: TenantContext = Depends(get_tenant_context),
) -> LeadDetailResponse:
    """Fetch a single lead for the authenticated tenant; returns 404 for cross-tenant IDs."""
    response.headers["X-Correlation-ID"] = ctx.correlation_id

    result = await ctx.session.execute(
        select(Lead)
        .options(
            selectinload(Lead.qualification),
            selectinload(Lead.outbox_event),
            selectinload(Lead.notes),
        )
        .where(Lead.id == lead_id, Lead.tenant_id == ctx.tenant.id)
    )
    lead = result.scalar_one_or_none()
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found",
        )

    return LeadDetailResponse(
        id=lead.id,
        tenant_id=lead.tenant_id,
        external_lead_id=lead.external_lead_id,
        name=lead.name,
        company=lead.company,
        email=lead.email,
        status=lead.status,
        correlation_id=lead.correlation_id,
        scored_at=lead.scored_at,
        created_at=lead.created_at,
        updated_at=lead.updated_at,
        message=lead.message,
        source_metadata=lead.source_metadata,
        failure_reason=lead.failure_reason,
        failure_diagnostics=lead.failure_diagnostics,
        qualification=(
            QualificationResponse.model_validate(lead.qualification)
            if lead.qualification is not None
            else None
        ),
        outbox=(
            OutboxSummaryResponse.model_validate(lead.outbox_event)
            if lead.outbox_event is not None
            else None
        ),
        notes=[LeadNoteResponse.model_validate(note) for note in lead.notes],
    )


@router.post(
    "/{lead_id}/replay",
    response_model=ReplayResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def replay_lead_delivery(
    lead_id: UUID,
    response: Response,
    ctx: TenantContext = Depends(get_tenant_context),
) -> ReplayResponse:
    """Re-trigger failed CRM delivery for the authenticated tenant reusing X-Delivery-ID."""
    response.headers["X-Correlation-ID"] = ctx.correlation_id

    lead_result = await ctx.session.execute(
        select(Lead)
        .where(Lead.id == lead_id, Lead.tenant_id == ctx.tenant.id)
        .with_for_update()
    )
    lead = lead_result.scalar_one_or_none()
    if lead is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found",
        )

    outbox_result = await ctx.session.execute(
        select(OutboxEvent)
        .where(OutboxEvent.lead_id == lead.id, OutboxEvent.tenant_id == ctx.tenant.id)
        .with_for_update()
    )
    outbox = outbox_result.scalar_one_or_none()

    if lead.status == LeadStatus.DISPATCHED.value or (
        outbox is not None and outbox.status == OutboxStatus.DISPATCHED.value
    ):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Lead has already been dispatched to CRM",
        )

    if outbox is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Lead has no CRM outbox delivery eligible for replay",
        )

    if outbox.status not in (
        OutboxStatus.DISPATCH_FAILED.value,
        OutboxStatus.DISPATCH_PENDING.value,
    ):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Outbox delivery is currently {outbox.status} and cannot be replayed",
        )

    now = datetime.now(timezone.utc)
    outbox.status = OutboxStatus.DISPATCH_PENDING.value
    outbox.next_attempt_at = now
    outbox.locked_at = None
    outbox.locked_by = None
    outbox.max_attempts = max(
        outbox.max_attempts,
        outbox.attempt_count + settings.CRM_MAX_ATTEMPTS,
    )
    outbox.correlation_id = ctx.correlation_id
    outbox.updated_at = now

    lead.status = LeadStatus.DISPATCH_PENDING.value
    lead.failure_reason = None
    lead.updated_at = now

    delivery_id = outbox.delivery_id
    tenant_id = ctx.tenant.id

    # Commit DB state strictly BEFORE publishing to Celery so workers see DISPATCH_PENDING
    await ctx.session.commit()

    await enqueue_crm_dispatch(
        lead_id=lead_id,
        tenant_id=tenant_id,
        correlation_id=ctx.correlation_id,
    )

    logger.info(
        "Replayed failed CRM delivery",
        extra={
            "event": "lead.replay_enqueued",
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "correlation_id": ctx.correlation_id,
        },
    )

    return ReplayResponse(
        lead_id=lead_id,
        status=LeadStatus.DISPATCH_PENDING.value,
        delivery_id=delivery_id,
        correlation_id=ctx.correlation_id,
        queued=True,
    )
