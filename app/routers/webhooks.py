"""Low-latency, HMAC-authenticated, concurrency-safe webhook ingestion edge."""

import json
import logging

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from app.db import tenant_transaction
from app.dependencies import get_correlation_id, get_webhook_tenant
from app.schemas import WebhookAckResponse
from app.security import verify_webhook_signature
from app.services.legacy_processor import (
    ingest_lead_idempotently,
    parse_and_validate_lead_payload,
)
from app.services.task_dispatcher import enqueue_qualify_lead

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])


@router.post(
    "/{tenant_slug}/leads",
    response_model=WebhookAckResponse,
    responses={
        200: {"description": "Duplicate webhook accepted idempotently"},
        202: {"description": "New lead persisted and queued for AI qualification"},
        401: {"description": "Missing or invalid X-Imperion-Signature"},
        404: {"description": "Tenant not found"},
    },
)
async def ingest_lead_webhook(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_imperion_signature: str | None = Header(default=None, alias="X-Imperion-Signature"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
    correlation_id: str = Depends(get_correlation_id),
) -> JSONResponse:
    """Authenticate raw webhook bytes via HMAC-SHA256, persist idempotently, and enqueue."""
    # 1. Fail fast on missing signature without logging secrets or parsing JSON
    if not x_imperion_signature:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-Imperion-Signature header",
        )

    # 2. Read raw bytes BEFORE JSON parsing so HMAC matches exact wire payload
    raw_body = await request.body()

    # 3. Resolve tenant and verify HMAC-SHA256 in constant time
    tenant = await get_webhook_tenant(tenant_slug)
    if not verify_webhook_signature(tenant.webhook_secret, raw_body, x_imperion_signature):
        logger.warning(
            "Webhook signature verification failed",
            extra={
                "event": "webhook.signature_rejected",
                "tenant_id": str(tenant.id),
                "correlation_id": correlation_id,
            },
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid X-Imperion-Signature",
        )

    # 4. Parse JSON and validate lead schema via refactored legacy_processor
    try:
        raw_payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Request body must be valid UTF-8 JSON",
        ) from exc

    try:
        validated_payload = parse_and_validate_lead_payload(raw_payload)
    except (ValidationError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        ) from exc

    # 5. Atomic idempotent persistence under transaction-local PostgreSQL RLS
    async with tenant_transaction(tenant.id) as session:
        lead, created = await ingest_lead_idempotently(
            session,
            tenant_id=tenant.id,
            payload=validated_payload,
            correlation_id=correlation_id,
            idempotency_key=x_idempotency_key,
        )
        lead_id = lead.id
        lead_external_id = lead.external_lead_id
        lead_status = lead.status
        lead_correlation_id = lead.correlation_id

    # 6. Only the single winning insert commits and enqueues the qualification job
    if created:
        await enqueue_qualify_lead(
            lead_id=lead_id,
            tenant_id=tenant.id,
            correlation_id=lead_correlation_id,
        )
        logger.info(
            "Lead ingested and queued for qualification",
            extra={
                "event": "webhook.lead_ingested",
                "tenant_id": str(tenant.id),
                "lead_id": str(lead_id),
                "correlation_id": lead_correlation_id,
            },
        )
        ack = WebhookAckResponse(
            lead_id=lead_id,
            external_lead_id=lead_external_id,
            status=lead_status,
            idempotent=False,
            correlation_id=lead_correlation_id,
        )
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content=ack.model_dump(mode="json"),
            headers={"X-Correlation-ID": lead_correlation_id},
        )

    logger.info(
        "Duplicate webhook accepted idempotently",
        extra={
            "event": "webhook.duplicate_ignored",
            "tenant_id": str(tenant.id),
            "lead_id": str(lead_id),
            "correlation_id": correlation_id,
        },
    )
    ack = WebhookAckResponse(
        lead_id=lead_id,
        external_lead_id=lead_external_id,
        status=lead_status,
        idempotent=True,
        correlation_id=correlation_id,
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=ack.model_dump(mode="json"),
        headers={"X-Correlation-ID": correlation_id},
    )
