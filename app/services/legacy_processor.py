"""Refactored legacy lead ingestion & CRM forwarding service.

Preserved from the starter repository and audited/remediated for:
- Strict multi-tenant isolation (explicit `tenant_id` scoping + PostgreSQL RLS).
- Concurrency-safe idempotency (`INSERT ... ON CONFLICT DO NOTHING RETURNING`).
- Async SQLAlchemy safety (`selectinload(Lead.notes)` preventing `MissingGreenlet`).
- Non-blocking async HTTP (`httpx.AsyncClient` replacing blocking `requests.post`).
- Dual-write durability (transactional `OutboxEvent` instead of swallowed fire-and-forget).
- Deterministic `X-Delivery-ID` header propagation and honest delivery state reporting.
"""

from dataclasses import dataclass
import logging
import re
import time
from typing import Any
from urllib.parse import urlparse
from uuid import UUID, NAMESPACE_URL, uuid4, uuid5

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.config import settings
from app.db import set_tenant_context
from app.models import Lead, LeadStatus, OutboxEvent, OutboxStatus, Tenant

logger = logging.getLogger(__name__)

_EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


class CRMDeliveryError(Exception):
    """Base error raised when downstream CRM delivery fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        response_body: dict[str, Any] | None = None,
        duration_ms: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.response_body = response_body
        self.duration_ms = duration_ms


class CRMTransientError(CRMDeliveryError):
    """Retryable upstream CRM failure (429/5xx/network timeout)."""


class CRMDuplicateConflictError(CRMDeliveryError):
    """Downstream CRM returned 409 indicating this X-Delivery-ID was already synced."""


class CRMPermanentError(CRMDeliveryError):
    """Non-retryable CRM client error (e.g., 400/401/403/404/422)."""


@dataclass(slots=True)
class CRMForwardResult:
    status_code: int
    body: dict[str, Any]
    duration_ms: int
    delivery_id: str


class LegacyLeadPayload(BaseModel):
    """Validated inbound lead payload preventing null-string coercion and column overflows."""

    model_config = ConfigDict(extra="allow")

    external_lead_id: str = Field(..., min_length=1, max_length=255)
    email: str = Field(..., min_length=3, max_length=255)
    name: str = Field(default="", max_length=255)
    company: str = Field(default="", max_length=255)
    message: str = Field(default="", max_length=10000)
    source_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", "name", "company", "message", mode="before")
    @classmethod
    def _validate_strings(cls, value: Any) -> str:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise ValueError("Field must be a string")
        return value.strip()

    @field_validator("external_lead_id")
    @classmethod
    def _validate_external_lead_id(cls, value: str) -> str:
        if not value:
            raise ValueError("external_lead_id must not be blank")
        return value

    @field_validator("email", mode="before")
    @classmethod
    def _validate_email(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("email must be a valid string")
        cleaned = value.strip()
        if not _EMAIL_PATTERN.match(cleaned):
            raise ValueError("email must be a valid email address")
        return cleaned

    @field_validator("source_metadata", mode="before")
    @classmethod
    def _validate_source_metadata(cls, value: Any) -> dict[str, Any]:
        if value is None:
            return {}
        if not isinstance(value, dict):
            raise ValueError("source_metadata must be a JSON object")
        return value


def compute_delivery_id(tenant_id: UUID, lead_id: UUID) -> str:
    """Derive a deterministic X-Delivery-ID reused across all retries and replays."""
    deterministic_uuid = uuid5(
        NAMESPACE_URL, f"imperion:crm-delivery:{tenant_id}:{lead_id}"
    )
    return f"del_{deterministic_uuid.hex}"


def validate_crm_url(url: str) -> str:
    """Ensure outbound CRM target URL uses an allowed HTTP(S) scheme and host."""
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid CRM webhook URL; must be http or https with host")
    return url.strip()


def parse_and_validate_lead_payload(raw_payload: dict[str, Any]) -> LegacyLeadPayload:
    """Validate and normalize an inbound webhook payload."""
    if not isinstance(raw_payload, dict):
        raise ValueError("Payload must be a JSON object")
    parsed = LegacyLeadPayload.model_validate(raw_payload)
    # Preserve unknown top-level metadata fields cleanly inside source_metadata
    if parsed.model_extra:
        merged_metadata = dict(parsed.source_metadata)
        for key, value in parsed.model_extra.items():
            if key not in merged_metadata:
                merged_metadata[key] = value
        parsed = parsed.model_copy(update={"source_metadata": merged_metadata})
    return parsed


async def ingest_lead_idempotently(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    payload: LegacyLeadPayload,
    correlation_id: str,
    idempotency_key: str | None = None,
) -> tuple[Lead, bool]:
    """Atomically insert a tenant-scoped lead without TOCTOU races or IntegrityError.

    Must be called inside an active transaction. Explicitly binds PostgreSQL
    transaction-local RLS context (`SET LOCAL app.current_tenant_id`).
    Does NOT commit the transaction so callers retain full atomicity control.
    """
    await set_tenant_context(session, tenant_id)

    clean_idem_key = (
        idempotency_key.strip()[:255]
        if idempotency_key and idempotency_key.strip()
        else None
    )

    stmt = (
        pg_insert(Lead)
        .values(
            id=uuid4(),
            tenant_id=tenant_id,
            external_lead_id=payload.external_lead_id,
            idempotency_key=clean_idem_key,
            correlation_id=correlation_id,
            name=payload.name,
            company=payload.company,
            email=payload.email,
            message=payload.message,
            source_metadata=payload.source_metadata,
            status=LeadStatus.INGESTED.value,
        )
        .on_conflict_do_nothing()
        .returning(Lead.id)
    )
    inserted_lead_id = (await session.execute(stmt)).scalar_one_or_none()

    if inserted_lead_id is not None:
        result = await session.execute(
            select(Lead)
            .options(selectinload(Lead.notes), selectinload(Lead.qualification))
            .where(Lead.id == inserted_lead_id, Lead.tenant_id == tenant_id)
        )
        lead = result.scalar_one()
        return lead, True

    # Conflict on either (tenant_id, external_lead_id) or (tenant_id, idempotency_key)
    conflict_predicates = [Lead.external_lead_id == payload.external_lead_id]
    if clean_idem_key is not None:
        conflict_predicates.append(Lead.idempotency_key == clean_idem_key)

    existing_result = await session.execute(
        select(Lead)
        .options(selectinload(Lead.notes), selectinload(Lead.qualification))
        .where(Lead.tenant_id == tenant_id, or_(*conflict_predicates))
        .order_by(Lead.created_at.asc())
        .limit(1)
    )
    existing_lead = existing_result.scalar_one()
    return existing_lead, False


async def build_crm_payload(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    lead_id: UUID,
    qualification_data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a canonical outbound CRM payload with eager-loaded notes (async-safe)."""
    await set_tenant_context(session, tenant_id)

    result = await session.execute(
        select(Lead)
        .options(selectinload(Lead.notes), selectinload(Lead.qualification))
        .where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
    )
    lead = result.scalar_one_or_none()
    if lead is None:
        raise ValueError(f"Lead {lead_id} not found for tenant {tenant_id}")

    note_entries = [note.content for note in lead.notes]
    qual_payload = qualification_data
    if qual_payload is None and lead.qualification is not None:
        qual_payload = {
            "score": lead.qualification.score,
            "tier": lead.qualification.tier,
            "intent_category": lead.qualification.intent_category,
            "reasoning": lead.qualification.reasoning,
            "model_used": lead.qualification.model_used,
        }

    outbound_payload: dict[str, Any] = {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "source_metadata": lead.source_metadata,
        "notes": note_entries,
    }
    if qual_payload is not None:
        outbound_payload["qualification"] = qual_payload
    return outbound_payload


async def forward_lead_to_crm(
    *,
    target_crm_url: str,
    outbound_payload: dict[str, Any],
    delivery_id: str,
    correlation_id: str | None = None,
    timeout_seconds: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> CRMForwardResult:
    """Asynchronously POST a lead payload to the tenant CRM with X-Delivery-ID.

    Never swallows errors and never blocks the asyncio event loop.
    """
    validated_url = validate_crm_url(target_crm_url)
    timeout = timeout_seconds or settings.CRM_TIMEOUT_SECONDS

    headers = {
        "Content-Type": "application/json",
        "X-Delivery-ID": delivery_id,
    }
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id

    started = time.perf_counter()
    try:
        if client is not None:
            response = await client.post(
                validated_url,
                json=outbound_payload,
                headers=headers,
                timeout=timeout,
            )
        else:
            async with httpx.AsyncClient(timeout=timeout) as managed_client:
                response = await managed_client.post(
                    validated_url,
                    json=outbound_payload,
                    headers=headers,
                )
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        raise CRMTransientError(
            f"CRM network error: {type(exc).__name__}",
            status_code=None,
            duration_ms=elapsed_ms,
        ) from exc

    elapsed_ms = int((time.perf_counter() - started) * 1000)
    try:
        parsed_body = response.json()
        if not isinstance(parsed_body, dict):
            parsed_body = {"raw": parsed_body}
    except ValueError:
        parsed_body = {"raw_text": response.text[:500]}

    if 200 <= response.status_code < 300:
        return CRMForwardResult(
            status_code=response.status_code,
            body=parsed_body,
            duration_ms=elapsed_ms,
            delivery_id=delivery_id,
        )

    if response.status_code == 409:
        raise CRMDuplicateConflictError(
            "CRM reported duplicate delivery conflict",
            status_code=409,
            response_body=parsed_body,
            duration_ms=elapsed_ms,
        )

    if response.status_code in _TRANSIENT_HTTP_STATUSES:
        raise CRMTransientError(
            f"CRM returned transient HTTP {response.status_code}",
            status_code=response.status_code,
            response_body=parsed_body,
            duration_ms=elapsed_ms,
        )

    raise CRMPermanentError(
        f"CRM returned non-retryable HTTP {response.status_code}",
        status_code=response.status_code,
        response_body=parsed_body,
        duration_ms=elapsed_ms,
    )


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Refactored entry point: validate, ingest idempotently, and stage durable outbox.

    Unlike the original starter implementation, this function:
    1. Strictly enforces tenant scoping and PostgreSQL RLS.
    2. Prevents TOCTOU duplicates with `INSERT ... ON CONFLICT DO NOTHING`.
    3. Eager-loads `Lead.notes` (no `MissingGreenlet` crash).
    4. Writes a transactional `OutboxEvent` with deterministic `X-Delivery-ID`
       instead of performing a blocking `requests.post` call inside the HTTP path.
    5. Does not swallow failures or falsely report `"forwarded": True`.
    """
    parsed = parse_and_validate_lead_payload(raw_payload)
    resolved_correlation_id = correlation_id or str(uuid4())

    tenant_result = await session.execute(
        select(Tenant).where(Tenant.id == tenant_id)
    )
    tenant = tenant_result.scalar_one_or_none()
    if tenant is None:
        raise ValueError(f"Unknown tenant: {tenant_id}")

    target_crm_url = validate_crm_url(tenant.crm_webhook_url or settings.MOCK_CRM_URL)

    lead, created = await ingest_lead_idempotently(
        session,
        tenant_id=tenant_id,
        payload=parsed,
        correlation_id=resolved_correlation_id,
        idempotency_key=idempotency_key,
    )

    outbound_payload = await build_crm_payload(
        session,
        tenant_id=tenant_id,
        lead_id=lead.id,
    )
    delivery_id = compute_delivery_id(tenant_id, lead.id)

    outbox_stmt = (
        pg_insert(OutboxEvent)
        .values(
            id=uuid4(),
            tenant_id=tenant_id,
            lead_id=lead.id,
            delivery_id=delivery_id,
            event_type="CRM_LEAD_DISPATCH",
            target_url=target_crm_url,
            payload=outbound_payload,
            correlation_id=resolved_correlation_id,
            status=OutboxStatus.DISPATCH_PENDING.value,
            max_attempts=settings.CRM_MAX_ATTEMPTS,
        )
        .on_conflict_do_nothing(index_elements=["lead_id"])
    )
    await session.execute(outbox_stmt)
    if created:
        lead.status = LeadStatus.DISPATCH_PENDING.value
        await session.flush()

    logger.info(
        "Staged lead for durable CRM outbox dispatch",
        extra={
            "event": "legacy_lead_staged",
            "tenant_id": str(tenant_id),
            "lead_id": str(lead.id),
            "correlation_id": resolved_correlation_id,
        },
    )

    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "created": created,
        "delivery_id": delivery_id,
        "forwarded": False,
        "queued_for_dispatch": True,
        "crm_response": None,
    }
