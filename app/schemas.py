from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class WebhookAckResponse(BaseModel):
    lead_id: UUID
    external_lead_id: str
    status: str
    idempotent: bool
    correlation_id: str


class QualificationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    score: int
    tier: str
    intent_category: str
    reasoning: str
    model_used: str
    attempt_count: int
    created_at: datetime


class OutboxSummaryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    delivery_id: str
    status: str
    attempt_count: int
    max_attempts: int
    last_http_status: int | None = None
    last_error: str | None = None
    crm_record_id: str | None = None
    next_attempt_at: datetime
    dispatched_at: datetime | None = None
    updated_at: datetime


class LeadNoteResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    content: str
    created_at: datetime


class LeadSummaryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    tenant_id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    status: str
    correlation_id: str
    scored_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    qualification: QualificationResponse | None = None


class LeadDetailResponse(LeadSummaryResponse):
    message: str
    source_metadata: dict[str, Any]
    failure_reason: str | None = None
    failure_diagnostics: dict[str, Any] | None = None
    notes: list[LeadNoteResponse] = []
    outbox: OutboxSummaryResponse | None = None


class LeadListResponse(BaseModel):
    items: list[LeadSummaryResponse]
    total: int
    limit: int
    offset: int
    has_more: bool


class ReplayResponse(BaseModel):
    lead_id: UUID
    status: str
    delivery_id: str
    correlation_id: str
    queued: bool
