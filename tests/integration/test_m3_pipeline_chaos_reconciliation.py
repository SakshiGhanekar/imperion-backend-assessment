import asyncio
from datetime import datetime, timedelta, timezone
import json
import time
import uuid

import httpx
import pytest
import redis.asyncio as aioredis
from sqlalchemy import select, text

from app.config import settings
from app.db import system_session, tenant_transaction
from app.dependencies import hash_api_key
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxStatus,
    Tenant,
)
from app.security import compute_webhook_signature
from app.services.legacy_processor import compute_delivery_id
from app.services.llm_qualifier import (
    LLMPermanentValidationError,
    LLMTransientError,
    qualify_lead_with_llm,
)
from app.services.outbox_dispatcher import run_lead_qualification

API_BASE_URL = "http://127.0.0.1:8000"
MOCK_CRM_STATS_URL = "http://mock_services:8001/mock-crm/stats"


@pytest.fixture
async def m3_tenants():
    suffix = uuid.uuid4().hex[:8]
    api_key_a = f"m3_key_a_{suffix}"
    api_key_b = f"m3_key_b_{suffix}"
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"m3-alpha-{suffix}",
        name="M3 Alpha",
        webhook_secret=f"m3_secret_a_{suffix}",
        api_key_hash=hash_api_key(api_key_a),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"m3-beta-{suffix}",
        name="M3 Beta",
        webhook_secret=f"m3_secret_b_{suffix}",
        api_key_hash=hash_api_key(api_key_b),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )

    async with system_session() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    yield tenant_a, tenant_b, api_key_a, api_key_b

    for tenant in (tenant_a, tenant_b):
        async with tenant_transaction(tenant.id) as session:
            await session.execute(
                text("DELETE FROM leads WHERE tenant_id = :tid"),
                {"tid": str(tenant.id)},
            )
    async with system_session() as session:
        async with session.begin():
            await session.execute(
                text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                {"a": str(tenant_a.id), "b": str(tenant_b.id)},
            )


async def _wait_for_lead_status(
    tenant_id: uuid.UUID,
    lead_id: uuid.UUID,
    expected_statuses: set[str],
    timeout_seconds: float = 25.0,
) -> Lead:
    deadline = time.monotonic() + timeout_seconds
    last_status = None
    while time.monotonic() < deadline:
        async with tenant_transaction(tenant_id) as session:
            lead = (
                await session.execute(
                    select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                )
            ).scalar_one_or_none()
            if lead is not None:
                last_status = lead.status
                if lead.status in expected_statuses:
                    return lead
        await asyncio.sleep(0.25)
    raise AssertionError(
        f"Lead {lead_id} did not reach {expected_statuses} within {timeout_seconds}s "
        f"(last status: {last_status})"
    )


async def test_poison_pill_malformed_llm_json_routes_to_failed_permanent_and_dlq(m3_tenants):
    """TRIGGER_MALFORMED_JSON exhausts bounded self-correction retries -> FAILED_PERMANENT + Redis DLQ."""
    tenant_a, _, api_key_a, _ = m3_tenants

    # Drain any stale DLQ items before test
    r = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    try:
        while await r.lpop("dlq") is not None:
            pass
    finally:
        await r.aclose()

    url = f"{API_BASE_URL}/v1/webhooks/{tenant_a.slug}/leads"
    raw_body = json.dumps(
        {
            "external_lead_id": f"poison-{uuid.uuid4().hex[:8]}",
            "name": "Poison Lead",
            "company": "Broken JSON Corp",
            "email": "poison@broken.io",
            "message": "Please TRIGGER_MALFORMED_JSON in mock LLM",
        }
    ).encode("utf-8")
    sig = compute_webhook_signature(tenant_a.webhook_secret, raw_body)

    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(
            url,
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": sig,
                "X-Correlation-ID": "corr-poison-1",
            },
        )
        assert resp.status_code == 202
        lead_id = uuid.UUID(resp.json()["lead_id"])

    lead = await _wait_for_lead_status(
        tenant_a.id, lead_id, {LeadStatus.FAILED_PERMANENT.value}, timeout_seconds=15.0
    )
    assert lead.status == LeadStatus.FAILED_PERMANENT.value
    assert lead.failure_reason is not None
    assert lead.failure_diagnostics is not None
    assert lead.failure_diagnostics["attempt_count"] == 1 + settings.LLM_MAX_VALIDATION_RETRIES
    assert lead.failure_diagnostics["error_type"] == "LLMPermanentValidationError"
    assert lead.failure_diagnostics["correlation_id"] == "corr-poison-1"

    # Verify actionable diagnostic record landed in durable Redis `dlq` queue
    r = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    try:
        dlq_items = await r.lrange("dlq", 0, -1)
        assert len(dlq_items) >= 1
        assert any(str(lead_id) in item for item in dlq_items)
        # Clean up DLQ after verifying
        while await r.lpop("dlq") is not None:
            pass
    finally:
        await r.aclose()

    # Verify API returns failure diagnostics cleanly for the authenticated tenant
    async with httpx.AsyncClient(timeout=5.0) as client:
        detail = (
            await client.get(
                f"{API_BASE_URL}/v1/leads/{lead_id}",
                headers={"Authorization": f"Bearer {api_key_a}"},
            )
        ).json()
        assert detail["status"] == "FAILED_PERMANENT"
        assert detail["failure_diagnostics"]["attempt_count"] == 3


async def test_llm_self_correction_recovery_and_transient_classification():
    """Verify malformed JSON recovers on retry #2, and 429/503 raises LLMTransientError."""
    lead_id = uuid.uuid4()
    tenant_id = uuid.uuid4()

    # 1. Malformed JSON on call 1 -> valid JSON on self-correction retry #2
    calls = {"n": 0}

    def _self_correcting_handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, text='{"score": 82, "tier": "HOT", "intent_category": "broken')
        return httpx.Response(
            200,
            json={
                "score": 88,
                "tier": "HOT",
                "intent_category": "enterprise_demo",
                "reasoning": "Recovered cleanly on bounded self-correction attempt.",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_self_correcting_handler)) as client:
        envelope = await qualify_lead_with_llm(
            lead_id=lead_id,
            tenant_id=tenant_id,
            name="Retry User",
            company="TestCo",
            email="retry@test.co",
            message="Need demo",
            source_metadata={},
            correlation_id="corr-self-correct",
            client=client,
        )
        assert calls["n"] == 2
        assert envelope.attempt_count == 2
        assert envelope.output.score == 88
        assert envelope.output.tier.value == "HOT"

    # 2. HTTP 429 raises LLMTransientError for Celery exponential backoff + jitter
    def _rate_limit_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"error": "rate_limited"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_rate_limit_handler)) as client:
        with pytest.raises(LLMTransientError) as exc_info:
            await qualify_lead_with_llm(
                lead_id=lead_id,
                tenant_id=tenant_id,
                name="Rate Limited",
                company="TestCo",
                email="rl@test.co",
                message="Need demo",
                source_metadata={},
                correlation_id="corr-429",
                client=client,
            )
        assert exc_info.value.status_code == 429

    # 3. Reasoning > 250 chars fails strict Pydantic validation across all bounded retries
    def _oversized_reasoning_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "score": 70,
                "tier": "WARM",
                "intent_category": "evaluation",
                "reasoning": "x" * 251,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_oversized_reasoning_handler)) as client:
        with pytest.raises(LLMPermanentValidationError) as exc_info:
            await qualify_lead_with_llm(
                lead_id=lead_id,
                tenant_id=tenant_id,
                name="Oversized",
                company="TestCo",
                email="over@test.co",
                message="Need demo",
                source_metadata={},
                correlation_id="corr-over",
                client=client,
            )
        assert exc_info.value.attempt_count == 1 + settings.LLM_MAX_VALIDATION_RETRIES


async def test_celery_beat_reconciliation_recovers_stuck_pending_and_crashed_worker_leases(m3_tenants):
    """Verify live Celery Beat recovers:
    1) A DISPATCH_PENDING row stuck past SLA (simulating crash between DB commit & Redis enqueue), AND
    2) A PROCESSING row with an expired lease (simulating worker crash mid-HTTP dispatch),
    delivering both through mock CRM 503->503->200 with 0 duplicate conflicts.
    """
    tenant_a, _, _, _ = m3_tenants

    async with httpx.AsyncClient(timeout=5.0) as client:
        stats_before = (await client.get(MOCK_CRM_STATS_URL)).json()

    stuck_pending_lead_id = uuid.uuid4()
    crashed_worker_lead_id = uuid.uuid4()
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=max(settings.OUTBOX_SLA_SECONDS, settings.OUTBOX_LEASE_SECONDS) + 30)

    async with tenant_transaction(tenant_a.id) as session:
        l_pending = Lead(
            id=stuck_pending_lead_id,
            tenant_id=tenant_a.id,
            external_lead_id=f"beat-pending-{uuid.uuid4().hex[:6]}",
            correlation_id="corr-beat-pending",
            name="Stuck Pending",
            company="Outbox Corp",
            email="pending@outbox.io",
            status=LeadStatus.DISPATCH_PENDING.value,
        )
        l_crashed = Lead(
            id=crashed_worker_lead_id,
            tenant_id=tenant_a.id,
            external_lead_id=f"beat-crashed-{uuid.uuid4().hex[:6]}",
            correlation_id="corr-beat-crashed",
            name="Crashed Worker",
            company="Outbox Corp",
            email="crashed@outbox.io",
            status=LeadStatus.DISPATCH_PENDING.value,
        )
        session.add_all([l_pending, l_crashed])
        await session.flush()

        # Row 1: Stuck in DISPATCH_PENDING past SLA (never enqueued to Redis!)
        ob_pending = OutboxEvent(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            lead_id=l_pending.id,
            delivery_id=compute_delivery_id(tenant_a.id, l_pending.id),
            target_url=settings.MOCK_CRM_URL,
            payload={"lead_id": str(l_pending.id), "email": l_pending.email},
            correlation_id="corr-beat-pending",
            status=OutboxStatus.DISPATCH_PENDING.value,
            attempt_count=0,
            max_attempts=5,
            next_attempt_at=stale_time,
            updated_at=stale_time,
        )
        # Row 2: Abandoned in PROCESSING past lease TTL (simulates dead worker!)
        ob_crashed = OutboxEvent(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            lead_id=l_crashed.id,
            delivery_id=compute_delivery_id(tenant_a.id, l_crashed.id),
            target_url=settings.MOCK_CRM_URL,
            payload={"lead_id": str(l_crashed.id), "email": l_crashed.email},
            correlation_id="corr-beat-crashed",
            status=OutboxStatus.PROCESSING.value,
            attempt_count=0,
            max_attempts=5,
            next_attempt_at=stale_time,
            locked_at=stale_time,
            locked_by="dead-worker:999",
            updated_at=stale_time,
        )
        session.add_all([ob_pending, ob_crashed])

    # Wait for live celery_beat (scheduled every 10s) to discover, claim, and dispatch BOTH rows!
    recovered_1, recovered_2 = await asyncio.gather(
        _wait_for_lead_status(
            tenant_a.id, stuck_pending_lead_id, {LeadStatus.DISPATCHED.value}, timeout_seconds=25.0
        ),
        _wait_for_lead_status(
            tenant_a.id, crashed_worker_lead_id, {LeadStatus.DISPATCHED.value}, timeout_seconds=25.0
        ),
    )
    assert recovered_1.status == LeadStatus.DISPATCHED.value
    assert recovered_2.status == LeadStatus.DISPATCHED.value

    async with tenant_transaction(tenant_a.id) as session:
        for lid in (stuck_pending_lead_id, crashed_worker_lead_id):
            outbox = (
                await session.execute(select(OutboxEvent).where(OutboxEvent.lead_id == lid))
            ).scalar_one()
            attempts = (
                await session.execute(
                    select(DeliveryAttempt)
                    .where(DeliveryAttempt.lead_id == lid)
                    .order_by(DeliveryAttempt.attempt_number.asc())
                )
            ).scalars().all()
            assert outbox.status == OutboxStatus.DISPATCHED.value
            assert outbox.crm_record_id is not None
            assert [a.http_status for a in attempts] == [503, 503, 200]
            assert len({a.delivery_id for a in attempts}) == 1

    async with httpx.AsyncClient(timeout=5.0) as client:
        stats_after = (await client.get(MOCK_CRM_STATS_URL)).json()
    assert stats_after["duplicate_conflicts"] == stats_before["duplicate_conflicts"]


async def test_worker_tenant_isolation_enforced_by_rls(m3_tenants):
    """A worker task invoked with Tenant B's tenant_id cannot access Tenant A's lead."""
    tenant_a, tenant_b, _, _ = m3_tenants
    lead_a_id = uuid.uuid4()

    async with tenant_transaction(tenant_a.id) as session:
        session.add(
            Lead(
                id=lead_a_id,
                tenant_id=tenant_a.id,
                external_lead_id=f"iso-worker-{uuid.uuid4().hex[:6]}",
                correlation_id="corr-iso",
                name="Tenant A Lead",
                email="a@alpha.io",
                status=LeadStatus.INGESTED.value,
            )
        )

    # Attempt to qualify Tenant A's lead under Tenant B's RLS context -> must skip as not found
    result = await run_lead_qualification(
        lead_id=lead_a_id,
        tenant_id=tenant_b.id,
        correlation_id="corr-cross-worker",
    )
    assert result == {"status": "skipped", "reason": "lead_not_found"}

    # Verify Tenant A's lead remains completely untouched in INGESTED status
    async with tenant_transaction(tenant_a.id) as session:
        lead_a = (
            await session.execute(select(Lead).where(Lead.id == lead_a_id))
        ).scalar_one()
        assert lead_a.status == LeadStatus.INGESTED.value
