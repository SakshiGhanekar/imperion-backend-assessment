import asyncio
import json
import time
import uuid

import httpx
import pytest
from sqlalchemy import func, select, text

from app.config import settings
from app.db import system_session, tenant_transaction
from app.dependencies import hash_api_key
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxStatus,
    QualificationResult,
    Tenant,
)
from app.security import compute_webhook_signature
from app.services.legacy_processor import compute_delivery_id

API_BASE_URL = "http://127.0.0.1:8000"
MOCK_CRM_STATS_URL = "http://mock_services:8001/mock-crm/stats"


@pytest.fixture
async def m2_tenants():
    """Provision two isolated tenants using the non-superuser application role."""
    suffix = uuid.uuid4().hex[:8]
    api_key_a = f"m2_key_a_{suffix}"
    api_key_b = f"m2_key_b_{suffix}"
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"m2-alpha-{suffix}",
        name="M2 Alpha Inc",
        webhook_secret=f"m2_secret_a_{suffix}",
        api_key_hash=hash_api_key(api_key_a),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"m2-beta-{suffix}",
        name="M2 Beta LLC",
        webhook_secret=f"m2_secret_b_{suffix}",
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
    timeout_seconds: float = 20.0,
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


async def test_webhook_signature_validation_and_edge_latency(m2_tenants):
    """Verify raw-body HMAC-SHA256 verification (401 on failure) and <50ms edge latency."""
    tenant_a, _, _, _ = m2_tenants

    url = f"{API_BASE_URL}/v1/webhooks/{tenant_a.slug}/leads"
    raw_body = json.dumps(
        {
            "external_lead_id": f"sig-lead-{uuid.uuid4().hex[:8]}",
            "name": "Jordan Lee",
            "company": "Hyperion Labs",
            "email": "jordan@hyperion.io",
            "message": "Interested in annual plan",
        }
    ).encode("utf-8")
    valid_sig = compute_webhook_signature(tenant_a.webhook_secret, raw_body)

    async with httpx.AsyncClient(timeout=5.0) as client:
        # 1. Missing signature -> 401
        r_missing = await client.post(
            url, content=raw_body, headers={"Content-Type": "application/json"}
        )
        assert r_missing.status_code == 401

        # 2. Wrong signature -> 401
        r_bad = await client.post(
            url,
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": "0" * 64,
            },
        )
        assert r_bad.status_code == 401

        # 3. Tampered raw bytes (trailing space) with original signature -> 401
        r_tampered = await client.post(
            url,
            content=raw_body + b" ",
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": valid_sig,
            },
        )
        assert r_tampered.status_code == 401

        # 4. Valid prefixed `sha256=<hex>` signature -> 202 Accepted (warm-up)
        r_ok = await client.post(
            url,
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": f"sha256={valid_sig}",
                "X-Correlation-ID": "corr-sig-test",
            },
        )
        assert r_ok.status_code == 202
        assert r_ok.headers.get("X-Correlation-ID") == "corr-sig-test"
        body = r_ok.json()
        assert body["idempotent"] is False
        assert body["status"] == "INGESTED"

        # 5. Measure warm local edge latency (< 50ms) across 5 fresh webhooks
        latencies_ms: list[float] = []
        for idx in range(5):
            fresh_body = json.dumps(
                {
                    "external_lead_id": f"lat-lead-{idx}-{uuid.uuid4().hex[:6]}",
                    "name": f"Perf User {idx}",
                    "company": "FastCo",
                    "email": f"perf{idx}@fast.co",
                    "message": "Quick demo",
                }
            ).encode("utf-8")
            sig = compute_webhook_signature(tenant_a.webhook_secret, fresh_body)
            t0 = time.perf_counter()
            resp = await client.post(
                url,
                content=fresh_body,
                headers={
                    "Content-Type": "application/json",
                    "X-Imperion-Signature": sig,
                },
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            assert resp.status_code == 202
            latencies_ms.append(elapsed_ms)

        median_ms = sorted(latencies_ms)[len(latencies_ms) // 2]
        assert median_ms < 50.0, f"Median edge latency too high: {median_ms:.2f}ms ({latencies_ms})"


async def test_50_concurrent_identical_webhooks_create_single_lead_and_single_sync(m2_tenants):
    """Fire 50 parallel identical webhooks: expect 1 lead row, 1 qualification, 1 CRM sync, 0 conflicts."""
    tenant_a, _, _, _ = m2_tenants

    async with httpx.AsyncClient(timeout=5.0) as client:
        stats_before = (await client.get(MOCK_CRM_STATS_URL)).json()

    url = f"{API_BASE_URL}/v1/webhooks/{tenant_a.slug}/leads"
    external_id = f"burst-50-{uuid.uuid4().hex[:8]}"
    idem_key = f"idem-burst-50-{uuid.uuid4().hex[:8]}"
    raw_body = json.dumps(
        {
            "external_lead_id": external_id,
            "name": "Burst Buyer",
            "company": "Scale Corp",
            "email": "buyer@scale.io",
            "message": "50 simultaneous webhook retries!",
        }
    ).encode("utf-8")
    sig = compute_webhook_signature(tenant_a.webhook_secret, raw_body)
    headers = {
        "Content-Type": "application/json",
        "X-Imperion-Signature": sig,
        "X-Idempotency-Key": idem_key,
    }

    async with httpx.AsyncClient(
        timeout=10.0,
        limits=httpx.Limits(max_connections=60, max_keepalive_connections=60),
    ) as client:
        responses = await asyncio.gather(
            *[client.post(url, content=raw_body, headers=headers) for _ in range(50)]
        )

    statuses = [r.status_code for r in responses]
    assert all(code in (200, 202) for code in statuses), f"Unexpected status codes: {set(statuses)}"
    assert statuses.count(202) == 1
    assert statuses.count(200) == 49

    lead_ids = {r.json()["lead_id"] for r in responses}
    assert len(lead_ids) == 1
    lead_uuid = uuid.UUID(next(iter(lead_ids)))

    # Wait for live Celery worker to qualify and dispatch through mock CRM (503 -> 503 -> 200)
    lead = await _wait_for_lead_status(
        tenant_a.id, lead_uuid, {LeadStatus.DISPATCHED.value}, timeout_seconds=20.0
    )
    assert lead.status == LeadStatus.DISPATCHED.value

    async with tenant_transaction(tenant_a.id) as session:
        lead_count = (
            await session.execute(
                select(func.count(Lead.id)).where(Lead.external_lead_id == external_id)
            )
        ).scalar_one()
        qual_count = (
            await session.execute(
                select(func.count(QualificationResult.id)).where(
                    QualificationResult.lead_id == lead_uuid
                )
            )
        ).scalar_one()
        attempts = (
            await session.execute(
                select(DeliveryAttempt)
                .where(DeliveryAttempt.lead_id == lead_uuid)
                .order_by(DeliveryAttempt.attempt_number.asc())
            )
        ).scalars().all()
        assert lead_count == 1
        assert qual_count == 1
        assert [a.http_status for a in attempts] == [503, 503, 200]
        assert len({a.delivery_id for a in attempts}) == 1

    async with httpx.AsyncClient(timeout=5.0) as client:
        stats_after = (await client.get(MOCK_CRM_STATS_URL)).json()
    assert stats_after["duplicate_conflicts"] == stats_before["duplicate_conflicts"]

    # Also verify X-Idempotency-Key deduplicates even if external_lead_id changes
    second_body = json.dumps(
        {
            "external_lead_id": f"different-ext-{uuid.uuid4().hex[:6]}",
            "name": "Burst Buyer",
            "company": "Scale Corp",
            "email": "buyer@scale.io",
            "message": "Same X-Idempotency-Key retry",
        }
    ).encode("utf-8")
    sig2 = compute_webhook_signature(tenant_a.webhook_secret, second_body)
    async with httpx.AsyncClient(timeout=5.0) as client:
        r_dup_idem = await client.post(
            url,
            content=second_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": sig2,
                "X-Idempotency-Key": idem_key,
            },
        )
    assert r_dup_idem.status_code == 200
    assert r_dup_idem.json()["idempotent"] is True
    assert r_dup_idem.json()["lead_id"] == str(lead_uuid)


async def test_tenant_scoped_lead_apis_pagination_filtering_isolation_and_replay(m2_tenants):
    """Verify GET /v1/leads, GET /v1/leads/{id}, POST /v1/leads/{id}/replay & tenant isolation."""
    tenant_a, tenant_b, api_key_a, api_key_b = m2_tenants

    lead_a_hot_failed_id = uuid.uuid4()
    lead_a_warm_dispatched_id = uuid.uuid4()
    lead_a_ingested_id = uuid.uuid4()
    lead_b_failed_id = uuid.uuid4()

    async with tenant_transaction(tenant_a.id) as session_a:
        l1 = Lead(
            id=lead_a_hot_failed_id,
            tenant_id=tenant_a.id,
            external_lead_id="api-a-1",
            correlation_id="corr-a1",
            name="Alice Hot",
            company="Alpha",
            email="alice@alpha.io",
            status=LeadStatus.DISPATCH_FAILED.value,
            failure_reason="CRM 503 exhausted",
        )
        l2 = Lead(
            id=lead_a_warm_dispatched_id,
            tenant_id=tenant_a.id,
            external_lead_id="api-a-2",
            correlation_id="corr-a2",
            name="Aaron Warm",
            company="Alpha",
            email="aaron@alpha.io",
            status=LeadStatus.DISPATCHED.value,
        )
        l3 = Lead(
            id=lead_a_ingested_id,
            tenant_id=tenant_a.id,
            external_lead_id="api-a-3",
            correlation_id="corr-a3",
            name="Amy Ingested",
            company="Alpha",
            email="amy@alpha.io",
            status=LeadStatus.INGESTED.value,
        )
        session_a.add_all([l1, l2, l3])
        await session_a.flush()

        session_a.add_all(
            [
                QualificationResult(
                    id=uuid.uuid4(),
                    tenant_id=tenant_a.id,
                    lead_id=l1.id,
                    score=95,
                    tier="HOT",
                    intent_category="enterprise_demo",
                    reasoning="Urgent enterprise buyer.",
                    model_used="mock-llm",
                ),
                QualificationResult(
                    id=uuid.uuid4(),
                    tenant_id=tenant_a.id,
                    lead_id=l2.id,
                    score=65,
                    tier="WARM",
                    intent_category="evaluation",
                    reasoning="Evaluating options this quarter.",
                    model_used="mock-llm",
                ),
                OutboxEvent(
                    id=uuid.uuid4(),
                    tenant_id=tenant_a.id,
                    lead_id=l1.id,
                    delivery_id=compute_delivery_id(tenant_a.id, l1.id),
                    target_url=settings.MOCK_CRM_URL,
                    payload={"lead_id": str(l1.id), "email": "alice@alpha.io"},
                    correlation_id="corr-a1",
                    status=OutboxStatus.DISPATCH_FAILED.value,
                    attempt_count=2,
                    max_attempts=2,
                    last_http_status=503,
                    last_error="service_unavailable",
                ),
                OutboxEvent(
                    id=uuid.uuid4(),
                    tenant_id=tenant_a.id,
                    lead_id=l2.id,
                    delivery_id=compute_delivery_id(tenant_a.id, l2.id),
                    target_url=settings.MOCK_CRM_URL,
                    payload={"lead_id": str(l2.id), "email": "aaron@alpha.io"},
                    correlation_id="corr-a2",
                    status=OutboxStatus.DISPATCHED.value,
                    attempt_count=3,
                    max_attempts=5,
                    crm_record_id="crm_already_done",
                ),
            ]
        )

    async with tenant_transaction(tenant_b.id) as session_b:
        lb = Lead(
            id=lead_b_failed_id,
            tenant_id=tenant_b.id,
            external_lead_id="api-b-1",
            correlation_id="corr-b1",
            name="Bob Secret",
            company="Beta",
            email="bob@beta.io",
            status=LeadStatus.DISPATCH_FAILED.value,
        )
        session_b.add(lb)
        await session_b.flush()
        session_b.add(
            OutboxEvent(
                id=uuid.uuid4(),
                tenant_id=tenant_b.id,
                lead_id=lb.id,
                delivery_id=compute_delivery_id(tenant_b.id, lb.id),
                target_url=settings.MOCK_CRM_URL,
                payload={"lead_id": str(lb.id), "email": "bob@beta.io"},
                correlation_id="corr-b1",
                status=OutboxStatus.DISPATCH_FAILED.value,
                attempt_count=5,
                max_attempts=5,
            )
        )

    headers_a = {"Authorization": f"Bearer {api_key_a}"}
    headers_b = {"Authorization": f"Bearer {api_key_b}"}

    async with httpx.AsyncClient(timeout=5.0) as client:
        # 1. Unauthenticated request -> 401
        r_unauth = await client.get(f"{API_BASE_URL}/v1/leads")
        assert r_unauth.status_code == 401

        # 2. Pagination for Tenant A (never includes Tenant B!)
        r_page1 = await client.get(
            f"{API_BASE_URL}/v1/leads", params={"limit": 2, "offset": 0}, headers=headers_a
        )
        assert r_page1.status_code == 200
        p1 = r_page1.json()
        assert p1["total"] == 3
        assert len(p1["items"]) == 2
        assert p1["has_more"] is True
        assert all(item["tenant_id"] == str(tenant_a.id) for item in p1["items"])

        r_page2 = await client.get(
            f"{API_BASE_URL}/v1/leads", params={"limit": 2, "offset": 2}, headers=headers_a
        )
        assert r_page2.status_code == 200
        p2 = r_page2.json()
        assert len(p2["items"]) == 1
        assert p2["has_more"] is False

        # 3. Filter by status & tier
        r_hot = await client.get(
            f"{API_BASE_URL}/v1/leads",
            params={"status": "DISPATCH_FAILED", "tier": "HOT"},
            headers=headers_a,
        )
        assert r_hot.status_code == 200
        assert r_hot.json()["total"] == 1
        assert r_hot.json()["items"][0]["id"] == str(lead_a_hot_failed_id)

        # 4. Cross-tenant isolation: Tenant A gets 404 on Tenant B's lead fetch AND replay
        r_cross_get = await client.get(
            f"{API_BASE_URL}/v1/leads/{lead_b_failed_id}", headers=headers_a
        )
        assert r_cross_get.status_code == 404

        r_cross_replay = await client.post(
            f"{API_BASE_URL}/v1/leads/{lead_b_failed_id}/replay", headers=headers_a
        )
        assert r_cross_replay.status_code == 404

        # Tenant B sees ONLY its own lead
        r_b_list = await client.get(f"{API_BASE_URL}/v1/leads", headers=headers_b)
        assert r_b_list.status_code == 200
        assert r_b_list.json()["total"] == 1
        assert r_b_list.json()["items"][0]["id"] == str(lead_b_failed_id)

        # 5. Same-tenant detail fetch returns qualification + outbox
        r_detail = await client.get(
            f"{API_BASE_URL}/v1/leads/{lead_a_hot_failed_id}", headers=headers_a
        )
        assert r_detail.status_code == 200
        detail = r_detail.json()
        assert detail["qualification"]["score"] == 95
        assert detail["outbox"]["status"] == "DISPATCH_FAILED"
        original_delivery_id = detail["outbox"]["delivery_id"]

        # 6. Replay already-DISPATCHED lead -> 409 Conflict
        r_replay_done = await client.post(
            f"{API_BASE_URL}/v1/leads/{lead_a_warm_dispatched_id}/replay", headers=headers_a
        )
        assert r_replay_done.status_code == 409

        # 7. Replay DISPATCH_FAILED lead -> 202 Accepted, preserves X-Delivery-ID, live worker delivers!
        r_replay_ok = await client.post(
            f"{API_BASE_URL}/v1/leads/{lead_a_hot_failed_id}/replay",
            headers={**headers_a, "X-Correlation-ID": "corr-replay-1"},
        )
        assert r_replay_ok.status_code == 202
        replay_body = r_replay_ok.json()
        assert replay_body["status"] == "DISPATCH_PENDING"
        assert replay_body["delivery_id"] == original_delivery_id
        assert replay_body["correlation_id"] == "corr-replay-1"

    # Live Celery worker processes the replayed outbox event to DISPATCHED using the SAME X-Delivery-ID
    replayed_lead = await _wait_for_lead_status(
        tenant_a.id, lead_a_hot_failed_id, {LeadStatus.DISPATCHED.value}, timeout_seconds=20.0
    )
    assert replayed_lead.status == LeadStatus.DISPATCHED.value
    async with tenant_transaction(tenant_a.id) as session_a:
        outbox = (
            await session_a.execute(
                select(OutboxEvent).where(OutboxEvent.lead_id == lead_a_hot_failed_id)
            )
        ).scalar_one()
        assert outbox.delivery_id == original_delivery_id
        assert outbox.status == OutboxStatus.DISPATCHED.value
        assert outbox.crm_record_id is not None
