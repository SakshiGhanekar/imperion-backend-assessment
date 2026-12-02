import asyncio
import json
import time
import uuid

import httpx
import pytest
from sqlalchemy import select, text

from app.config import settings
from app.db import system_session, tenant_transaction
from app.dependencies import hash_api_key
from app.models import Lead, LeadStatus, OutboxEvent, Tenant
from app.security import compute_webhook_signature

API_BASE_URL = "http://127.0.0.1:8000"


@pytest.fixture
async def m4_tenant():
    suffix = uuid.uuid4().hex[:8]
    api_key = f"m4_key_{suffix}"
    tenant = Tenant(
        id=uuid.uuid4(),
        slug=f"m4-obs-{suffix}",
        name="M4 Observability Corp",
        webhook_secret=f"m4_secret_{suffix}",
        api_key_hash=hash_api_key(api_key),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )
    async with system_session() as session:
        async with session.begin():
            session.add(tenant)

    yield tenant, api_key

    async with tenant_transaction(tenant.id) as session:
        await session.execute(
            text("DELETE FROM leads WHERE tenant_id = :tid"),
            {"tid": str(tenant.id)},
        )
    async with system_session() as session:
        async with session.begin():
            await session.execute(
                text("DELETE FROM tenants WHERE id = :tid"),
                {"tid": str(tenant.id)},
            )


async def test_health_ready_verifies_postgres_redis_and_celery_workers():
    """GET /health/ready must actively confirm live Postgres, Redis, and >=1 Celery worker."""
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(f"{API_BASE_URL}/health/ready")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "ready"
    assert body["checks"]["postgres"]["status"] == "ok"
    assert body["checks"]["redis"]["status"] == "ok"
    assert body["checks"]["celery_workers"]["status"] == "ok"
    assert body["checks"]["celery_workers"]["workers"] >= 1


async def test_correlation_id_propagates_end_to_end_through_outbox(m4_tenant):
    """Verify X-Correlation-ID propagates from webhook -> DB Lead -> OutboxEvent -> API response."""
    tenant, api_key = m4_tenant
    corr_id = f"corr-e2e-{uuid.uuid4().hex[:10]}"
    raw_body = json.dumps(
        {
            "external_lead_id": f"corr-lead-{uuid.uuid4().hex[:8]}",
            "name": "Traceable Lead",
            "company": "Observability Inc",
            "email": "trace@obs.io",
            "message": "Enterprise demo inquiry",
        }
    ).encode("utf-8")
    sig = compute_webhook_signature(tenant.webhook_secret, raw_body)

    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(
            f"{API_BASE_URL}/v1/webhooks/{tenant.slug}/leads",
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Imperion-Signature": sig,
                "X-Correlation-ID": corr_id,
            },
        )
        assert resp.status_code == 202
        assert resp.headers.get("X-Correlation-ID") == corr_id
        lead_id = uuid.UUID(resp.json()["lead_id"])

    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        async with tenant_transaction(tenant.id) as session:
            lead = (
                await session.execute(select(Lead).where(Lead.id == lead_id))
            ).scalar_one()
            if lead.status == LeadStatus.DISPATCHED.value:
                outbox = (
                    await session.execute(
                        select(OutboxEvent).where(OutboxEvent.lead_id == lead_id)
                    )
                ).scalar_one()
                assert lead.correlation_id == corr_id
                assert outbox.correlation_id == corr_id
                break
        await asyncio.sleep(0.25)
    else:
        raise AssertionError("Lead did not reach DISPATCHED within 20s")

    async with httpx.AsyncClient(timeout=5.0) as client:
        detail = await client.get(
            f"{API_BASE_URL}/v1/leads/{lead_id}",
            headers={"Authorization": f"Bearer {api_key}", "X-Correlation-ID": corr_id},
        )
        assert detail.status_code == 200
        assert detail.headers.get("X-Correlation-ID") == corr_id
        assert detail.json()["correlation_id"] == corr_id
