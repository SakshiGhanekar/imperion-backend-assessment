import asyncio
import uuid

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.db import create_app_engine, set_tenant_context, system_session, tenant_transaction
from app.dependencies import authenticate_tenant, get_tenant_context, hash_api_key
from app.models import (
    DeliveryAttempt,
    Lead,
    LeadNote,
    OutboxEvent,
    QualificationResult,
    Tenant,
)
from app.services.legacy_processor import (
    CRMTransientError,
    build_crm_payload,
    compute_delivery_id,
    forward_lead_to_crm,
    ingest_lead_idempotently,
    parse_and_validate_lead_payload,
    process_legacy_lead_forward,
)


@pytest.fixture
async def two_tenants():
    """Create two isolated tenants using the non-superuser application role."""
    suffix = uuid.uuid4().hex[:8]
    api_key_a = f"key_a_{suffix}"
    api_key_b = f"key_b_{suffix}"
    tenant_a = Tenant(
        id=uuid.uuid4(),
        slug=f"tenant-a-{suffix}",
        name="Tenant Alpha",
        webhook_secret=f"secret_a_{suffix}",
        api_key_hash=hash_api_key(api_key_a),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )
    tenant_b = Tenant(
        id=uuid.uuid4(),
        slug=f"tenant-b-{suffix}",
        name="Tenant Beta",
        webhook_secret=f"secret_b_{suffix}",
        api_key_hash=hash_api_key(api_key_b),
        crm_webhook_url=settings.MOCK_CRM_URL,
    )

    async with system_session() as session:
        async with session.begin():
            session.add_all([tenant_a, tenant_b])

    yield tenant_a, tenant_b, api_key_a, api_key_b

    # Clean up test tenants (ON DELETE CASCADE removes child rows under superuser/FK,
    # wait: deleting from tenants cascades in PG; let's delete child rows per tenant first!)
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


async def test_application_role_is_non_superuser_and_nobypassrls():
    """Verify runtime DB connection cannot bypass RLS."""
    async with system_session() as session:
        row = (
            await session.execute(
                text(
                    """
                    SELECT current_user, rolsuper, rolbypassrls
                    FROM pg_roles
                    WHERE rolname = current_user
                    """
                )
            )
        ).one()
        current_user, is_super, can_bypass = row
        assert current_user == settings.APP_DB_USER
        assert is_super is False
        assert can_bypass is False

        # Verify RLS is enabled and forced on every tenant-owned table
        rls_rows = (
            await session.execute(
                text(
                    """
                    SELECT relname, relrowsecurity, relforcerowsecurity
                    FROM pg_class
                    WHERE relname IN (
                        'leads',
                        'lead_notes',
                        'qualification_results',
                        'outbox_events',
                        'delivery_attempts'
                    )
                    ORDER BY relname
                    """
                )
            )
        ).all()
        assert len(rls_rows) == 5
        for table_name, rls_enabled, rls_forced in rls_rows:
            assert rls_enabled is True, f"RLS not enabled on {table_name}"
            assert rls_forced is True, f"RLS not forced on {table_name}"


async def test_rls_blocks_unscoped_reads_writes_and_cross_tenant_access(two_tenants):
    """Verify fail-closed RLS across all 5 tenant-owned tables."""
    tenant_a, tenant_b, _, _ = two_tenants

    # Insert full graph under Tenant A
    async with tenant_transaction(tenant_a.id) as session:
        lead_a = Lead(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            external_lead_id="ext-shared-001",
            correlation_id="corr-a",
            name="Alice",
            company="Alpha Corp",
            email="alice@alpha.io",
            message="Need enterprise pricing",
        )
        session.add(lead_a)
        await session.flush()

        note_a = LeadNote(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            lead_id=lead_a.id,
            content="VIP inbound lead",
        )
        qual_a = QualificationResult(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            lead_id=lead_a.id,
            score=92,
            tier="HOT",
            intent_category="enterprise_pricing",
            reasoning="High intent buyer asking for enterprise quote.",
            model_used="mock-llm",
        )
        delivery_id = compute_delivery_id(tenant_a.id, lead_a.id)
        outbox_a = OutboxEvent(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            lead_id=lead_a.id,
            delivery_id=delivery_id,
            target_url=settings.MOCK_CRM_URL,
            payload={"lead_id": str(lead_a.id)},
            correlation_id="corr-a",
        )
        session.add_all([note_a, qual_a, outbox_a])
        await session.flush()

        attempt_a = DeliveryAttempt(
            id=uuid.uuid4(),
            tenant_id=tenant_a.id,
            outbox_event_id=outbox_a.id,
            lead_id=lead_a.id,
            delivery_id=delivery_id,
            attempt_number=1,
            http_status=503,
        )
        session.add(attempt_a)

    # 1. Raw session WITHOUT tenant context must see 0 rows on every tenant table
    async with system_session() as raw_session:
        for model in (Lead, LeadNote, QualificationResult, OutboxEvent, DeliveryAttempt):
            count = (await raw_session.execute(select(func.count()).select_from(model))).scalar_one()
            assert count == 0, f"Unscoped query leaked rows from {model.__tablename__}"

        # Raw INSERT without tenant context must be rejected by RLS WITH CHECK
        with pytest.raises(DBAPIError):
            async with raw_session.begin_nested():
                raw_session.add(
                    Lead(
                        id=uuid.uuid4(),
                        tenant_id=tenant_a.id,
                        external_lead_id="ext-blocked",
                        correlation_id="corr-x",
                        name="Intruder",
                        email="intruder@evil.io",
                    )
                )
                await raw_session.flush()

    # 2. Tenant B session sees 0 of Tenant A's rows and can reuse the same external_lead_id
    async with tenant_transaction(tenant_b.id) as session_b:
        for model in (Lead, LeadNote, QualificationResult, OutboxEvent, DeliveryAttempt):
            count = (await session_b.execute(select(func.count()).select_from(model))).scalar_one()
            assert count == 0

        # Tenant B cannot insert a row claiming Tenant A's tenant_id
        with pytest.raises(DBAPIError):
            async with session_b.begin_nested():
                session_b.add(
                    Lead(
                        id=uuid.uuid4(),
                        tenant_id=tenant_a.id,
                        external_lead_id="ext-spoof",
                        correlation_id="corr-spoof",
                        name="Spoof",
                        email="spoof@beta.io",
                    )
                )
                await session_b.flush()

        # Tenant B CAN insert its own lead with the exact same external_lead_id!
        lead_b = Lead(
            id=uuid.uuid4(),
            tenant_id=tenant_b.id,
            external_lead_id="ext-shared-001",
            correlation_id="corr-b",
            name="Bob",
            company="Beta Inc",
            email="bob@beta.io",
        )
        session_b.add(lead_b)
        await session_b.flush()

    # 3. Tenant A still sees ONLY Alice, untouched by Bob
    async with tenant_transaction(tenant_a.id) as session_a:
        leads = (await session_a.execute(select(Lead))).scalars().all()
        assert len(leads) == 1
        assert leads[0].name == "Alice"
        assert leads[0].email == "alice@alpha.io"


async def test_connection_pool_reuse_never_leaks_tenant_context(two_tenants):
    """Force pool_size=1 so identical physical connection is reused across transactions."""
    tenant_a, tenant_b, _, _ = two_tenants

    # Build a dedicated 1-connection pool to prove SET LOCAL resets cleanly
    from sqlalchemy.ext.asyncio import create_async_engine

    tiny_engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=1,
        max_overflow=0,
        pool_pre_ping=True,
    )
    tiny_factory = async_sessionmaker(
        bind=tiny_engine, class_=AsyncSession, expire_on_commit=False
    )
    try:
        async with tenant_transaction(tenant_a.id, session_factory=tiny_factory) as s1:
            pid_1 = (await s1.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            s1.add(
                Lead(
                    id=uuid.uuid4(),
                    tenant_id=tenant_a.id,
                    external_lead_id="pool-test-a",
                    correlation_id="corr-p1",
                    name="Pool A",
                    email="poola@alpha.io",
                )
            )

        # Next checkout on the EXACT same backend PID without tenant context sees 0 rows
        async with tiny_factory() as s2:
            pid_2 = (await s2.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            setting_val = (
                await s2.execute(
                    text("SELECT current_setting('app.current_tenant_id', true)")
                )
            ).scalar_one()
            count = (await s2.execute(select(func.count()).select_from(Lead))).scalar_one()
            assert pid_2 == pid_1
            assert setting_val in (None, "")
            assert count == 0

        # Tenant B on the exact same backend PID sees 0 rows
        async with tenant_transaction(tenant_b.id, session_factory=tiny_factory) as s3:
            pid_3 = (await s3.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            count = (await s3.execute(select(func.count()).select_from(Lead))).scalar_one()
            assert pid_3 == pid_1
            assert count == 0
    finally:
        await tiny_engine.dispose()


async def test_fastapi_tenant_dependencies_auth_and_rls(two_tenants):
    """Verify authenticate_tenant + get_tenant_context bind RLS cleanly."""
    tenant_a, tenant_b, api_key_a, _ = two_tenants

    authed = await authenticate_tenant(
        authorization=f"Bearer {api_key_a}",
        x_tenant_slug=None,
        x_imperion_secret=None,
    )
    assert authed.id == tenant_a.id

    authed_secret = await authenticate_tenant(
        authorization=None,
        x_tenant_slug=tenant_b.slug,
        x_imperion_secret=tenant_b.webhook_secret,
    )
    assert authed_secret.id == tenant_b.id

    # Verify get_tenant_context sets app.current_tenant_id locally
    ctx_gen = get_tenant_context(tenant=tenant_a, correlation_id="corr-dep-1")
    ctx = await anext(ctx_gen)
    try:
        current_tid = (
            await ctx.session.execute(
                text("SELECT current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one()
        assert current_tid == str(tenant_a.id)
    finally:
        with pytest.raises(StopAsyncIteration):
            await anext(ctx_gen)


async def test_refactored_legacy_processor_fixes_all_defects(two_tenants):
    """Verify concurrency idempotency, eager notes loading, async CRM forward, and outbox staging."""
    tenant_a, tenant_b, _, _ = two_tenants

    # 1. Input validation rejects None coercion & bad emails
    with pytest.raises(Exception):
        parse_and_validate_lead_payload({"external_lead_id": None, "email": "a@b.com"})
    with pytest.raises(Exception):
        parse_and_validate_lead_payload({"external_lead_id": "x-1", "email": "not-an-email"})

    # 2. 20 concurrent calls to ingest_lead_idempotently create exactly 1 lead with zero IntegrityError
    payload = parse_and_validate_lead_payload(
        {
            "external_lead_id": "concurrent-legacy-1",
            "name": "  Ada Lovelace  ",
            "company": "Analytical Engines",
            "email": "ada@engines.io",
            "message": "Interested in enterprise rollout",
        }
    )

    async def _ingest_once() -> tuple[uuid.UUID, bool]:
        async with tenant_transaction(tenant_a.id) as session:
            lead, created = await ingest_lead_idempotently(
                session,
                tenant_id=tenant_a.id,
                payload=payload,
                correlation_id="corr-burst",
                idempotency_key="idem-burst-1",
            )
            return lead.id, created

    results = await asyncio.gather(*[_ingest_once() for _ in range(20)])
    created_flags = [created for _, created in results]
    lead_ids = {lead_id for lead_id, _ in results}
    assert sum(created_flags) == 1
    assert len(lead_ids) == 1
    only_lead_id = next(iter(lead_ids))

    # 3. Eager-loaded notes (no MissingGreenlet) + Tenant B cannot overwrite Tenant A
    async with tenant_transaction(tenant_a.id) as session:
        session.add(
            LeadNote(
                id=uuid.uuid4(),
                tenant_id=tenant_a.id,
                lead_id=only_lead_id,
                content="Followed up by AE",
            )
        )
        await session.flush()
        crm_payload = await build_crm_payload(
            session, tenant_id=tenant_a.id, lead_id=only_lead_id
        )
        assert crm_payload["name"] == "Ada Lovelace"
        assert crm_payload["notes"] == ["Followed up by AE"]

    # Tenant B using the SAME external_lead_id via process_legacy_lead_forward creates its own lead & outbox
    async with tenant_transaction(tenant_b.id) as session_b:
        staged = await process_legacy_lead_forward(
            session_b,
            tenant_id=tenant_b.id,
            raw_payload={
                "external_lead_id": "concurrent-legacy-1",
                "name": "Grace Hopper",
                "company": "Compiler Co",
                "email": "grace@compiler.io",
                "message": "Demo request",
            },
            correlation_id="corr-legacy-b",
        )
        assert staged["created"] is True
        assert staged["forwarded"] is False
        assert staged["queued_for_dispatch"] is True
        assert staged["lead_id"] != str(only_lead_id)

        outbox = (
            await session_b.execute(
                select(OutboxEvent).where(OutboxEvent.lead_id == uuid.UUID(staged["lead_id"]))
            )
        ).scalar_one()
        assert outbox.delivery_id == staged["delivery_id"]
        assert outbox.status == "DISPATCH_PENDING"

    # 4. Async forward_lead_to_crm sends X-Delivery-ID to live mock_services and surfaces 503 then 200
    delivery_id = f"test_m1_{uuid.uuid4().hex}"
    outbound = {"lead_id": str(only_lead_id), "email": "ada@engines.io"}
    # Attempt 1 & 2 on mock CRM return 503 -> must raise CRMTransientError (not swallow!)
    with pytest.raises(CRMTransientError) as exc1:
        await forward_lead_to_crm(
            target_crm_url=settings.MOCK_CRM_URL,
            outbound_payload=outbound,
            delivery_id=delivery_id,
            correlation_id="corr-fwd-1",
        )
    assert exc1.value.status_code == 503

    with pytest.raises(CRMTransientError) as exc2:
        await forward_lead_to_crm(
            target_crm_url=settings.MOCK_CRM_URL,
            outbound_payload=outbound,
            delivery_id=delivery_id,
            correlation_id="corr-fwd-1",
        )
    assert exc2.value.status_code == 503

    # Attempt 3 with the same deterministic X-Delivery-ID succeeds with 200!
    ok = await forward_lead_to_crm(
        target_crm_url=settings.MOCK_CRM_URL,
        outbound_payload=outbound,
        delivery_id=delivery_id,
        correlation_id="corr-fwd-1",
    )
    assert ok.status_code == 200
    assert ok.body["status"] == "synced"
    assert "crm_record_id" in ok.body
