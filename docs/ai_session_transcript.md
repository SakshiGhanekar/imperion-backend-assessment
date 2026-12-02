# Antigravity AI Engineering Session Transcript Log

This document records the chronological prompts, architectural checkpoints, implementation milestones, and live debugging sessions conducted with **Antigravity** while building the Imperion Data Systems Backend Assessment.

---

## Phase 1 — Repository Inspection, `legacy_processor.py` Audit & Architecture Design

### User Prompt (Design-First Constraint)
> Inspect the entire starter repository (`docker-compose.yml`, `alembic/`, `mock_services/`, `app/services/legacy_processor.py`). Do NOT write implementation code yet. Summarize every file, audit every bug/race/blocking call/security flaw in `legacy_processor.py`, and propose the schema, PostgreSQL RLS design (`SET LOCAL app.current_tenant_id` + non-superuser role), state transitions, idempotency, locking, and Celery Beat reconciliation strategy.

### Key Findings & Design Locked Before Coding
1. **Mock Services Contract (`mock_services/main.py`)**:
   - `POST /mock-llm/qualify`: Returns truncated invalid JSON every 7th request or whenever `"TRIGGER_MALFORMED_JSON"` is in `message`.
   - `POST /mock-crm/leads`: Requires `X-Delivery-ID`; returns `503` on attempts 1–2, `200` on attempt 3, and `409 duplicate_delivery_detected` on attempt 4+.
2. **9 Concrete Defects Audited in `app/services/legacy_processor.py`**:
   - Missing `tenant_id` filter on `Lead` lookup (cross-tenant PII overwrite & leakage).
   - Check-then-act TOCTOU race with no `UNIQUE (tenant_id, external_lead_id)`.
   - Lazy `lead.notes` access after `await session.commit()` (`MissingGreenlet` crash).
   - Blocking synchronous `requests.post` inside `async def`.
   - Dual-write split-brain swallowing CRM errors while falsely returning `"forwarded": True`.
   - Missing `X-Delivery-ID` header (causes `400` on mock CRM).
   - `str(None) -> "None"` coercion, missing email/length validation, raw untrimmed payload forwarding, unvalidated CRM URL scheme.
   - Internal `session.commit()` breaking caller transaction/RLS boundaries and plain-text unstructured logging.
   - Missing `tenant_id` column on starter `lead_notes` table.
3. **Architecture Confirmed**:
   - 6 Alembic-managed tables (`tenants`, `leads`, `lead_notes`, `qualification_results`, `outbox_events`, `delivery_attempts`).
   - Separate DB roles: `imperion` (`MIGRATION_DATABASE_URL`, Alembic only) vs `imperion_app` (`DATABASE_URL`, `NOSUPERUSER NOBYPASSRLS`).
   - `ENABLE` + `FORCE ROW LEVEL SECURITY` on all 5 tenant-owned tables with fail-closed `NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`.
   - Transaction-local `set_config('app.current_tenant_id', :tenant_id, true)` (`SET LOCAL`) for asyncpg pool safety.

---

## Phase 2 — Milestone 1: Models, Alembic RLS Migration, Dependencies & Legacy Refactor

### Implementation Summary
- Created Async SQLAlchemy 2.0 models (`app/models.py`), Alembic async env (`alembic/env.py`), and initial migration (`alembic/versions/0001_initial_schema_and_rls.py`) creating `imperion_app`, all 6 tables, composite unique constraints, partial `idempotency_key` index, grants, and forced RLS policies.
- Built pool-safe tenant session helpers (`app/db.py`) and FastAPI dependencies (`app/dependencies.py`).
- Refactored `app/services/legacy_processor.py` in place (preserving the file) fixing all 9 audited defects.
- Added automated `migrate` service to `docker-compose.yml`.

### Live Debugging & Defects Caught
1. **Host Environment Setup**: Diagnosed missing Docker Engine and WSL 2 on Windows 11 Home (`engine linux/wsl failed to start: wsl is not installed`), installed Docker Desktop 29.9.3 + WSL 2, and booted live containers.
2. **Defect Caught — Container `pytest` Import Path**: `docker compose exec api pytest -v` failed collection with `ModuleNotFoundError: No module named 'app'`. Fixed by adding `pythonpath = .` to `pytest.ini`.
3. **Defect Caught — SQLAlchemy 2.0 `autobegin`**: Calling `async with raw_session.begin():` after read queries in `test_rls_blocks_unscoped_reads_writes_and_cross_tenant_access` failed with `InvalidRequestError: A transaction is already begun on this Session`. Fixed by using `raw_session.begin_nested()` (`SAVEPOINT`) for the negative RLS write assertion.
4. **Result**: `5 passed in 1.41s` against live Docker PostgreSQL + `mock_services`.

---

## Phase 3 — Milestone 2: HMAC Webhook Edge & Tenant-Scoped Lead APIs

### Implementation Summary
- Created constant-time HMAC-SHA256 verification (`app/security.py`), Pydantic v2 response schemas (`app/schemas.py`), Celery configuration (`app/celery_app.py`), and non-blocking task dispatcher (`app/services/task_dispatcher.py`).
- Built `POST /v1/webhooks/{tenant_slug}/leads` (`app/routers/webhooks.py`) reading raw bytes before JSON parsing, verifying `X-Imperion-Signature`, and using `ingest_lead_idempotently` (`INSERT ... ON CONFLICT DO NOTHING RETURNING id`).
- Built `GET /v1/leads`, `GET /v1/leads/{lead_id}`, and `POST /v1/leads/{lead_id}/replay` (`app/routers/leads.py`) behind mandatory `get_tenant_context` RLS dependency.

### Defect Caught During Implementation
- **Commit-Before-Enqueue Ordering Race**: Identified that `get_tenant_context` commits after the endpoint returns, which could cause a fast Celery worker picking up a replayed lead to observe stale `DISPATCH_FAILED` state. Fixed by explicitly committing `await ctx.session.commit()` inside `replay_lead_delivery` strictly prior to `enqueue_crm_dispatch`.
- **Result**: `8 passed in 3.41s` including `<50ms` edge latency and 50 concurrent identical webhooks via `asyncio.gather`.

---

## Phase 4 — Milestone 3: Celery AI Qualification, Transactional Outbox & Beat Reconciliation

### Implementation Summary
- Built LLM qualification adapter (`app/services/llm_qualifier.py`) supporting OpenAI API and local mock LLM with strict `QualificationOutput` Pydantic validation, transient error classification (`429`/`5xx`/timeouts), and bounded self-correction retries (max 2 retries).
- Built transactional outbox & two-phase `FOR UPDATE SKIP LOCKED` CRM dispatcher + RLS-safe Beat reconciler (`app/services/outbox_dispatcher.py`).
- Built Celery tasks (`app/tasks.py`) with `NullPool` per-task `asyncpg` engine lifecycle (`_run_with_worker_db`) to prevent `Future attached to a different loop` errors, and added `celery_worker` + `celery_beat` to `docker-compose.yml`.
- Upgraded Milestone 2 burst/replay tests from passive Redis queue assertions to full end-to-end assertions against live Celery workers (`1` lead, `1` `QualificationResult`, `[503, 503, 200]` `DeliveryAttempt`s, `0` duplicate conflicts).
- **Result**: `12 passed in 23.75s` including live poison-pill DLQ routing and live Celery Beat recovery of stuck `DISPATCH_PENDING` and expired `PROCESSING` leases.

---

## Phase 5 — Milestone 4: Observability, Deep Readiness Check, Zero-Touch Clean Boot & Docs

### Implementation Summary
- Added single-line JSON structured logging (`app/logging_config.py`) with `contextvars` propagation (`correlation_id`, `tenant_id`, `lead_id`, `event`) and secret redaction across both FastAPI middleware (`app/main.py`) and Celery signal hooks (`app/celery_app.py`).
- Added deep `GET /health/ready` (`app/routers/health.py`) probing live PostgreSQL, live Redis, and responsive Celery workers (`control.ping`), plus idempotent demo seeder (`app/seed.py`).
- Added unit tests (`tests/unit/test_security_and_schemas.py`) and observability integration tests (`tests/integration/test_m4_observability_health.py`).

### Live Defect Caught on Clean Zero-Touch Verification (`docker compose down -v`)
- **PostgreSQL AB-BA Lock-Ordering Deadlock**: During full zero-touch verification under live `celery_worker` concurrency, `DELETE FROM leads` (`ON DELETE CASCADE`: `leads` → `outbox_events`) deadlocked against `run_crm_outbox_dispatch` Phase 3 (`outbox_events` → `leads`).
- **Fix**: Reordered Phase 3 in `app/services/outbox_dispatcher.py` to enforce canonical parent-before-child lock order (`Lead` → `OutboxEvent`) with safe `scalar_one_or_none()` guards.
- **Final Verification Result**: Clean zero-touch boot (`docker compose down -v` → `cp .env.example .env` → `docker compose up --build -d` → `docker compose exec api pytest -v`) achieved **`19 passed in 24.94s`** with `0` errors and `0` CRM duplicate conflicts across live runs.
