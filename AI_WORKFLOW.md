# AI-Assisted Engineering Workflow (`AI_WORKFLOW.md`)

## 1. Architecture Before Prompting

Before generating any implementation code, the full starter repository (`docker-compose.yml`, `app/models.py`, `app/services/legacy_processor.py`, `mock_services/main.py`) was audited and the following design invariants were locked in upfront:

### Core Database Schema & Constraints
- **6 tables managed strictly via Alembic** (zero `Base.metadata.create_all()`): `tenants`, `leads`, `lead_notes`, `qualification_results`, `outbox_events`, `delivery_attempts`.
- **Composite uniqueness & idempotency**:
  - `UNIQUE (tenant_id, external_lead_id)` on `leads`
  - Partial `UNIQUE (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL` on `leads`
  - `UNIQUE (lead_id)` on `qualification_results` and `outbox_events` to keep `acks_late=True` task redelivery idempotent
  - `UNIQUE (delivery_id)` on `outbox_events` storing a deterministic `uuid5(NAMESPACE_URL, f"imperion:crm-delivery:{tenant_id}:{lead_id}")` reused across all retries and replays as `X-Delivery-ID`
- **Multi-Tenant RLS Strategy**:
  - Split DB credentials: `imperion` (`MIGRATION_DATABASE_URL`, Alembic only) vs. `imperion_app` (`DATABASE_URL`, `NOSUPERUSER NOBYPASSRLS`, used by FastAPI, Celery worker, Celery Beat, and tests).
  - `ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` on all 5 tenant-owned tables using fail-closed `tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`.
  - Transaction-local context binding via `SELECT set_config('app.current_tenant_id', :tenant_id, true)` (`SET LOCAL` semantics) so pooled `asyncpg` connections automatically clear tenant context on commit/rollback.

### State Transitions & Locking Strategy
- **Lead lifecycle**: `INGESTED` → (`FAILED_PERMANENT` + Redis `dlq` on poison-pill LLM output after max 2 self-correction retries) OR `SCORED` → `DISPATCH_PENDING` (same atomic PostgreSQL commit as `QualificationResult` + `OutboxEvent`) → `DISPATCHED` / `DISPATCH_FAILED` (replayable via `POST /v1/leads/{lead_id}/replay` preserving `X-Delivery-ID`).
- **Webhook concurrency arbitration**: Read raw bytes first → constant-time HMAC-SHA256 (`hmac.compare_digest`) → PostgreSQL `INSERT ... ON CONFLICT DO NOTHING RETURNING id`. Only the single winner enqueues `qualify_lead` (`202`); concurrent duplicates return `200` without `IntegrityError` or duplicate tasks.
- **Two-phase CRM outbox claiming**:
  1. Short DB transaction claims row with `SELECT ... FOR UPDATE SKIP LOCKED`, sets `status = PROCESSING`, `locked_at = now()`, and commits (zero DB lock held during HTTP I/O).
  2. Async `httpx` POST with `X-Delivery-ID` and `X-Correlation-ID`.
  3. Short DB finalize transaction logs `DeliveryAttempt` and updates state (`DISPATCHED`, backoff retry, or `DISPATCH_FAILED`).
- **RLS-safe Celery Beat reconciliation**: Enumerates tenant IDs via non-superuser `imperion_app` and runs per-tenant `SET LOCAL` + `FOR UPDATE SKIP LOCKED` sweeps to recover stuck `DISPATCH_PENDING` (past SLA) and abandoned `PROCESSING` (expired worker lease) rows without bypassing RLS.

---

## 2. Prompt & Session Logs

The complete exported Antigravity engineering session log covering repository audit, architecture lock-in, Milestones 1–4 implementation, and live Docker debugging is committed at:

- **Full Session Transcript & Milestone Log:** [docs/ai_session_transcript.md](./docs/ai_session_transcript.md)
  - **Phase 1:** Starter repo inspection, 9-defect `legacy_processor.py` audit, and pre-code architecture design
  - **Phase 2:** Milestone 1 (Async SQLAlchemy 2.0 models, Alembic RLS migration, `imperion_app` role, legacy refactor, live Docker verification)
  - **Phase 3:** Milestone 2 (Raw-body HMAC webhook edge, 50-way concurrency burst idempotency, tenant-scoped APIs)
  - **Phase 4:** Milestone 3 (Celery AI qualification worker, LLM adapter, transactional outbox, Beat reconciliation)
  - **Phase 5:** Milestone 4 (Structured JSON logging, deep `/health/ready`, zero-touch clean boot, deadlock catch & docs)

---

## 3. AI Critique & Defect Catch Log

Below are 4 concrete defects caught and resolved during implementation and live Docker verification:

### Defect Catch #1 — SQLAlchemy 2.0 `autobegin` Session Lifecycle Error in Live RLS Verification
- **What happened:** In the Milestone 1 RLS integration test (`test_rls_blocks_unscoped_reads_writes_and_cross_tenant_access`), after running read queries on `system_session()`, calling `async with raw_session.begin():` to test RLS-blocked `INSERT` raised `sqlalchemy.exc.InvalidRequestError: A transaction is already begun on this Session`.
- **Root cause:** SQLAlchemy 2.0 `AsyncSession` automatically begins an implicit transaction (`autobegin`) on the first `execute()` call, so opening a new top-level `session.begin()` inside the same session block fails unless using a savepoint (`begin_nested()`) or a separate session.
- **How it was fixed:** Switched the negative write assertion to `async with raw_session.begin_nested():` (PostgreSQL `SAVEPOINT`), preserving clean transaction rollback on the expected `DBAPIError` (RLS `WITH CHECK` violation) while verifying all 5 tables in the same test.

### Defect Catch #2 — Replay Commit-Before-Enqueue Ordering Race & Live Worker Queue Contention
- **What happened:** Two related async boundary hazards surfaced when moving from Milestone 2 (HTTP edge only) to Milestone 3 (live Celery workers):
  1. In `POST /v1/leads/{lead_id}/replay`, `get_tenant_context` manages the DB transaction commit *after* the route handler returns; enqueueing `dispatch_crm_lead` before committing risked a fast Celery worker reading the stale `DISPATCH_FAILED` status and skipping the job.
  2. Milestone 2 tests initially asserted `LLEN qualification == 1` by draining Redis queues directly, which raced with live `celery_worker` containers popping tasks within milliseconds once Milestone 3 started.
- **How it was fixed:**
  1. Explicitly called `await ctx.session.commit()` inside `replay_lead_delivery` strictly *before* calling `await enqueue_crm_dispatch(...)` so workers always observe committed `DISPATCH_PENDING` state.
  2. Upgraded the 50-burst and replay integration tests to assert the stronger end-to-end invariants against live PostgreSQL + Mock CRM (`1` lead row, `1` `QualificationResult`, `[503, 503, 200]` `DeliveryAttempt`s with identical deterministic `X-Delivery-ID`, and `duplicate_conflicts == 0`).

### Defect Catch #3 — Container `pytest` Import Path (`ModuleNotFoundError: No module named 'app'`) & `asyncpg` Event-Loop Isolation in Celery
- **What happened:**
  1. Running the mandatory zero-touch command `docker compose exec api pytest -v` initially failed collection with `ModuleNotFoundError: No module named 'app'` because `pytest` without `pythonpath = .` did not add `/app` to `sys.path`.
  2. Standard globally pooled `AsyncEngine` instances bind `asyncpg` connections to a single asyncio event loop; invoking `asyncio.run(...)` inside forked Celery worker tasks against a shared pooled engine triggers `RuntimeError: Future attached to a different loop`.
- **How it was fixed:**
  1. Added `pythonpath = .` to [pytest.ini](./pytest.ini) so `docker compose exec api pytest -v` works out of the box with zero extra flags.
  2. Built `_run_with_worker_db` in [app/tasks.py](./app/tasks.py) to create and cleanly dispose a `NullPool` `AsyncEngine` per Celery task invocation, completely eliminating cross-loop `asyncpg` errors while still enforcing `imperion_app` non-superuser RLS on every worker query.

### Defect Catch #4 — PostgreSQL AB-BA Deadlock Between `ON DELETE CASCADE` and Outbox Phase-3 Finalization
- **What happened:** During full zero-touch end-to-end verification under live `celery_worker` concurrency, `DELETE FROM leads WHERE tenant_id = :tid` in `test_webhook_signature_validation_and_edge_latency` teardown hit `sqlalchemy.exc.DBAPIError: deadlock detected` against an in-flight `run_crm_outbox_dispatch` Phase-3 finalize transaction.
- **Root cause:** PostgreSQL `ON DELETE CASCADE` (and `replay_lead_delivery`) locks parent `leads` first and child `outbox_events` second, whereas Phase 3 of `run_crm_outbox_dispatch` locked `outbox_events` (`FOR UPDATE`) first and `leads` (`FOR UPDATE`) second—an AB-BA lock-order inversion.
- **How it was fixed:** Enforced canonical parent-before-child lock ordering (`leads` → `outbox_events`) across `run_crm_outbox_dispatch` Phase 3 in [app/services/outbox_dispatcher.py](./app/services/outbox_dispatcher.py) (with graceful `scalar_one_or_none()` handling if a row is deleted mid-flight), completely eliminating the deadlock class.
