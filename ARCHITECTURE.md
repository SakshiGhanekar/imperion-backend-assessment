# Architecture & Engineering Design

## 1. System Overview

```mermaid
flowchart LR
    Client["External Webhook Producer"] -->|"POST /v1/webhooks/{slug}/leads\nX-Imperion-Signature\nX-Idempotency-Key\nX-Correlation-ID"| API["FastAPI Edge\n(uvicorn)"]
    TenantAPI["Tenant Client"] -->|"GET /v1/leads\nGET /v1/leads/{id}\nPOST /v1/leads/{id}/replay\nBearer API Key"| API

    API -->|"SET LOCAL app.current_tenant_id\nINSERT ... ON CONFLICT DO NOTHING"| PG[("PostgreSQL 15\nForced RLS\nRole: imperion_app")]
    API -->|"Enqueue ID + tenant_id + correlation_id\n(on winning insert / replay)"| Redis[("Redis 7\nQueues: qualification,\ncrm_dispatch, reconciliation, dlq")]

    Redis --> Worker["Celery Worker\nacks_late=True\nNullPool asyncpg"]
    Beat["Celery Beat\nPeriodic Reconciler"] -->|"Every 10s"| Redis

    Worker -->|"Structured JSON Qualification\n(OpenAI or Mock LLM)"| LLM["LLM Service\n(mock_services / OpenAI)"]
    Worker -->|"Atomic Commit:\nQualificationResult + OutboxEvent\n(RLS tenant_transaction)"| PG
    Worker -->|"Phase 1: FOR UPDATE SKIP LOCKED\nPhase 3: DeliveryAttempt + Status"| PG
    Worker -->|"Phase 2: Async HTTP POST\nX-Delivery-ID + X-Correlation-ID"| CRM["Downstream Tenant CRM\n(mock_services / Tenant URL)"]
    Worker -->|"Poison Pill (>2 retries)"| DLQ[("Redis DLQ Queue\n+ FAILED_PERMANENT")]
```

---

## 2. Database Schema & Relationships

All schema changes are managed exclusively via Alembic migrations ([alembic/versions/0001_initial_schema_and_rls.py](./alembic/versions/0001_initial_schema_and_rls.py)). `Base.metadata.create_all()` is never used.

```mermaid
erDiagram
    tenants ||--o{ leads : owns
    tenants ||--o{ lead_notes : owns
    tenants ||--o{ qualification_results : owns
    tenants ||--o{ outbox_events : owns
    tenants ||--o{ delivery_attempts : owns
    leads ||--o{ lead_notes : has
    leads ||--o| qualification_results : produces
    leads ||--o| outbox_events : stages
    outbox_events ||--o{ delivery_attempts : logs

    tenants {
        uuid id PK
        varchar slug UK
        varchar name
        varchar webhook_secret
        varchar api_key_hash UK
        varchar crm_webhook_url
    }
    leads {
        uuid id PK
        uuid tenant_id FK
        varchar external_lead_id "UK(tenant_id, external_lead_id)"
        varchar idempotency_key "Partial UK(tenant_id, idempotency_key)"
        varchar correlation_id
        varchar status "INGESTED|SCORED|DISPATCH_PENDING|DISPATCHED|DISPATCH_FAILED|FAILED_PERMANENT"
        text failure_reason
        jsonb failure_diagnostics
    }
    qualification_results {
        uuid id PK
        uuid tenant_id FK
        uuid lead_id UK
        int score "0..100"
        varchar tier "HOT|WARM|COLD"
        varchar intent_category
        varchar reasoning "max 250 chars"
    }
    outbox_events {
        uuid id PK
        uuid tenant_id FK
        uuid lead_id UK
        varchar delivery_id UK "Deterministic X-Delivery-ID"
        varchar status "DISPATCH_PENDING|PROCESSING|DISPATCHED|DISPATCH_FAILED"
        int attempt_count
        int max_attempts
        timestamptz next_attempt_at
        timestamptz locked_at
        varchar locked_by
    }
    delivery_attempts {
        uuid id PK
        uuid tenant_id FK
        uuid outbox_event_id FK
        uuid lead_id FK
        varchar delivery_id
        int attempt_number
        int http_status
        int duration_ms
    }
```

### Key Uniqueness & Integrity Invariants
- **`uq_leads_tenant_external_lead_id`**: Composite `UNIQUE (tenant_id, external_lead_id)` guarantees two tenants can share the same external ID while a single tenant can never store duplicates.
- **`uq_leads_tenant_idempotency_key`**: Partial `UNIQUE (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL` enforces `X-Idempotency-Key` uniqueness even if a client retries with a different `external_lead_id`.
- **`uq_qualification_results_lead_id` & `uq_outbox_events_lead_id`**: Guarantee task redelivery (`acks_late=True`) can never duplicate qualification rows or outbox rows.
- **`uq_outbox_events_delivery_id`**: Enforces deterministic `X-Delivery-ID` uniqueness across the system.

---

## 3. Multi-Tenant Isolation & PostgreSQL Row-Level Security (RLS)

### Role Separation (No Superuser Bypass)
- **`imperion` (`MIGRATION_DATABASE_URL`)**: Used **exclusively** by Alembic migrations to create schema objects, roles, grants, and RLS policies.
- **`imperion_app` (`DATABASE_URL`)**: Created idempotently in migration `0001` with `LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`. Used by FastAPI, Celery workers, Celery Beat, and all integration tests.

### Fail-Closed RLS Policy
Enabled and **forced** (`ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY`) on all five tenant-owned tables (`leads`, `lead_notes`, `qualification_results`, `outbox_events`, `delivery_attempts`):

```sql
CREATE POLICY <table>_tenant_isolation ON <table>
USING (
    tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
)
WITH CHECK (
    tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
);
```

- When `app.current_tenant_id` is unset or empty, `NULLIF(..., '')::uuid` evaluates to `NULL`.
- `tenant_id = NULL` evaluates to `UNKNOWN` (falsy): unscoped `SELECT` queries return **0 rows** and unscoped/cross-tenant `INSERT`/`UPDATE`/`DELETE` queries fail with a PostgreSQL RLS violation.

### Connection Pool Safety (`SET LOCAL` via `set_config`)
- Both FastAPI's `get_tenant_context` dependency ([app/dependencies.py](./app/dependencies.py)) and the worker `tenant_transaction` helper ([app/db.py](./app/db.py)) open an explicit transaction (`async with session.begin():`) and execute:
  ```sql
  SELECT set_config('app.current_tenant_id', :tenant_id, true)
  ```
- Because `is_local = true` is equivalent to `SET LOCAL`, PostgreSQL automatically clears `app.current_tenant_id` when the transaction commits or rolls back—**before** the physical `asyncpg` connection returns to the SQLAlchemy pool.
- In Celery workers (which execute `asyncio.run(...)` per task), an isolated `NullPool` engine is created and disposed per task so event loops and connections are never shared across tasks.

---

## 4. State Machine & Dual-Write Durability

```mermaid
stateDiagram-v2
    [*] --> INGESTED: POST /v1/webhooks/{slug}/leads\n(INSERT ON CONFLICT DO NOTHING)
    INGESTED --> FAILED_PERMANENT: Malformed LLM JSON > 2 retries\n(+ Redis DLQ diagnostic event)
    INGESTED --> SCORED: Validated Pydantic LLM output
    SCORED --> DISPATCH_PENDING: Same atomic DB transaction\n(inserts OutboxEvent + X-Delivery-ID)
    DISPATCH_PENDING --> DISPATCHED: CRM HTTP 200\n(or 409 post-crash idempotent ack)
    DISPATCH_PENDING --> DISPATCH_PENDING: CRM 429/502/503/504/timeout\n(backoff + jitter, attempt < max)
    DISPATCH_PENDING --> DISPATCH_FAILED: Retries exhausted or 4xx permanent error
    DISPATCH_FAILED --> DISPATCH_PENDING: POST /v1/leads/{id}/replay\n(reuses same X-Delivery-ID)
```

### Failure Handling & Recovery Guarantees
1. **Webhook Concurrency Burst (`50` parallel identical requests → `1` lead, `1` task)**:
   - Raw request bytes are read first and validated with `hmac.compare_digest` (`401` on failure).
   - `INSERT INTO leads ... ON CONFLICT DO NOTHING RETURNING id` delegates race arbitration atomically to PostgreSQL. Only the single request that receives a returned `id` commits and enqueues `qualify_lead` (`202 Accepted`); all 49 concurrent duplicates fetch the existing lead and return `200 OK` (`idempotent: true`) with zero unhandled `IntegrityError`.
2. **LLM Qualification Fault Tolerance**:
   - **Transient errors (`429`, `500`, `502`, `503`, `504`, network timeouts)** raise `LLMTransientError`, triggering Celery retries with bounded exponential backoff + random jitter.
   - **Malformed JSON or Pydantic validation failures** (e.g., `score` out of `0–100`, invalid `tier`, `reasoning > 250` chars) trigger bounded self-correction retries (`LLM_MAX_VALIDATION_RETRIES=2`, max 3 total calls) feeding validation diagnostics back to the model.
   - **Permanently poisoned payloads** transition the lead to `FAILED_PERMANENT` with full `failure_diagnostics` JSONB and publish a diagnostic message to the durable Redis `dlq` queue.
3. **Two-Phase Lease-Claimed CRM Outbox Dispatch (No Lock Across HTTP)**:
   - **Phase 1 (Claim Transaction)**: `SELECT ... FROM outbox_events WHERE ... FOR UPDATE SKIP LOCKED` transitions `DISPATCH_PENDING` → `PROCESSING` with `locked_at` and `locked_by`, then commits immediately.
   - **Phase 2 (External HTTP POST)**: Sends async `httpx` POST with deterministic `X-Delivery-ID` (`uuid5(NAMESPACE_URL, f"imperion:crm-delivery:{tenant_id}:{lead_id}")`) and `X-Correlation-ID` with **no DB lock held**.
   - **Phase 3 (Finalize Transaction)**: Inserts a `DeliveryAttempt` audit row, clears the lease, and updates `OutboxEvent` + `Lead` atomically (`DISPATCHED`, scheduled backoff retry, or `DISPATCH_FAILED`).
4. **RLS-Preserving Celery Beat Reconciliation**:
   - Runs every `RECONCILIATION_INTERVAL_SECONDS` (default `10s`) using `imperion_app` (never superuser / `BYPASSRLS`).
   - Enumerates tenant IDs from `tenants`, opens a dedicated `tenant_transaction(tenant_id)` per tenant, claims rows stuck in `DISPATCH_PENDING` beyond `OUTBOX_SLA_SECONDS` (e.g., crash after DB commit before Redis enqueue) OR abandoned in `PROCESSING` past `OUTBOX_LEASE_SECONDS` (worker killed mid-HTTP) via `FOR UPDATE SKIP LOCKED`, resets `updated_at = now()`, commits, and enqueues `dispatch_crm_lead`.

---

## 5. `app/services/legacy_processor.py` Defect Audit & Remediation Report

Per requirements, [app/services/legacy_processor.py](./app/services/legacy_processor.py) was **not deleted**. All 9 concrete defects discovered during our initial audit were fixed in place, and its refactored functions (`parse_and_validate_lead_payload`, `ingest_lead_idempotently`, `build_crm_payload`, `compute_delivery_id`, `forward_lead_to_crm`) are actively integrated into the v1 webhook router and Celery outbox pipeline.

| # | Category | Original Defect (`legacy_processor.py`) | Production Impact | Remediation Applied |
| --- | --- | --- | --- | --- |
| 1 | **Security / Multi-Tenant Isolation** | `select(Lead).where(Lead.external_lead_id == external_lead_id)` (L36–39) omitted `Lead.tenant_id == tenant_id` and never set PostgreSQL RLS context. | Tenant B sending a colliding `external_lead_id` silently overwrote Tenant A's PII and forwarded Tenant A's `lead_id` + `notes` to Tenant B's CRM. | Bound `set_tenant_context(session, tenant_id)` (`SET LOCAL`) and enforced `Lead.tenant_id == tenant_id` on every query plus forced PostgreSQL RLS. |
| 2 | **Concurrency Race (TOCTOU)** | Check-then-act `SELECT` followed by `session.add(lead)` (L36–58) with no composite `UNIQUE (tenant_id, external_lead_id)` constraint in `models.py`. | Concurrent duplicate webhooks inserted duplicate lead rows or threw unhandled `IntegrityError`. | Added composite unique constraint + partial idempotency-key index in Alembic and replaced check-then-act with atomic `INSERT ... ON CONFLICT DO NOTHING RETURNING id` (`ingest_lead_idempotently`). |
| 3 | **Async SQLAlchemy Crash (`MissingGreenlet`)** | Accessed lazy relationship `lead.notes` synchronously right after `await session.commit()` (L60–62). | Expired ORM attributes + default lazy loading raised `sqlalchemy.exc.MissingGreenlet` inside `async def`. | Eagerly loaded relationships via `selectinload(Lead.notes)` and `selectinload(Lead.qualification)` inside `build_crm_payload` before exiting the transaction. |
| 4 | **Event-Loop Blocking** | Called synchronous `requests.post(..., timeout=5)` inside `async def` (L5, L80–85). | Froze the entire uvicorn asyncio event loop for up to 5s per webhook, destroying `<50ms` edge latency. | Removed synchronous HTTP from ingestion entirely (replaced with durable outbox staging) and migrated CRM forwarding to async `httpx.AsyncClient` (`forward_lead_to_crm`). |
| 5 | **Dual-Write Split-Brain & Lying Return** | Committed DB row, caught bare `Exception` on CRM POST, swallowed failure, and still returned `"forwarded": True` with `"crm_response": None` (L60, L78–100). | Leads silently stuck in `INGESTED` forever on CRM `503` while callers were falsely told delivery succeeded. | Replaced fire-and-forget forwarding with transactional `OutboxEvent` persistence (`DISPATCH_PENDING`), typed error hierarchy (`CRMTransientError`, `CRMDuplicateConflictError`, `CRMPermanentError`), and honest status responses (`forwarded: False, queued_for_dispatch: True`). |
| 6 | **Missing Idempotency Header** | Outbound CRM headers omitted `X-Delivery-ID` (L74–76). | Every call to `/mock-crm/leads` failed with `400 Bad Request` and retries risked duplicate CRM leads. | Added deterministic `compute_delivery_id(tenant_id, lead_id)` and always attach `X-Delivery-ID` and `X-Correlation-ID` in `forward_lead_to_crm`. |
| 7 | **Input Validation, Null Coercion & SSRF** | `str(raw_payload.get("external_lead_id", ""))` coerced JSON `null` to `"None"`; no email/length bounds; raw untrimmed payload forwarded; unvalidated `target_crm_url` (L22–25, L34, L67–70). | Corrupt `"None"` records, `VARCHAR(255)` `DataError` 500s, non-canonical CRM payloads, and unsafe URL schemes (`file://`). | Added strict Pydantic `LegacyLeadPayload`, `validate_crm_url` (`http`/`https` + host check), and canonical DB-backed payload construction in `build_crm_payload`. |
| 8 | **Transaction Ownership & Plain Logging** | Called `await session.commit()` internally (L60) and emitted plain-text logs without `tenant_id`/`correlation_id` (L89–93). | Broke caller transaction atomicity and RLS `SET LOCAL` scoping; broke log correlation. | Removed internal `commit()` so callers own the unit of work; switched to structured JSON logs with `correlation_id`, `tenant_id`, `lead_id`, and `event`. |
| 9 | **Starter Schema Gap (`lead_notes`)** | `lead_notes` in starter `app/models.py` lacked `tenant_id`. | Prevented direct indexable RLS policy enforcement on `lead_notes`. | Added `tenant_id` FK + index + forced RLS policy to `lead_notes` in migration `0001`. |
