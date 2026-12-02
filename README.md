# Imperion Data Systems — Multi-Tenant Lead Ingestion, AI Qualification & Dual-Write CRM Sync Engine

A production-grade multi-tenant webhook ingestion, asynchronous AI lead qualification, and transactional outbox CRM sync service built with **FastAPI**, **PostgreSQL 15 (Async SQLAlchemy 2.0 + Alembic + Row-Level Security)**, **Redis**, **Celery + Celery Beat**, and **Docker Compose**.

---

## Quick Start (Zero-Touch Boot & Verification)

```bash
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v
```

*(On Windows PowerShell: `Copy-Item .env.example .env; docker compose up --build -d; docker compose exec api pytest -v`)*

### What Happens Automatically on Boot
1. `postgres`, `redis`, and `mock_services` start and pass health checks.
2. `migrate` executes `alembic upgrade head` using `MIGRATION_DATABASE_URL` (`imperion`), idempotently creates the non-superuser `NOBYPASSRLS` role `imperion_app`, creates all tables/constraints, grants least-privilege permissions, and enables + forces PostgreSQL Row-Level Security (RLS) on all tenant-owned tables.
3. `api`, `celery_worker`, and `celery_beat` boot using `DATABASE_URL` (`imperion_app`).

---

## Services & Ports

| Service | Port | Role |
| --- | --- | --- |
| `api` | `8000` | FastAPI HTTP edge (`uvicorn`) — webhooks, tenant-scoped read/replay APIs, `/health/ready` |
| `celery_worker` | — | Consumes `qualification`, `crm_dispatch`, and `reconciliation` queues (`acks_late=True`) |
| `celery_beat` | — | Periodic reconciliation sweep recovering stuck `DISPATCH_PENDING` / expired `PROCESSING` outbox rows |
| `postgres` | `5432` | PostgreSQL 15 with forced RLS policies (`imperion_leads`) |
| `redis` | `6379` | Celery broker, result backend, and durable `dlq` queue |
| `mock_services` | `8001` | Deterministic offline Mock LLM (`/mock-llm/qualify`) and Mock CRM (`/mock-crm/leads`, `/mock-crm/stats`) |

---

## Common Operational Commands

### 1. Check Deep Readiness (`GET /health/ready`)
Actively probes PostgreSQL (`SELECT 1`), Redis (`PING`), and responsive Celery workers (`control.ping`):
```bash
curl -s http://localhost:8000/health/ready
```

### 2. Run Migrations Manually
Migrations run automatically on `docker compose up`, or manually via:
```bash
docker compose run --rm migrate alembic upgrade head
```

### 3. Seed Local Demo Tenants (`acme` & `globex`)
```bash
docker compose exec api python -m app.seed
```
This creates two sample tenants:
- **`acme`**: `webhook_secret = acme_local_webhook_secret`, `api_key = acme_local_api_key`
- **`globex`**: `webhook_secret = globex_local_webhook_secret`, `api_key = globex_local_api_key`

### 4. Trigger a Signed Sample Webhook (`POST /v1/webhooks/{tenant_slug}/leads`)
```bash
docker compose exec api python -c "
import hashlib, hmac, json, httpx

body = json.dumps({
    'external_lead_id': 'crm-lead-1001',
    'name': 'Alex Rivera',
    'company': 'Acme Robotics',
    'email': 'alex@acmerobotics.io',
    'message': 'Looking for enterprise pricing and onboarding this week.',
    'source_metadata': {'channel': 'pricing_page'}
}).encode()

sig = hmac.new(b'acme_local_webhook_secret', body, hashlib.sha256).hexdigest()
resp = httpx.post(
    'http://127.0.0.1:8000/v1/webhooks/acme/leads',
    content=body,
    headers={
        'Content-Type': 'application/json',
        'X-Imperion-Signature': sig,
        'X-Idempotency-Key': 'idem-demo-1001',
        'X-Correlation-ID': 'corr-demo-1001',
    },
)
print(resp.status_code, resp.json())
"
```

### 5. Query Tenant-Scoped Leads & Replay Failed Deliveries
Authenticate using either `Authorization: Bearer <api_key>` or `X-Tenant-Slug` + `X-Imperion-Secret`:

```bash
# List leads (supports limit, offset, status, tier)
curl -s -H "Authorization: Bearer acme_local_api_key" \
  "http://localhost:8000/v1/leads?limit=20&offset=0&tier=HOT"

# Fetch single lead detail (returns 404 for unknown or cross-tenant IDs)
curl -s -H "Authorization: Bearer acme_local_api_key" \
  "http://localhost:8000/v1/leads/<lead_id>"

# Replay a DISPATCH_FAILED lead (reuses deterministic X-Delivery-ID)
curl -s -X POST -H "Authorization: Bearer acme_local_api_key" \
  "http://localhost:8000/v1/leads/<lead_id>/replay"
```

### 6. Run Tests
```bash
# Full unit + live Docker integration suite
docker compose exec api pytest -v

# Unit tests only
docker compose exec api pytest tests/unit -v

# Live Docker integration tests only
docker compose exec api pytest tests/integration -v
```

### 7. Optional: Use Real OpenAI LLM Instead of Local Mock LLM
Set `OPENAI_API_KEY=sk-...` (and optionally `OPENAI_MODEL=gpt-4o-mini`) in `.env` and restart `celery_worker`. When `OPENAI_API_KEY` is blank, the system deterministically routes qualification to `MOCK_LLM_URL`.

---

## Verified Test Results

Verified from a clean zero-touch boot (`docker compose down -v && cp .env.example .env && docker compose up --build -d && docker compose exec api pytest -v`):

- **Total:** `19 passed in 24.94s` (`0` failed, `0` skipped, `0` errors)
- **Live Integration Tests (`tests/integration/` — 14 tests against live Docker PostgreSQL, Redis, Celery Worker/Beat, Mock LLM, and Mock CRM):**
  - `test_m1_db_rls_legacy.py` (5 passed): Non-superuser `NOBYPASSRLS` role verification, fail-closed forced RLS across all 5 tenant tables, 1-connection pool reuse (`pg_backend_pid()`), FastAPI tenant dependencies, 20-way concurrent `legacy_processor.py` ingestion, eager `Lead.notes` loading, and live `503 → 503 → 200` CRM forward.
  - `test_m2_webhook_and_apis.py` (3 passed): Raw-body HMAC-SHA256 `401` rejection + `< 50ms` warm edge latency (`~14–22ms` locally), **50 parallel identical webhooks** (`1` lead, `1` qualification, `[503, 503, 200]` CRM sync, `0` duplicate conflicts), pagination/filtering, cross-tenant `404` isolation, and live `POST /v1/leads/{id}/replay`.
  - `test_m3_pipeline_chaos_reconciliation.py` (4 passed): Poison-pill `TRIGGER_MALFORMED_JSON` → bounded retries → `FAILED_PERMANENT` + durable Redis `dlq`, self-correction recovery + `429` transient classification + `reasoning <= 250` validation, live Celery Beat recovery of stuck `DISPATCH_PENDING` (past SLA) & crashed `PROCESSING` leases with `0` duplicate conflicts, and worker RLS isolation.
  - `test_m4_observability_health.py` (2 passed): Deep `GET /health/ready` verifying live PostgreSQL + Redis + active Celery workers, and end-to-end `X-Correlation-ID` propagation through DB + outbox + API headers.
- **Unit Tests (`tests/unit/test_security_and_schemas.py` — 5 passed):** HMAC-SHA256 variants, `LegacyLeadPayload`, `QualificationOutput`, deterministic `X-Delivery-ID` + URL validation + jitter backoff, and JSON log formatting + secret redaction.

---

## Documentation
- [ARCHITECTURE.md](./ARCHITECTURE.md) — System architecture diagram, schema & PostgreSQL RLS design, state machine, dual-write outbox/reconciliation design, and full `legacy_processor.py` bug audit.
- [AI_WORKFLOW.md](./AI_WORKFLOW.md) — Pre-prompting architecture notes, exported session transcript ([docs/ai_session_transcript.md](./docs/ai_session_transcript.md)), and real defect catch log.
