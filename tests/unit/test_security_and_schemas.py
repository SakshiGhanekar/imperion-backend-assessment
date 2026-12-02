import json
import logging
import uuid

from pydantic import ValidationError
import pytest

from app.logging_config import StructuredJSONFormatter, reset_log_context, set_log_context
from app.security import compute_webhook_signature, verify_webhook_signature
from app.services.legacy_processor import (
    compute_delivery_id,
    parse_and_validate_lead_payload,
    validate_crm_url,
)
from app.services.llm_qualifier import QualificationOutput, compute_backoff_with_jitter


def test_hmac_signature_verification_variants():
    secret = "super-secret-key"
    body = b'{"external_lead_id":"lead-1","email":"a@b.com"}'
    sig = compute_webhook_signature(secret, body)

    assert verify_webhook_signature(secret, body, sig) is True
    assert verify_webhook_signature(secret, body, f"sha256={sig}") is True
    assert verify_webhook_signature(secret, body, f"SHA256={sig.upper()}") is True
    assert verify_webhook_signature(secret, body + b" ", sig) is False
    assert verify_webhook_signature(secret, body, None) is False
    assert verify_webhook_signature(secret, body, "short") is False
    assert verify_webhook_signature("wrong-secret", body, sig) is False


def test_lead_payload_validation_rejects_null_coercion_and_invalid_emails():
    valid = parse_and_validate_lead_payload(
        {
            "external_lead_id": "  ext-42  ",
            "email": "  buyer@company.io ",
            "name": "  Jane Doe ",
            "company": "Acme",
            "message": "Need quote",
            "utm_source": "linkedin",
        }
    )
    assert valid.external_lead_id == "ext-42"
    assert valid.email == "buyer@company.io"
    assert valid.name == "Jane Doe"
    assert valid.source_metadata["utm_source"] == "linkedin"

    with pytest.raises((ValidationError, ValueError)):
        parse_and_validate_lead_payload({"external_lead_id": None, "email": "a@b.io"})

    with pytest.raises((ValidationError, ValueError)):
        parse_and_validate_lead_payload({"external_lead_id": "x", "email": "bad-email"})

    with pytest.raises((ValidationError, ValueError)):
        parse_and_validate_lead_payload({"external_lead_id": "x" * 256, "email": "a@b.io"})


def test_qualification_output_strict_pydantic_bounds():
    ok = QualificationOutput.model_validate(
        {
            "score": 85,
            "tier": "hot",
            "intent_category": "enterprise_demo",
            "reasoning": "Strong buying intent.",
        }
    )
    assert ok.score == 85
    assert ok.tier.value == "HOT"

    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(
            {"score": 101, "tier": "HOT", "intent_category": "x", "reasoning": "ok"}
        )

    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(
            {"score": -1, "tier": "COLD", "intent_category": "x", "reasoning": "ok"}
        )

    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(
            {"score": 50, "tier": "LUKEWARM", "intent_category": "x", "reasoning": "ok"}
        )

    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(
            {"score": 50, "tier": "WARM", "intent_category": "x", "reasoning": "a" * 251}
        )


def test_delivery_id_determinism_url_validation_and_backoff_bounds():
    t1, t2 = uuid.uuid4(), uuid.uuid4()
    lead_id = uuid.uuid4()
    d1 = compute_delivery_id(t1, lead_id)
    d2 = compute_delivery_id(t1, lead_id)
    d3 = compute_delivery_id(t2, lead_id)
    assert d1 == d2
    assert d1 != d3
    assert d1.startswith("del_")

    assert validate_crm_url("https://crm.example.com/hook") == "https://crm.example.com/hook"
    with pytest.raises(ValueError):
        validate_crm_url("file:///etc/passwd")
    with pytest.raises(ValueError):
        validate_crm_url("not-a-url")

    for attempt in range(1, 6):
        delay = compute_backoff_with_jitter(attempt, base_delay=0.5, max_delay=10.0)
        assert 0.5 <= delay <= 10.5


def test_structured_json_formatter_fields_and_secret_redaction():
    formatter = StructuredJSONFormatter()
    tokens = set_log_context(
        correlation_id="corr-unit-1",
        tenant_id="tenant-unit-1",
        lead_id="lead-unit-1",
    )
    try:
        record = logging.LogRecord(
            name="imperion.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="Webhook received",
            args=(),
            exc_info=None,
        )
        record.event = "webhook.lead_ingested"
        record.webhook_secret = "never-print-me"
        record.headers = {"Authorization": "Bearer secret-token", "X-Safe": "ok"}
        formatted = json.loads(formatter.format(record))
    finally:
        reset_log_context(tokens)

    assert formatted["level"] == "INFO"
    assert formatted["correlation_id"] == "corr-unit-1"
    assert formatted["tenant_id"] == "tenant-unit-1"
    assert formatted["lead_id"] == "lead-unit-1"
    assert formatted["event"] == "webhook.lead_ingested"
    assert "timestamp" in formatted
    assert formatted["webhook_secret"] == "[REDACTED]"
    assert formatted["headers"]["Authorization"] == "[REDACTED]"
    assert formatted["headers"]["X-Safe"] == "ok"
