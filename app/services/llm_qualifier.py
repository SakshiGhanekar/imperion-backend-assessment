"""LLM lead qualification adapter supporting OpenAI API and deterministic local mock LLM."""

from dataclasses import dataclass
import json
import logging
import random
import asyncio
from typing import Any
from uuid import UUID

import httpx
from pydantic import BaseModel, Field, ValidationError, field_validator

from app.config import settings
from app.models import QualificationTier

logger = logging.getLogger(__name__)

_TRANSIENT_LLM_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


class QualificationOutput(BaseModel):
    """Strictly validated structured output from the LLM qualification step."""

    score: int = Field(..., ge=0, le=100)
    tier: QualificationTier
    intent_category: str = Field(..., min_length=1, max_length=255)
    reasoning: str = Field(..., min_length=1, max_length=250)

    @field_validator("tier", mode="before")
    @classmethod
    def _normalize_tier(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("intent_category", "reasoning", mode="before")
    @classmethod
    def _strip_strings(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip()
        return value


class LLMTransientError(Exception):
    """Retryable upstream LLM outage/rate-limit (429/5xx/network timeout)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class LLMPermanentValidationError(Exception):
    """Raised when LLM output remains malformed/invalid after bounded self-correction retries."""

    def __init__(
        self,
        message: str,
        *,
        attempt_count: int,
        last_error: str,
        raw_snippet: str | None = None,
    ) -> None:
        super().__init__(message)
        self.attempt_count = attempt_count
        self.last_error = last_error
        self.raw_snippet = raw_snippet


@dataclass(slots=True)
class QualificationResultEnvelope:
    output: QualificationOutput
    model_used: str
    attempt_count: int
    raw_response: dict[str, Any]


def _build_openai_messages(
    *,
    name: str,
    company: str,
    email: str,
    message: str,
    source_metadata: dict[str, Any],
    correction_feedback: str | None = None,
) -> list[dict[str, str]]:
    system_prompt = (
        "You are a B2B lead qualification engine. Return ONLY a valid JSON object "
        "matching this exact schema: "
        '{"score": <int 0-100>, "tier": "HOT"|"WARM"|"COLD", '
        '"intent_category": <non-empty string>, "reasoning": <string <= 250 chars>}. '
        "Do not include markdown fences or extra commentary."
    )
    user_payload = {
        "name": name,
        "company": company,
        "email": email,
        "message": message,
        "source_metadata": source_metadata,
    }
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": json.dumps(user_payload)},
    ]
    if correction_feedback:
        messages.append(
            {
                "role": "user",
                "content": (
                    "Your previous response failed JSON/schema validation with error: "
                    f"{correction_feedback}. "
                    "Return ONLY a corrected JSON object strictly obeying all constraints."
                ),
            }
        )
    return messages


async def _call_openai_once(
    client: httpx.AsyncClient,
    *,
    name: str,
    company: str,
    email: str,
    message: str,
    source_metadata: dict[str, Any],
    correlation_id: str,
    correction_feedback: str | None = None,
) -> tuple[str, str]:
    api_key = settings.OPENAI_API_KEY
    assert api_key
    model = settings.OPENAI_MODEL
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "X-Correlation-ID": correlation_id,
    }
    body = {
        "model": model,
        "response_format": {"type": "json_object"},
        "temperature": 0.1,
        "messages": _build_openai_messages(
            name=name,
            company=company,
            email=email,
            message=message,
            source_metadata=source_metadata,
            correction_feedback=correction_feedback,
        ),
    }
    try:
        response = await client.post(
            "https://api.openai.com/v1/chat/completions",
            json=body,
            headers=headers,
            timeout=settings.LLM_TIMEOUT_SECONDS,
        )
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise LLMTransientError(f"OpenAI network error: {type(exc).__name__}") from exc

    if response.status_code in _TRANSIENT_LLM_STATUSES:
        raise LLMTransientError(
            f"OpenAI returned transient HTTP {response.status_code}",
            status_code=response.status_code,
        )
    if response.status_code >= 400:
        raise LLMPermanentValidationError(
            f"OpenAI returned non-retryable HTTP {response.status_code}",
            attempt_count=1,
            last_error=response.text[:300],
            raw_snippet=response.text[:300],
        )

    data = response.json()
    content = data["choices"][0]["message"]["content"]
    return content, model


async def _call_mock_llm_once(
    client: httpx.AsyncClient,
    *,
    lead_id: UUID,
    name: str,
    company: str,
    email: str,
    message: str,
    correlation_id: str,
    correction_feedback: str | None = None,
) -> tuple[str, str]:
    headers = {
        "Content-Type": "application/json",
        "X-Correlation-ID": correlation_id,
    }
    if correction_feedback:
        headers["X-Self-Correction-Attempt"] = "true"
    body = {
        "lead_id": str(lead_id),
        "name": name,
        "company": company,
        "email": email,
        "message": message,
    }
    try:
        response = await client.post(
            settings.MOCK_LLM_URL,
            json=body,
            headers=headers,
            timeout=settings.LLM_TIMEOUT_SECONDS,
        )
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise LLMTransientError(f"Mock LLM network error: {type(exc).__name__}") from exc

    if response.status_code in _TRANSIENT_LLM_STATUSES:
        raise LLMTransientError(
            f"Mock LLM returned transient HTTP {response.status_code}",
            status_code=response.status_code,
        )
    if response.status_code >= 400:
        raise LLMPermanentValidationError(
            f"Mock LLM returned non-retryable HTTP {response.status_code}",
            attempt_count=1,
            last_error=response.text[:300],
            raw_snippet=response.text[:300],
        )

    return response.text, "mock-llm"


def compute_backoff_with_jitter(
    attempt: int,
    *,
    base_delay: float = 0.5,
    max_delay: float = 30.0,
) -> float:
    """Compute bounded exponential backoff with random jitter."""
    exp_delay = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))
    jitter = random.uniform(0.0, min(0.5, exp_delay * 0.5))
    return round(exp_delay + jitter, 3)


async def qualify_lead_with_llm(
    *,
    lead_id: UUID,
    tenant_id: UUID,
    name: str,
    company: str,
    email: str,
    message: str,
    source_metadata: dict[str, Any],
    correlation_id: str,
    client: httpx.AsyncClient | None = None,
) -> QualificationResultEnvelope:
    """Invoke LLM (OpenAI if API key configured, else local mock LLM) with bounded retries.

    - Malformed JSON / Pydantic validation failures trigger bounded self-correction
      retries (up to `settings.LLM_MAX_VALIDATION_RETRIES`, default 2) before
      raising `LLMPermanentValidationError` for DLQ / `FAILED_PERMANENT` routing.
    - Transient errors (429/502/503/504/timeouts) are raised as `LLMTransientError`
      (after optional fast local retry or for Celery exponential backoff + jitter).
    """
    max_validation_attempts = 1 + max(0, settings.LLM_MAX_VALIDATION_RETRIES)
    correction_feedback: str | None = None
    last_validation_error = ""
    last_raw_snippet: str | None = None

    use_openai = bool(settings.OPENAI_API_KEY and settings.OPENAI_API_KEY.strip())

    async def _run(http_client: httpx.AsyncClient) -> QualificationResultEnvelope:
        nonlocal correction_feedback, last_validation_error, last_raw_snippet

        for attempt in range(1, max_validation_attempts + 1):
            if use_openai:
                raw_text, model_used = await _call_openai_once(
                    http_client,
                    name=name,
                    company=company,
                    email=email,
                    message=message,
                    source_metadata=source_metadata,
                    correlation_id=correlation_id,
                    correction_feedback=correction_feedback,
                )
            else:
                raw_text, model_used = await _call_mock_llm_once(
                    http_client,
                    lead_id=lead_id,
                    name=name,
                    company=company,
                    email=email,
                    message=message,
                    correlation_id=correlation_id,
                    correction_feedback=correction_feedback,
                )

            last_raw_snippet = raw_text[:400]

            try:
                parsed_json = json.loads(raw_text)
                if not isinstance(parsed_json, dict):
                    raise ValueError("LLM response must be a JSON object")
                validated = QualificationOutput.model_validate(parsed_json)
                return QualificationResultEnvelope(
                    output=validated,
                    model_used=model_used,
                    attempt_count=attempt,
                    raw_response=parsed_json,
                )
            except (json.JSONDecodeError, ValidationError, ValueError) as exc:
                last_validation_error = str(exc)[:500]
                correction_feedback = last_validation_error
                logger.warning(
                    "LLM qualification output failed validation; attempting self-correction",
                    extra={
                        "event": "llm.validation_retry",
                        "tenant_id": str(tenant_id),
                        "lead_id": str(lead_id),
                        "correlation_id": correlation_id,
                        "attempt": attempt,
                        "max_attempts": max_validation_attempts,
                    },
                )
                if attempt < max_validation_attempts:
                    await asyncio.sleep(0.05)

        raise LLMPermanentValidationError(
            f"LLM output invalid after {max_validation_attempts} attempts",
            attempt_count=max_validation_attempts,
            last_error=last_validation_error,
            raw_snippet=last_raw_snippet,
        )

    if client is not None:
        return await _run(client)

    async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS) as managed_client:
        return await _run(managed_client)
