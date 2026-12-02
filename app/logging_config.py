"""Structured JSON logging with correlation/tenant/lead contextvars and secret redaction."""

from contextvars import ContextVar
from datetime import datetime, timezone
import json
import logging
import sys
from typing import Any

from app.config import settings

correlation_id_ctx: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant_id_ctx: ContextVar[str | None] = ContextVar("tenant_id", default=None)
lead_id_ctx: ContextVar[str | None] = ContextVar("lead_id", default=None)

_SENSITIVE_KEY_MARKERS = (
    "secret",
    "password",
    "token",
    "api_key",
    "authorization",
    "signature",
)

_STANDARD_LOG_ATTRS = frozenset(
    {
        "name",
        "msg",
        "args",
        "levelname",
        "levelno",
        "pathname",
        "filename",
        "module",
        "exc_info",
        "exc_text",
        "stack_info",
        "lineno",
        "funcName",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "processName",
        "process",
        "message",
        "asctime",
        "taskName",
    }
)


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(marker in lowered for marker in _SENSITIVE_KEY_MARKERS)


def _sanitize_value(key: str, value: Any) -> Any:
    if _is_sensitive_key(key):
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): _sanitize_value(str(k), v) for k, v in value.items()}
    return value


class StructuredJSONFormatter(logging.Formatter):
    """Formats every log record as single-line JSON with mandatory observability fields."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()
        payload: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "correlation_id": getattr(record, "correlation_id", None)
            or correlation_id_ctx.get(),
            "tenant_id": getattr(record, "tenant_id", None) or tenant_id_ctx.get(),
            "lead_id": getattr(record, "lead_id", None) or lead_id_ctx.get(),
            "event": getattr(record, "event", None) or record.name,
            "message": record.getMessage(),
            "logger": record.name,
        }

        for key, value in record.__dict__.items():
            if key in _STANDARD_LOG_ATTRS or key in payload:
                continue
            payload[key] = _sanitize_value(key, value)

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def configure_logging(level: str | None = None) -> None:
    """Configure root logger to emit structured JSON to stdout."""
    resolved_level = (level or settings.LOG_LEVEL).upper()
    root_logger = logging.getLogger()
    root_logger.setLevel(resolved_level)

    formatter = StructuredJSONFormatter()
    if root_logger.handlers:
        for handler in root_logger.handlers:
            handler.setFormatter(formatter)
    else:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(formatter)
        root_logger.addHandler(handler)


def set_log_context(
    *,
    correlation_id: str | None = None,
    tenant_id: str | None = None,
    lead_id: str | None = None,
) -> tuple[Any, Any, Any]:
    """Bind structured log contextvars and return reset tokens."""
    t_corr = correlation_id_ctx.set(correlation_id)
    t_tenant = tenant_id_ctx.set(tenant_id)
    t_lead = lead_id_ctx.set(lead_id)
    return t_corr, t_tenant, t_lead


def reset_log_context(tokens: tuple[Any, Any, Any]) -> None:
    t_corr, t_tenant, t_lead = tokens
    correlation_id_ctx.reset(t_corr)
    tenant_id_ctx.reset(t_tenant)
    lead_id_ctx.reset(t_lead)
