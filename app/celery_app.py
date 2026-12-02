"""Celery application configured for reliable JSON task execution and Beat reconciliation."""

import logging

from celery import Celery
from celery.signals import after_setup_logger, after_setup_task_logger, task_postrun, task_prerun
from kombu import Queue

from app.config import settings
from app.logging_config import (
    StructuredJSONFormatter,
    configure_logging,
    reset_log_context,
    set_log_context,
)

configure_logging()

celery_app = Celery(
    "imperion",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=["app.tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    worker_hijack_root_logger=False,
    task_soft_time_limit=30,
    task_time_limit=45,
    broker_connection_retry_on_startup=True,
    task_default_queue="qualification",
    task_queues=(
        Queue("qualification"),
        Queue("crm_dispatch"),
        Queue("reconciliation"),
        Queue("dlq"),
    ),
    task_routes={
        "app.tasks.qualify_lead": {"queue": "qualification"},
        "app.tasks.dispatch_crm_lead": {"queue": "crm_dispatch"},
        "app.tasks.reconcile_stuck_outbox_events": {"queue": "reconciliation"},
        "app.tasks.dead_letter_lead": {"queue": "dlq"},
    },
    beat_schedule={
        "reconcile-stuck-outbox-events": {
            "task": "app.tasks.reconcile_stuck_outbox_events",
            "schedule": float(settings.RECONCILIATION_INTERVAL_SECONDS),
            "options": {"queue": "reconciliation"},
        },
    },
)

_TASK_LOG_TOKENS: dict[str, tuple] = {}


@after_setup_logger.connect
@after_setup_task_logger.connect
def _configure_celery_json_logging(logger: logging.Logger, *args, **kwargs) -> None:
    formatter = StructuredJSONFormatter()
    for handler in logger.handlers:
        handler.setFormatter(formatter)


@task_prerun.connect
def _bind_task_log_context(task_id: str | None = None, task=None, kwargs=None, **extra) -> None:
    task_kwargs = kwargs or {}
    headers = getattr(getattr(task, "request", None), "headers", None) or {}
    correlation_id = task_kwargs.get("correlation_id") or headers.get("correlation_id")
    tenant_id = task_kwargs.get("tenant_id")
    lead_id = task_kwargs.get("lead_id")
    tokens = set_log_context(
        correlation_id=str(correlation_id) if correlation_id else None,
        tenant_id=str(tenant_id) if tenant_id else None,
        lead_id=str(lead_id) if lead_id else None,
    )
    if task_id:
        _TASK_LOG_TOKENS[task_id] = tokens


@task_postrun.connect
def _clear_task_log_context(task_id: str | None = None, **extra) -> None:
    if task_id and task_id in _TASK_LOG_TOKENS:
        reset_log_context(_TASK_LOG_TOKENS.pop(task_id))
