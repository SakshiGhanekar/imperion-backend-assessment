"""Deep readiness health check verifying PostgreSQL, Redis, and active Celery workers."""

import asyncio
import logging
from typing import Any

from fastapi import APIRouter, status
from fastapi.responses import JSONResponse
import redis.asyncio as aioredis
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.db import system_session

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])


async def _check_postgres() -> tuple[bool, dict[str, Any]]:
    try:
        async with system_session() as session:
            val = (await session.execute(text("SELECT 1"))).scalar_one()
        return val == 1, {"status": "ok"}
    except Exception as exc:  # noqa: BLE001
        return False, {"status": "error", "detail": type(exc).__name__}


async def _check_redis() -> tuple[bool, dict[str, Any]]:
    client = aioredis.from_url(settings.REDIS_URL, socket_connect_timeout=2.0, socket_timeout=2.0)
    try:
        pong = await client.ping()
        return bool(pong), {"status": "ok"}
    except Exception as exc:  # noqa: BLE001
        return False, {"status": "error", "detail": type(exc).__name__}
    finally:
        await client.aclose()


async def _check_celery_workers() -> tuple[bool, dict[str, Any]]:
    try:
        replies = await asyncio.to_thread(celery_app.control.ping, timeout=2.0)
        worker_count = len(replies) if replies else 0
        if worker_count >= 1:
            return True, {"status": "ok", "workers": worker_count}
        return False, {"status": "error", "workers": 0, "detail": "No responsive Celery workers"}
    except Exception as exc:  # noqa: BLE001
        return False, {"status": "error", "workers": 0, "detail": type(exc).__name__}


@router.get("/health")
async def liveness() -> dict[str, str]:
    return {"status": "booted"}


@router.get("/health/ready")
async def readiness() -> JSONResponse:
    """Verify live PostgreSQL, live Redis, and at least one responsive Celery worker."""
    (pg_ok, pg_info), (redis_ok, redis_info), (celery_ok, celery_info) = await asyncio.gather(
        _check_postgres(),
        _check_redis(),
        _check_celery_workers(),
    )

    all_ready = pg_ok and redis_ok and celery_ok
    payload = {
        "status": "ready" if all_ready else "degraded",
        "checks": {
            "postgres": pg_info,
            "redis": redis_info,
            "celery_workers": celery_info,
        },
    }

    if not all_ready:
        logger.warning(
            "Readiness check failed",
            extra={"event": "health.ready_failed", "checks": payload["checks"]},
        )

    return JSONResponse(
        status_code=status.HTTP_200_OK if all_ready else status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload,
    )
