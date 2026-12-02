import logging
import time
import uuid

from fastapi import FastAPI, Request, Response

from app.logging_config import configure_logging, reset_log_context, set_log_context
from app.routers import health, leads, webhooks

configure_logging()
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="1.0.0",
)


@app.middleware("http")
async def correlation_and_structured_logging_middleware(
    request: Request,
    call_next,
) -> Response:
    incoming = request.headers.get("X-Correlation-ID", "").strip()
    correlation_id = incoming[:128] if incoming else str(uuid.uuid4())
    tokens = set_log_context(correlation_id=correlation_id)
    started = time.perf_counter()
    try:
        response: Response = await call_next(request)
        if "X-Correlation-ID" not in response.headers:
            response.headers["X-Correlation-ID"] = correlation_id
        duration_ms = round((time.perf_counter() - started) * 1000.0, 2)
        logger.info(
            "HTTP request completed",
            extra={
                "event": "http.request_completed",
                "correlation_id": correlation_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        return response
    finally:
        reset_log_context(tokens)


app.include_router(health.router)
app.include_router(webhooks.router)
app.include_router(leads.router)
