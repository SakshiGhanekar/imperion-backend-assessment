from collections.abc import AsyncIterator
from dataclasses import dataclass
import hashlib
import hmac
import uuid

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import AsyncSessionLocal, set_tenant_context, system_session
from app.models import Tenant


@dataclass(slots=True)
class TenantContext:
    """Authenticated tenant paired with a transaction-scoped, RLS-bound DB session."""

    tenant: Tenant
    session: AsyncSession
    correlation_id: str


def hash_api_key(api_key: str) -> str:
    """Compute a SHA-256 hex digest for storing and comparing tenant API keys."""
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def get_correlation_id(
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> str:
    """Accept incoming X-Correlation-ID header or generate a new UUID4."""
    if x_correlation_id and x_correlation_id.strip():
        return x_correlation_id.strip()[:128]
    return str(uuid.uuid4())


async def authenticate_tenant(
    authorization: str | None = Header(default=None, alias="Authorization"),
    x_tenant_slug: str | None = Header(default=None, alias="X-Tenant-Slug"),
    x_imperion_secret: str | None = Header(default=None, alias="X-Imperion-Secret"),
) -> Tenant:
    """Authenticate a tenant for API read/replay endpoints using constant-time checks.

    Supports either:
    1. `Authorization: Bearer <api_key>` matched against `tenants.api_key_hash`, OR
    2. `X-Tenant-Slug` + `X-Imperion-Secret` matched against `tenants.webhook_secret`.
    """
    if authorization:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() == "bearer" and token.strip():
            token_hash = hash_api_key(token.strip())
            async with system_session() as session:
                result = await session.execute(
                    select(Tenant).where(Tenant.api_key_hash == token_hash)
                )
                tenant = result.scalar_one_or_none()
            if (
                tenant is not None
                and tenant.api_key_hash is not None
                and hmac.compare_digest(tenant.api_key_hash, token_hash)
            ):
                return tenant
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid tenant credentials",
        )

    if x_tenant_slug and x_imperion_secret:
        slug = x_tenant_slug.strip()
        async with system_session() as session:
            result = await session.execute(select(Tenant).where(Tenant.slug == slug))
            tenant = result.scalar_one_or_none()
        if tenant is not None and hmac.compare_digest(
            tenant.webhook_secret, x_imperion_secret
        ):
            return tenant

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Missing or invalid tenant credentials",
    )


async def get_tenant_context(
    tenant: Tenant = Depends(authenticate_tenant),
    correlation_id: str = Depends(get_correlation_id),
) -> AsyncIterator[TenantContext]:
    """Mandatory FastAPI dependency that binds `SET LOCAL app.current_tenant_id`.

    Opens a single explicit DB transaction per request so `app.current_tenant_id`
    is strictly transaction-local and automatically cleared before the connection
    returns to the pool.
    """
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant.id)
            yield TenantContext(
                tenant=tenant,
                session=session,
                correlation_id=correlation_id,
            )


async def get_webhook_tenant(tenant_slug: str) -> Tenant:
    """Resolve tenant by slug for webhook HMAC signature verification."""
    async with system_session() as session:
        result = await session.execute(
            select(Tenant).where(Tenant.slug == tenant_slug.strip())
        )
        tenant = result.scalar_one_or_none()
    if tenant is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Tenant not found",
        )
    return tenant
