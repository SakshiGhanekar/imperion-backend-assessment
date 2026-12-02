from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.config import settings


def create_app_engine(
    database_url: str | None = None,
    *,
    use_null_pool: bool = False,
) -> AsyncEngine:
    """Create an AsyncEngine using the non-superuser, NOBYPASSRLS application role."""
    url = database_url or settings.DATABASE_URL
    kwargs: dict = {"pool_pre_ping": True}
    if use_null_pool:
        kwargs["poolclass"] = NullPool
    else:
        kwargs["pool_size"] = 20
        kwargs["max_overflow"] = 30
    return create_async_engine(url, **kwargs)


engine: AsyncEngine = create_app_engine()

AsyncSessionLocal: async_sessionmaker[AsyncSession] = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def set_tenant_context(session: AsyncSession, tenant_id: UUID) -> None:
    """Bind PostgreSQL transaction-local RLS context (`SET LOCAL` semantics).

    Uses `set_config(..., is_local=true)` so the tenant ID is safely parameterized
    and automatically cleared by PostgreSQL when the current transaction commits
    or rolls back, preventing cross-tenant leakage across pooled connections.
    """
    await session.execute(
        text("SELECT set_config('app.current_tenant_id', :tenant_id, true)"),
        {"tenant_id": str(tenant_id)},
    )


@asynccontextmanager
async def tenant_transaction(
    tenant_id: UUID,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open a transaction-scoped AsyncSession with PostgreSQL RLS tenant context set."""
    factory = session_factory or AsyncSessionLocal
    async with factory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            yield session


@asynccontextmanager
async def system_session(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open a non-superuser AsyncSession without tenant context.

    Strictly intended for querying the global `tenants` registry table (e.g.,
    resolving tenant auth credentials or enumerating tenant IDs for Beat sweeps).
    Any query against tenant-owned tables on this session is blocked by RLS.
    """
    factory = session_factory or AsyncSessionLocal
    async with factory() as session:
        yield session
