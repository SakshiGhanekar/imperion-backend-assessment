"""Idempotent CLI helper to seed sample local demo tenants (`acme` and `globex`)."""

import asyncio
import uuid

from sqlalchemy import select

from app.config import settings
from app.db import system_session
from app.dependencies import hash_api_key
from app.models import Tenant

DEMO_TENANTS = (
    {
        "slug": "acme",
        "name": "Acme Robotics",
        "webhook_secret": "acme_local_webhook_secret",
        "api_key": "acme_local_api_key",
    },
    {
        "slug": "globex",
        "name": "Globex Logistics",
        "webhook_secret": "globex_local_webhook_secret",
        "api_key": "globex_local_api_key",
    },
)


async def seed_demo_tenants() -> None:
    async with system_session() as session:
        async with session.begin():
            for item in DEMO_TENANTS:
                existing = (
                    await session.execute(
                        select(Tenant).where(Tenant.slug == item["slug"])
                    )
                ).scalar_one_or_none()
                if existing is None:
                    session.add(
                        Tenant(
                            id=uuid.uuid4(),
                            slug=item["slug"],
                            name=item["name"],
                            webhook_secret=item["webhook_secret"],
                            api_key_hash=hash_api_key(item["api_key"]),
                            crm_webhook_url=settings.MOCK_CRM_URL,
                        )
                    )
                    print(
                        f"Seeded tenant slug={item['slug']} "
                        f"api_key={item['api_key']} webhook_secret={item['webhook_secret']}"
                    )
                else:
                    print(f"Tenant slug={item['slug']} already exists (id={existing.id})")


if __name__ == "__main__":
    asyncio.run(seed_demo_tenants())
