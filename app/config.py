from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Application role (non-superuser, NOBYPASSRLS) used for all runtime & test queries
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_secret@postgres:5432/imperion_leads"
    )
    # Migration role used exclusively by Alembic
    MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    APP_DB_USER: str = "imperion_app"
    APP_DB_PASSWORD: str = "imperion_app_secret"

    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: str | None = None
    OPENAI_MODEL: str = "gpt-4o-mini"

    # Pipeline & Outbox tuning
    LLM_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_VALIDATION_RETRIES: int = 2
    LLM_MAX_TRANSIENT_RETRIES: int = 3
    CRM_TIMEOUT_SECONDS: float = 5.0
    CRM_MAX_ATTEMPTS: int = 5
    CRM_RETRY_BASE_DELAY_SECONDS: float = 0.5
    OUTBOX_SLA_SECONDS: int = 15
    OUTBOX_LEASE_SECONDS: int = 30
    RECONCILIATION_INTERVAL_SECONDS: int = 10
    LOG_LEVEL: str = "INFO"


settings = Settings()
