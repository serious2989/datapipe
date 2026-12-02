"""Configuration loaded from environment variables (.env or OS env)."""

import os
from functools import lru_cache
from typing import Optional


class Settings:
    """Application settings backed by environment variables."""

    # General
    APP_NAME: str = "DataPipe ETL Framework"
    DEBUG: bool = False
    LOG_LEVEL: str = "INFO"

    # PostgreSQL (primary DB for pipeline metadata)
    PG_HOST: str = os.getenv("PG_HOST", "localhost")
    PG_PORT: int = int(os.getenv("PG_PORT", "5432"))
    PG_DB: str = os.getenv("PG_DB", "datapipe")
    PG_USER: str = os.getenv("PG_USER", "datapipe")
    PG_PASSWORD: str = os.getenv("PG_PASSWORD", "datapipe_secret")

    # SQLite fallback (for development without Docker)
    SQLITE_PATH: str = os.getenv("SQLITE_PATH", "./datapipe.db")

    # Target data sources (configurable per-pipeline)
    SOURCE_API_URL: str = os.getenv("SOURCE_API_URL", "")
    SOURCE_API_KEY: str = os.getenv("SOURCE_API_KEY", "")
    SOURCE_DB_HOST: str = os.getenv("SOURCE_DB_HOST", "")
    SOURCE_DB_NAME: str = os.getenv("SOURCE_DB_NAME", "")
    SOURCE_DB_USER: str = os.getenv("SOURCE_DB_USER", "")
    SOURCE_DB_PASSWORD: str = os.getenv("SOURCE_DB_PASSWORD", "")

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql+asyncpg://{self.PG_USER}:{self.PG_PASSWORD}"
            f"@{self.PG_HOST}:{self.PG_PORT}/{self.PG_DB}"
        )

    @property
    def sqlite_dsn(self) -> str:
        return f"sqlite:///{self.SQLITE_PATH}"

    @staticmethod
    def from_env(prefix: str = "ETL_") -> dict[str, str]:
        """Export all env vars with a given prefix as a flat dict."""
        return {k[len(prefix):]: v for k, v in os.environ.items() if k.startswith(prefix)}


@lru_cache()
def get_settings() -> Settings:
    """Cached singleton — call once at startup."""
    return Settings()
