"""Database connection setup using SQLAlchemy async engine and Session."""

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.config import get_settings


class Base(DeclarativeBase):
    """All ORM models inherit from this base."""
    pass


settings = get_settings()

engine = create_async_engine(settings.postgres_dsn, echo=settings.DEBUG, pool_size=5, max_overflow=10)

async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def get_db() -> AsyncSession:
    """Dependency for FastAPI to provide database sessions."""
    async with async_session() as session:
        yield session


async def init_db():
    """Create all tables (use in production only after migrations)."""
    from sqlalchemy.ext.asyncio import async_sessionmaker
    from sqlalchemy import text

    async with engine.begin() as conn:
        # Import models first so they're registered with Base.metadata
        import app.models  # noqa: F401
        await conn.run_sync(Base.metadata.create_all)


async def close_db():
    """Dispose engine on shutdown."""
    await engine.dispose()
