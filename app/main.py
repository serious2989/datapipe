"""DataPipe ETL Framework — FastAPI application entry point."""

import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger

from app.api.pipelines import router as pipelines_router
from app.database import close_db, init_db


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Startup and shutdown hooks."""
    # Startup
    logger.info("DataPipe starting up...")
    await init_db()
    logger.info("Database initialized successfully")

    yield

    # Shutdown
    logger.info("DataPipe shutting down...")
    await close_db()
    logger.info("Shutdown complete")


# ── Application factory ────────────────────────────────────────

app = FastAPI(
    title="DataPipe ETL Framework",
    description=(
        "Production-grade ETL pipeline framework for extracting, transforming, "
        "and loading data from multiple sources into target databases. "
        "Built with FastAPI, SQLAlchemy, pandas, and asyncio."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# CORS (allow frontend dev servers)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include API routers
app.include_router(pipelines_router, prefix="/api/v1")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
    )
