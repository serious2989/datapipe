"""
FastAPI endpoints for DataPipe ETL Framework.

Provides REST API to:
- Check service health
- Trigger ETL pipeline runs
- View run history
- Get statistics
"""

import logging
from datetime import UTC, datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlmodel import col, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db, init_db
from app.schemas import (
    HealthResponse,
    OrderRecord,
    PipelineListResponse,
    PipelineRunResponse,
    RunPipelineRequest,
    TriggerOrdersPipeline,
    TransformStatsResponse,
)
from app.services.orchestrator import OrdersETL

logger = logging.getLogger(__name__)

router = APIRouter()


# ── Health ─────────────────────────────────────────────────────

@router.get("/health", response_model=HealthResponse, tags=["health"])
async def health_check():
    """Check if the DataPipe service is running and DB connected."""
    return HealthResponse(
        python_version="3.13",
    )


# ── Run pipeline ───────────────────────────────────────────────

@router.post(
    "/pipelines/orders-etl/run",
    response_model=dict,
    tags=["pipelines"],
    summary="Trigger Orders ETL pipeline",
    description=(
        "Run the OrdersETL pipeline: extract CSV data → transform → load to target DB. "
        "Use 'url' parameter to specify CSV source."
    ),
)
async def trigger_orders_pipeline(
    payload: TriggerOrdersPipeline,
    db: AsyncSession = Depends(get_db),
):
    """
    Execute the Orders ETL pipeline.

    Config comes from either the request body `config` field or environment variables.
    """
    config = payload.config or {}
    if payload.start_date:
        config["start_date"] = payload.start_date
    if payload.end_date:
        config["end_date"] = payload.end_date

    # Build pipeline
    pipeline = OrdersETL(config=config)

    try:
        result = await pipeline.run_with_tracking()
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


# ── Quick run (no request body needed) ─────────────────────────

@router.post(
    "/pipelines/{pipeline_name}/run",
    response_model=dict,
    tags=["pipelines"],
    summary="Trigger any configured pipeline",
)
async def trigger_pipeline(
    pipeline_name: str,
    config: Optional[dict] = Query(default=None, description="JSON config overrides"),
    db: AsyncSession = Depends(get_db),
):
    """Generic pipeline trigger endpoint."""
    if pipeline_name == "orders_etl":
        payload_config = config or {}
        pipeline = OrdersETL(config=payload_config)
    else:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_name}' not found")

    try:
        result = await pipeline.run_with_tracking()
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


# ── Run history ────────────────────────────────────────────────

@router.get(
    "/pipelines/{pipeline_name}/runs",
    response_model=PipelineListResponse,
    tags=["pipelines"],
    summary="Get pipeline run history",
)
async def get_runs(
    pipeline_name: str,
    status: Optional[str] = Query(default=None, description="Filter by status: pending, running, completed, failed"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
):
    """Return paginated list of pipeline runs."""
    query = select(PipelineRun).where(col(PipelineRun.name) == pipeline_name)
    if status:
        query = query.where(col(PipelineRun.status) == status)
    query = query.order_by(col(PipelineRun.created_at).desc()).offset(offset).limit(limit)

    result = await db.exec(query)
    runs = result.all()

    total_query = select(PipelineRun).where(col(PipelineRun.name) == pipeline_name)
    if status:
        total_query = total_query.where(col(PipelineRun.status) == status)
    total_raw = await db.exec(total_query)
    total = len(total_raw.all())

    return PipelineListResponse(
        total=total,
        runs=[PipelineRunResponse.model_validate(r) for r in runs],
    )


@router.get(
    "/pipelines/runs",
    response_model=PipelineListResponse,
    tags=["pipelines"],
    summary="Get all pipeline runs",
)
async def get_all_runs(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
):
    """Return paginated list of all pipeline runs across all pipelines."""
    query = select(PipelineRun).order_by(col(PipelineRun.created_at).desc()).offset(offset).limit(limit)
    result = await db.exec(query)
    runs = result.all()

    total_raw = await db.exec(select(PipelineRun))
    total = len(total_raw.all())

    return PipelineListResponse(
        total=total,
        runs=[PipelineRunResponse.model_validate(r) for r in runs],
    )


# ── Statistics ─────────────────────────────────────────────────

@router.get(
    "/pipelines/stats",
    tags=["pipelines"],
    summary="Pipeline execution statistics",
)
async def get_stats(db: AsyncSession = Depends(get_db)):
    """Aggregate stats: total runs, success rate, total rows processed."""
    all_runs = await db.exec(select(PipelineRun))
    runs = all_runs.all()

    if not runs:
        return {"total_runs": 0, "total_extracted": 0, "total_loaded": 0}

    total_extracted = sum(r.rows_extracted for r in runs)
    total_loaded = sum(r.rows_loaded for r in runs)
    completed = [r for r in runs if r.status == "completed"]
    failed = [r for r in runs if r.status == "failed"]

    return {
        "total_runs": len(runs),
        "completed": len(completed),
        "failed": len(failed),
        "success_rate": round(len(completed) / len(runs) * 100, 1) if runs else 0,
        "total_rows_extracted": total_extracted,
        "total_rows_loaded": total_loaded,
    }
