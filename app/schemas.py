"""Pydantic v2 schemas for request/response validation."""

from datetime import datetime
from pydantic import BaseModel, Field, field_validator
from typing import Optional

from app.models import PipelineStatus


# ── Request Schemas ────────────────────────────────────────────

class RunPipelineRequest(BaseModel):
    """Trigger a pipeline run via API."""

    name: str = Field(..., min_length=3, max_length=64, description="Pipeline identifier")
    config: Optional[dict] = Field(default_factory=dict, description="Pipeline configuration overrides")

    @field_validator("name")
    @classmethod
    def normalize_name(cls, v: str) -> str:
        return v.strip().lower().replace(" ", "_")


class TriggerOrdersPipeline(RunPipelineRequest):
    """Specialized request for OrdersETL pipeline with date range."""

    start_date: str = Field(
        default="",
        description="Start date YYYY-MM-DD (default: yesterday)",
    )
    end_date: str = Field(
        default="",
        description="End date YYYY-MM-DD (default: today)",
    )


# ── Response Schemas ──────────────────────────────────────────

class PipelineRunResponse(BaseModel):
    """Single pipeline run result."""

    id: int
    name: str
    status: PipelineStatus
    source_type: Optional[str] = None
    destination_type: Optional[str] = None
    rows_extracted: int = 0
    rows_loaded: int = 0
    duration_seconds: Optional[float] = None
    error_message: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class TransformStatsResponse(BaseModel):
    transformer_name: str
    input_rows: int
    output_rows: int
    rows_dropped: int
    columns_before: int
    columns_after: int
    steps_applied: Optional[str] = None


class HealthResponse(BaseModel):
    status: str = "healthy"
    service: str = "DataPipe ETL Framework"
    version: str = "1.0.0"
    python_version: str = ""


class PipelineListResponse(BaseModel):
    total: int
    runs: list[PipelineRunResponse]
