"""SQLModel ORM models for pipeline tracking and data storage."""

from datetime import datetime, timezone
from enum import Enum as PyEnum
from typing import Optional

from sqlmodel import Field, SQLModel, Relationship


# ── Enums ──────────────────────────────────────────────────────

class PipelineStatus(str, PyEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class ExtractSource(str, PyEnum):
    API = "api"
    DATABASE = "database"
    CSV = "csv"


class LoadDestination(str, PyEnum):
    POSTGRES = "postgres"
    MYSQL = "mysql"
    SQLITE = "sqlite"


# ── Run tracking ───────────────────────────────────────────────

class PipelineRun(SQLModel, table=True):
    """Track each pipeline execution."""

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True)
    status: PipelineStatus = PipelineStatus.PENDING
    source_type: Optional[ExtractSource] = None
    destination_type: Optional[LoadDestination] = None
    rows_extracted: int = 0
    rows_loaded: int = 0
    duration_seconds: Optional[float] = None
    error_message: Optional[str] = None
    config_snapshot: Optional[str] = None  # JSON blob
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class TransformStats(SQLModel, table=True):
    """Record transformation results per run."""

    id: Optional[int] = Field(default=None, primary_key=True)
    run_id: Optional[int] = Field(foreign_key="pipelinerun.id")
    transformer_name: str = ""
    input_rows: int = 0
    output_rows: int = 0
    rows_dropped: int = 0
    columns_before: int = 0
    columns_after: int = 0
    steps_applied: Optional[str] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    run: Optional["PipelineRun"] = Relationship(back_populates="transform_stats")


# ── Data entities (stored via pipelines) ───────────────────────

class OrderRecord(SQLModel, table=True):
    """Example: order records loaded into target DB."""

    id: Optional[int] = Field(default=None, primary_key=True)
    macroregion: Optional[str] = None
    filial: Optional[str] = None
    phone: Optional[str] = None
    nls: Optional[str] = None
    dept: Optional[str] = None
    date_call: Optional[str] = None
    call_result: Optional[str] = None
    login: Optional[str] = None
    uuid_case: Optional[str] = Field(default=None, index=True)
    products: Optional[str] = None
    source_hash: Optional[str] = None
    loaded_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    class Config:
        table_name = "order_records"


class ErrorRecord(SQLModel, table=True):
    """Records of errors encountered during pipeline runs."""

    id: Optional[int] = Field(default=None, primary_key=True)
    run_id: Optional[int] = Field(foreign_key="pipelinerun.id")
    error_type: str = ""
    error_detail: str = ""
    affected_row_index: Optional[int] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    run: Optional["PipelineRun"] = Relationship(back_populates="error_records")


# Relationships
PipelineRun.transform_stats: list[TransformStats] = Relationship(back_populates="run", cascade_delete=True)
PipelineRun.error_records: list[ErrorRecord] = Relationship(back_populates="run", cascade_delete=True)
