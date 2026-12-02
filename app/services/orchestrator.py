"""
Pipeline orchestrator — builds and runs ETL pipelines with full tracking.

Uses the builder pattern:
  OrdersETL() → add transformers → run()

Also handles DB metadata (runs, transform stats) via SQLAlchemy async session.
"""

import logging
import time
from typing import Any

from sqlmodel import select

from app.base import BasePipeline
from app.database import async_session
from app.models import (
    PipelineRun,
    PipelineStatus,
    TransformStats as TransformStatsModel,
    ErrorRecord,
)
from app.services.loader import PostgresLoader, SqliteLoader

logger = logging.getLogger(__name__)


class OrdersETL(BasePipeline):
    """
    Production-grade ETL pipeline for telecom order data.

    Adapts the logic from dv_get_orders.py into a clean, testable framework.

    Flow:
        Extract CSV/DB data → Normalize phones → Categorize products → Load to target DB
    """

    def __init__(self, config: dict[str, Any] | None = None):
        super().__init__(name="orders_etl_pipeline")
        self.config = config or {}
        self._configure()

    def _configure(self):
        """Set up extractor, transformers, and loader from config."""
        source_type = self.config.get("source_type", "csv")
        destination = self.config.get("destination", "sqlite")

        # ── Extractor ──
        if source_type == "csv":
            from app.services.extractor import CsvExtractor
            self.extractor = CsvExtractor(
                delimiter=self.config.get("delimiter", ","),
                headers=self.config.get("api_headers", {}),
            )
        else:
            logger.warning(f"Unknown source type: {source_type}")
            raise ValueError(f"Unsupported source_type: {source_type}")

        # ── Transformers (chain) ──
        self.transformers = []

        # 1. Rename columns from source format to internal schema
        column_map = self.config.get("column_map", {})
        if column_map:
            from app.services.transformer import RenameColumns
            self.transformers.append(RenameColumns(column_map))

        # 2. Remove exact duplicates
        from app.services.transformer import DropDuplicates
        self.transformers.append(DropDuplicates(keep="first"))

        # 3. Drop rows with critical nulls (phone must be valid)
        from app.services.transformer import DropNulls
        self.transformers.append(DropNulls(threshold_ratio=0.5))

        # 4. Normalize phone numbers to +7XXXXXXXXXX
        from app.services.transformer import NormalizePhoneNumbers
        self.transformers.append(NormalizePhoneNumbers())

        # 5. Categorize products by device type
        from app.services.transformer import CategorizeProducts
        self.transformers.append(CategorizeProducts())

        # 6. Add derived columns (e.g., date extracted, region tag)
        from app.services.transformer import AddDerivedColumns
        derived_rules = {
            "date_extracted": lambda df: pd.Timestamp.now().strftime("%Y-%m-%d"),
            "has_valid_phone": lambda df: df["phone"].apply(lambda p: len(p) == 11 and p.startswith("7")),
        }
        self.transformers.append(AddDerivedColumns(rules=derived_rules))

        # ── Loader ──
        if destination == "postgres":
            db_url = self.config.get("db_url", "")
            self.loader = PostgresLoader(connection_string=db_url)
        elif destination == "sqlite":
            db_path = self.config.get("db_path", "./datapipe.db")
            self.loader = SqliteLoader(db_path=db_path)
        else:
            raise ValueError(f"Unsupported destination: {destination}")

        logger.info(
            f"[{self.name}] Configured: extract={source_type} → "
            f"{len(self.transformers)} transformers → load={destination}"
        )

    async def run_with_tracking(self, **kwargs: Any) -> dict[str, Any]:
        """
        Run pipeline and track results in database.

        Returns both the raw pipeline result and a summary dict.
        """
        start_time = time.time()
        status = PipelineStatus.RUNNING
        error_msg = None

        try:
            # Execute pipeline with debug snapshots
            result = self.run_debug(**kwargs)

            duration = round(time.time() - start_time, 2)
            result["duration_seconds"] = duration

            # Save to DB
            await self._save_run(result, status, duration)

        except Exception as e:
            duration = round(time.time() - start_time, 2)
            error_msg = str(e)[:1000]
            logger.error(f"[{self.name}] Pipeline failed after {duration}s: {error_msg}")
            status = PipelineStatus.FAILED

            # Save failure to DB
            await self._save_run_error(error_msg, duration)
            raise

        return result

    async def _save_run(
        self,
        result: dict[str, Any],
        status: PipelineStatus = PipelineStatus.COMPLETED,
        duration: float | None = None,
    ):
        """Persist pipeline run record to database."""
        async with async_session() as session:
            run = PipelineRun(
                name=self.name,
                status=status,
                source_type=self.extractor.get_source_type() if self.extractor else None,
                destination_type=self.loader.get_destination_type() if self.loader else None,
                rows_extracted=result.get("final_rows", 0),
                rows_loaded=result.get("steps", [])[-1].get("result", {}).get("rows_loaded", 0),
                duration_seconds=duration or result.get("duration_seconds"),
                config_snapshot=str(self.config),
            )
            session.add(run)
            await session.commit()
            await session.refresh(run)

            # Save transform stats
            for step in result.get("steps", []):
                if step.get("step") == "transform" and "stats" in step:
                    for stats in step["stats"]:
                        ts = TransformStatsModel(
                            run_id=run.id,
                            transformer_name=stats.get("transformer", ""),
                            input_rows=stats.get("input_rows", 0),
                            output_rows=stats.get("output_rows", 0),
                            rows_dropped=stats.get("rows_dropped", 0),
                            columns_before=stats.get("columns_before", 0),
                            columns_after=stats.get("columns_after", 0),
                        )
                        session.add(ts)
            await session.commit()

    async def _save_run_error(
        self,
        error_msg: str,
        duration: float,
    ):
        """Save a failed pipeline run record."""
        async with async_session() as session:
            run = PipelineRun(
                name=self.name,
                status=PipelineStatus.FAILED,
                error_message=error_msg[:500],
                duration_seconds=duration,
            )
            session.add(run)
            await session.commit()
