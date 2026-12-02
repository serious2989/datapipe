"""
Abstract base classes for ETL pipeline components.

Defines the interface that all Extractors, Transformers, and Loaders must implement.
Uses Python ABC for clean inheritance and polymorphism.
"""

from abc import ABC, abstractmethod
from typing import Any

import logging
import pandas as pd

logger = logging.getLogger(__name__)


class BaseExtractor(ABC):
    """Abstract base class for data extractors."""

    def __init__(self, name: str = "default"):
        self.name = name
        logger.info(f"Extractor '{self.name}' initialized")

    @abstractmethod
    def extract(self, **kwargs: Any) -> pd.DataFrame:
        """Extract data from source and return DataFrame."""
        ...

    @abstractmethod
    def get_source_type(self) -> str:
        """Return type identifier: 'api', 'database', 'csv', etc."""
        ...

    @staticmethod
    def _validate_response(df: pd.DataFrame, required_columns: list[str] | None = None) -> bool:
        """Validate that extracted data has expected columns."""
        if df.empty:
            logger.warning("No data extracted")
            return False
        if required_columns:
            missing = [c for c in required_columns if c not in df.columns]
            if missing:
                logger.error(f"Missing required columns: {missing}")
                return False
        return True


class BaseTransformer(ABC):
    """Abstract base class for data transformers."""

    def __init__(self, name: str = "default", strict: bool = True):
        self.name = name
        self.strict = strict
        logger.info(f"Transformer '{self.name}' initialized (strict={strict})")

    @abstractmethod
    def transform(self, df: pd.DataFrame, **kwargs: Any) -> pd.DataFrame:
        """Transform/clean/normalize DataFrame and return processed version."""
        ...

    @abstractmethod
    def get_description(self) -> str:
        """Human-readable description of what this transformer does."""
        ...

    def validate_transform(self, input_df: pd.DataFrame, output_df: pd.DataFrame) -> dict[str, int]:
        """Validate transformation results and return stats."""
        rows_removed = len(input_df) - len(output_df)
        cols_added = len(output_df.columns) - len(input_df.columns)
        logger.info(
            f"Transformation stats: rows diff={rows_removed}, "
            f"cols added={cols_added}"
        )
        return {
            "input_rows": len(input_df),
            "output_rows": len(output_df),
            "rows_dropped": rows_removed,
            "columns_before": len(input_df.columns),
            "columns_after": len(output_df.columns),
        }


class BaseLoader(ABC):
    """Abstract base class for data loaders."""

    def __init__(self, name: str = "default"):
        self.name = name
        logger.info(f"Loader '{self.name}' initialized")

    @abstractmethod
    def load(
        self,
        df: pd.DataFrame,
        table_name: str,
        mode: str = "append",
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Load DataFrame into target storage. Return result summary."""
        ...

    @abstractmethod
    def get_destination_type(self) -> str:
        """Return destination type: 'postgres', 'mysql', 'sqlite', etc."""
        ...

    def validate_load_data(
        self,
        df: pd.DataFrame,
        min_rows: int = 1,
        required_columns: list[str] | None = None,
    ) -> bool:
        """Validate data before loading."""
        if df.empty:
            logger.warning("Empty DataFrame — nothing to load")
            return False
        if len(df) < min_rows:
            logger.warning(f"Not enough rows: {len(df)} < {min_rows}")
            return False
        if required_columns:
            missing = [c for c in required_columns if c not in df.columns]
            if missing:
                logger.error(f"Missing required columns for load: {missing}")
                return False
        return True


class BasePipeline(ABC):
    """Abstract base class for orchestrating a full ETL pipeline."""

    def __init__(
        self,
        name: str = "default_pipeline",
        debug: bool = False,
    ):
        self.name = name
        self.debug = debug
        self.extractor: BaseExtractor | None = None
        self.transformers: list[BaseTransformer] = []
        self.loader: BaseLoader | None = None
        self.results: dict[str, Any] = {}
        logger.info(f"Pipeline '{self.name}' initialized")

    def set_extractor(self, extractor: BaseExtractor) -> "BasePipeline":
        self.extractor = extractor
        return self

    def add_transformer(self, transformer: BaseTransformer) -> "BasePipeline":
        self.transformers.append(transformer)
        return self

    def set_loader(self, loader: BaseLoader) -> "BasePipeline":
        self.loader = loader
        return self

    def run(self, **kwargs: Any) -> dict[str, Any]:
        """Execute the full pipeline: extract → transform → load (sync mode)."""
        if not self.extractor:
            raise ValueError("No extractor configured")
        df = self.extractor.extract(**kwargs)
        for t in self.transformers:
            df = t.transform(df)
        if self.loader:
            return self.loader.load(df, table_name=self.name.replace("_pipeline", ""))
        return {"rows_processed": len(df)}

    def run_debug(self, **kwargs: Any) -> dict[str, Any]:
        """Run pipeline with intermediate step snapshots for debugging."""
        result = {"pipeline": self.name, "steps": []}

        # Step 1: Extract
        logger.info(f"[{self.name}] Running extractor...")
        df_extracted = self.extractor.extract(**kwargs)
        result["steps"].append({
            "step": "extract",
            "source": self.extractor.get_source_type(),
            "rows": len(df_extracted),
            "columns": list(df_extracted.columns),
        })
        if self.debug:
            result["extract_snapshot"] = df_extracted.head(5).to_dict()

        # Step 2: Transform
        df_current = df_extracted.copy()
        transform_stats = []
        for i, transformer in enumerate(self.transformers):
            logger.info(f"[{self.name}] Running transformer {i+1}: {transformer.name}")
            df_current = transformer.transform(df_current)
            stats = transformer.validate_transform(df_extracted if i == 0 else df_current, df_current)
            stats["transformer"] = transformer.name
            transform_stats.append(stats)
            if self.debug:
                result[f"transform_{i}_snapshot"] = df_current.head(5).to_dict()
        result["steps"].append({
            "step": "transform",
            "transformers_applied": len(self.transformers),
            "stats": transform_stats,
        })

        # Step 3: Load
        if self.loader:
            logger.info(f"[{self.name}] Running loader...")
            load_result = self.loader.load(df_current, table_name=self.name.replace("_pipeline", ""))
            result["steps"].append({"step": "load", "result": load_result})
        else:
            result["warning"] = "No loader configured"

        result["final_rows"] = len(df_current)
        self.results = result
        return result
