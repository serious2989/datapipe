"""
Data transformers for cleaning, normalizing, and enriching extracted data.

Each transformer operates on a pandas DataFrame and returns a processed one.
Transformers can be chained together in any order via Pipeline.add_transformer().
"""

import logging
import re
from typing import Any

import pandas as pd

from app.base import BaseTransformer

logger = logging.getLogger(__name__)


# ── Standard transformers ──────────────────────────────────────

class DropDuplicates(BaseTransformer):
    """Remove duplicate rows based on specified key columns."""

    def get_description(self) -> str:
        return "Removes duplicates by key column(s)"

    def transform(
        self,
        df: pd.DataFrame,
        keep: str = "first",
        subset: list[str] | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        before = len(df)
        df_clean = df.drop_duplicates(keep=keep, subset=subset)
        dropped = before - len(df_clean)
        if dropped > 0:
            logger.info(f"Dropped {dropped} duplicates ({len(df)} → {len(df_clean)} rows)")
        return df_clean


class DropNulls(BaseTransformer):
    """Remove rows with null values in critical columns."""

    def get_description(self) -> str:
        return f"Drops rows with NaN in critical columns"

    def __init__(self, name: str = "drop_nulls", threshold_ratio: float = 0.1, **kwargs: Any):
        super().__init__(name=name, strict=False)
        self.threshold_ratio = threshold_ratio

    def transform(
        self,
        df: pd.DataFrame,
        subset: list[str] | None = None,
        threshold_ratio: float | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame:
        thresh = threshold_ratio or self.threshold_ratio
        before = len(df)

        # If no subset given, drop rows with NaN in ALL columns
        if subset:
            df_clean = df.dropna(subset=subset)
        else:
            df_clean = df.dropna()

        dropped = before - len(df_clean)
        if dropped > 0:
            pct = (dropped / before * 100) if before > 0 else 0
            if pct > thresh * 100 and self.strict:
                logger.warning(f"High null rate: {pct:.1f}% exceeds threshold {thresh*100}%")
            else:
                logger.info(f"Dropped {dropped} null rows ({pct:.1f}%)")
        return df_clean


class NormalizePhoneNumbers(BaseTransformer):
    """Normalize phone numbers to +7XXXXXXXXXX format."""

    def get_description(self) -> str:
        return "Normalizes phone numbers to E.164-like format (+7XXXXXXXXXX)"

    def transform(
        self,
        df: pd.DataFrame,
        column: str = "phone",
        **kwargs: Any,
    ) -> pd.DataFrame:
        if column not in df.columns:
            logger.warning(f"Column '{column}' not found, skipping normalization")
            return df

        def clean_phone(phone: str) -> str:
            if pd.isna(phone):
                return ""
            digits = re.sub(r"\D", "", str(phone))
            if len(digits) == 11 and digits.startswith("8"):
                digits = "7" + digits[1:]
            elif len(digits) == 10:
                digits = "7" + digits
            return digits[:11] if digits else ""

        df_copy = df.copy()
        df_copy[column] = df_copy[column].apply(clean_phone)
        invalid_count = (df_copy[column].apply(lambda x: len(x) != 11 and x != "")).sum()
        valid_count = df_copy[column].apply(lambda x: len(x) == 11).sum()
        logger.info(
            f"Phone normalization: {valid_count} valid, {invalid_count} invalid out of {len(df)}"
        )
        return df_copy


class AddDerivedColumns(BaseTransformer):
    """Add calculated/derived columns based on existing data."""

    def get_description(self) -> str:
        return "Adds derived columns from existing data"

    def __init__(self, rules: dict[str, callable], **kwargs: Any):
        super().__init__(name="add_derived", **kwargs)
        self.rules = rules

    def transform(self, df: pd.DataFrame, **kwargs: Any) -> pd.DataFrame:
        df_copy = df.copy()
        for col_name, func in self.rules.items():
            logger.debug(f"Adding derived column: {col_name}")
            df_copy[col_name] = func(df_copy)
        logger.info(f"Added {len(self.rules)} derived columns: {list(self.rules.keys())}")
        return df_copy


class CategorizeProducts(BaseTransformer):
    """Categorize products/devices based on naming patterns."""

    def get_description(self) -> str:
        return "Categorizes products by type (IPTV, Camera, Broadband)"

    def transform(self, df: pd.DataFrame, **kwargs: Any) -> pd.DataFrame:
        if "products" not in df.columns and "dev" not in df.columns:
            logger.warning("No product/device column found")
            return df

        df_copy = df.copy()
        combined = df_copy["dev"] if "dev" in df_copy.columns else df_copy["products"]
        combined = combined.fillna("").astype(str)

        categories = []
        for text in combined:
            text_lower = str(text).lower()
            if "приставка" in text_lower or "iptv" in text_lower:
                categories.append("IPTV")
            elif "камера" in text_lower or "cctv" in text_lower:
                categories.append("Camera")
            elif any(kw in text_lower for kw in ["шпд", "broadband", "internet", "интернет"]):
                categories.append("Broadband")
            else:
                categories.append("Other")

        df_copy["product_category"] = categories
        cats_df = df_copy["product_category"].value_counts()
        logger.info(f"Product categorization: {cats_df.to_dict()}")
        return df_copy


class RenameColumns(BaseTransformer):
    """Rename columns using a mapping dict."""

    def get_description(self) -> str:
        return f"Renames {len(self.column_map)} columns"

    def __init__(self, column_map: dict[str, str], name: str = "rename_columns", **kwargs: Any):
        super().__init__(name=name, **kwargs)
        self.column_map = column_map

    def transform(self, df: pd.DataFrame, **kwargs: Any) -> pd.DataFrame:
        renamed = [c for c in df.columns if c in self.column_map]
        if not renamed:
            logger.debug("No matching columns to rename")
            return df
        df_copy = df.rename(columns=self.column_map)
        logger.info(f"Renamed columns: {', '.join(f'{k}->{v}' for k, v in self.column_map.items() if k in df.columns)}")
        return df_copy
