"""Tests for DataPipe pipeline components — transformers, loaders, base classes."""

import pytest
import pandas as pd
from unittest.mock import MagicMock, patch

from app.base import BasePipeline
from app.services.transformer import (
    DropDuplicates,
    DropNulls,
    NormalizePhoneNumbers,
    AddDerivedColumns,
    CategorizeProducts,
    RenameColumns,
)
from app.services.loader import SqliteLoader


# ── Fixtures ───────────────────────────────────────────────────

@pytest.fixture
def sample_df():
    """Sample DataFrame simulating telecom order data."""
    return pd.DataFrame({
        "phone": ["79001234567", "79001234567", "+79001234500", "89001234510", "", None],
        "products": ["Приставка IPTV", "Камера CCTV", "ШПД Интернет", "ТВ Аренда", "Прочее", ""],
        "macroregion": ["ДВ", "Сибирь", "ЮГ", "ДВ", "Неизвестно", ""],
        "nls": ["abc123", "def456", "ghi789", "jkl012", "", ""],
        "uuid_case": ["u1", "u1", "u2", "u3", "u4", "u5"],
        "call_result": ["Гарантия ШПД", "Гарантия ТВ", "Заявка выполнена", "", "", ""],
    })


# ── Transformers Tests ────────────────────────────────────────

class TestDropDuplicates:
    def test_removes_exact_duplicates(self, sample_df):
        t = DropDuplicates()
        result = t.transform(sample_df, subset=["phone"])
        assert len(result) < len(sample_df), "Should remove at least one duplicate"

    def test_keep_last(self):
        """Test keep='last' with a simple controlled dataset."""
        df = pd.DataFrame({"phone": ["79001111111", "79002222222", "79001111111", "79003333333"]})
        t = DropDuplicates()
        result = t.transform(df, keep="last", subset=["phone"])
        assert len(result) == 3
        # Last occurrence of 79001111111 should be kept (index 2)
        assert len(result[result["phone"] == "79001111111"]) == 1
        assert len(result[result["phone"] == "79002222222"]) == 1
        assert len(result[result["phone"] == "79003333333"]) == 1

    def test_no_dups_unchanged(self):
        df = pd.DataFrame({"a": [1, 2, 3]})
        t = DropDuplicates()
        result = t.transform(df)
        pd.testing.assert_frame_equal(result, df)


class TestDropNulls:
    def test_drops_null_rows(self, sample_df):
        t = DropNulls(subset=["phone", "nls"], threshold_ratio=1.0)
        result = t.transform(sample_df)
        assert len(result) <= len(sample_df)

    def test_all_valid_preserved(self):
        df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        t = DropNulls()
        result = t.transform(df)
        assert len(result) == len(df)


class TestNormalizePhoneNumbers:
    def test_normalizes_eight_to_seven(self):
        df = pd.DataFrame({"phone": ["89001234567"]})
        t = NormalizePhoneNumbers()
        result = t.transform(df)
        assert result.iloc[0]["phone"] == "79001234567"

    def test_leaves_valid_format(self):
        df = pd.DataFrame({"phone": ["79001234567"]})
        t = NormalizePhoneNumbers()
        result = t.transform(df)
        assert result.iloc[0]["phone"] == "79001234567"

    def test_handles_plus_prefix(self):
        df = pd.DataFrame({"phone": ["+79001234567"]})
        t = NormalizePhoneNumbers()
        result = t.transform(df)
        assert result.iloc[0]["phone"] == "79001234567"

    def test_empty_returns_blank(self):
        df = pd.DataFrame({"phone": [""]})
        t = NormalizePhoneNumbers()
        result = t.transform(df)
        assert result.iloc[0]["phone"] == ""


class TestAddDerivedColumns:
    def test_adds_boolean_column(self):
        df = pd.DataFrame({"phone": ["79001234567", "invalid"]})
        rules = {"has_valid_phone": lambda d: d["phone"].apply(lambda p: len(p) == 11)}
        t = AddDerivedColumns(rules=rules)
        result = t.transform(df)
        assert "has_valid_phone" in result.columns
        assert result.iloc[0]["has_valid_phone"] == True
        assert result.iloc[1]["has_valid_phone"] == False


class TestCategorizeProducts:
    def test_categorizes_iptv(self):
        df = pd.DataFrame({"dev": ["Приставка IPTV"]})
        t = CategorizeProducts()
        result = t.transform(df)
        assert result.iloc[0]["product_category"] == "IPTV"

    def test_categorizes_camera(self):
        df = pd.DataFrame({"dev": ["Камера видеонаблюдения"]})
        t = CategorizeProducts()
        result = t.transform(df)
        assert result.iloc[0]["product_category"] == "Camera"

    def test_categorizes_broadband(self):
        df = pd.DataFrame({"dev": ["Интернет ШПД 100Mbps"]})
        t = CategorizeProducts()
        result = t.transform(df)
        assert result.iloc[0]["product_category"] == "Broadband"

    def test_defaults_to_other(self):
        df = pd.DataFrame({"dev": ["Кабель коаксиальный"]})
        t = CategorizeProducts()
        result = t.transform(df)
        assert result.iloc[0]["product_category"] == "Other"

    def test_no_dev_column_skipped(self):
        df = pd.DataFrame({"phone": ["79001234567"]})
        t = CategorizeProducts()
        result = t.transform(df)
        assert "product_category" not in result.columns


class TestRenameColumns:
    def test_renames_columns(self):
        df = pd.DataFrame({"old_name": [1, 2, 3]})
        t = RenameColumns(column_map={"old_name": "new_name"})
        result = t.transform(df)
        assert "new_name" in result.columns
        assert "old_name" not in result.columns

    def test_no_match_no_change(self):
        df = pd.DataFrame({"name": [1, 2, 3]})
        t = RenameColumns(column_map={"nonexistent": "result"})
        result = t.transform(df)
        assert list(result.columns) == ["name"]


# ── Loader Tests ──────────────────────────────────────────────

class TestSqliteLoader:
    @pytest.fixture
    def sqlite_db(self, tmp_path):
        db_path = str(tmp_path / "test.db")
        return db_path

    def test_load_creates_table(self, sqlite_db):
        df = pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})
        loader = SqliteLoader(db_path=sqlite_db)
        result = loader.load(df, "test_table")
        assert result["rows_loaded"] == 2

    def test_append_mode(self, sqlite_db):
        loader = SqliteLoader(db_path=sqlite_db)
        r1 = loader.load(pd.DataFrame({"a": [1]}), "t")
        r2 = loader.load(pd.DataFrame({"a": [2, 3]}), "t")
        assert r1["rows_loaded"] == 1
        assert r2["rows_loaded"] == 2

    def test_replace_mode_overwrites(self, sqlite_db):
        loader = SqliteLoader(db_path=sqlite_db)
        loader.load(pd.DataFrame({"a": [1, 2, 3]}), "t")
        r = loader.load(pd.DataFrame({"a": [99]}), "t", mode="replace")
        assert r["rows_loaded"] == 1

    def test_empty_df_fails_validation(self, sqlite_db):
        loader = SqliteLoader(db_path=sqlite_db)
        df = pd.DataFrame()
        passed = loader.validate_load_data(df)
        assert passed is False


# ── Pipeline Orchestrator Tests ──────────────────────────────

class TestBasePipeline:
    def test_builder_pattern(self):
        from app.services.extractor import CsvExtractor
        from app.services.loader import SqliteLoader
        from app.services.transformer import DropNulls

        p = BasePipeline(name="test_pipe")
        p.set_extractor(CsvExtractor())
        p.add_transformer(DropNulls())
        p.set_loader(SqliteLoader("./test.db"))

        assert p.extractor is not None
        assert len(p.transformers) == 1
        assert p.loader is not None
        assert p.name == "test_pipe"

    def test_chain_multiple_transformers(self):
        from app.services.extractor import CsvExtractor
        from app.services.loader import SqliteLoader
        from app.services.transformer import DropNulls, NormalizePhoneNumbers, AddDerivedColumns

        p = BasePipeline(name="multi_transform")
        p.set_extractor(CsvExtractor())
        p.add_transformer(DropNulls(threshold_ratio=1.0))
        p.add_transformer(NormalizePhoneNumbers())
        p.add_transformer(AddDerivedColumns(rules={"added": lambda d: 1}))
        p.set_loader(SqliteLoader("./test.db"))

        assert len(p.transformers) == 3


# ── Integration-style Tests ──────────────────────────────────

class TestTransformChain:
    """Test that multiple transformers work together."""

    def test_full_transform_chain(self, sample_df):
        """Run phone normalization + categorization + derived columns."""
        chain = [
            NormalizePhoneNumbers(),
            CategorizeProducts(),
            AddDerivedColumns(rules={
                "valid_length": lambda d: d["phone"].apply(lambda p: len(p) >= 10)
            }),
        ]

        result = sample_df.copy()
        for t in chain:
            result = t.transform(result)

        assert "product_category" in result.columns
        assert "valid_length" in result.columns
        assert len(result) == len(sample_df)  # no rows dropped

    def test_chain_with_drop_duplicate_then_normalize(self, sample_df):
        df = pd.DataFrame({
            "phone": ["79001234567", "79001234567", "89001112233"],
            "val": [1, 2, 3],
        })
        step1 = DropDuplicates()
        step2 = NormalizePhoneNumbers()

        intermediate = step1.transform(df, subset=["phone"])
        final = step2.transform(intermediate)

        assert len(final) <= len(df)
        assert len(final) >= 2  # At least 2 unique phones remaining
