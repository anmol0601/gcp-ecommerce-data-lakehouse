"""
test_transformations.py
Tests for Cloud Function ETL transform and Hive partition writer.
"""

import sys
import shutil
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from scripts.generate_sample_data import (
    generate_transactions, generate_orders, generate_customers,
    OUTPUT_DIR as SAMPLE_DIR, write_csv,
)
from scripts.cloud_function_transform import (
    validate_schema, clean_dataframe, cast_dtypes, add_processing_metadata,
    SchemaValidationError,
)
from scripts.write_hive_partitioned_parquet import write_hive_partitioned

import pandas as pd


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_transactions_df():
    rows = generate_transactions(
        200,
        [f"CUST{i:06d}" for i in range(1, 51)],
        [f"PROD{i:05d}" for i in range(1, 21)],
    )
    return pd.DataFrame(rows)


@pytest.fixture
def sample_customers_df():
    return pd.DataFrame(generate_customers(50))


@pytest.fixture
def tmp_output_dir(tmp_path):
    return tmp_path / "processed"


# ── Schema validation tests ───────────────────────────────────────────────────

class TestSchemaValidation:
    def test_valid_transactions_passes(self, sample_transactions_df):
        validate_schema(sample_transactions_df, "transactions")  # should not raise

    def test_missing_required_column_raises(self, sample_transactions_df):
        df = sample_transactions_df.drop(columns=["transaction_id"])
        with pytest.raises(SchemaValidationError, match="transaction_id"):
            validate_schema(df, "transactions")

    def test_empty_df_with_required_columns_passes(self, sample_transactions_df):
        empty_df = sample_transactions_df.iloc[0:0]
        validate_schema(empty_df, "transactions")  # empty but correct columns


# ── Cleaning tests ────────────────────────────────────────────────────────────

class TestCleanDataframe:
    def test_removes_null_required_rows(self, sample_transactions_df):
        df = sample_transactions_df.copy()
        df.loc[0, "transaction_id"] = None
        cleaned, audit = clean_dataframe(df, "transactions")
        assert cleaned["transaction_id"].isna().sum() == 0
        assert audit["dropped_rows"] >= 1

    def test_clips_negative_amounts(self):
        df = pd.DataFrame({
            "transaction_id": ["T001", "T002"],
            "customer_id": ["C001", "C002"],
            "product_id": ["P001", "P002"],
            "amount": [-10.0, 50.0],
            "quantity": [1, 2],
            "status": ["completed", "completed"],
            "transaction_timestamp": ["2026-01-01 00:00:00", "2026-01-02 00:00:00"],
        })
        cleaned, audit = clean_dataframe(df, "transactions")
        assert float(cleaned["amount"].iloc[0]) >= 0

    def test_deduplication_on_primary_key(self):
        df = pd.DataFrame({
            "transaction_id": ["T001", "T001", "T002"],
            "customer_id": ["C001", "C001", "C002"],
            "product_id": ["P001", "P001", "P002"],
            "amount": [10.0, 20.0, 30.0],
            "quantity": [1, 1, 1],
            "status": ["completed", "completed", "completed"],
            "transaction_timestamp": ["2026-01-01", "2026-01-02", "2026-01-03"],
        })
        cleaned, audit = clean_dataframe(df, "transactions")
        assert len(cleaned) == 2
        assert cleaned["transaction_id"].duplicated().sum() == 0

    def test_status_normalised_to_lowercase(self):
        df = pd.DataFrame({
            "transaction_id": ["T001"],
            "customer_id": ["C001"],
            "product_id": ["P001"],
            "amount": [10.0],
            "quantity": [1],
            "status": ["COMPLETED"],
            "transaction_timestamp": ["2026-01-01"],
        })
        cleaned, _ = clean_dataframe(df, "transactions")
        assert cleaned["status"].iloc[0] == "completed"


# ── Metadata tests ────────────────────────────────────────────────────────────

class TestProcessingMetadata:
    def test_metadata_columns_added(self, sample_transactions_df):
        df = add_processing_metadata(sample_transactions_df, "transactions", "raw/txn.csv")
        assert "_ingested_at" in df.columns
        assert "_source_file" in df.columns
        assert "_entity" in df.columns
        assert df["_entity"].iloc[0] == "transactions"
        assert df["_source_file"].iloc[0] == "raw/txn.csv"


# ── Hive partition writer tests ───────────────────────────────────────────────

class TestHivePartitionWriter:
    def test_creates_partition_directories(self, sample_transactions_df, tmp_output_dir):
        written = write_hive_partitioned(
            sample_transactions_df, "transactions", base_dir=tmp_output_dir
        )
        assert len(written) > 0
        for path in written:
            assert path.exists()
            assert path.suffix == ".parquet"

    def test_partition_path_structure(self, sample_transactions_df, tmp_output_dir):
        write_hive_partitioned(sample_transactions_df, "transactions", base_dir=tmp_output_dir)
        parquet_files = list((tmp_output_dir / "transactions").rglob("*.parquet"))
        assert len(parquet_files) > 0
        for f in parquet_files:
            # Path must match: .../year=YYYY/month=MM/day=DD/data.parquet
            parts = f.parts
            assert any("year=" in p for p in parts)
            assert any("month=" in p for p in parts)
            assert any("day=" in p for p in parts)

    def test_partition_keys_not_in_parquet_columns(self, sample_transactions_df, tmp_output_dir):
        write_hive_partitioned(sample_transactions_df, "transactions", base_dir=tmp_output_dir)
        parquet_file = next((tmp_output_dir / "transactions").rglob("*.parquet"))
        df_read = pd.read_parquet(parquet_file)
        # Partition columns must NOT be stored inside the file
        assert "year" not in df_read.columns
        assert "month" not in df_read.columns
        assert "day" not in df_read.columns

    def test_read_back_row_count_matches(self, sample_transactions_df, tmp_output_dir):
        write_hive_partitioned(sample_transactions_df, "transactions", base_dir=tmp_output_dir)
        all_files = list((tmp_output_dir / "transactions").rglob("*.parquet"))
        total = sum(len(pd.read_parquet(f)) for f in all_files)
        assert total == len(sample_transactions_df)
