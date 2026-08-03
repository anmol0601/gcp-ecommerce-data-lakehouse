"""
test_data_quality.py
Tests for data quality check functions.
"""

import sys
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pandas as pd
from scripts.run_data_quality_checks import (
    check_no_null_pk,
    check_no_duplicate_pk,
    check_non_negative,
    check_positive,
    check_rating_range,
    check_referential_integrity,
    check_freshness,
    check_payment_success_rate,
    SEVERITY_CRITICAL,
    SEVERITY_ERROR,
    SEVERITY_WARNING,
)
from datetime import datetime, timedelta


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def clean_transactions():
    return pd.DataFrame({
        "transaction_id": [f"T{i:03d}" for i in range(1, 11)],
        "customer_id": [f"C{i:03d}" for i in range(1, 11)],
        "amount": [10.0 * i for i in range(1, 11)],
        "quantity": list(range(1, 11)),
        "status": ["completed"] * 10,
        "transaction_timestamp": [(datetime(2026, 7, 1) + timedelta(days=i)).isoformat()
                                  for i in range(10)],
    })


@pytest.fixture
def clean_customers():
    return pd.DataFrame({
        "customer_id": [f"C{i:03d}" for i in range(1, 11)],
        "customer_name": [f"Customer {i}" for i in range(1, 11)],
    })


# ── Null primary key checks ───────────────────────────────────────────────────

class TestNullPKCheck:
    def test_passes_when_no_nulls(self, clean_transactions):
        result = check_no_null_pk(clean_transactions, "transactions", "transaction_id")
        assert result.passed is True
        assert result.failed_count == 0

    def test_fails_when_nulls_present(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[0, "transaction_id"] = None
        result = check_no_null_pk(df, "transactions", "transaction_id")
        assert result.passed is False
        assert result.failed_count == 1
        assert result.severity == SEVERITY_CRITICAL

    def test_fails_with_multiple_nulls(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[[0, 1, 2], "transaction_id"] = None
        result = check_no_null_pk(df, "transactions", "transaction_id")
        assert result.failed_count == 3


# ── Duplicate primary key checks ──────────────────────────────────────────────

class TestDuplicatePKCheck:
    def test_passes_when_unique(self, clean_transactions):
        result = check_no_duplicate_pk(clean_transactions, "transactions", "transaction_id")
        assert result.passed is True

    def test_fails_when_duplicates_exist(self, clean_transactions):
        df = pd.concat([clean_transactions, clean_transactions.iloc[[0]]], ignore_index=True)
        result = check_no_duplicate_pk(df, "transactions", "transaction_id")
        assert result.passed is False
        assert result.failed_count > 0


# ── Non-negative check ────────────────────────────────────────────────────────

class TestNonNegativeCheck:
    def test_passes_with_positive_values(self, clean_transactions):
        result = check_non_negative(clean_transactions, "transactions", "amount")
        assert result.passed is True

    def test_fails_with_negative_value(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[0, "amount"] = -5.0
        result = check_non_negative(df, "transactions", "amount")
        assert result.passed is False
        assert result.failed_count >= 1
        assert result.severity == SEVERITY_ERROR

    def test_zero_is_acceptable(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[0, "amount"] = 0.0
        result = check_non_negative(df, "transactions", "amount")
        assert result.passed is True


# ── Positive check ────────────────────────────────────────────────────────────

class TestPositiveCheck:
    def test_passes_with_positive_values(self, clean_transactions):
        result = check_positive(clean_transactions, "transactions", "quantity")
        assert result.passed is True

    def test_fails_with_zero(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[0, "quantity"] = 0
        result = check_positive(df, "transactions", "quantity")
        assert result.passed is False

    def test_fails_with_negative(self, clean_transactions):
        df = clean_transactions.copy()
        df.loc[0, "quantity"] = -1
        result = check_positive(df, "transactions", "quantity")
        assert result.passed is False


# ── Rating range check ────────────────────────────────────────────────────────

class TestRatingRangeCheck:
    def test_passes_with_valid_ratings(self):
        df = pd.DataFrame({"rating": [1.0, 2.5, 3.7, 4.9, 5.0]})
        result = check_rating_range(df)
        assert result.passed is True

    def test_fails_with_rating_above_5(self):
        df = pd.DataFrame({"rating": [3.0, 5.5, 4.0]})
        result = check_rating_range(df)
        assert result.passed is False

    def test_fails_with_rating_below_1(self):
        df = pd.DataFrame({"rating": [0.5, 3.0, 4.0]})
        result = check_rating_range(df)
        assert result.passed is False


# ── Referential integrity check ───────────────────────────────────────────────

class TestReferentialIntegrityCheck:
    def test_passes_when_all_keys_match(self, clean_transactions, clean_customers):
        result = check_referential_integrity(
            clean_transactions, clean_customers,
            "transactions", "customer_id", "customer_id",
        )
        assert result.passed is True

    def test_fails_with_orphaned_rows(self, clean_transactions):
        parent = pd.DataFrame({"customer_id": ["C001", "C002"]})
        result = check_referential_integrity(
            clean_transactions, parent, "transactions", "customer_id", "customer_id",
        )
        assert result.passed is False
        assert result.failed_count > 0


# ── Freshness check ───────────────────────────────────────────────────────────

class TestFreshnessCheck:
    def test_passes_with_recent_data(self):
        recent = datetime.utcnow() - timedelta(hours=1)
        df = pd.DataFrame({
            "transaction_id": ["T001"],
            "transaction_timestamp": [recent.isoformat()],
        })
        result = check_freshness(df, "transactions", "transaction_timestamp")
        assert result.passed is True

    def test_fails_with_stale_data(self):
        old = datetime.utcnow() - timedelta(hours=72)
        df = pd.DataFrame({
            "transaction_id": ["T001"],
            "transaction_timestamp": [old.isoformat()],
        })
        result = check_freshness(df, "transactions", "transaction_timestamp")
        assert result.passed is False
        assert result.severity == SEVERITY_WARNING


# ── Payment success rate check ────────────────────────────────────────────────

class TestPaymentSuccessRateCheck:
    def test_passes_above_threshold(self):
        df = pd.DataFrame({"status": ["success"] * 95 + ["failed"] * 5})
        result = check_payment_success_rate(df, threshold=0.90)
        assert result.passed is True

    def test_fails_below_threshold(self):
        df = pd.DataFrame({"status": ["success"] * 80 + ["failed"] * 20})
        result = check_payment_success_rate(df, threshold=0.90)
        assert result.passed is False
        assert result.severity == SEVERITY_WARNING

    def test_exact_threshold_passes(self):
        df = pd.DataFrame({"status": ["success"] * 90 + ["failed"] * 10})
        result = check_payment_success_rate(df, threshold=0.90)
        assert result.passed is True
