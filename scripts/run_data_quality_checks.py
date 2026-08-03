"""
run_data_quality_checks.py
Execute data quality checks across raw and processed data layers.

Checks cover: completeness, validity, uniqueness, referential integrity,
freshness, and business rules.
"""

import os
import json
import logging
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

PROCESSED_DIR = Path(os.getenv("LOCAL_PROCESSED_DIR", "data/processed"))
STAGING_DIR = Path(os.getenv("LOCAL_STAGING_DIR", "data/staging"))
REPORT_PATH = Path(os.getenv("DQ_REPORT_PATH", "data/staging/dq_report.json"))
FRESHNESS_THRESHOLD_HOURS = int(os.getenv("FRESHNESS_THRESHOLD_HOURS", "48"))

SEVERITY_CRITICAL = "CRITICAL"
SEVERITY_ERROR = "ERROR"
SEVERITY_WARNING = "WARNING"


# ── Data structures ───────────────────────────────────────────────────────────

@dataclass
class DQCheck:
    name: str
    description: str
    severity: str
    passed: bool = False
    failed_count: int = 0
    total_count: int = 0
    metric: Optional[str] = None
    recommended_action: str = ""
    error_message: str = ""


@dataclass
class DQReport:
    run_timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    checks: list[DQCheck] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.checks)

    @property
    def passed(self) -> int:
        return sum(1 for c in self.checks if c.passed)

    @property
    def failed(self) -> int:
        return sum(1 for c in self.checks
                   if not c.passed and c.severity in (SEVERITY_CRITICAL, SEVERITY_ERROR))

    @property
    def warnings(self) -> int:
        return sum(1 for c in self.checks
                   if not c.passed and c.severity == SEVERITY_WARNING)


# ── Parquet loader ────────────────────────────────────────────────────────────

def load_entity(entity: str) -> pd.DataFrame:
    """Load all Parquet partitions for an entity into a single DataFrame."""
    entity_dir = PROCESSED_DIR / entity
    if not entity_dir.exists():
        return pd.DataFrame()
    files = list(entity_dir.rglob("*.parquet"))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


# ── Individual checks ─────────────────────────────────────────────────────────

def check_no_null_pk(df: pd.DataFrame, entity: str, pk_col: str) -> DQCheck:
    total = len(df)
    failed = int(df[pk_col].isna().sum()) if pk_col in df.columns else total
    return DQCheck(
        name=f"{entity}_null_{pk_col}",
        description=f"No null {pk_col} values in {entity}",
        severity=SEVERITY_CRITICAL,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action=f"Investigate upstream source for missing {pk_col} values.",
    )


def check_no_duplicate_pk(df: pd.DataFrame, entity: str, pk_col: str) -> DQCheck:
    total = len(df)
    if pk_col not in df.columns:
        return DQCheck(name=f"{entity}_dup_{pk_col}", description="PK column missing",
                       severity=SEVERITY_CRITICAL, passed=False, total_count=total)
    failed = int(df[pk_col].duplicated(keep=False).sum())
    return DQCheck(
        name=f"{entity}_duplicate_{pk_col}",
        description=f"No duplicate {pk_col} in {entity}",
        severity=SEVERITY_CRITICAL,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action="Apply ROW_NUMBER() deduplication in staging transforms.",
    )


def check_non_negative(df: pd.DataFrame, entity: str, col: str) -> DQCheck:
    total = len(df)
    if col not in df.columns:
        return DQCheck(name=f"{entity}_neg_{col}", description=f"{col} column missing",
                       severity=SEVERITY_ERROR, passed=False, total_count=total)
    numeric = pd.to_numeric(df[col], errors="coerce")
    failed = int((numeric < 0).sum())
    return DQCheck(
        name=f"{entity}_{col}_non_negative",
        description=f"{col} must be >= 0 in {entity}",
        severity=SEVERITY_ERROR,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action=f"Clip or reject negative {col} values during ETL.",
    )


def check_positive(df: pd.DataFrame, entity: str, col: str) -> DQCheck:
    total = len(df)
    if col not in df.columns:
        return DQCheck(name=f"{entity}_pos_{col}", description=f"{col} column missing",
                       severity=SEVERITY_ERROR, passed=False, total_count=total)
    numeric = pd.to_numeric(df[col], errors="coerce")
    failed = int((numeric <= 0).sum())
    return DQCheck(
        name=f"{entity}_{col}_positive",
        description=f"{col} must be > 0 in {entity}",
        severity=SEVERITY_ERROR,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action=f"Floor {col} at 1 in Cloud Function ETL.",
    )


def check_rating_range(df: pd.DataFrame) -> DQCheck:
    total = len(df)
    if "rating" not in df.columns:
        return DQCheck(name="products_rating_range", description="rating column missing",
                       severity=SEVERITY_WARNING, passed=True, total_count=total)
    numeric = pd.to_numeric(df["rating"], errors="coerce")
    failed = int(((numeric < 1) | (numeric > 5)).sum())
    return DQCheck(
        name="products_rating_range",
        description="Product rating must be between 1.0 and 5.0",
        severity=SEVERITY_WARNING,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action="Clamp rating to [1, 5] during product ingestion.",
    )


def check_referential_integrity(
    child_df: pd.DataFrame, parent_df: pd.DataFrame,
    child_entity: str, child_col: str, parent_col: str,
) -> DQCheck:
    total = len(child_df)
    if child_col not in child_df.columns or parent_col not in parent_df.columns:
        return DQCheck(name=f"{child_entity}_ref_{child_col}", description="Column missing",
                       severity=SEVERITY_ERROR, passed=False, total_count=total)
    parent_keys = set(parent_df[parent_col].dropna().astype(str))
    child_vals = child_df[child_col].dropna().astype(str)
    failed = int((~child_vals.isin(parent_keys)).sum())
    return DQCheck(
        name=f"{child_entity}_{child_col}_referential_integrity",
        description=f"{child_entity}.{child_col} must reference valid {parent_col}",
        severity=SEVERITY_ERROR,
        passed=failed == 0,
        failed_count=failed,
        total_count=total,
        recommended_action=f"Filter orphaned {child_col} rows before loading facts.",
    )


def check_freshness(df: pd.DataFrame, entity: str, ts_col: str) -> DQCheck:
    if ts_col not in df.columns or df.empty:
        return DQCheck(name=f"{entity}_freshness", description="Timestamp column missing",
                       severity=SEVERITY_WARNING, passed=False, total_count=0)
    latest = pd.to_datetime(df[ts_col], errors="coerce").max()
    if pd.isna(latest):
        return DQCheck(name=f"{entity}_freshness", description="No parseable timestamps",
                       severity=SEVERITY_WARNING, passed=False, total_count=len(df))
    age_hours = (datetime.utcnow() - latest.to_pydatetime().replace(tzinfo=None)).total_seconds() / 3600
    passed = age_hours <= FRESHNESS_THRESHOLD_HOURS
    return DQCheck(
        name=f"{entity}_freshness",
        description=f"Latest {entity} record must be within {FRESHNESS_THRESHOLD_HOURS}h",
        severity=SEVERITY_WARNING,
        passed=passed,
        failed_count=0 if passed else 1,
        total_count=len(df),
        metric=f"Latest: {latest.isoformat()} ({age_hours:.1f}h ago)",
        recommended_action=f"Verify that {entity} pipeline ran successfully in the last {FRESHNESS_THRESHOLD_HOURS}h.",
    )


def check_payment_success_rate(df: pd.DataFrame, threshold: float = 0.90) -> DQCheck:
    if "status" not in df.columns or df.empty:
        return DQCheck(name="payment_success_rate", description="status column missing",
                       severity=SEVERITY_WARNING, passed=False, total_count=0)
    rate = (df["status"].str.lower() == "success").mean()
    passed = rate >= threshold
    return DQCheck(
        name="payment_success_rate_check",
        description=f"Payment success rate must be >= {threshold:.0%}",
        severity=SEVERITY_WARNING,
        passed=passed,
        failed_count=0 if passed else 1,
        total_count=len(df),
        metric=f"{rate:.1%} (threshold: {threshold:.0%})",
        recommended_action="Investigate payment gateway errors for affected date ranges.",
    )


# ── Report runner ─────────────────────────────────────────────────────────────

def run_all_checks() -> DQReport:
    report = DQReport()

    txns = load_entity("transactions")
    orders = load_entity("orders")
    customers = load_entity("customers")
    products = load_entity("products")
    order_items = load_entity("order_items")
    payments = load_entity("payments")

    # 1. Null primary keys
    report.checks.append(check_no_null_pk(txns, "transactions", "transaction_id"))
    report.checks.append(check_no_null_pk(txns, "transactions", "customer_id"))

    # 2. Duplicate primary keys
    report.checks.append(check_no_duplicate_pk(txns, "transactions", "transaction_id"))
    report.checks.append(check_no_duplicate_pk(orders, "orders", "order_id"))
    report.checks.append(check_no_duplicate_pk(customers, "customers", "customer_id"))

    # 3. Non-negative amounts
    report.checks.append(check_non_negative(txns, "transactions", "amount"))
    report.checks.append(check_non_negative(orders, "orders", "total_amount"))

    # 4. Positive quantities
    report.checks.append(check_positive(txns, "transactions", "quantity"))

    # 5. Rating range
    report.checks.append(check_rating_range(products))

    # 6. Referential integrity
    if not order_items.empty and not orders.empty:
        report.checks.append(check_referential_integrity(
            order_items, orders, "order_items", "order_id", "order_id"))
    if not txns.empty and not customers.empty:
        report.checks.append(check_referential_integrity(
            txns, customers, "transactions", "customer_id", "customer_id"))

    # 7. Freshness
    if not txns.empty:
        report.checks.append(check_freshness(txns, "transactions", "transaction_timestamp"))

    # 8. Payment success rate
    if not payments.empty:
        report.checks.append(check_payment_success_rate(payments))

    return report


def print_report(report: DQReport) -> None:
    sep = "═" * 50
    print(f"\nDATA QUALITY REPORT — {report.run_timestamp[:19]}")
    print(sep)
    print(f"Total checks  : {report.total}")
    print(f"Passed        : {report.passed}")
    print(f"Failed        : {report.failed}")
    print(f"Warnings      : {report.warnings}")
    print(sep)

    failures = [c for c in report.checks if not c.passed]
    if not failures:
        print("\nAll checks passed.")
    else:
        for check in failures:
            print(f"\n[{check.severity}] {check.name}")
            if check.metric:
                print(f"  Metric : {check.metric}")
            if check.failed_count:
                print(f"  Failed : {check.failed_count:,} / {check.total_count:,} rows")
            print(f"  Action : {check.recommended_action}")

    print()


def save_report(report: DQReport) -> None:
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_timestamp": report.run_timestamp,
        "summary": {
            "total": report.total,
            "passed": report.passed,
            "failed": report.failed,
            "warnings": report.warnings,
        },
        "checks": [asdict(c) for c in report.checks],
    }
    REPORT_PATH.write_text(json.dumps(payload, indent=2))
    log.info("DQ report saved → %s", REPORT_PATH)


if __name__ == "__main__":
    report = run_all_checks()
    print_report(report)
    save_report(report)
