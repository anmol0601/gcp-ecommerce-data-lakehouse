# Data Quality Framework

## Philosophy

Data quality checks are executed **after every pipeline run** before curated marts are built. A failed CRITICAL or ERROR check halts the DAG; a WARNING is logged but does not stop downstream tasks.

## Check Categories

| Category | Description | Example |
|----------|-------------|---------|
| Completeness | Required fields must not be null | `transaction_id IS NOT NULL` |
| Validity | Values must be within acceptable ranges | `amount >= 0`, `rating BETWEEN 1 AND 5` |
| Uniqueness | Primary keys must be unique | No duplicate `transaction_id` |
| Referential Integrity | Foreign keys must reference valid parents | `order_items.order_id` must exist in `orders` |
| Freshness | Latest data must be within SLA window | Latest transaction within 48 hours |
| Business Rules | Domain-specific sanity checks | Payment success rate ≥ 90% |

## Severity Levels

| Level | Meaning | DAG Behaviour |
|-------|---------|---------------|
| CRITICAL | Data is fundamentally broken | Fail immediately, alert on-call |
| ERROR | Data has quality issues that affect analytics | Fail DAG, block marts |
| WARNING | Data quality degraded but usable | Log and continue |

## Check Inventory

| # | Check | Severity | Layer |
|---|-------|----------|-------|
| 1 | Null `customer_id` in transactions | CRITICAL | analytics |
| 2 | Null `transaction_id` | CRITICAL | staging |
| 3 | Negative `amount` | ERROR | analytics |
| 4 | Non-positive `quantity` | ERROR | analytics |
| 5 | Product rating outside [1, 5] | WARNING | analytics |
| 6 | Orphaned `order_items` (no parent order) | ERROR | analytics |
| 7 | Orphaned transactions (no matching customer) | ERROR | analytics |
| 8 | Duplicate `transaction_id` | CRITICAL | staging |
| 9 | Stale data (latest record > 48h old) | WARNING | staging |
| 10 | Payment success rate < 90% | WARNING | analytics |

## Running Checks

```bash
# Python checks (local + GCS-based processed Parquet)
python scripts/run_data_quality_checks.py

# BigQuery SQL checks (run in BQ console or via bq CLI)
bq query --use_legacy_sql=false < sql/bigquery/07_data_quality_checks.sql

# pytest (unit tests for check functions)
pytest tests/test_data_quality.py -v
```

## DQ Report Format

```json
{
  "run_timestamp": "2026-08-02T09:15:33",
  "summary": {
    "total": 10,
    "passed": 9,
    "failed": 0,
    "warnings": 1
  },
  "checks": [
    {
      "name": "payment_success_rate_check",
      "severity": "WARNING",
      "passed": false,
      "metric": "88.3% (threshold: 90%)",
      "recommended_action": "Investigate payment gateway errors for affected date ranges."
    }
  ]
}
```

## Future Improvements

- Integrate **Great Expectations** or **Soda Core** for declarative rule management
- Add **row count anomaly detection** (flag if today's count is > 3σ from the 30-day mean)
- Add **schema drift detection** (alert if a source column is added/renamed/dropped)
- Push check results to a **monitoring dashboard** (Cloud Monitoring custom metrics)
