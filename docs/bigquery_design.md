# BigQuery Design

## Dataset Structure

| Dataset | Tables | Purpose |
|---------|--------|---------|
| `staging_schema` | `*_external`, `stg_*` | External tables + staging views |
| `analytics_schema` | `dim_*`, `fact_*` | Star schema warehouse |
| `curated_marts` | `mart_*` | Business-aggregate tables for BI |

## External Tables vs Native Tables

### When to Use External Tables
- Data is already in GCS as Parquet/ORC/CSV
- Storage cost savings outweigh query latency cost
- Data is queried infrequently (cold path)
- You want a single copy of data (no duplication between GCS and BQ)

### When to Use Native Tables
- High-frequency queries requiring low latency
- Tables that benefit from BQ's columnar storage and clustering
- Tables used in MERGE/INSERT/UPDATE operations

In this project:
- `*_external` → external tables (query GCS directly)
- `stg_*`, `dim_*`, `fact_*`, `mart_*` → native tables (materialised daily)

## Clustering and Partitioning in Native Tables

For production-scale tables, add BigQuery-native partitioning on top of the Hive partition scheme:

```sql
CREATE OR REPLACE TABLE analytics_schema.fact_transactions
PARTITION BY DATE(transaction_timestamp)
CLUSTER BY customer_id, product_id
AS SELECT ...
```

This gives two tiers of pruning:
1. **Hive partitioning** in GCS (applies to external table queries)
2. **BQ partition + clustering** in native tables (applies to staging/analytics queries)

## Surrogate Keys

All dimension tables use `FARM_FINGERPRINT()` hash surrogate keys:
```sql
FARM_FINGERPRINT(CONCAT(customer_id, FORMAT_TIMESTAMP('%Y%m%d', valid_from))) AS customer_sk
```

Advantages:
- Deterministic — same input always produces same key
- No sequence dependency — safe for parallel inserts
- Collision probability negligible for realistic dataset sizes

## Cost Optimisation Patterns

| Pattern | SQL Example | Saving |
|---------|-------------|--------|
| Partition filter on external tables | `WHERE year='2026' AND month='08'` | Scans 1/365 of data |
| SELECT only needed columns | Avoid `SELECT *` | Columnar storage = cost per column scanned |
| Use `SAFE_CAST` instead of `CAST` | Won't throw on bad data | Avoids pipeline failures |
| Materialise heavy CTEs | `CREATE TABLE AS SELECT` | Avoids re-computation on every query |
| Use `APPROX_COUNT_DISTINCT` for cardinality | Fast approximate distinct counts | 2-10x faster + cheaper |
