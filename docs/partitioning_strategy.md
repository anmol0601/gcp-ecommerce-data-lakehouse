# Hive-Style Partitioning Strategy

## What Is Hive-Style Partitioning?

Hive-style partitioning embeds partition key-value pairs directly in the folder path of stored files:

```
gs://ecommerce-processed/transactions/year=2026/month=08/day=02/data.parquet
                                      ─────────── ──────────── ──────────
                                       partition   partition    partition
                                       key=value   key=value    key=value
```

Any engine that understands this convention (BigQuery, Spark, Hive, Presto/Trino, Athena) automatically:
1. Discovers partitions by scanning folder names
2. Infers partition column values from the path
3. Prunes partitions when a query filter matches (e.g. `WHERE year='2026' AND month='08'`)

## Partition Column Choice

| Entity | Partition by | Reason |
|--------|-------------|--------|
| transactions | year / month / day | High volume, queried by date range |
| orders | year / month / day | Daily batch refresh pattern |
| web_events | year / month / day | Very high volume; per-day files stay manageable |
| customers | year / month / day | Slowly changing — daily snapshot fine |
| products | year / month / day | Catalog changes infrequent |
| payments | year / month / day | Aligns with order lifecycle |
| shipments | year / month / day | Aligns with order lifecycle |
| inventory_snapshots | year / month / day | Daily snapshot by design |

## Partition Pruning Impact

Without partitioning, a query like:
```sql
SELECT * FROM transactions WHERE transaction_timestamp >= '2026-08-01'
```
scans the entire table (12 months × all files).

With year/month/day partitioning:
```sql
SELECT * FROM transactions_external WHERE year='2026' AND month='08'
```
BigQuery reads **only** the `year=2026/month=08/` folder — typically 1/12 of the data.

For this project's 8,000-transaction dataset, savings are small. For a production table with 500M rows/year, this drops query cost from ~$X to ~$X/12.

## BigQuery Integration

The `hive_partition_uri_prefix` option tells BigQuery exactly where the partition path starts, so it knows which path segments to parse as columns:

```sql
OPTIONS (
  uris = ['gs://ecommerce-processed/transactions/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix = 'gs://ecommerce-processed/transactions/',
  --                          ↑ everything AFTER this prefix is parsed as partitions
)
```

BigQuery then automatically adds `year`, `month`, `day` as virtual columns without storing them in the Parquet file itself.

## Important: Partition Columns Must NOT Be in the File

This is a common mistake. If `year`, `month`, `day` are stored both in the Parquet file columns AND in the folder path, BigQuery will have duplicate columns and queries will fail.

The `write_hive_partitioned_parquet.py` script explicitly drops these columns before writing:
```python
data_df = partition_df.drop(columns=["year", "month", "day"], errors="ignore")
```

## File Size Guidance

| Scenario | Target file size | Partition granularity |
|----------|-----------------|----------------------|
| < 10k rows/day | Single file per day | day |
| 10k–1M rows/day | 1–5 files per day | day |
| > 1M rows/day | Use Spark to write ~128–256 MB files | day or hour |

For this demo dataset (~8,000 transactions over 18 months), all rows for a given day fit in a single small Parquet file.
