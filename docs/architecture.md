# Architecture Overview

## System Design

This project implements a **data lakehouse** pattern on GCP: combining the low-cost object storage of a data lake with the analytical query capability of a data warehouse.

## Layer Breakdown

| Layer | Storage | Format | Purpose |
|-------|---------|--------|---------|
| Raw (Bronze) | GCS `ecommerce-raw/` | CSV | Immutable landing zone — source data exactly as received |
| Processed (Silver) | GCS `ecommerce-processed/` | Parquet (Hive-partitioned) | Validated, typed, compressed — query-ready |
| Staging | BigQuery `staging_schema` | Native BQ tables | Deduplicated, cast, normalised — feeds dimensional model |
| Analytics | BigQuery `analytics_schema` | Native BQ tables | Star schema dimensions and facts |
| Curated (Gold) | BigQuery `curated_marts` | Native BQ tables | Business-aggregate marts for Looker Studio |

## Data Flow

```
External Sources (CSV / mock API)
         │
         ▼ Python ingestion (requests, pandas, tenacity retry)
GCS: ecommerce-raw/{entity}/date=YYYY-MM-DD/{entity}.csv
         │
         ▼ Cloud Function ETL (schema validate → clean → cast)
GCS: ecommerce-processed/{entity}/year=YYYY/month=MM/day=DD/data.parquet
         │
         ▼ BigQuery external table (hive_partition_uri_prefix)
BigQuery: staging_schema.{entity}_external  ← queries Parquet directly from GCS
         │
         ▼ SQL / dbt transformations
BigQuery: staging_schema.stg_{entity}  ← typed, clean, deduped
         │
         ▼ Dimensional modeling
BigQuery: analytics_schema.dim_*  +  fact_*
         │
         ▼ Aggregation
BigQuery: curated_marts.mart_*
         │
         ▼ Looker Studio
Dashboard pages: revenue, products, customers, operations
```

## Key Design Decisions

**Why Hive-style partitioning?**
Embedding partition values in folder paths (e.g. `year=2026/month=08/day=02`) allows any query engine — BigQuery, Spark, Hive, Athena — to prune partitions automatically. A 30-day query scans ~8% of a full-year table instead of 100%.

**Why external tables over native BigQuery tables?**
External tables read Parquet directly from GCS without copying data into BigQuery storage. This cuts storage costs significantly for cold or archive data. The trade-off is slightly higher query latency — acceptable for daily batch analytics.

**Why dbt-style SQL models?**
Separating transformation logic into individual SQL files (one model per table) makes changes auditable, testable, and deployable independently. dbt's `ref()` function also auto-generates the DAG of dependencies.

**Why Cloud Functions for ETL?**
Each raw file drop triggers a single-entity transformation. This scales naturally — 1 file = 1 invocation, no cluster warm-up time, pay-per-use pricing.

## GCP Service Map

```
┌─────────────────────────────────────────────────────────────┐
│                        GCP Project                          │
│                                                             │
│  Cloud Storage (GCS)                                        │
│  ├── ecommerce-raw/          (Bronze: raw CSV files)        │
│  └── ecommerce-processed/    (Silver: Hive Parquet)         │
│                                                             │
│  BigQuery                                                   │
│  ├── staging_schema          (external + stg tables)        │
│  ├── analytics_schema        (dims + facts)                 │
│  └── curated_marts           (dashboard-ready aggregates)   │
│                                                             │
│  Cloud Functions             (ETL trigger on GCS event)     │
│  Cloud Composer (Airflow)    (DAG orchestration)            │
│  Looker Studio               (dashboards → curated_marts)   │
│  Cloud IAM                   (service account RBAC)         │
└─────────────────────────────────────────────────────────────┘
```
