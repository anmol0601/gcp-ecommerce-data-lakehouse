# Scalable E-Commerce Data Lakehouse on GCP

### Hive-Style Partitioning · BigQuery External Tables · Star Schema · Airflow Orchestration

---

## Why I Built This

Recruiters see plenty of toy ETL scripts. This project is different: it demonstrates a **production-grade data lakehouse pattern** end-to-end — from raw ingestion through Hive-partitioned object storage, BigQuery external tables, dimensional modeling, automated data quality, and Airflow orchestration — the same pattern used at companies like Spotify, Airbnb, and Twitter.

Every design decision mirrors a real-world GCP data platform. The code is cloud-portable: run it **100% locally** (no GCP account required) or deploy it to GCP with one config swap.

---

## Problem Statement

An e-commerce platform generates millions of events daily: transactions, orders, shipments, web clicks, and inventory changes. The engineering challenge is to:

1. Reliably land raw data from multiple sources into cloud object storage.
2. Transform and partition it efficiently for cost-effective analytical queries.
3. Model it into a dimensional warehouse for business intelligence.
4. Monitor data quality continuously across the entire pipeline.
5. Orchestrate all steps reliably on a schedule.

---

## Business Scenario

> **ShopStream** (a fictional retailer) sells 200+ product SKUs across 12 countries. Their data team needs a lakehouse that gives analysts daily revenue dashboards, customer lifetime value metrics, inventory risk alerts, and conversion funnel analysis — all refreshed overnight by an automated pipeline.

---

## Architecture

```mermaid
flowchart TD
    A[External APIs and CSV Sources] --> B[Python Ingestion Scripts]
    B --> C[GCS Raw Bucket: ecommerce-raw]
    C --> D[Cloud Functions Python ETL]
    D --> E[GCS Processed Bucket: ecommerce-processed]
    E --> F[Parquet Files with Hive-Style Partitions]
    F --> G[BigQuery External Tables]
    G --> H[BigQuery Staging Schema]
    H --> I[SQL / dbt Transformations]
    I --> J[BigQuery Analytics Schema]
    J --> K[Star Schema Marts]
    K --> L[Data Quality Checks]
    L --> M[Curated Marts]
    M --> N[Looker Studio Dashboards]
    O[Cloud Composer / Airflow] --> B
    O --> D
    O --> I
    O --> L
```

---

## End-to-End Data Flow

| Step | Tool | Input | Output |
|------|------|-------|--------|
| 1. Generate synthetic data | Python / Faker | config | CSV files in `data/source/sample/` |
| 2. Ingest sources | Python / requests | CSV / mock API | `data/raw/{entity}/date={date}/` |
| 3. ETL transform | Cloud Function (Python) | raw CSV | Parquet with schema validation |
| 4. Hive partition write | pyarrow / pandas | cleaned Parquet | `data/processed/{entity}/year=/month=/day=/` |
| 5. External tables | BigQuery DDL | GCS Parquet | Queryable external tables |
| 6. Staging tables | BigQuery SQL | external tables | Typed, deduped staging tables |
| 7. Dimensional modeling | BigQuery SQL / dbt | staging | dim_* and fact_* tables |
| 8. Curated marts | BigQuery SQL | star schema | Business-ready aggregate tables |
| 9. Data quality | SQL + Python | all layers | DQ report with pass/fail/warn |
| 10. Orchestration | Airflow DAG | schedule trigger | End-to-end pipeline run |
| 11. Dashboards | Looker Studio | curated_marts | Revenue, CLV, operations views |

---

## GCP Service Mapping

| GCP Service | Role in This Project | Local Equivalent |
|-------------|---------------------|------------------|
| Google Cloud Storage (GCS) | Raw and processed object storage | `data/raw/` and `data/processed/` |
| Cloud Functions | Serverless ETL trigger per file drop | `scripts/cloud_function_transform.py` |
| BigQuery | Analytical warehouse with external tables | SQL files + local Parquet |
| Cloud Composer | Managed Airflow orchestration | `airflow/dags/ecommerce_lakehouse_dag.py` |
| Looker Studio | BI dashboards connected to BigQuery | `docs/looker_dashboard_plan.md` |
| Cloud IAM | Service account permissions | `.env.example` placeholders |

---

## Data Lake Zones

```
data/
├── source/sample/     ← Raw CSV inputs (checked in; tiny demo files)
├── raw/               ← Landing zone (GCS: ecommerce-raw/)
│   └── transactions/date=2026-08-02/transactions.csv
├── processed/         ← Hive-partitioned Parquet (GCS: ecommerce-processed/)
│   └── transactions/year=2026/month=08/day=02/data.parquet
├── staging/           ← Local simulation of BigQuery staging queries
└── curated/           ← Aggregated mart outputs
```

**Bronze / Silver / Gold terminology:**

| Zone | Also called | Contents |
|------|-------------|----------|
| `raw/` | Bronze | Unmodified source data, immutable |
| `processed/` | Silver | Validated, typed, Hive-partitioned Parquet |
| `staging/` | Silver+ | BigQuery-ready tables after SQL transforms |
| `curated/` | Gold | Business metric marts for dashboards |

---

## Hive-Style Partitioning

Hive partitioning embeds partition key-value pairs **directly in the folder path**:

```
gs://ecommerce-processed/transactions/year=2026/month=08/day=02/data.parquet
```

**Why this matters:**
- BigQuery's external table reader automatically infers `year`, `month`, `day` as virtual columns from the path — no manual metadata required.
- Partition pruning means a query like `WHERE year='2026' AND month='08'` scans only ~3% of data instead of the full table.
- The same layout is compatible with Hive Metastore, Spark, Presto/Trino, and Athena — making the storage layer engine-agnostic.

See [`docs/partitioning_strategy.md`](docs/partitioning_strategy.md) for the full design.

---

## BigQuery External Tables

External tables let BigQuery **query Parquet files that live in GCS without copying them into BigQuery storage**. This is cost-efficient for large datasets where full loads are expensive.

```sql
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.transactions_external`
WITH PARTITION COLUMNS (year STRING, month STRING, day STRING)
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://ecommerce-processed/transactions/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix = 'gs://ecommerce-processed/transactions/',
  require_hive_partition_filter = false
);
```

Key points:
- `hive_partition_uri_prefix` tells BigQuery where the partition path starts.
- `WITH PARTITION COLUMNS` declares columns that BigQuery reads from folder names.
- Queries run at BigQuery pricing; storage is billed at GCS pricing (much cheaper).

See [`sql/bigquery/02_create_external_tables.sql`](sql/bigquery/02_create_external_tables.sql).

---

## Star Schema Design

```
                    ┌──────────────┐
                    │  dim_date    │
                    └──────┬───────┘
                           │
┌──────────────┐    ┌──────┴──────────┐    ┌──────────────────┐
│ dim_customer │────│ fact_transactions│────│   dim_product    │
└──────────────┘    └──────┬──────────┘    └──────────────────┘
                           │
              ┌────────────┼────────────┐
              │            │            │
   ┌──────────┴──┐  ┌──────┴──────┐  ┌─┴──────────────┐
   │ dim_location│  │dim_payment_ │  │  fact_orders   │
   └─────────────┘  │   method    │  └────────────────┘
                    └─────────────┘
```

**Dimension tables:** `dim_customer`, `dim_product`, `dim_date`, `dim_location`, `dim_payment_method`

**Fact tables:** `fact_transactions`, `fact_orders`, `fact_order_items`, `fact_payments`, `fact_shipments`, `fact_web_events`, `fact_inventory_snapshot`

`dim_customer` implements **SCD Type 2** — historical changes are preserved with `valid_from`, `valid_to`, and `is_current` columns.

See [`docs/data_model.md`](docs/data_model.md) for the full ERD and column definitions.

---

## Data Quality Checks

Every pipeline run executes automated quality checks across 10 dimensions:

| Check | Type | Severity |
|-------|------|----------|
| Null customer_id in facts | Completeness | CRITICAL |
| Null transaction_id | Completeness | CRITICAL |
| Negative amounts | Validity | ERROR |
| Zero/negative quantity | Validity | ERROR |
| Rating out of 1–5 range | Validity | WARNING |
| Orphaned order_items | Referential Integrity | ERROR |
| Orphaned transactions | Referential Integrity | ERROR |
| Duplicate primary keys | Uniqueness | CRITICAL |
| Data freshness (48h SLA) | Freshness | WARNING |
| Payment success rate < 90% | Business Rule | WARNING |

Sample output:
```
DATA QUALITY REPORT — 2026-08-02 09:15:33
══════════════════════════════════════════
Total checks  : 10
Passed        : 9
Failed        : 0
Warnings      : 1

[WARNING] payment_success_rate_check
  Metric: 88.3% (threshold: 90%)
  Action: Investigate payment gateway errors for affected dates
```

See [`docs/data_quality.md`](docs/data_quality.md) and [`sql/bigquery/07_data_quality_checks.sql`](sql/bigquery/07_data_quality_checks.sql).

---

## Orchestration with Airflow / Cloud Composer

The Airflow DAG (`airflow/dags/ecommerce_lakehouse_dag.py`) orchestrates all pipeline steps:

```
ingest_raw
    └── transform_to_parquet
            └── create_external_tables
                    └── create_staging_tables
                            └── create_dimensions
                                    └── create_facts
                                            └── run_data_quality
                                                    └── create_curated_marts
```

- **PythonOperator** — ingestion and local ETL steps
- **BigQueryInsertJobOperator** — SQL transformations in BigQuery
- DAG is scheduled daily (`@daily`), idempotent, and supports backfill
- On GCP, deploy to Cloud Composer by dropping the DAG file into the Composer GCS bucket

---

## Looker Studio Dashboard Plan

Four dashboard pages connect to BigQuery curated marts:

| Page | Key Metrics | Source Mart |
|------|-------------|-------------|
| Executive Overview | Daily revenue, total orders, AOV | `mart_daily_revenue` |
| Product Performance | Top 10 products, category breakdown | `mart_top_products` |
| Customer Analytics | CLV, repeat rate, cohort retention | `mart_customer_lifetime_value` |
| Operations | Shipment delays, inventory risk, payment failures | `mart_inventory_risk`, `mart_payment_success_rate` |

See [`docs/looker_dashboard_plan.md`](docs/looker_dashboard_plan.md) for mockups and connection instructions.

---

## Tech Stack

| Category | Technology |
|----------|------------|
| Language | Python 3.11 |
| Data manipulation | pandas, pyarrow |
| Synthetic data | Faker |
| Object storage | Google Cloud Storage (local: filesystem) |
| Serverless ETL | Cloud Functions (local: Python script) |
| Warehouse | BigQuery (external + native tables) |
| Orchestration | Cloud Composer / Apache Airflow 2.x |
| Transformation | BigQuery SQL + dbt-compatible models |
| BI / Dashboards | Looker Studio |
| Testing | pytest |
| Config | PyYAML, python-dotenv |
| HTTP / Retry | requests, tenacity |

---

## Repository Structure

```
gcp-ecommerce-data-lakehouse/
├── README.md
├── .gitignore
├── requirements.txt
├── .env.example
├── config/
│   ├── local_config.yaml          ← Local pipeline settings
│   └── gcp_config.example.yaml    ← GCP deployment template
├── data/
│   ├── source/sample/             ← Tiny demo CSVs (version controlled)
│   ├── raw/                       ← gitignored: landing zone output
│   ├── processed/                 ← gitignored: Hive-partitioned Parquet
│   ├── staging/                   ← gitignored: staging outputs
│   └── curated/                   ← gitignored: mart outputs
├── scripts/
│   ├── generate_sample_data.py    ← Synthetic data generation (Faker)
│   ├── ingest_external_sources.py ← CSV/API ingestion with retry
│   ├── upload_to_gcs_mock.py      ← GCS upload simulation
│   ├── cloud_function_transform.py← Cloud Function-style ETL
│   ├── write_hive_partitioned_parquet.py ← Hive partition writer
│   ├── run_data_quality_checks.py ← DQ report runner
│   └── run_local_pipeline.py      ← One-command local run
├── sql/
│   ├── bigquery/
│   │   ├── 01_create_datasets.sql
│   │   ├── 02_create_external_tables.sql
│   │   ├── 03_create_staging_tables.sql
│   │   ├── 04_create_dimensions.sql
│   │   ├── 05_create_facts.sql
│   │   ├── 06_create_curated_marts.sql
│   │   ├── 07_data_quality_checks.sql
│   │   └── 08_analytics_queries.sql
│   └── hive/
│       ├── create_external_tables.hql
│       └── repair_partitions.hql
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.example.yml
│   └── models/
│       ├── staging/               ← stg_*.sql models
│       ├── marts/                 ← dim_*.sql, fact_*.sql, mart_*.sql
│       └── tests/schema.yml       ← dbt data tests
├── airflow/
│   └── dags/
│       └── ecommerce_lakehouse_dag.py
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   ├── partitioning_strategy.md
│   ├── bigquery_design.md
│   ├── data_quality.md
│   ├── looker_dashboard_plan.md
│   └── resume_notes.md
├── tests/
│   ├── test_data_generation.py
│   ├── test_transformations.py
│   └── test_data_quality.py
└── notebooks/
    └── exploratory_analysis.ipynb
```

---

## How to Run Locally

**Prerequisites:** Python 3.9+ · No GCP account needed

```bash
# 1. Clone and enter the repo
git clone https://github.com/anmol0601/gcp-ecommerce-data-lakehouse.git
cd gcp-ecommerce-data-lakehouse

# 2. Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Copy and review config (no edits needed for local run)
cp .env.example .env

# 5. Run the full end-to-end local pipeline
python scripts/run_local_pipeline.py

# 6. Run data quality checks
python scripts/run_data_quality_checks.py

# 7. Run tests
pytest -v
```

**Inspect outputs:**

```bash
# View Hive-partitioned Parquet layout
find data/processed -type d | head -20

# Read a Parquet file with Python
python -c "import pandas as pd; print(pd.read_parquet('data/processed/transactions').head())"

# View data quality report
cat data/staging/dq_report.json
```

---

## Optional GCP Deployment Guide

> All values below are placeholders. Replace with your own GCP project details.

```bash
# Authenticate
gcloud auth login
gcloud config set project your-gcp-project-id

# Create GCS buckets
gsutil mb -l us-central1 gs://ecommerce-raw
gsutil mb -l us-central1 gs://ecommerce-processed

# Create BigQuery datasets
bq mk --dataset your-gcp-project-id:staging_schema
bq mk --dataset your-gcp-project-id:analytics_schema
bq mk --dataset your-gcp-project-id:curated_marts

# Upload processed Parquet files
gsutil -m cp -r data/processed/* gs://ecommerce-processed/

# Run BigQuery DDL (using bq CLI or BigQuery console)
bq query --use_legacy_sql=false < sql/bigquery/01_create_datasets.sql
bq query --use_legacy_sql=false < sql/bigquery/02_create_external_tables.sql
bq query --use_legacy_sql=false < sql/bigquery/03_create_staging_tables.sql
bq query --use_legacy_sql=false < sql/bigquery/04_create_dimensions.sql
bq query --use_legacy_sql=false < sql/bigquery/05_create_facts.sql
bq query --use_legacy_sql=false < sql/bigquery/06_create_curated_marts.sql

# Deploy Airflow DAG to Cloud Composer
gsutil cp airflow/dags/ecommerce_lakehouse_dag.py gs://your-composer-dag-bucket/dags/

# Deploy Cloud Function
gcloud functions deploy transform_raw_to_processed \
  --runtime python311 \
  --trigger-resource gs://ecommerce-raw \
  --trigger-event google.storage.object.finalize \
  --entry-point transform_raw_to_processed \
  --source scripts/ \
  --memory 512MB \
  --region us-central1
```

---

## Sample SQL Queries

**Daily revenue trend:**
```sql
SELECT
  date,
  SUM(revenue) AS daily_revenue,
  SUM(order_count) AS orders,
  ROUND(SUM(revenue) / NULLIF(SUM(order_count), 0), 2) AS avg_order_value
FROM `your-gcp-project-id.curated_marts.mart_daily_revenue`
WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY date
ORDER BY date DESC;
```

**Customer lifetime value:**
```sql
SELECT
  customer_id,
  customer_name,
  total_revenue,
  order_count,
  avg_order_value,
  customer_segment,
  days_since_last_order
FROM `your-gcp-project-id.curated_marts.mart_customer_lifetime_value`
WHERE customer_segment = 'VIP'
ORDER BY total_revenue DESC
LIMIT 20;
```

**Inventory risk:**
```sql
SELECT
  product_id,
  product_name,
  current_stock,
  avg_daily_sales,
  days_of_stock_remaining,
  risk_level
FROM `your-gcp-project-id.curated_marts.mart_inventory_risk`
WHERE risk_level IN ('CRITICAL', 'HIGH')
ORDER BY days_of_stock_remaining ASC;
```

---

## Sample Output

```
Running GCP E-Commerce Data Lakehouse — Local Pipeline
======================================================
[1/6] Generating synthetic data...
  customers      : 1,000 rows → data/source/sample/customers.csv
  products       :   200 rows → data/source/sample/products.csv
  orders         : 5,000 rows → data/source/sample/orders.csv
  transactions   : 8,000 rows → data/source/sample/transactions.csv
  web_events     :20,000 rows → data/source/sample/web_events.csv

[2/6] Ingesting sources to raw zone...
  Written: data/raw/transactions/date=2026-07-31/transactions.csv
  Written: data/raw/orders/date=2026-07-31/orders.csv

[3/6] Running Cloud Function-style ETL...
  Validated schema for transactions (8,000 rows, 0 errors)
  Validated schema for orders (5,000 rows, 0 errors)

[4/6] Writing Hive-partitioned Parquet...
  Partitions written: data/processed/transactions/ (31 partitions)
  Partitions written: data/processed/orders/ (31 partitions)

[5/6] Running data quality checks...
  10/10 checks passed

[6/6] Pipeline complete.
```

---

## Skills Demonstrated

| Skill | Where |
|-------|-------|
| Python data engineering | `scripts/` |
| REST API ingestion with retry | `scripts/ingest_external_sources.py` |
| Cloud Function ETL pattern | `scripts/cloud_function_transform.py` |
| Hive-style partitioning | `scripts/write_hive_partitioned_parquet.py` |
| GCS object storage patterns | `scripts/upload_to_gcs_mock.py` |
| BigQuery external tables | `sql/bigquery/02_create_external_tables.sql` |
| BigQuery SQL — advanced | `sql/bigquery/04_create_dimensions.sql` |
| Star schema dimensional modeling | `sql/bigquery/04–05_*.sql`, `dbt/models/marts/` |
| SCD Type 2 | `sql/bigquery/04_create_dimensions.sql` |
| dbt-style transformations | `dbt/models/` |
| Data quality automation | `scripts/run_data_quality_checks.py` |
| Airflow DAG design | `airflow/dags/ecommerce_lakehouse_dag.py` |
| Looker Studio dashboard design | `docs/looker_dashboard_plan.md` |
| pytest | `tests/` |
| Data lakehouse architecture | `docs/architecture.md` |

---

## Resume Bullet Points

> Copy these directly into your resume under this project.

- Built an end-to-end e-commerce data lakehouse using Python, SQL, BigQuery-style modeling, and Hive-style partitioned object storage on GCP.
- Designed raw, processed, staging, analytics, and curated data layers implementing a production-grade Bronze/Silver/Gold lakehouse pattern.
- Implemented Python ingestion with retry logic, Cloud Function-style ETL, Parquet conversion, and Hive-partitioned directory layouts using pandas and pyarrow.
- Created BigQuery external tables over GCS-backed Parquet files using Hive partition path inference, enabling cost-efficient serverless analytics.
- Modeled a dimensional star schema with SCD Type 2 customer tracking and seven fact tables for revenue, CLV, inventory risk, and conversion analytics.
- Automated SQL and Python data quality checks covering completeness, validity, uniqueness, referential integrity, freshness, and business rule thresholds.
- Designed an Apache Airflow / Cloud Composer DAG for end-to-end daily pipeline orchestration with dependency management and backfill support.
- Documented Looker Studio dashboard requirements over BigQuery curated marts for executive, product, customer, and operations analytics.

---

## Future Improvements

- [ ] Add incremental loading strategy (merge/upsert with BigQuery MERGE)
- [ ] Add Dataproc / Spark option for large-scale partition writing
- [ ] Add Great Expectations or Soda Core for declarative DQ rules
- [ ] Add Terraform for GCP infrastructure-as-code
- [ ] Add GitHub Actions CI/CD pipeline for automated testing
- [ ] Add streaming ingestion path (Pub/Sub → Dataflow → BigQuery)
- [ ] Add dbt Cloud scheduling and docs site generation

---

## Author

**Anmol Gupta**
Data Engineer

GitHub: [github.com/anmol0601](https://github.com/anmol0601)
Email: anmolgupta061101@gmail.com

---

*This project uses entirely synthetic data. No real credentials, API tokens, GCP project IDs, or customer data are included. All GCP resource names are placeholders.*