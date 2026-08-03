# Resume Notes

## Project Title

**GCP E-Commerce Data Lakehouse | Python · SQL · BigQuery · Hive-Style Warehousing**

GitHub: https://github.com/anmol0601/gcp-ecommerce-data-lakehouse

---

## Resume Bullets

- Built an end-to-end e-commerce data lakehouse using Python, SQL, BigQuery-style modeling, and Hive-style partitioned storage on GCP.
- Designed raw, processed, staging, analytics, and curated data layers implementing a production-grade Bronze/Silver/Gold lakehouse pattern.
- Implemented Python ingestion with retry logic, Cloud Function-style ETL, Parquet conversion, and Hive-partitioned directory layouts using pandas and pyarrow.
- Created BigQuery external tables over GCS-backed Parquet files using Hive partition path inference, enabling cost-efficient serverless analytics.
- Modeled a dimensional star schema with SCD Type 2 customer tracking and seven fact tables covering revenue, CLV, inventory risk, and conversion analytics.
- Automated SQL and Python data quality checks covering completeness, validity, uniqueness, referential integrity, freshness, and business rule thresholds.
- Designed an Apache Airflow / Cloud Composer DAG for end-to-end daily pipeline orchestration with dependency management and backfill support.
- Documented Looker Studio dashboard requirements over BigQuery curated marts for executive, product, customer, and operations analytics.

---

## Skills Keyword Map (ATS-friendly)

| Keyword | Where demonstrated |
|---------|-------------------|
| Python | scripts/ — pandas, pyarrow, Faker, requests, tenacity |
| SQL | sql/bigquery/ — CTEs, window functions, SAFE_CAST, FARM_FINGERPRINT |
| BigQuery | External tables, star schema, partitioned native tables |
| Google Cloud Storage | Raw and processed zone (GCS URI patterns throughout) |
| Hive-style partitioning | scripts/write_hive_partitioned_parquet.py, sql/hive/ |
| Data lakehouse | Architecture docs, multi-zone design |
| Apache Airflow | airflow/dags/ecommerce_lakehouse_dag.py |
| Cloud Composer | DAG deployment instructions in README |
| Cloud Functions | scripts/cloud_function_transform.py |
| dbt | dbt/models/ — staging + mart models with schema.yml tests |
| Data modeling | Star schema, SCD Type 2, dimension/fact separation |
| Data quality | scripts/run_data_quality_checks.py, sql/bigquery/07_*.sql |
| Looker Studio | docs/looker_dashboard_plan.md |
| pytest | tests/ — 30+ test cases |
| Parquet | write_hive_partitioned_parquet.py, pyarrow |

---

## Interview Talking Points

**"Walk me through your pipeline architecture."**
> "I designed a five-layer lakehouse: raw landing in GCS as CSV, processed as Hive-partitioned Parquet in a second GCS bucket, staged in BigQuery external tables, transformed into a star schema, and aggregated into curated marts. The whole thing runs on a daily Airflow DAG."

**"How does the Hive partitioning work?"**
> "Files are written to paths like `year=2026/month=08/day=02/data.parquet`. BigQuery's `hive_partition_uri_prefix` option tells it to parse those folder names as virtual columns. Partition pruning then means a 30-day query only scans 30/365 of the data."

**"How do you ensure data quality?"**
> "I run 10 automated checks after every pipeline run — covering null PKs, negative amounts, duplicate keys, referential integrity, freshness SLAs, and payment success rate. CRITICAL failures halt the DAG. Results are saved as JSON and can feed a monitoring dashboard."

**"What's the SCD Type 2 implementation?"**
> "dim_customer has `valid_from`, `valid_to`, and `is_current` columns. Each time a customer's tier changes, a new row is appended and the old row's `valid_to` is updated. Queries using `WHERE is_current = TRUE` always see the latest version."
