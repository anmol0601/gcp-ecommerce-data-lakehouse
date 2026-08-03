"""
ecommerce_lakehouse_dag.py
Airflow DAG for the GCP e-commerce data lakehouse pipeline.

Deployment on Cloud Composer:
    gsutil cp airflow/dags/ecommerce_lakehouse_dag.py gs://your-composer-dag-bucket/dags/

The DAG uses placeholder credentials and project values.
Replace all 'your-gcp-project-id' references with real values before deploying.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# In a real Cloud Composer environment, these providers are pre-installed:
# from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
# from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
# from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator

# ── DAG defaults ───────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

GCP_PROJECT_ID = "your-gcp-project-id"         # Replace with real project
GCS_RAW_BUCKET = "ecommerce-raw"                # Replace with real bucket
GCS_PROCESSED_BUCKET = "ecommerce-processed"   # Replace with real bucket
BQ_CONN_ID = "google_cloud_default"             # Cloud Composer connection ID
PARTITION_DATE = "{{ ds }}"                     # Airflow macro: execution date


# ── Python callables (local / demo mode) ──────────────────────────────────────

def ingest_raw(**context) -> None:
    """Ingest source data into raw landing zone."""
    execution_date = context["ds"]
    import sys
    sys.path.insert(0, "/opt/airflow/dags")
    try:
        from scripts.ingest_external_sources import ingest_all
    except ModuleNotFoundError:
        # When running in Cloud Composer, scripts are deployed alongside the DAG
        from ingest_external_sources import ingest_all

    results = ingest_all(partition_date=execution_date)
    failed = [e for e, r in results.items() if r["status"] != "success"]
    if failed:
        raise RuntimeError(f"Ingestion failed for entities: {failed}")


def transform_to_parquet(**context) -> None:
    """Run Cloud Function-style ETL for all entities."""
    execution_date = context["ds"]
    try:
        from scripts.cloud_function_transform import transform_all
    except ModuleNotFoundError:
        from cloud_function_transform import transform_all

    results = transform_all(partition_date=execution_date)
    failed = [r["entity"] for r in results if r.get("status") == "failed"]
    if failed:
        raise RuntimeError(f"ETL transform failed for: {failed}")


def write_hive_partitions(**context) -> None:
    """Write Hive-partitioned Parquet files."""
    execution_date = context["ds"]
    try:
        from scripts.write_hive_partitioned_parquet import partition_all_entities
    except ModuleNotFoundError:
        from write_hive_partitioned_parquet import partition_all_entities

    partition_all_entities(raw_date=execution_date)


def run_data_quality(**context) -> None:
    """Run data quality checks and fail the DAG if critical checks fail."""
    try:
        from scripts.run_data_quality_checks import run_all_checks, save_report
    except ModuleNotFoundError:
        from run_data_quality_checks import run_all_checks, save_report

    report = run_all_checks()
    save_report(report)
    if report.failed > 0:
        raise RuntimeError(
            f"Data quality FAILED: {report.failed} critical/error checks. "
            f"See DQ report for details."
        )


def notify_completion(**context) -> None:
    execution_date = context["ds"]
    print(f"Pipeline completed successfully for execution_date={execution_date}")
    # In production: send Slack notification, update monitoring dashboard, etc.


# ── SQL for BigQuery operators ─────────────────────────────────────────────────
# These would be passed to BigQueryInsertJobOperator in Cloud Composer.
# For local/demo, they are referenced as file paths.

CREATE_EXTERNAL_TABLES_SQL = f"""
-- See sql/bigquery/02_create_external_tables.sql
-- Runs CREATE OR REPLACE EXTERNAL TABLE for all entities.
SELECT 1;  -- placeholder for demo
"""

CREATE_STAGING_SQL = f"""
-- See sql/bigquery/03_create_staging_tables.sql
SELECT 1;
"""

CREATE_DIMENSIONS_SQL = f"""
-- See sql/bigquery/04_create_dimensions.sql
SELECT 1;
"""

CREATE_FACTS_SQL = f"""
-- See sql/bigquery/05_create_facts.sql
SELECT 1;
"""

CREATE_CURATED_MARTS_SQL = f"""
-- See sql/bigquery/06_create_curated_marts.sql
SELECT 1;
"""


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="ecommerce_lakehouse_daily",
    description="End-to-end e-commerce data lakehouse pipeline",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "lakehouse", "bigquery", "gcs"],
    doc_md="""
    ## E-Commerce Data Lakehouse Pipeline

    Runs daily to:
    1. Ingest raw data from external sources to GCS raw bucket
    2. Transform CSV → Parquet with schema validation
    3. Write Hive-partitioned Parquet to GCS processed bucket
    4. Create/refresh BigQuery external tables
    5. Build staging → dimensions → facts → curated marts
    6. Run data quality checks
    """,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # ── Step 1: Ingest ─────────────────────────────────────────────────────────
    ingest_task = PythonOperator(
        task_id="ingest_raw",
        python_callable=ingest_raw,
    )

    # ── Step 2: ETL transform ──────────────────────────────────────────────────
    transform_task = PythonOperator(
        task_id="transform_to_parquet",
        python_callable=transform_to_parquet,
    )

    # ── Step 3: Hive partition write ───────────────────────────────────────────
    hive_partition_task = PythonOperator(
        task_id="write_hive_partitions",
        python_callable=write_hive_partitions,
    )

    # ── Step 4: BigQuery external tables ──────────────────────────────────────
    # Production: use BigQueryInsertJobOperator
    # from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
    # create_external_tables_task = BigQueryInsertJobOperator(
    #     task_id="create_external_tables",
    #     configuration={"query": {"query": CREATE_EXTERNAL_TABLES_SQL, "useLegacySql": False}},
    #     gcp_conn_id=BQ_CONN_ID,
    # )
    create_external_tables_task = EmptyOperator(
        task_id="create_external_tables",
        # Replace with BigQueryInsertJobOperator in Cloud Composer
    )

    # ── Step 5: Staging tables ────────────────────────────────────────────────
    create_staging_task = EmptyOperator(
        task_id="create_staging_tables",
        # Production: BigQueryInsertJobOperator with CREATE_STAGING_SQL
    )

    # ── Step 6: Dimensions ────────────────────────────────────────────────────
    create_dimensions_task = EmptyOperator(
        task_id="create_dimensions",
        # Production: BigQueryInsertJobOperator with CREATE_DIMENSIONS_SQL
    )

    # ── Step 7: Facts ─────────────────────────────────────────────────────────
    create_facts_task = EmptyOperator(
        task_id="create_facts",
        # Production: BigQueryInsertJobOperator with CREATE_FACTS_SQL
    )

    # ── Step 8: Data quality ──────────────────────────────────────────────────
    dq_task = PythonOperator(
        task_id="run_data_quality",
        python_callable=run_data_quality,
    )

    # ── Step 9: Curated marts ─────────────────────────────────────────────────
    create_curated_marts_task = EmptyOperator(
        task_id="create_curated_marts",
        # Production: BigQueryInsertJobOperator with CREATE_CURATED_MARTS_SQL
    )

    # ── Step 10: Notify ───────────────────────────────────────────────────────
    notify_task = PythonOperator(
        task_id="notify_completion",
        python_callable=notify_completion,
    )

    # ── Pipeline dependency chain ──────────────────────────────────────────────
    (
        start
        >> ingest_task
        >> transform_task
        >> hive_partition_task
        >> create_external_tables_task
        >> create_staging_task
        >> create_dimensions_task
        >> create_facts_task
        >> dq_task
        >> create_curated_marts_task
        >> notify_task
        >> end
    )
