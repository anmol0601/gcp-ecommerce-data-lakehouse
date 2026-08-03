"""
run_local_pipeline.py
One-command entry point to run the full end-to-end local pipeline.

Stages:
  1. Generate synthetic data
  2. Ingest sources to raw landing zone
  3. Cloud Function-style ETL (schema validation + cleaning)
  4. Write Hive-partitioned Parquet
  5. Run data quality checks
  6. Print summary
"""

import sys
import logging
import time
from datetime import date

log = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)

BANNER = """
╔══════════════════════════════════════════════════════════════════╗
║   GCP E-Commerce Data Lakehouse — Local Pipeline                 ║
║   github.com/anmol0601/gcp-ecommerce-data-lakehouse              ║
╚══════════════════════════════════════════════════════════════════╝
"""


def step(n: int, total: int, label: str) -> None:
    print(f"\n[{n}/{total}] {label}")
    print("─" * 60)


def main() -> int:
    print(BANNER)
    partition_date = date.today().strftime("%Y-%m-%d")
    log.info("Pipeline run date: %s", partition_date)
    t_start = time.time()

    # ── Step 1: Generate synthetic data ──────────────────────────────────────
    step(1, 5, "Generating synthetic data")
    try:
        from scripts.generate_sample_data import main as gen_data
    except ModuleNotFoundError:
        from generate_sample_data import main as gen_data
    gen_data()

    # ── Step 2: Ingest to raw zone ────────────────────────────────────────────
    step(2, 5, "Ingesting sources to raw landing zone")
    try:
        from scripts.ingest_external_sources import ingest_all
    except ModuleNotFoundError:
        from ingest_external_sources import ingest_all
    results = ingest_all(partition_date=partition_date)
    for entity, info in results.items():
        status_icon = "✓" if info["status"] == "success" else "✗"
        print(f"  {status_icon} {entity:<25} {info['status']}")

    # ── Step 3: ETL transform ─────────────────────────────────────────────────
    step(3, 5, "Running Cloud Function-style ETL")
    try:
        from scripts.cloud_function_transform import transform_all
    except ModuleNotFoundError:
        from cloud_function_transform import transform_all
    etl_results = transform_all(partition_date=partition_date)
    for r in etl_results:
        icon = "✓" if r.get("status") == "success" else ("⚠" if r.get("status") == "skipped" else "✗")
        rows = r.get("rows_output", 0)
        print(f"  {icon} {r['entity']:<25} status={r.get('status','?'):<10} rows={rows:,}")

    # ── Step 4: Hive-partitioned Parquet ──────────────────────────────────────
    step(4, 5, "Writing Hive-partitioned Parquet")
    try:
        from scripts.write_hive_partitioned_parquet import partition_all_entities, print_partition_tree
    except ModuleNotFoundError:
        from write_hive_partitioned_parquet import partition_all_entities, print_partition_tree
    partition_results = partition_all_entities(raw_date=partition_date)
    for entity, info in partition_results.items():
        n = info["partitions_written"]
        if n > 0:
            print(f"  ✓ {entity:<25} {n} partition(s) written")

    print_partition_tree()

    # ── Step 5: Data quality ──────────────────────────────────────────────────
    step(5, 5, "Running data quality checks")
    try:
        from scripts.run_data_quality_checks import run_all_checks, print_report, save_report
    except ModuleNotFoundError:
        from run_data_quality_checks import run_all_checks, print_report, save_report
    report = run_all_checks()
    print_report(report)
    save_report(report)

    # ── Summary ───────────────────────────────────────────────────────────────
    elapsed = time.time() - t_start
    print("═" * 60)
    print(f"Pipeline complete in {elapsed:.1f}s")
    print(f"  DQ checks: {report.passed}/{report.total} passed")
    print(f"  Report:    data/staging/dq_report.json")
    print("═" * 60)

    return 0 if report.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
