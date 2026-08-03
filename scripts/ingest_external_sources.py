"""
ingest_external_sources.py
Simulate ingestion from external APIs and CSV sources into the raw landing zone.

GCS equivalent path:
  Local:  data/raw/{entity}/date=YYYY-MM-DD/{entity}.csv
  GCS:    gs://ecommerce-raw/{entity}/date=YYYY-MM-DD/{entity}.csv
"""

import os
import csv
import json
import time
import logging
import shutil
from pathlib import Path
from datetime import datetime, date
from typing import Generator

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# ── Config ────────────────────────────────────────────────────────────────────
API_BASE_URL = os.getenv("API_BASE_URL", "https://api.example.com")
API_TOKEN = os.getenv("API_TOKEN", "replace_with_demo_token")
SOURCE_DIR = Path(os.getenv("SOURCE_DIR", "data/source/sample"))
RAW_DIR = Path(os.getenv("LOCAL_RAW_DIR", "data/raw"))
MOCK_API_MODE = os.getenv("MOCK_API_MODE", "true").lower() == "true"
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "100"))
PARTITION_DATE = os.getenv("PARTITION_DATE", date.today().strftime("%Y-%m-%d"))

ENTITIES = [
    "customers", "products", "orders", "order_items",
    "transactions", "payments", "shipments", "web_events", "inventory_snapshots",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


# ── Retry decorator for real HTTP calls ───────────────────────────────────────

@retry(
    retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout)),
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    reraise=True,
)
def _get_page(url: str, headers: dict, params: dict) -> dict:
    """Fetch a single paginated API page with retry on transient errors."""
    resp = requests.get(url, headers=headers, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


# ── Mock API source ───────────────────────────────────────────────────────────

def _mock_api_records(entity: str) -> list[dict]:
    """
    Return records by reading the local CSV sample.
    In production, replace this with real HTTP calls to API_BASE_URL.
    """
    csv_path = SOURCE_DIR / f"{entity}.csv"
    if not csv_path.exists():
        log.warning("Source file not found: %s — run generate_sample_data.py first", csv_path)
        return []
    with open(csv_path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _real_api_records(entity: str) -> Generator[list[dict], None, None]:
    """
    Paginated real API fetch — placeholder showing production pattern.
    Replace API_BASE_URL with your actual endpoint.
    """
    headers = {"Authorization": f"Bearer {API_TOKEN}", "Accept": "application/json"}
    page = 1
    while True:
        url = f"{API_BASE_URL}/{entity}"
        params = {"page": page, "page_size": PAGE_SIZE}
        log.info("  GET %s (page %d)", url, page)
        data = _get_page(url, headers, params)
        records = data.get("results", data if isinstance(data, list) else [])
        if not records:
            break
        yield records
        if len(records) < PAGE_SIZE:
            break
        page += 1
        time.sleep(0.2)  # polite rate limiting


# ── Raw zone writer ───────────────────────────────────────────────────────────

def write_to_raw_zone(entity: str, records: list[dict], partition_date: str) -> Path:
    """
    Write records to the raw landing zone with date partition.

    Local path  : data/raw/{entity}/date={partition_date}/{entity}.csv
    GCS equiv   : gs://ecommerce-raw/{entity}/date={partition_date}/{entity}.csv
    """
    out_dir = RAW_DIR / entity / f"date={partition_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{entity}.csv"

    if not records:
        log.warning("  No records for %s — skipping write", entity)
        return out_path

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    log.info("  Written %d records → %s", len(records), out_path)
    return out_path


# ── Main ingestion orchestrator ───────────────────────────────────────────────

def ingest_entity(entity: str, partition_date: str) -> Path:
    log.info("Ingesting entity: %s (date=%s, mock=%s)", entity, partition_date, MOCK_API_MODE)

    if MOCK_API_MODE:
        records = _mock_api_records(entity)
    else:
        # Collect all pages from real API
        records = []
        for page_records in _real_api_records(entity):
            records.extend(page_records)

    return write_to_raw_zone(entity, records, partition_date)


def ingest_all(partition_date: str = PARTITION_DATE, entities: list[str] = None) -> dict:
    entities = entities or ENTITIES
    results = {}
    for entity in entities:
        try:
            path = ingest_entity(entity, partition_date)
            results[entity] = {"status": "success", "path": str(path)}
        except Exception as exc:
            log.error("Failed to ingest %s: %s", entity, exc)
            results[entity] = {"status": "failed", "error": str(exc)}
    return results


# ── GCS upload hint (production path) ────────────────────────────────────────

def upload_raw_to_gcs(local_path: Path, gcs_bucket: str = "ecommerce-raw") -> None:
    """
    Upload a local raw file to GCS.
    Requires: pip install google-cloud-storage  (not in default requirements.txt)

    from google.cloud import storage
    client = storage.Client()
    bucket = client.bucket(gcs_bucket)
    blob_name = str(local_path).replace("data/raw/", "")
    bucket.blob(blob_name).upload_from_filename(str(local_path))
    """
    # Local simulation: path already mirrors GCS structure
    log.info("GCS upload (simulated): gs://%s/%s", gcs_bucket,
             str(local_path).replace("data/raw/", ""))


if __name__ == "__main__":
    log.info("Starting ingestion — partition_date=%s", PARTITION_DATE)
    results = ingest_all()
    log.info("Ingestion summary: %s", json.dumps(results, indent=2))
