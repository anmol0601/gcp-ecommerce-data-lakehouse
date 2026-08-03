"""
upload_to_gcs_mock.py
Simulate uploading local files to GCS.

In production, swap the mock client for:
    from google.cloud import storage
    client = storage.Client(project=GCP_PROJECT_ID)

This script preserves the same path structure so it can be dropped in
without changing any upstream or downstream code.
"""

import os
import shutil
import logging
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
RAW_BUCKET = os.getenv("RAW_BUCKET", "ecommerce-raw")
PROCESSED_BUCKET = os.getenv("PROCESSED_BUCKET", "ecommerce-processed")

# Local root that mirrors the GCS bucket hierarchy
MOCK_GCS_ROOT = Path("data/_mock_gcs")


class MockGCSClient:
    """Local filesystem stand-in for google.cloud.storage.Client."""

    def __init__(self, project: str):
        self.project = project
        log.info("MockGCSClient initialized for project=%s", project)

    def bucket(self, bucket_name: str) -> "MockBucket":
        return MockBucket(bucket_name)


class MockBucket:
    def __init__(self, name: str):
        self.name = name
        self._root = MOCK_GCS_ROOT / name

    def blob(self, blob_name: str) -> "MockBlob":
        return MockBlob(self.name, blob_name, self._root / blob_name)


class MockBlob:
    def __init__(self, bucket: str, name: str, local_path: Path):
        self.bucket = bucket
        self.name = name
        self._local = local_path

    def upload_from_filename(self, source: str, content_type: Optional[str] = None) -> None:
        self._local.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, self._local)
        log.info("  UPLOAD gs://%s/%s  (%s bytes)",
                 self.bucket, self.name, Path(source).stat().st_size)

    def download_to_filename(self, destination: str) -> None:
        Path(destination).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(self._local, destination)
        log.info("  DOWNLOAD gs://%s/%s → %s", self.bucket, self.name, destination)

    @property
    def gcs_uri(self) -> str:
        return f"gs://{self.bucket}/{self.name}"


# ── Upload helpers ────────────────────────────────────────────────────────────

def get_client() -> MockGCSClient:
    """
    Production swap:
        from google.cloud import storage
        return storage.Client(project=GCP_PROJECT_ID)
    """
    return MockGCSClient(project=GCP_PROJECT_ID)


def upload_directory(local_dir: Path, bucket_name: str, prefix: str = "") -> list[str]:
    """Upload all files in a local directory to a GCS bucket, preserving relative paths."""
    client = get_client()
    bucket = client.bucket(bucket_name)
    uploaded = []

    for file_path in sorted(local_dir.rglob("*")):
        if not file_path.is_file():
            continue
        relative = file_path.relative_to(local_dir)
        blob_name = f"{prefix}/{relative}".lstrip("/") if prefix else str(relative)
        bucket.blob(blob_name).upload_from_filename(str(file_path))
        uploaded.append(f"gs://{bucket_name}/{blob_name}")

    return uploaded


def upload_raw_zone(raw_dir: Path = Path("data/raw")) -> list[str]:
    log.info("Uploading raw zone → gs://%s/", RAW_BUCKET)
    return upload_directory(raw_dir, RAW_BUCKET)


def upload_processed_zone(processed_dir: Path = Path("data/processed")) -> list[str]:
    log.info("Uploading processed zone → gs://%s/", PROCESSED_BUCKET)
    return upload_directory(processed_dir, PROCESSED_BUCKET)


if __name__ == "__main__":
    raw_uploaded = upload_raw_zone()
    log.info("Raw zone: %d files uploaded", len(raw_uploaded))

    processed_uploaded = upload_processed_zone()
    log.info("Processed zone: %d files uploaded", len(processed_uploaded))
