-- ─────────────────────────────────────────────────────────────────────────────
-- 01_create_datasets.sql
-- Create BigQuery datasets for each pipeline layer.
-- Replace 'your-gcp-project-id' with your actual GCP project ID.
--
-- Run via:
--   bq mk --dataset --location=US your-gcp-project-id:staging_schema
--   bq mk --dataset --location=US your-gcp-project-id:analytics_schema
--   bq mk --dataset --location=US your-gcp-project-id:curated_marts
-- ─────────────────────────────────────────────────────────────────────────────

-- staging_schema: raw-like tables loaded from external GCS Parquet files
-- analytics_schema: dimensional star schema (dims + facts)
-- curated_marts: business-ready aggregated tables for Looker Studio

-- These DDL statements work in BigQuery when executed as scripts:

CREATE SCHEMA IF NOT EXISTS `your-gcp-project-id.staging_schema`
OPTIONS (
  description = "Raw-like staging tables loaded from GCS external Parquet files",
  location = "US"
);

CREATE SCHEMA IF NOT EXISTS `your-gcp-project-id.analytics_schema`
OPTIONS (
  description = "Dimensional star schema — dimensions and fact tables",
  location = "US"
);

CREATE SCHEMA IF NOT EXISTS `your-gcp-project-id.curated_marts`
OPTIONS (
  description = "Business-ready aggregated marts for Looker Studio dashboards",
  location = "US"
);
