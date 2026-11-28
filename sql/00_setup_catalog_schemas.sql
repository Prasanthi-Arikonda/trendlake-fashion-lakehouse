-- =============================================================
-- TrendLake | 00_setup_catalog_schemas.sql
-- Creates the Unity Catalog structure for the medallion lakehouse.
-- Safe to re-run: every statement uses IF NOT EXISTS (idempotent).
-- =============================================================

-- Catalog (created via the Catalog Explorer UI in Databricks Free Edition)
-- CREATE CATALOG IF NOT EXISTS trendlake;

-- One schema per medallion layer
CREATE SCHEMA IF NOT EXISTS trendlake.bronze
  COMMENT 'Raw data loaded as-is from source CSV files';

CREATE SCHEMA IF NOT EXISTS trendlake.silver
  COMMENT 'Cleaned, typed, and validated data';

CREATE SCHEMA IF NOT EXISTS trendlake.gold
  COMMENT 'Business-ready tables for dashboard and forecasting';

-- Volume = landing zone for the raw Kaggle CSV files
-- (files are uploaded manually; they are NOT stored in this repo)
CREATE VOLUME IF NOT EXISTS trendlake.bronze.raw_files
  COMMENT 'Landing zone for H&M source CSV files from Kaggle';