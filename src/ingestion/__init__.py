"""Ingestion pipelines for the GPU-Affordability project.

Lands source data as immutable raw copies in MinIO (bucket "raw") and as
queryable JSONB rows in the Postgres "raw" schema. With --gcs the copies go
to the GCS bucket, and the rows to NDJSON files there that BigQuery reads as
external tables (see src/warehouse/). No cleaning or business
transformation happens here; that is the W14 transform phase.
"""
