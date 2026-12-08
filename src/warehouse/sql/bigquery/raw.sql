-- Raw layer bookkeeping, the twins of Postgres raw.ingestion_log and
-- raw.source_versions. A few hundred rows each, so neither is partitioned.
-- The raw rows themselves are external tables over the NDJSON files in GCS.
-- BigQuery refuses to create a hive-partitioned external table before its
-- folder holds a file, so src/warehouse/bigquery.py creates them once the
-- first file of a source exists (EXTERNAL_TABLE_DDL there).
CREATE TABLE IF NOT EXISTS `{dataset}.raw_ingestion_log` (
    id            STRING    NOT NULL,
    source        STRING    NOT NULL,
    mode          STRING    NOT NULL,
    snapshot_date DATE,
    started_at    TIMESTAMP NOT NULL,
    finished_at   TIMESTAMP,
    status        STRING    NOT NULL,
    rows_loaded   INT64,
    message       STRING
);

CREATE TABLE IF NOT EXISTS `{dataset}.raw_source_versions` (
    source       STRING    NOT NULL,
    content_hash STRING    NOT NULL,
    updated_at   TIMESTAMP NOT NULL
);
