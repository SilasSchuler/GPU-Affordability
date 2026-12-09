-- Raw layer and ingestion bookkeeping. Ingestion lands rows here; nothing edits them later.
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.gpu_deals (
    id            BIGSERIAL PRIMARY KEY,
    snapshot_date DATE        NOT NULL,
    source_file   TEXT        NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload       JSONB       NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.epoch_models (
    id         BIGSERIAL PRIMARY KEY,
    load_date  DATE        NOT NULL,
    source     TEXT        NOT NULL,
    loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload    JSONB       NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.ingestion_log (
    id            BIGSERIAL PRIMARY KEY,
    source        TEXT        NOT NULL,
    mode          TEXT        NOT NULL,
    snapshot_date DATE,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT        NOT NULL,
    rows_loaded   INTEGER,
    message       TEXT
);

CREATE TABLE IF NOT EXISTS raw.source_versions (
    source       TEXT PRIMARY KEY,
    content_hash TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
