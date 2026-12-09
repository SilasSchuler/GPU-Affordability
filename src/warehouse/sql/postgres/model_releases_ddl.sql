CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.model_releases (
    ID BIGSERIAL PRIMARY KEY,
    model_name   TEXT NOT NULL,
    organization TEXT,
    release_date DATE NOT NULL,
    built_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (model_name, release_date)
);
