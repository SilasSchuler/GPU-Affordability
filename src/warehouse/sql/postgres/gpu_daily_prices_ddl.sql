CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.gpu_daily_prices (
    chipset                TEXT        NOT NULL,
    condition_group        TEXT        NOT NULL,
    snapshot_date          DATE        NOT NULL,
    brand                  TEXT,
    n_listings             INTEGER     NOT NULL,
    median_price           NUMERIC(10, 2) NOT NULL,
    p25_price              NUMERIC(10, 2) NOT NULL,
    min_price              NUMERIC(10, 2) NOT NULL,
    vram_gb                NUMERIC(6, 2),
    median_price_per_gb    NUMERIC(10, 2),
    days_since_llm_release SMALLINT,
    built_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chipset, condition_group, snapshot_date)
);
