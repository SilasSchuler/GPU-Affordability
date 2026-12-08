CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.gpu_buy_wait (
    chipset          TEXT        NOT NULL,
    condition_group  TEXT        NOT NULL,
    snapshot_date    DATE        NOT NULL,
    advice           TEXT        NOT NULL CHECK (advice IN ('Buy Now', 'Wait')),
    wait_score       NUMERIC(8, 4) NOT NULL,
    rank_in_day      INTEGER     NOT NULL,
    median_price     NUMERIC(10, 2) NOT NULL,
    price_change_7d  NUMERIC(8, 4),
    vram_gb          NUMERIC(6, 2),
    price_per_gb     NUMERIC(10, 2),
    features_complete BOOLEAN    NOT NULL,
    model_name       TEXT        NOT NULL,
    model_version    INTEGER     NOT NULL,
    scored_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chipset, condition_group, snapshot_date)
);
