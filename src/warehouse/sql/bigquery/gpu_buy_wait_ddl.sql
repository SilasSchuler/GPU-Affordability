-- predict.py replaces one day per run by loading into the day's partition
-- (mart_gpu_buy_wait$YYYYMMDD). BigQuery has no CHECK constraint; predict.py
-- only ever writes 'Buy Now' or 'Wait' to advice.
CREATE TABLE IF NOT EXISTS `{dataset}.mart_gpu_buy_wait` (
    chipset           STRING    NOT NULL,
    condition_group   STRING    NOT NULL,
    snapshot_date     DATE      NOT NULL,
    advice            STRING    NOT NULL,
    wait_score        NUMERIC   NOT NULL,
    rank_in_day       INT64     NOT NULL,
    median_price      NUMERIC   NOT NULL,
    price_change_7d   NUMERIC,
    vram_gb           NUMERIC,
    price_per_gb      NUMERIC,
    features_complete BOOL      NOT NULL,
    model_name        STRING    NOT NULL,
    model_version     INT64     NOT NULL,
    scored_at         TIMESTAMP NOT NULL
)
PARTITION BY snapshot_date
CLUSTER BY chipset;
