-- Partitioned by day and clustered by series, matching how features.py and
-- dashboards read it: whole chipset/condition series over a date range.
CREATE TABLE IF NOT EXISTS `{dataset}.staging_gpu_daily_prices` (
    chipset                STRING    NOT NULL,
    condition_group        STRING    NOT NULL,
    snapshot_date          DATE      NOT NULL,
    brand                  STRING,
    n_listings             INT64     NOT NULL,
    median_price           NUMERIC   NOT NULL,
    p25_price              NUMERIC   NOT NULL,
    min_price              NUMERIC   NOT NULL,
    vram_gb                NUMERIC,
    median_price_per_gb    NUMERIC,
    days_since_llm_release INT64,
    built_at               TIMESTAMP NOT NULL
)
PARTITION BY snapshot_date
CLUSTER BY chipset, condition_group;
