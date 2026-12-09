-- Partitioned by day: a daily build deletes and inserts one partition.
-- Clustered on the columns gpu_daily_prices groups and filters by.
-- price_per_gb is computed in gpu_deals_insert.sql (BigQuery has no generated columns).
CREATE TABLE IF NOT EXISTS `{dataset}.staging_gpu_deals` (
    title                  STRING    NOT NULL,
    brand                  STRING,
    price                  NUMERIC   NOT NULL,
    currency               STRING    NOT NULL,
    condition              STRING,
    link                   STRING    NOT NULL,
    source                 STRING    NOT NULL,
    item_group_type        STRING,
    chipset                STRING,
    vram_gb                NUMERIC,
    price_per_gb           NUMERIC,
    scraped_at             TIMESTAMP NOT NULL,
    model_release_id       INT64,
    days_since_llm_release INT64
)
PARTITION BY DATE(scraped_at)
CLUSTER BY chipset, condition;
