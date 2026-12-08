-- Valid rows, deduplicated, each linked to the latest model release on or before its day.
-- BigQuery has no LATERAL join: latest_release finds the release once per distinct
-- day (~450 days x ~650 releases) instead of once per deal.
INSERT INTO `{dataset}.staging_gpu_deals` (
    title, brand, price, currency, condition, link, source,
    item_group_type, chipset, vram_gb, price_per_gb, scraped_at,
    model_release_id, days_since_llm_release
)
WITH deals AS (
    SELECT DISTINCT
           title,
           brand,
           ROUND(CAST(price_txt AS NUMERIC), 2)                  AS price,
           COALESCE(UPPER(currency), 'USD')                      AS currency,
           condition,
           link,
           source,
           item_group_type,
           chipset,
           IF(REGEXP_CONTAINS(vram_txt, r'^\d{1,4}(\.\d+)?$'),
              ROUND(CAST(vram_txt AS NUMERIC), 2), NULL)         AS vram_gb,
           snapshot_date
      FROM gpu_deals_src
     WHERE is_valid
), latest_release AS (
    SELECT d.snapshot_date,
           ARRAY_AGG(STRUCT(r.id, r.release_date)
                     ORDER BY r.release_date DESC, r.id DESC LIMIT 1)[OFFSET(0)] AS latest
      FROM (SELECT DISTINCT snapshot_date FROM deals) d
      JOIN `{dataset}.staging_model_releases` r
        ON r.release_date <= d.snapshot_date
     GROUP BY d.snapshot_date
)
SELECT deals.title,
       deals.brand,
       deals.price,
       deals.currency,
       deals.condition,
       deals.link,
       deals.source,
       deals.item_group_type,
       deals.chipset,
       deals.vram_gb,
       ROUND(deals.price / NULLIF(deals.vram_gb, 0), 2),
       TIMESTAMP(deals.snapshot_date),
       lr.latest.id,
       DATE_DIFF(deals.snapshot_date, lr.latest.release_date, DAY)
  FROM deals
  LEFT JOIN latest_release lr USING (snapshot_date);
