-- One robust price per chipset, condition group and day: USD only, plausible
-- prices only, "for parts" listings dropped, medians against outliers.
-- BigQuery's PERCENTILE_CONT is a window function only, so the percentiles are
-- computed per row and collapsed with ANY_VALUE. Postgres interpolates in double
-- precision and rounds into NUMERIC(10, 2); interpolating NUMERIC directly put
-- ~5 % of the medians one cent off at half-cent values, so this does the same:
-- FLOAT64 percentile, then CAST to NUMERIC and ROUND(.., 2).
INSERT INTO `{dataset}.staging_gpu_daily_prices` (
    chipset, condition_group, snapshot_date, brand, n_listings,
    median_price, p25_price, min_price, vram_gb, median_price_per_gb,
    days_since_llm_release, built_at
)
WITH deals AS (
    SELECT UPPER(TRIM(chipset, ' ')) AS chipset,
           CASE
               WHEN condition = 'New' THEN 'new'
               WHEN condition IN ('Used', 'Open box', 'Certified refurbished') THEN 'used'
           END AS condition_group,
           DATE(scraped_at) AS snapshot_date,
           brand,
           price,
           vram_gb,
           price_per_gb,
           days_since_llm_release
      FROM `{dataset}.staging_gpu_deals`
     WHERE chipset IS NOT NULL
       AND currency = 'USD'
       AND price BETWEEN @min_price AND @max_price
), grouped AS (
    SELECT *,
           PERCENTILE_CONT(CAST(price AS FLOAT64), 0.5)        OVER w AS median_price,
           PERCENTILE_CONT(CAST(price AS FLOAT64), 0.25)       OVER w AS p25_price,
           PERCENTILE_CONT(CAST(vram_gb AS FLOAT64), 0.5)      OVER w AS median_vram_gb,
           PERCENTILE_CONT(CAST(price_per_gb AS FLOAT64), 0.5) OVER w AS median_price_per_gb
      FROM deals
     WHERE condition_group IS NOT NULL
    WINDOW w AS (PARTITION BY chipset, condition_group, snapshot_date)
), brand_counts AS (
    SELECT chipset, condition_group, snapshot_date, brand, COUNT(*) AS n
      FROM deals
     WHERE condition_group IS NOT NULL AND brand IS NOT NULL
     GROUP BY chipset, condition_group, snapshot_date, brand
), top_brand AS (
    -- Postgres mode() WITHIN GROUP (ORDER BY brand): most frequent, ties to the first brand.
    SELECT chipset, condition_group, snapshot_date,
           ARRAY_AGG(brand ORDER BY n DESC, brand LIMIT 1)[OFFSET(0)] AS brand
      FROM brand_counts
     GROUP BY chipset, condition_group, snapshot_date
)
SELECT g.chipset,
       g.condition_group,
       g.snapshot_date,
       ANY_VALUE(tb.brand)                         AS brand,
       COUNT(*)                                    AS n_listings,
       ROUND(CAST(ANY_VALUE(g.median_price) AS NUMERIC), 2)        AS median_price,
       ROUND(CAST(ANY_VALUE(g.p25_price) AS NUMERIC), 2)           AS p25_price,
       MIN(g.price)                                AS min_price,
       ROUND(CAST(ANY_VALUE(g.median_vram_gb) AS NUMERIC), 2)      AS vram_gb,
       ROUND(CAST(ANY_VALUE(g.median_price_per_gb) AS NUMERIC), 2) AS median_price_per_gb,
       MAX(g.days_since_llm_release)               AS days_since_llm_release,
       CURRENT_TIMESTAMP()                         AS built_at
  FROM grouped g
  LEFT JOIN top_brand tb
    ON tb.chipset = g.chipset
   AND tb.condition_group = g.condition_group
   AND tb.snapshot_date = g.snapshot_date
 GROUP BY g.chipset, g.condition_group, g.snapshot_date
HAVING COUNT(*) >= @min_listings;
