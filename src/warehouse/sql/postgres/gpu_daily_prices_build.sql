-- One robust price per chipset, condition group and day: USD only, plausible
-- prices only, "for parts" listings dropped, medians against outliers.
INSERT INTO staging.gpu_daily_prices (
    chipset, condition_group, snapshot_date, brand, n_listings,
    median_price, p25_price, min_price, vram_gb, median_price_per_gb,
    days_since_llm_release
)
WITH deals AS (
    SELECT
        upper(btrim(chipset)) AS chipset,
        CASE
            WHEN condition = 'New' THEN 'new'
            WHEN condition IN ('Used', 'Open box', 'Certified refurbished') THEN 'used'
        END AS condition_group,
        scraped_at::date AS snapshot_date,
        brand,
        price,
        vram_gb,
        price_per_gb,
        days_since_llm_release
    FROM staging.gpu_deals
    WHERE chipset IS NOT NULL
      AND currency = 'USD'
      AND price BETWEEN %(min_price)s AND %(max_price)s
)
SELECT
    chipset,
    condition_group,
    snapshot_date,
    mode() WITHIN GROUP (ORDER BY brand),
    count(*),
    percentile_cont(0.5)  WITHIN GROUP (ORDER BY price),
    percentile_cont(0.25) WITHIN GROUP (ORDER BY price),
    min(price),
    percentile_cont(0.5)  WITHIN GROUP (ORDER BY vram_gb),
    percentile_cont(0.5)  WITHIN GROUP (ORDER BY price_per_gb),
    max(days_since_llm_release)
FROM deals
WHERE condition_group IS NOT NULL
GROUP BY chipset, condition_group, snapshot_date
HAVING count(*) >= %(min_listings)s;
