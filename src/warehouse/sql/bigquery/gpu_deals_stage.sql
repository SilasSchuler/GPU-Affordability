-- Raw rows in scope as text, each flagged valid or not. Lives until the session ends.
-- Validation: title, link, source and a plain-number price are required; a
-- currency, when present, must be three letters. TRIM(x, ' ') matches Postgres
-- btrim, which strips spaces only.
CREATE TEMP TABLE gpu_deals_src AS
WITH src AS (
    SELECT snapshot_date,
           NULLIF(TRIM(JSON_VALUE(payload, '$.title'), ' '), '')    AS title,
           JSON_VALUE(payload, '$.brand')                           AS brand,
           REGEXP_REPLACE(JSON_VALUE(payload, '$.price'), r'[$,[:space:]]', '') AS price_txt,
           NULLIF(TRIM(JSON_VALUE(payload, '$.currency'), ' '), '') AS currency,
           JSON_VALUE(payload, '$.condition')                       AS condition,
           NULLIF(TRIM(JSON_VALUE(payload, '$.link'), ' '), '')     AS link,
           NULLIF(TRIM(JSON_VALUE(payload, '$.source'), ' '), '')   AS source,
           JSON_VALUE(payload, '$.itemGroupType')                   AS item_group_type,
           JSON_VALUE(payload, '$.chipset')                         AS chipset,
           NULLIF(TRIM(JSON_VALUE(payload, '$.vram_gb'), ' '), '')  AS vram_txt
      FROM `{dataset}.raw_gpu_deals`
     WHERE snapshot_date BETWEEN @start AND @end
)
SELECT src.*,
       COALESCE(title IS NOT NULL
                AND link IS NOT NULL
                AND source IS NOT NULL
                AND REGEXP_CONTAINS(price_txt, r'^\d{1,8}(\.\d+)?$')
                AND (currency IS NULL OR REGEXP_CONTAINS(currency, r'^[A-Za-z]{3}$')),
                FALSE) AS is_valid
  FROM src;
