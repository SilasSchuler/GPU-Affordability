-- Raw rows in scope as text, each flagged valid or not. Dropped at commit.
-- Validation: title, link, source and a plain-number price are required; a
-- currency, when present, must be three letters.
CREATE TEMP TABLE gpu_deals_src ON COMMIT DROP AS
WITH src AS (
    SELECT d.snapshot_date,
           NULLIF(btrim(d.payload ->> 'title'), '')    AS title,
           d.payload ->> 'brand'                       AS brand,
           regexp_replace(d.payload ->> 'price', '[$,[:space:]]', '', 'g') AS price_txt,
           NULLIF(btrim(d.payload ->> 'currency'), '') AS currency,
           d.payload ->> 'condition'                   AS condition,
           NULLIF(btrim(d.payload ->> 'link'), '')     AS link,
           NULLIF(btrim(d.payload ->> 'source'), '')   AS source,
           d.payload ->> 'itemGroupType'               AS item_group_type,
           d.payload ->> 'chipset'                     AS chipset,
           NULLIF(btrim(d.payload ->> 'vram_gb'), '')  AS vram_txt
      FROM raw.gpu_deals d
     WHERE d.snapshot_date BETWEEN %(start)s AND %(end)s
)
SELECT src.*,
       COALESCE(title IS NOT NULL
                AND link IS NOT NULL
                AND source IS NOT NULL
                AND price_txt ~ '^\d{1,8}(\.\d+)?$'
                AND (currency IS NULL OR currency ~ '^[A-Za-z]{3}$'), false) AS is_valid
  FROM src;
