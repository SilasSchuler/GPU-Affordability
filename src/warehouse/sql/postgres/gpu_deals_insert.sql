-- Valid rows, deduplicated, each linked to the latest model release on or before its day.
INSERT INTO staging.gpu_deals (
   title, brand, price, currency, condition, link, source,
   item_group_type, chipset, vram_gb, scraped_at,
   model_release_id, days_since_llm_release
)
SELECT DISTINCT
   v.title,
   v.brand,
   v.price_txt::NUMERIC(10,2),
   COALESCE(upper(v.currency), 'USD'),
   v.condition,
   v.link,
   v.source,
   v.item_group_type,
   v.chipset,
   CASE WHEN v.vram_txt ~ '^\d{1,4}(\.\d+)?$' THEN v.vram_txt::NUMERIC(6,2) END,
   v.snapshot_date,
   m.id,
   v.snapshot_date::date - m.release_date
FROM gpu_deals_src v
LEFT JOIN LATERAL (
   SELECT r.id, r.release_date
   FROM staging.model_releases r
   WHERE r.release_date <= v.snapshot_date::date
   ORDER BY r.release_date DESC, r.id DESC
   LIMIT 1
) m ON TRUE
WHERE v.is_valid;
