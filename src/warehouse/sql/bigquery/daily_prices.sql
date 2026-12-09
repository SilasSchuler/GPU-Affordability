SELECT chipset, condition_group, snapshot_date, brand, n_listings,
       median_price, p25_price, min_price, vram_gb,
       median_price_per_gb, days_since_llm_release
  FROM `{dataset}.staging_gpu_daily_prices`;
