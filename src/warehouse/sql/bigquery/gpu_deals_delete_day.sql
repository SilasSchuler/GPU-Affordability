DELETE FROM `{dataset}.staging_gpu_deals` WHERE DATE(scraped_at) = @day;
