DELETE FROM staging.gpu_deals WHERE scraped_at::date = %(day)s;
