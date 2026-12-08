-- TRUNCATE is not allowed inside a transaction.
DELETE FROM `{dataset}.staging_gpu_daily_prices` WHERE TRUE;
