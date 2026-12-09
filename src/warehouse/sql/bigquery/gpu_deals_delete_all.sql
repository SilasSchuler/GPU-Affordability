-- TRUNCATE is not allowed inside a transaction.
DELETE FROM `{dataset}.staging_gpu_deals` WHERE TRUE;
