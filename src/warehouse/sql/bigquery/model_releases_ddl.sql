-- ~650 rows, read whole by every join, so neither partitioned nor clustered.
-- BigQuery has no sequences: id is a fingerprint of the natural key
-- (model_name, release_date), stable across rebuilds.
CREATE TABLE IF NOT EXISTS `{dataset}.staging_model_releases` (
    id           INT64     NOT NULL,
    model_name   STRING    NOT NULL,
    organization STRING,
    release_date DATE      NOT NULL,
    built_at     TIMESTAMP NOT NULL
);
