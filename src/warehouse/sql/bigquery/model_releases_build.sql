-- Upsert the release calendar from the latest Epoch load (business rule: released 2020 or later).
MERGE `{dataset}.staging_model_releases` t
USING (
    SELECT FARM_FINGERPRINT(CONCAT(model_name, '|', CAST(release_date AS STRING))) AS id,
           model_name, organization, release_date
      FROM (
        SELECT JSON_VALUE(payload, '$.Model')                AS model_name,
               JSON_VALUE(payload, '$.Organization')         AS organization,
               JSON_VALUE(payload, '$."Publication date"')   AS release_txt,
               SAFE_CAST(JSON_VALUE(payload, '$."Publication date"') AS DATE) AS release_date
          FROM `{dataset}.raw_epoch_models`
         WHERE load_date = (SELECT MAX(load_date) FROM `{dataset}.raw_epoch_models`)
      )
     WHERE model_name IS NOT NULL
       AND REGEXP_CONTAINS(release_txt, r'^\d{4}-\d{2}-\d{2}$')
       AND release_date >= @min_release_date
    -- Postgres DISTINCT ON keeps the first organization in ascending order, NULL last.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY model_name, release_date
        ORDER BY organization IS NULL, organization
    ) = 1
) s
ON t.model_name = s.model_name AND t.release_date = s.release_date
WHEN MATCHED THEN
    UPDATE SET organization = s.organization, built_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (id, model_name, organization, release_date, built_at)
    VALUES (s.id, s.model_name, s.organization, s.release_date, CURRENT_TIMESTAMP());
