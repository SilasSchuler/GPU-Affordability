-- Upsert the release calendar from the latest Epoch load (business rule: released 2020 or later).
INSERT INTO staging.model_releases (model_name, organization, release_date)
SELECT DISTINCT ON (payload->>'Model', (payload->>'Publication date')::date)
       payload->>'Model',
       payload->>'Organization',
       (payload->>'Publication date')::date
  FROM raw.epoch_models
 WHERE load_date = (SELECT max(load_date) FROM raw.epoch_models)
   AND payload->>'Model' IS NOT NULL
   AND payload->>'Publication date' ~ '^\d{4}-\d{2}-\d{2}$'
   AND (payload->>'Publication date')::date >= %(min_release_date)s
 ORDER BY payload->>'Model', (payload->>'Publication date')::date,
          payload->>'Organization'
ON CONFLICT (model_name, release_date)
DO UPDATE SET organization = EXCLUDED.organization,
              built_at = now();
