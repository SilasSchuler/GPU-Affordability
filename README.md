# GPU Affordability
DENG Module Group Project

GPU prices keep rising, and buyers can't tell when to buy. We forecast it for small businesses and individuals: a table, updated daily, that ranks GPU types into **Buy Now** or **Wait**.

## Data

| Source | Access / format | Update | Volume | Main risks |
|---|---|---|---|---|
| GPU deals | [HardwareDealsCo/gpu-deals](https://github.com/HardwareDealsCo/gpu-deals): `current-gpu-deals.json` plus dated archive files; JSON array | daily | ~3.8k–4.5k listings/day; ~350 archived dates | upstream archive gaps, duplicate listings, changed price/VRAM formats, eBay listing churn |
| AI model releases | [Epoch AI notable models](https://epoch.ai/data/ai-models): direct CSV download (CC-BY, see [Attribution](#attribution)) | semi-static | 1,078 records in the bundled snapshot; 1,079 live at time of writing | no historical versions upstream, possible schema/date-format changes |

Fields used from the GPU JSON: `title`, `brand`, `price`, `currency`, `condition`, `link`, `source`, `itemGroupType`, `chipset`, `vram_gb`. Epoch fields used: `Model`, `Organization`, `Publication date`.

## Architecture

```mermaid
flowchart LR
    subgraph sources [Sources]
        GH["GPU deals<br/>(GitHub, daily JSON)"]
        EP["Epoch AI models<br/>(CSV download)"]
    end

    KE["Kestra<br/>5 scheduled flows"]

    subgraph raw [Raw layer, immutable]
        OBJ[("MinIO bucket 'raw'<br/>or GCS bucket (--gcs)")]
        PGRAW[("Postgres schema 'raw'<br/>JSONB rows + ingestion_log")]
    end

    subgraph staging [Postgres schema 'staging']
        STG[("model_releases")]
        STGD[("gpu_deals")]
        DAILY[("gpu_daily_prices")]
    end

    ML["MLflow<br/>gpu-buy-wait@champion"]
    MART[("mart.gpu_buy_wait")]
    BQ[("BigQuery copies<br/>(--gcs)")]

    GH --> KE
    EP --> KE
    KE --> OBJ
    KE --> PGRAW
    PGRAW --> STG
    PGRAW --> STGD
    STG -- "release lookup + FK" --> STGD
    STGD --> DAILY
    DAILY -- train --> ML
    ML -- predict --> MART
    DAILY --> MART
    STGD -.-> BQ
    DAILY -.-> BQ
    MART -.-> BQ
```

Changes since the [v0.1 pitch](images/architecture_v0.1.png):
- MinIO stands in for GCS during local runs. It speaks the same S3 API. The `--gcs` flag switches the raw files to the Terraform bucket.
- Postgres builds every table. With `--gcs`, each step copies its finished table to BigQuery.
- Kestra orchestrates the pipelines. Each flow task calls one CLI command from `src/`.
- The Epoch CSV comes from a stable download URL with a hash check. Nobody scrapes or exports it by hand.

## Project layout

```
src/
  ingestion/       epoch_models, gpu_deals: land source files and raw.* rows
  transformation/  model_releases, gpu_deals, gpu_daily_prices: build staging.*
  training/        features, models, train, predict: the Buy/Wait model and mart.gpu_buy_wait
  errors.py        named pipeline failures
tests/             unit tests for the pure code; no services needed
containers/        Dockerfiles, Postgres init SQL, Kestra config and flows
terraform/         GCP bucket, BigQuery dataset, pipeline service account
data/              bundled Epoch CSV, Docker volumes, optional data/GPU/ snapshots (git-ignored)
```

You run each pipeline step as `uv run python -m src.<package>.<module> ...`; the sections below list the commands.

## Setup

Prerequisites: Docker with Compose, `uv`, and free ports `5432`, `5001`, `8081`, `8085` and `9000`. Cloud runs need Terraform; see [Cloud infrastructure](#cloud-infrastructure-terraform).

```bash
uv sync                  # installs the dev group (pytest) too
cp .env-example .env     # fill every empty value; git ignores .env
docker compose up -d     # postgres, object storage, mlflow, pgadmin, kestra
uv run pytest            # unit tests, no running services needed
```

Compose refuses to start without `POSTGRES_PASSWORD`, `POSTGRES_DB`, `POSTGRES_USER`, `KESTRA_USER` and `KESTRA_PASSWORD`. Postgres runs `containers/postgres/init-db.sql` only when it creates the volume. To reset a broken environment, run `docker compose down -v` (this deletes all local data), then `docker compose up -d`.

## Cloud infrastructure (Terraform)

[`terraform/`](terraform/) creates the GCP resources. The bucket and dataset start empty; the pipelines fill them.

| File | Resources |
|---|---|
| `main.tf` | Bucket `<bucket_name>` (raw source files, replaces MinIO `raw`), BigQuery dataset `gpu_analytics` |
| `pipeline_iam.tf` | Service account `gpu-pipeline` for Kestra: Storage Object User on the bucket, BigQuery Data Editor on the dataset, BigQuery Job User on the project |
| `variables.tf` | Inputs `project_id`, `bucket_name`, `dataset_id`, `location`, `labels`, `pipeline_account_id` |
| `outputs.tf` | `bucket_name`, `dataset_id`, `pipeline_service_account` |

1. Install the Terraform CLI (>= 1.11.4) with the [official instructions](https://developer.hashicorp.com/terraform/install), e.g. `winget install Hashicorp.Terraform` or `brew install hashicorp/tap/terraform`.
2. In the GCP project under **APIs and Services**, enable Cloud Storage, BigQuery, Cloud Resource Manager and Identity and Access Management (IAM).
3. Create a Terraform service account with Storage Admin, BigQuery Admin, Service Account Admin and Project IAM Admin (the last two create `gpu-pipeline` and grant its roles). Keep its JSON key outside the repository.
4. Apply:

```bash
export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/deng/keys/terraform-gpu.json"   # bash
# $env:GOOGLE_APPLICATION_CREDENTIALS = "C:\path\to\terraform-gpu.json"             # PowerShell
cd terraform
cp terraform.tfvars.example terraform.tfvars   # fill in project_id and a globally unique bucket_name
terraform init
terraform plan                                 # fresh project: 6 to add
terraform apply
```

The pipelines run as `gpu-pipeline`, not as the Terraform account. Create its JSON key by hand so the private key stays out of the Terraform state: **IAM & Admin → Service Accounts → `gpu-pipeline` → Keys → Add key → JSON**, or `gcloud iam service-accounts keys create <path outside the repo>/gpu-pipeline.json --iam-account=$(terraform output -raw pipeline_service_account)`.

`terraform.tfstate` and `terraform.tfvars` stay local and out of git. `.terraform.lock.hcl` pins the provider version. `terraform destroy` removes every resource, including `gpu-pipeline` and its keys; empty the bucket first (`force_destroy = false`).

## Ingestion

The first GPU load is a **full backfill** of the upstream archive. Later runs load one date each. Each snapshot lands as untouched bytes in the object store and as JSONB rows in Postgres (schema `raw`). A rerun deletes and replaces that date only, so you never get duplicates. Ingestion validates a file before it stores it; a rejected file shows up as `failed` in `raw.ingestion_log`. Cleaning happens in the transformation step.

```bash
uv run python -m src.ingestion.epoch_models fetch                  # models CSV, skipped if unchanged
uv run python -m src.ingestion.gpu_deals backfill                  # all history from GitHub
uv run python -m src.ingestion.gpu_deals daily --date 2026-10-20   # one past day
uv run python -m src.ingestion.gpu_deals daily                     # today's deals
uv run python -m src.ingestion.gpu_deals verify                    # fail if today has < 1000 raw rows
```

| Command | Flags | Does |
|---|---|---|
| `epoch_models fetch` | `--date` (default today) | downloads the CSV and loads it if the sha256 changed |
| `epoch_models snapshot` | `--file`, `--date` | loads a local CSV (default: the bundled snapshot) |
| `gpu_deals daily` | `--date` (default today) | loads one snapshot. Past dates log as mode `backfill`. An upstream gap (HTTP 404) logs a warning and exits 0 |
| `gpu_deals verify` | `--date`, `--min-rows` | raises `TooFewRowsError` if the day has fewer raw rows |
| `gpu_deals backfill` | `--start` (default 2025-09-19), `--end` (default today), `--force` | loads every date in the range that Postgres or the target store lacks; `--force` reloads loaded dates |
| `gpu_deals seed` | `--limit` | loads pre-downloaded files from `data/GPU/` (git-ignored; use `backfill` unless you downloaded them) |

Network and HTTP errors exit non-zero, and Kestra retries the task (3 attempts, 5 minutes apart). `--min-rows` defaults to `MIN_EXPECTED_ROWS` from `.env` (1000) here and in `transformation.gpu_deals build`.

To run a command inside docker without local Python: `docker compose --profile ingest run --rm ingestion src.ingestion.gpu_deals daily`.

## Cloud runs (`--gcs`)

Every step takes `--gcs`. Without it nothing leaves the local stack. With it, ingestion writes the raw file to the Terraform bucket under the same key as in MinIO (`gs://<bucket>/gpu-deals/date=.../GPU-....json`), and the later steps copy their finished Postgres table to BigQuery. Each copy replaces the whole BigQuery table, so reruns never duplicate rows.

| Step | `--gcs` also writes | Partition / cluster |
|---|---|---|
| `ingestion.*` | raw file to `gs://<bucket>/...` instead of MinIO | |
| `transformation.model_releases build` | `gpu_analytics.staging_model_releases` | none (~650 rows) |
| `transformation.gpu_deals build` | `staging_model_releases` and `staging_gpu_deals` | `scraped_at` / `chipset`, `condition` |
| `transformation.gpu_daily_prices build` | `staging_gpu_daily_prices` | `snapshot_date` / `chipset`, `condition_group` |
| `training.train` | `gs://<bucket>/training/date=.../summary.json`, `model_comparison.csv` | |
| `training.predict` | `mart_gpu_buy_wait` | `snapshot_date` / `chipset` |

Set these in `.env` first:

| `.env` | Value |
|---|---|
| `GCS_BUCKET` | `terraform output -raw bucket_name` |
| `BQ_DATASET` | `gpu_analytics` (default) |
| `GOOGLE_APPLICATION_CREDENTIALS` | path to the `gpu-pipeline` key (host runs) |
| `GCP_KEY_BASE64` | the same key on one line, for Kestra: `[Convert]::ToBase64String([IO.File]::ReadAllBytes("<path>\gpu-pipeline.json"))` (PowerShell) or `base64 -w0 <path>/gpu-pipeline.json` |

## Transformation

The Buy/Wait model needs two things the raw JSONB can't give it: a clean release calendar, and a typed per-listing table with price per GB and the days since the latest model release.

1. `staging.model_releases` (id, model_name, organization, release_date >= 2020, built_at) comes from the latest load in `raw.epoch_models`. The build casts the date, drops dates it can't parse, deduplicates on (model_name, release_date) and upserts, so IDs stay stable. It deletes releases the latest load no longer lists; deals linked to them get `model_release_id = NULL` until the next full `gpu_deals build` relinks them.
2. `staging.gpu_deals` (typed listing fields, price_per_gb, scraped_at, model_release_id, days_since_llm_release) comes from `raw.gpu_deals`. The build casts values, rejects rows without title, link, source or a numeric price, collapses exact duplicate listings, computes price per GB and links each deal to the latest release on or before its snapshot date. It aborts if more than 5 % of the raw rows fail validation or if fewer than `--min-rows` rows come out (`--min-rows 0` turns the check off). Either way the build rolls back and `staging.gpu_deals` stays as it was.

**Grain:** one row per (`model_name`, `release_date`) in `staging.model_releases`; one row per distinct listing per snapshot date in `staging.gpu_deals`.

```bash
uv run python -m src.transformation.model_releases build
uv run python -m src.transformation.gpu_deals build                    # full history, rebuilds model_releases first
uv run python -m src.transformation.gpu_deals build --date 2026-10-20  # one day
```

## Training (Buy/Wait model)

**Question the model answers:** for one GPU type (chipset + new/used), is the typical price in ~14 days at least 5 % lower than today? Yes = **Wait**, no = **Buy Now**.

1. `staging.gpu_daily_prices` (grain: one row per `chipset`, `condition_group`, `snapshot_date`) comes from `staging.gpu_deals`. eBay listings come and go daily, so the model works on a price series per GPU type. The build normalises chipset casing (`Rx 580` = `RX 580`), maps conditions to `new` / `used` (drops "for parts"), keeps USD prices between 20 and 20,000, takes the **median** price (robust to outlier listings) and keeps groups with ≥ 3 listings that day.
2. `src/training/features.py` builds past-only features per series: price returns over 3/7/14/30 days, position in the 30-day range, volatility, listing counts, VRAM, price per GB, market-wide 7/14-day movement, days since the last AI model release and the number of releases in the last 30/90 days. **Label:** median price on days t+12..t+16 vs median price on days t-2..t; a drop of ≥ 5 % = Wait. Smoothing both ends keeps one noisy day from flipping the label.
3. `src/training/train.py` splits by **date**: train | 16-day gap | validation | 16-day gap | test (20 % each for validation and test). The gaps match the label horizon, so no future price leaks into an earlier split.

**Model comparison** (each candidate outputs a "Wait score"; training tunes the threshold for F1 on validation):

| Candidate | Type | Why it's in the comparison |
|---|---|---|
| `baseline_momentum` | rule | "prices that fell last week keep falling"; the model must beat this |
| `logistic_regression` | classification | simple, explainable reference |
| `random_forest` | classification | non-linear, robust to noise |
| `lightgbm_classifier` | classification | the originally planned model |
| `lightgbm_regressor` | **regression** on the 14-day return | tests whether predicting the price change beats predicting the class |

The best validation **PR-AUC** wins (PR-AUC because only ~20 % of days are Wait). Training refits it on train + validation and scores it once on the test period. **Quality gate:** test PR-AUC must beat both the Wait base rate and the momentum baseline. Training then refits the winner on all labelled data and registers it in MLflow as `gpu-buy-wait`; only a version that passes the gate gets the alias `champion`. A failed gate exits with code 2, so the Kestra task shows red.

```bash
uv run python -m src.transformation.gpu_daily_prices build
uv run python -m src.training.train              # logs to MLflow (localhost:5001)
uv run python -m src.training.train --no-mlflow  # dry run, prints the comparison only
```

Results on the full history (2025-09-19 to 2026-11-20, 132 series, 32k labelled rows):

| Model | Val PR-AUC | Val ROC-AUC |
|---|---|---|
| logistic_regression | 0.401 | 0.704 |
| random_forest | 0.395 | 0.728 |
| lightgbm_classifier | 0.385 | 0.706 |
| lightgbm_regressor | 0.378 | 0.671 |
| baseline_momentum | 0.182 | 0.417 |

Test (2026-08-07 to 2026-10-08) for the selected logistic regression: PR-AUC 0.370 vs a base rate of 0.184, ROC-AUC 0.731. The momentum baseline scores *below* random (ROC-AUC 0.39): short-term eBay price drops tend to bounce back. The four learned models sit within 0.02 PR-AUC of each other; with ~14 months of history the simple model matches LightGBM.

In MLflow (http://localhost:5001), experiment `gpu-buy-wait` holds one parent run `train-compare` per training, one child run per candidate, and `report/` artifacts (`model_comparison.csv`, `summary.json`, `feature_importance.csv`). Each registered model version carries the decision threshold and score type as tags.

## Buy/Wait ranking (serving)

`mart.gpu_buy_wait` is the final data product: the daily table that tells a buyer, per GPU type, **Buy Now** or **Wait**.

**Grain:** one row per (`chipset`, `condition_group`, `snapshot_date`).

| Column | Meaning |
|---|---|
| `advice` | `Buy Now` or `Wait` (Wait score ≥ the threshold tuned in training) |
| `wait_score` | model score; higher = price more likely to drop ≥ 5 % within ~14 days |
| `rank_in_day` | 1 = strongest Buy Now signal of that day |
| `median_price`, `price_change_7d`, `vram_gb`, `price_per_gb` | context for the buyer |
| `features_complete` | false when 7/14/30-day price history is missing (upstream archive gaps); treat that advice as low confidence |
| `model_name`, `model_version` | the MLflow `champion` that produced the row |

`src/training/predict.py` loads `models:/gpu-buy-wait@champion`, builds the same past-only features as training and replaces the rows of the scored date. It refuses to score if the champion was trained on a different feature list.

```bash
uv run python -m src.training.predict                    # latest date in staging.gpu_daily_prices
uv run python -m src.training.predict --date 2026-10-21  # rescore one day
```

```sql
SELECT rank_in_day, chipset, condition_group, advice, wait_score, median_price
FROM mart.gpu_buy_wait
WHERE snapshot_date = (SELECT max(snapshot_date) FROM mart.gpu_buy_wait)
ORDER BY rank_in_day;
```

## Kestra

Open the UI at [http://localhost:8081](http://localhost:8081) (`KESTRA_PORT`) and log in with `KESTRA_USER` and `KESTRA_PASSWORD` from `.env`. Kestra loads the flows from `containers/kestra/flows/` into the namespace `gpu` when it starts.

- On Windows, Docker Desktop doesn't pass file changes through to the container: run `docker compose restart kestra` after editing a flow.
- Name flow files `main_<namespace>_<flow id>.yaml` (e.g. `main_gpu_gpu_deals_daily.yaml`). Kestra's file sync reads the part before the first `_` as the tenant, and the UI and API show only tenant `main`.
- Each task starts a container from the `gpu-ingestion:local` image, which Kestra won't pull. Build it before the first run and after every change under `src/` or to `pyproject.toml`, or the flows run the old code: `docker compose --profile ingest build ingestion`.
- Each flow has a `gcs` input, **on by default**, so scheduled runs write to GCS and BigQuery (see [Cloud runs](#cloud-runs---gcs)). Untick it in the **Execute** dialog for a local-only run. Restart Kestra (`docker compose up -d kestra`) after changing the cloud values in `.env`. Kestra reads `GCP_KEY_BASE64` as the secret `GCP_KEY` and hands it to the task containers as `GCP_KEY_JSON`; the key file never enters a container.

| Flow | Schedule (UTC) | Does |
|---|---|---|
| `epoch_models_daily` | daily, 05:00 | fetches the Epoch CSV and rebuilds `staging.model_releases` |
| `gpu_deals_daily` | daily, 06:00 | loads the day's snapshot, checks it has at least 1,000 rows, and transforms that day into `staging.gpu_deals` |
| `buy_wait_daily` | daily, 07:00 | rebuilds `staging.gpu_daily_prices`, scores the day with the `champion` model and replaces its rows in `mart.gpu_buy_wait` |
| `gpu_deals_relink_weekly` | Sunday, 08:00 | rebuilds all of `staging.gpu_deals`, so older deals link to releases Epoch added after their load |
| `training_weekly` | Monday, 08:00 | rebuilds `staging.gpu_daily_prices`, trains and compares the models, registers the best in MLflow (`champion` only if it passes the quality gate) |

The deal transform links each listing to a release, so `epoch_models_daily` must finish before `gpu_deals_daily` starts; the schedules leave one hour between them. On a fresh setup, execute `epoch_models_daily` by hand first, then `gpu_deals_daily` with `backfill` on. Full rebuilds of `staging.gpu_deals` time out after one hour. Each flow queues a second execution until the first one ends. If Kestra was down at a scheduled time, it runs the last missed execution when it starts again.

To run `gpu_deals_daily` by hand, open the flow and click **Execute**. The inputs pick the mode:

| Inputs | Loads | Transforms |
|---|---|---|
| none | today | that day, after the 1,000-row check |
| `date` | that day | that day, after the 1,000-row check |
| `date` + `end_date` | every missing date in the span, inclusive | full rebuild |
| `backfill` | every missing date since 2025-09-19; ignores `date` and `end_date` | full rebuild |
| `force` | with a span or `backfill`: also reloads dates already in `raw.gpu_deals` | full rebuild |

A span or backfill skips upstream gaps and has no per-day check; the `--min-rows` check of the full rebuild guards staging instead. A single-day run replaces its date anyway, so it ignores `force`.

## Verify

Run these queries against the compose Postgres (use the user and database from your `.env`):

```bash
docker compose exec -T postgres psql -U sharedUser -d gpu <<'SQL'
SELECT count(*), count(DISTINCT snapshot_date) FROM raw.gpu_deals;
SELECT count(*) FROM staging.model_releases;
SELECT source, mode, status, rows_loaded FROM raw.ingestion_log ORDER BY id DESC LIMIT 10;
SELECT count(*), count(model_release_id) FROM staging.gpu_deals;
SQL
```

Expected after the **full backfill** (a single daily run loads one date, ~3.8k raw rows):
- `raw.gpu_deals`: about 1.3M rows across 350+ dates (the upstream archive has 352 dates at time of writing, with gaps).
- `staging.model_releases`: at least 628 rows (628 from the bundled CSV, 629 from the live CSV at time of writing).
- `raw.ingestion_log`: `success` rows for both sources.
- `staging.gpu_deals`: both counts > 0. They match when every deal has a prior release, which holds for the 2025+ data.

To list the MinIO buckets from the host:

```bash
uv run python -c "from src.common.storage import get_client; print(sorted(b['Name'] for b in get_client().list_buckets()['Buckets']))"
```

## Known limitations

- Epoch AI publishes the current CSV without history. `epoch_models fetch --date` with an old date downloads today's CSV and stores it under that date, so use it for the latest snapshot only. You can backfill the dated GPU archive.
- For today, `gpu_deals daily` falls back to `current-gpu-deals.json` until the dated archive file exists. A later `daily --date` or `backfill --force` for that date replaces the snapshot with the archive version.
- `staging.gpu_deals` collapses exact duplicate listings within a snapshot (on 2026-10-25, 3,805 raw rows became 2,349 staging rows). Bundle listings ("set of two cards") skew `price_per_gb`, because `vram_gb` counts one card.
- The label looks 12 to 16 days ahead, so the newest ~12 days of each series have no label and stay out of training. With ~14 months of history, seasonal effects (e.g. Black Friday) appear at most once.
- The upstream archive has no files from 2026-10-22 to 2026-11-19. The model scores the days after such a gap without 7/14/30-day price history (`features_complete = false`), so their advice is weaker.
- eBay medians are noisy for rare GPUs. GPU types with fewer than 45 observed days stay out of training and scoring.
- MLflow hands clients direct MinIO links for model downloads, and `objectstorage:9000` doesn't resolve on the host. To work around it, `predict` defaults `MLFLOW_ENABLE_PROXY_MULTIPART_DOWNLOAD` to `false` and downloads through the MLflow server.
- Postgres builds every table, even with `--gcs`, and the BigQuery copies replace whole tables (`staging_gpu_deals`, ~840k rows, takes about 30 s). Kestra runs in the local docker stack.

## Servers

| Server | Inside docker network | From your laptop |
|---|---|---|
| Postgres | postgres:5432 | localhost:5432 |
| MinIO | objectstorage:9000 | localhost:9000 |
| pgAdmin | pgadmin:80 | localhost:8085 (`PGADMIN_PORT`) |
| Kestra UI | kestra:8080 | localhost:8081 (`KESTRA_PORT`, login from `.env`) |
| MLflow | mlflow:5001 | localhost:5001 |

pgAdmin connection: host `postgres`, port `5432`, user `sharedUser`, password from `.env`.

## Attribution

Epoch AI licenses the model data as CC-BY. Cite *Epoch AI, 'Data on AI Models', epoch.ai/data/ai-models*.

## Initial Plan

#### W7 Midterm
- Ingestion pipeline (4); local storage/schema (2); Docker/reproducible environment (3); README for peer reproducibility; oral defence (both team members).

Silas: local storage (S3), Docker environment, MLflow.
Natalie: ingestion.
Shared: reproducibility, README.

#### W14
- Terraform/cloud infrastructure (3); cloud ingestion (3); transformation and warehouse design (3); orchestration, reliability and data quality (2); documentation, security and reproducibility (2); peer review; oral defence.

Silas: transformation and warehouse design, cloud ingestion.
Natalie: Terraform/cloud infrastructure, orchestration, reliability and data quality.
Shared: documentation, security and reproducibility.

Optional: compare classification with a prognosis model predicting the next day.
