"""Environment-driven configuration.

Works in both run modes:
- host (`uv run ...`): loads .env from the repo root, services reached via
  the localhost port mappings (127.0.0.1:5432 / 127.0.0.1:9000).
- container (`docker compose run ingestion ...`): compose injects the env
  vars; services reached via the docker network names.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = REPO_ROOT / "data"
GPU_DATA_DIR = DATA_DIR / "GPU"
EPOCH_CSV = DATA_DIR / "epoch_ai_models_release" / "Epoch Database - Notable Models.csv"

load_dotenv(REPO_ROOT / ".env")

RAW_BUCKET = "raw"

GPU_REPO_RAW = "https://raw.githubusercontent.com/HardwareDealsCo/gpu-deals/main"

# Epoch AI publishes direct CSV downloads (CC-BY, see README for citation).
EPOCH_CSV_URL = "https://epoch.ai/data/notable_ai_models.csv"

# Default for every --min-rows check (raw verify, day transform, full relink).
# A normal day has ~3.8k raw rows; below 1000 points to a broken upstream file.
MIN_EXPECTED_ROWS = int(os.getenv("MIN_EXPECTED_ROWS", "1000"))


@dataclass(frozen=True)
class Settings:
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "gpu")
    postgres_user: str = os.getenv("POSTGRES_USER", "sharedUser")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "")

    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_admin: str = os.getenv("MINIO_ADMIN", "minioadmin")
    minio_secret: str = os.getenv("MINIO_SECRET", "")

    # Only read with --gcs
    gcs_bucket: str = os.getenv("GCS_BUCKET", "")
    bq_dataset: str = os.getenv("BQ_DATASET", "gpu_analytics")
    # Content of the gpu-pipeline key. Kestra passes it this way because its
    # task containers can't see a key file on the host.
    gcp_key_json: str = os.getenv("GCP_KEY_JSON", "")


SETTINGS = Settings()
