"""Score the champion model -> mart.gpu_buy_wait (the daily Buy Now / Wait table).

Loads `models:/gpu-buy-wait@champion` from MLflow, builds the same past-only
features as training, scores one snapshot date and writes one row per GPU
type with the advice, the Wait score and today's price.

Grain: one row per (chipset, condition_group, snapshot_date).
Rerunnable: replaces the scored date's rows in one step (Postgres DELETE +
INSERT in one transaction; BigQuery a WRITE_TRUNCATE load into the day's
partition). With --gcs, features come from and the ranking goes to BigQuery.

Usage:
    uv run python -m src.training.predict                    # latest date
    uv run python -m src.training.predict --date 2026-11-18
    uv run python -m src.training.predict --gcs              # read and write BigQuery
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, date, datetime

import numpy as np
import pandas as pd

from ..warehouse import Warehouse, get_warehouse
from .features import NUMERIC_FEATURES, build_features
from .train import REGISTERED_MODEL

# Download artifacts through the MLflow server: the direct MinIO links it
# would hand out point at objectstorage:9000, which the host can't resolve.
os.environ.setdefault("MLFLOW_ENABLE_PROXY_MULTIPART_DOWNLOAD", "false")

TARGET = "mart.gpu_buy_wait"
ALIAS = "champion"


def load_champion():
    """Return (sklearn estimator, version tags, version number)."""
    import mlflow
    import mlflow.sklearn
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    mv = MlflowClient().get_model_version_by_alias(REGISTERED_MODEL, ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{REGISTERED_MODEL}@{ALIAS}")
    return model, mv.tags, int(mv.version)


def score(model, kind: str, X: pd.DataFrame) -> np.ndarray:
    """Same convention as training: higher = more likely Wait."""
    if kind == "classifier":
        return model.predict_proba(X)[:, 1]
    return -model.predict(X)


def _rounded(v, digits: int) -> float | None:
    """Round like the Postgres NUMERIC(p, digits) column, so both backends store the same value."""
    return None if pd.isna(v) else round(float(v), digits)


def run(wh: Warehouse, day: date | None = None) -> int:
    model, tags, version = load_champion()
    features = tags.get("features", "").split(",")
    if features != NUMERIC_FEATURES:
        raise RuntimeError("champion was trained on a different feature list — retrain first")
    threshold = float(tags["threshold"])

    feats = build_features(wh=wh)
    day = day or feats["snapshot_date"].max().date()
    today = feats[feats["snapshot_date"] == pd.Timestamp(day)].copy()
    if today.empty:
        raise RuntimeError(f"no GPU prices for {day} in staging.gpu_daily_prices")

    today["wait_score"] = score(model, tags["kind"], today[NUMERIC_FEATURES])
    today["advice"] = np.where(today["wait_score"] >= threshold, "Wait", "Buy Now")
    # price history gaps (e.g. missing upstream archive days) leave the return
    # features empty; the advice then rests on fewer signals, so flag it
    today["features_complete"] = today[["ret_7d", "ret_14d", "ret_30d"]].notna().all(axis=1)
    # rank 1 = strongest "Buy Now" signal of the day
    today["rank_in_day"] = today["wait_score"].rank(method="first").astype(int)

    scored_at = datetime.now(UTC)
    rows = [
        {
            "chipset": r.chipset,
            "condition_group": r.condition_group,
            "snapshot_date": day,
            "advice": r.advice,
            "wait_score": _rounded(r.wait_score, 4),
            "rank_in_day": int(r.rank_in_day),
            "median_price": _rounded(r.price_now, 2),
            "price_change_7d": _rounded(r.ret_7d, 4),
            "vram_gb": _rounded(r.vram_gb, 2),
            "price_per_gb": _rounded(r.price_per_gb, 2),
            "features_complete": bool(r.features_complete),
            "model_name": tags.get("model_name", "?"),
            "model_version": version,
            "scored_at": scored_at,
        }
        for r in today.itertuples()
    ]
    wh.ensure("gpu_buy_wait_ddl")
    wh.replace_day(TARGET, day, rows)

    n_wait = int((today["advice"] == "Wait").sum())
    n_incomplete = int((~today["features_complete"]).sum())
    if n_incomplete:
        print(f"WARNING {day}: {n_incomplete}/{len(rows)} GPU types lack 7/14/30-day price "
              "history (gaps in the upstream archive) -> features_complete = false")
    print(f"{day}: scored {len(rows)} GPU types with {REGISTERED_MODEL} v{version} "
          f"({len(rows) - n_wait} Buy Now, {n_wait} Wait) -> {TARGET}")
    return len(rows)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--date", type=date.fromisoformat, default=None,
                   help="snapshot date to score (default: latest in staging.gpu_daily_prices)")
    p.add_argument("--gcs", action="store_true",
                   help=f"read features from and write {TARGET} to BigQuery instead of Postgres")
    args = p.parse_args()
    run(get_warehouse(gcs=args.gcs), args.date)


if __name__ == "__main__":
    sys.exit(main())
