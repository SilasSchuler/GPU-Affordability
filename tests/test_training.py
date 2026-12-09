"""Feature building, time split and metrics of the Buy/Wait model, on synthetic frames."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from src.training.features import LABEL, MIN_OBSERVED_DAYS, NUMERIC_FEATURES, build_features
from src.training.models import Candidate
from src.training.train import GAP_DAYS, evaluate, time_split, tune_threshold

START = pd.Timestamp("2026-01-01")


def daily_prices(chipset: str, prices: list[float]) -> pd.DataFrame:
    """One (chipset, 'used') series in the shape load_daily_prices returns."""
    n = len(prices)
    return pd.DataFrame({
        "chipset": chipset,
        "condition_group": "used",
        "snapshot_date": pd.date_range(START, periods=n, freq="D"),
        "brand": "NVIDIA",
        "median_price": prices,
        "p25_price": [p * 0.9 for p in prices],
        "min_price": [p * 0.8 for p in prices],
        "vram_gb": 8.0,
        "median_price_per_gb": [p / 8 for p in prices],
        "days_since_llm_release": 10.0,
        "n_listings": 20.0,
    })


@pytest.fixture
def features() -> pd.DataFrame:
    df = pd.concat([
        daily_prices("FALLING", [1000 * 0.99**i for i in range(60)]),
        daily_prices("FLAT", [500.0] * 60),
        daily_prices("SHORT", [300.0] * (MIN_OBSERVED_DAYS - 1)),
    ], ignore_index=True)
    releases = pd.Series(pd.to_datetime(["2025-12-20", "2026-01-15"]))
    return build_features(df=df, releases=releases)


# -------------------------------------------------------------- features
def test_build_features_has_every_feature(features):
    """The feature frame contains every column the models train on."""
    assert set(NUMERIC_FEATURES) <= set(features.columns)


def test_build_features_drops_short_series(features):
    """A series with fewer than MIN_OBSERVED_DAYS days is left out."""
    assert set(features["chipset"]) == {"FALLING", "FLAT"}


def test_build_features_labels(features):
    """A falling price is labelled Wait (1), a flat one Buy (0); the newest days stay unlabelled."""
    falling = features[features["chipset"] == "FALLING"]
    flat = features[features["chipset"] == "FLAT"]
    # from day 4 on the label window holds all five future days (t+12..t+16)
    assert falling[LABEL].iloc[5] == 1.0
    assert flat[LABEL].iloc[5] == 0.0
    # the future price of the most recent days is unknown yet
    assert falling[LABEL].iloc[-1:].isna().all()


# ----------------------------------------------------------------- split
def labelled_frame(labels) -> pd.DataFrame:
    return pd.DataFrame({
        "snapshot_date": pd.date_range(START, periods=len(labels), freq="D"),
        LABEL: labels,
    })


def test_time_split_keeps_order_and_gaps():
    """Train, validation and test follow each other in time with a gap longer than GAP_DAYS."""
    train, val, test = time_split(labelled_frame([i % 2 for i in range(200)]))
    gap = pd.Timedelta(days=GAP_DAYS)
    assert train["snapshot_date"].max() + gap < val["snapshot_date"].min()
    assert val["snapshot_date"].max() + gap < test["snapshot_date"].min()


def test_time_split_rejects_single_class():
    """A split that holds only one label class raises RuntimeError."""
    with pytest.raises(RuntimeError, match="one class"):
        time_split(labelled_frame([0] * 200))


# --------------------------------------------------------------- metrics
def test_perfect_score_gives_perfect_metrics():
    """A score that separates the classes perfectly gives PR-AUC and F1 of 1.0."""
    y = np.array([0] * 10 + [1] * 10)
    score = np.linspace(0, 1, 20)
    ret = np.where(y == 1, -0.1, 0.05)
    metrics = evaluate(y, ret, score, tune_threshold(y, score))
    assert metrics["pr_auc"] == 1.0
    assert metrics["f1"] == 1.0
    assert metrics["avg_return_when_wait"] == -0.1


def test_baseline_scores_negative_momentum():
    """The momentum baseline scores -ret_7d and treats a missing ret_7d as 0."""
    X = pd.DataFrame({"ret_7d": [0.1, np.nan, -0.2]})
    np.testing.assert_allclose(Candidate("b", "baseline").score(X), [-0.1, 0.0, 0.2])
