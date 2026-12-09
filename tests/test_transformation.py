"""Guard logic of the transformation builds, run against an in-memory fake warehouse."""

from __future__ import annotations

from contextlib import nullcontext
from datetime import date

import pytest

from src.errors import TooFewRowsError
from src.transformation import gpu_deals, model_releases


class FakeTx:
    """Returns canned row counts per statement name, records nothing."""

    def __init__(self, counts: dict[str, int], total_valid: tuple[int, int] = (100, 100)):
        self.counts = counts
        self.total_valid = total_valid

    def execute(self, name, **params):
        return self.counts.get(name, 0)

    def fetch_one(self, name, **params):
        return self.total_valid


class FakeWarehouse:
    def __init__(self, tx: FakeTx):
        self.tx = tx

    def ensure(self, name):
        pass

    def transaction(self):
        return nullcontext(self.tx)


def test_load_returns_inserted_rows():
    """With 4% rejected rows (under the 5% limit) _load returns the inserted row count."""
    tx = FakeTx({"gpu_deals_insert": 96}, total_valid=(100, 96))
    assert gpu_deals._load(tx, date(2026, 1, 1), date(2026, 1, 1)) == 96


def test_load_raises_on_too_many_rejects():
    """With 10% rejected rows _load raises TooManyRejectsError before inserting."""
    tx = FakeTx({"gpu_deals_insert": 90}, total_valid=(100, 90))
    with pytest.raises(gpu_deals.TooManyRejectsError):
        gpu_deals._load(tx, date(2026, 1, 1), date(2026, 1, 1))


def test_gpu_deals_build_raises_on_too_few_rows():
    """A one-day build that loads fewer than min_rows raises TooFewRowsError."""
    tx = FakeTx({"model_releases_build": 5, "gpu_deals_insert": 10}, total_valid=(10, 10))
    with pytest.raises(TooFewRowsError, match="only 10 rows"):
        gpu_deals.build(FakeWarehouse(tx), date(2026, 1, 1), min_rows=1_000)


def test_model_releases_build_returns_count():
    """A release calendar build returns the number of rows it wrote."""
    tx = FakeTx({"model_releases_build": 5})
    assert model_releases.build(FakeWarehouse(tx)) == 5


def test_model_releases_build_raises_when_empty():
    """A release calendar build that writes 0 rows raises EmptyReleaseCalendarError."""
    tx = FakeTx({"model_releases_build": 0})
    with pytest.raises(model_releases.EmptyReleaseCalendarError):
        model_releases.build(FakeWarehouse(tx))
