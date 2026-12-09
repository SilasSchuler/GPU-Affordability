"""Table backend contract: Postgres for local runs, BigQuery for `--gcs` runs.

Callers name statements, never a backend. `wh.query("daily_prices")` runs
sql/postgres/daily_prices.sql or sql/bigquery/daily_prices.sql, whichever
backend `get_warehouse()` built (see src/warehouse/__init__.py). Each backend
owns its SQL dialect, so a new statement needs one file in each folder, under
the same name.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from datetime import date
from functools import cache
from pathlib import Path
from typing import Any

import pandas as pd

SQL_DIR = Path(__file__).parent / "sql"


@cache
def read_sql(dialect: str, name: str) -> str:
    return (SQL_DIR / dialect / f"{name}.sql").read_text(encoding="utf-8")


class Tx(ABC):
    """Statements inside one transaction: all of them commit, or none."""

    @abstractmethod
    def execute(self, name: str, **params: Any) -> int:
        """Run a statement. Returns the rows it inserted, updated or deleted."""

    @abstractmethod
    def fetch_one(self, name: str, **params: Any) -> tuple:
        """Run a query and return its first row."""


class Warehouse(ABC):
    """Raw rows, staging and mart tables, and the ingestion run log."""

    # ------------------------------------------------------------ statements
    @abstractmethod
    def ensure(self, name: str) -> None:
        """Run the DDL file `name` (CREATE ... IF NOT EXISTS). Safe to repeat."""

    @abstractmethod
    def transaction(self) -> AbstractContextManager[Tx]:
        """Commit when the block ends, roll back when it raises."""

    @abstractmethod
    def query(self, name: str, **params: Any) -> pd.DataFrame:
        """Run a read-only query and return every row."""

    @abstractmethod
    def replace_day(self, table: str, day: date, rows: list[dict]) -> None:
        """Replace the rows of `table` (`schema.table`) whose snapshot_date is `day`."""

    # -------------------------------------------------------------- raw data
    @abstractmethod
    def land_raw(self, source: str, day: date, source_file: str, records: list[dict]) -> None:
        """Replace the raw rows of `source` ("gpu_deals" or "epoch_models") for `day`."""

    @abstractmethod
    def raw_days(self, source: str) -> set[date]:
        """Days that have raw rows for `source`."""

    @abstractmethod
    def raw_row_count(self, source: str, day: date) -> int:
        """Raw rows of `source` for `day`."""

    # ----------------------------------------------------------- bookkeeping
    @abstractmethod
    def start_run(self, source: str, mode: str, day: date | None) -> str:
        """Log a run as 'running'. Returns its id for `finish_run`."""

    @abstractmethod
    def finish_run(
        self, run_id: str, status: str, rows_loaded: int | None, message: str | None
    ) -> None:
        """Set the final status of a run started with `start_run`."""

    @abstractmethod
    def get_source_hash(self, source: str) -> str | None:
        """Content hash stored for `source`, or None."""

    @abstractmethod
    def set_source_hash(self, source: str, content_hash: str) -> None:
        """Store the content hash for `source`, replacing any earlier one."""

    @abstractmethod
    def latest_hash_before(self, prefix: str, key: str) -> tuple[str, str] | None:
        """(source, hash) of the greatest source starting with `prefix` and below `key`."""
