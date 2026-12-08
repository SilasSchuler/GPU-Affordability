"""Postgres backend: the local docker stack, used when `--gcs` is off.

Statements live in sql/postgres/ and use psycopg2 `%(name)s` parameters.
Every method opens its own connection, so one step never holds a connection
across network calls (GitHub, MinIO, MLflow).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extensions import connection, cursor
from psycopg2.extras import Json, execute_values

from ..ingestion.config import SETTINGS
from .base import Tx, Warehouse, read_sql

DIALECT = "postgres"

# Advisory lock ids. Two flows that create the same schema at once would
# otherwise race on CREATE ... IF NOT EXISTS and one of them would fail.
RAW_SCHEMA_LOCK = 8_001_001
STAGING_SCHEMA_LOCK = 8_001_002

# source -> (table, date column, file-name column)
RAW_TABLES = {
    "gpu_deals": ("raw.gpu_deals", "snapshot_date", "source_file"),
    "epoch_models": ("raw.epoch_models", "load_date", "source"),
}


def get_conn() -> connection:
    conn = psycopg2.connect(
        host=SETTINGS.postgres_host,
        port=SETTINGS.postgres_port,
        dbname=SETTINGS.postgres_db,
        user=SETTINGS.postgres_user,
        password=SETTINGS.postgres_password,
    )
    conn.autocommit = False
    return conn


@contextmanager
def _connect() -> Iterator[connection]:
    conn = get_conn()
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


class PostgresTx(Tx):
    def __init__(self, cur: cursor) -> None:
        self._cur = cur

    def execute(self, name: str, **params: Any) -> int:
        self._cur.execute(read_sql(DIALECT, name), params or None)
        return self._cur.rowcount

    def fetch_one(self, name: str, **params: Any) -> tuple:
        self._cur.execute(read_sql(DIALECT, name), params or None)
        return self._cur.fetchone()


class PostgresWarehouse(Warehouse):
    def ensure(self, name: str) -> None:
        lock = RAW_SCHEMA_LOCK if name == "raw" else STAGING_SCHEMA_LOCK
        with _connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (lock,))
            cur.execute(read_sql(DIALECT, name))

    @contextmanager
    def transaction(self) -> Iterator[Tx]:
        with _connect() as conn, conn.cursor() as cur:
            yield PostgresTx(cur)

    def query(self, name: str, **params: Any) -> pd.DataFrame:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(read_sql(DIALECT, name), params or None)
            cols = [c.name for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)

    def replace_day(self, table: str, day: date, rows: list[dict]) -> None:
        cols = list(rows[0]) if rows else []
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(f"DELETE FROM {table} WHERE snapshot_date = %s", (day,))
            if rows:
                execute_values(
                    cur,
                    f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s",
                    [tuple(r[c] for c in cols) for r in rows],
                )

    # -------------------------------------------------------------- raw data
    def land_raw(self, source: str, day: date, source_file: str, records: list[dict]) -> None:
        table, day_col, file_col = RAW_TABLES[source]
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(f"DELETE FROM {table} WHERE {day_col} = %s", (day,))
            execute_values(
                cur,
                f"INSERT INTO {table} ({day_col}, {file_col}, payload) VALUES %s",
                [(day, source_file, Json(r)) for r in records],
                page_size=1000,
            )

    def raw_days(self, source: str) -> set[date]:
        table, day_col, _ = RAW_TABLES[source]
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(f"SELECT DISTINCT {day_col} FROM {table}")
            return {r[0] for r in cur.fetchall()}

    def raw_row_count(self, source: str, day: date) -> int:
        table, day_col, _ = RAW_TABLES[source]
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {table} WHERE {day_col} = %s", (day,))
            return cur.fetchone()[0]

    # ----------------------------------------------------------- bookkeeping
    def start_run(self, source: str, mode: str, day: date | None) -> str:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw.ingestion_log (source, mode, snapshot_date, status)
                VALUES (%s, %s, %s, 'running')
                RETURNING id
                """,
                (source, mode, day),
            )
            return str(cur.fetchone()[0])

    def finish_run(
        self, run_id: str, status: str, rows_loaded: int | None, message: str | None
    ) -> None:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE raw.ingestion_log
                   SET finished_at = now(), status = %s, rows_loaded = %s, message = %s
                 WHERE id = %s
                """,
                (status, rows_loaded, message, int(run_id)),
            )

    def get_source_hash(self, source: str) -> str | None:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT content_hash FROM raw.source_versions WHERE source = %s", (source,)
            )
            row = cur.fetchone()
        return row[0] if row else None

    def set_source_hash(self, source: str, content_hash: str) -> None:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw.source_versions (source, content_hash, updated_at)
                VALUES (%s, %s, now())
                ON CONFLICT (source)
                DO UPDATE SET content_hash = EXCLUDED.content_hash,
                              updated_at   = EXCLUDED.updated_at
                """,
                (source, content_hash),
            )

    def latest_hash_before(self, prefix: str, key: str) -> tuple[str, str] | None:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT source, content_hash FROM raw.source_versions
                 WHERE source LIKE %s AND source < %s
                 ORDER BY source DESC LIMIT 1
                """,
                (f"{prefix}%", key),
            )
            row = cur.fetchone()
        return (row[0], row[1]) if row else None
