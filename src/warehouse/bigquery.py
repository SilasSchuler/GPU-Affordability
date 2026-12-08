"""BigQuery backend, used with `--gcs`: builds every table from the GCS bucket.

Raw rows never pass through Postgres. Ingestion writes one NDJSON file per day
to GCS (src/ingestion/ndjson.py), and the external tables `raw_gpu_deals` and
`raw_epoch_models` (sql/bigquery/raw.sql) read those files at query time.
Staging and mart tables are native, partitioned BigQuery tables; the README
section "BigQuery partitioning" explains each choice.

Statements live in sql/bigquery/ and use `@name` parameters. `{dataset}` and
`{bucket}` in a file are filled in before it runs. Table `schema.table` maps to
`<dataset>.schema_table`, the names the old Postgres copy used.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any

import pandas as pd
from google.cloud import bigquery

from ..ingestion.config import SETTINGS
from ..ingestion.ndjson import NDJSON_ROOT, ndjson_days, ndjson_key, to_ndjson
from ..ingestion.storage import GcsStore, MissingSettingError, google_client_args
from .base import Tx, Warehouse, read_sql

DIALECT = "bigquery"

# source -> (GCS prefix, hive partition column, external table)
RAW_SOURCES = {
    "gpu_deals": ("gpu-deals", "snapshot_date", "raw_gpu_deals"),
    "epoch_models": ("epoch-ai", "load_date", "raw_epoch_models"),
}

# BigQuery reads the files at query time; nothing is copied. The `column=value`
# folder of each file becomes the partition column, so a filter on it opens
# only the matching day's file.
EXTERNAL_TABLE_DDL = """
CREATE EXTERNAL TABLE IF NOT EXISTS `{dataset}.{table}` (
    source_file STRING,
    payload     STRING
)
WITH PARTITION COLUMNS ({column} DATE)
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://{bucket}/{root}/{prefix}/*'],
    hive_partition_uri_prefix = 'gs://{bucket}/{root}/{prefix}'
)
"""

PARAM_TYPES: tuple[tuple[type, str], ...] = (
    # bool before int: bool is a subclass of int
    (bool, "BOOL"),
    (int, "INT64"),
    (float, "FLOAT64"),
    (str, "STRING"),
    (datetime, "TIMESTAMP"),
    (date, "DATE"),
)


def query_parameters(params: dict[str, Any]) -> list[bigquery.ScalarQueryParameter]:
    """Typed BigQuery parameters. None has no type here, so it raises TypeError."""
    out = []
    for name, value in params.items():
        bq_type = next((t for py, t in PARAM_TYPES if isinstance(value, py)), None)
        if bq_type is None:
            raise TypeError(f"no BigQuery type for parameter {name}={value!r}")
        out.append(bigquery.ScalarQueryParameter(name, bq_type, value))
    return out


def json_ready(row: dict) -> dict:
    """Dates and timestamps as ISO strings, which load_table_from_json accepts."""
    return {k: v.isoformat() if isinstance(v, (date, datetime)) else v for k, v in row.items()}


class BigQueryTx(Tx):
    def __init__(self, wh: BigQueryWarehouse, session_id: str) -> None:
        self._wh = wh
        self._session = [bigquery.ConnectionProperty("session_id", session_id)]

    def _run(self, name: str, params: dict[str, Any]) -> bigquery.QueryJob:
        return self._wh.run_sql(self._wh.sql(name), params, connection_properties=self._session)

    def execute(self, name: str, **params: Any) -> int:
        return self._run(name, params).num_dml_affected_rows or 0

    def fetch_one(self, name: str, **params: Any) -> tuple:
        row = next(iter(self._run(name, params).result()))
        return tuple(row.values())


class BigQueryWarehouse(Warehouse):
    def __init__(self) -> None:
        if not SETTINGS.gcs_bucket:
            raise MissingSettingError("GCS_BUCKET", "set it to `terraform output -raw bucket_name`")
        self.client = bigquery.Client(**google_client_args())
        self.dataset = f"{self.client.project}.{SETTINGS.bq_dataset}"
        # A session starts with BEGIN TRANSACTION, which names no table, so
        # BigQuery can't infer the region and would pick US. Every job runs in
        # the dataset's own region instead.
        self.location = self.client.get_dataset(self.dataset).location
        self.store = GcsStore()
        self._external_ready: set[str] = set()

    def sql(self, name: str) -> str:
        return (
            read_sql(DIALECT, name)
            .replace("{dataset}", self.dataset)
            .replace("{bucket}", SETTINGS.gcs_bucket)
        )

    def table(self, name: str) -> str:
        """`schema.table` -> `project.dataset.schema_table`."""
        return f"{self.dataset}.{name.replace('.', '_')}"

    def run_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        typed_params: list[bigquery.ScalarQueryParameter] | None = None,
        **config: Any,
    ) -> bigquery.QueryJob:
        """Run `sql` and wait for it."""
        job_config = bigquery.QueryJobConfig(
            query_parameters=typed_params or query_parameters(params or {}), **config
        )
        job = self.client.query(sql, job_config=job_config, location=self.location)
        job.result()
        return job

    def _ensure_external(self, source: str) -> None:
        """Create the external table of `source`. Needs at least one of its files in GCS."""
        if source in self._external_ready:
            return
        prefix, column, table = RAW_SOURCES[source]
        self.run_sql(EXTERNAL_TABLE_DDL.format(
            dataset=self.dataset, table=table, column=column,
            bucket=SETTINGS.gcs_bucket, root=NDJSON_ROOT, prefix=prefix,
        ))
        self._external_ready.add(source)

    # ------------------------------------------------------------ statements
    def ensure(self, name: str) -> None:
        # Outside any transaction: BigQuery refuses CREATE TABLE inside one.
        self.run_sql(self.sql(name))
        if name == "raw":
            # A source without files gets its table from land_raw, after its first upload.
            for source in RAW_SOURCES:
                if self.raw_days(source):
                    self._ensure_external(source)

    @contextmanager
    def transaction(self) -> Iterator[Tx]:
        begin = self.run_sql("BEGIN TRANSACTION", create_session=True)
        session_id = begin.session_info.session_id
        tx = BigQueryTx(self, session_id)
        session = [bigquery.ConnectionProperty("session_id", session_id)]
        try:
            yield tx
            self.run_sql("COMMIT TRANSACTION", connection_properties=session)
        except BaseException:
            # A failed statement has already rolled the transaction back, and
            # a second ROLLBACK would raise and hide the original error.
            try:
                self.run_sql("ROLLBACK TRANSACTION", connection_properties=session)
            except Exception:
                pass
            raise
        finally:
            try:
                self.run_sql("CALL BQ.ABORT_SESSION()", connection_properties=session)
            except Exception:
                pass  # sessions also expire on their own after 24 hours

    def query(self, name: str, **params: Any) -> pd.DataFrame:
        # The Storage Read API would need an extra role on the pipeline
        # account; the tables here are small enough for the REST download.
        return self.run_sql(self.sql(name), params).to_dataframe(create_bqstorage_client=False)

    def replace_day(self, table: str, day: date, rows: list[dict]) -> None:
        target = self.table(table)
        job_config = bigquery.LoadJobConfig(
            schema=self.client.get_table(target).schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        # Writing to the `$YYYYMMDD` partition replaces that one day atomically.
        self.client.load_table_from_json(
            [json_ready(r) for r in rows],
            f"{target}${day:%Y%m%d}",
            job_config=job_config,
            location=self.location,
        ).result()

    # -------------------------------------------------------------- raw data
    def land_raw(self, source: str, day: date, source_file: str, records: list[dict]) -> None:
        prefix, column, _ = RAW_SOURCES[source]
        self.store.upload_bytes(ndjson_key(prefix, column, day), to_ndjson(records, source_file))
        self._ensure_external(source)

    def raw_days(self, source: str) -> set[date]:
        prefix, column, _ = RAW_SOURCES[source]
        return ndjson_days(self.store.keys(f"{NDJSON_ROOT}/{prefix}/"), prefix, column)

    def raw_row_count(self, source: str, day: date) -> int:
        _, column, table = RAW_SOURCES[source]
        job = self.run_sql(
            f"SELECT COUNT(*) FROM `{self.dataset}.{table}` WHERE {column} = @day", {"day": day}
        )
        return next(iter(job.result()))[0]

    # ----------------------------------------------------------- bookkeeping
    def start_run(self, source: str, mode: str, day: date | None) -> str:
        run_id = uuid.uuid4().hex
        self.run_sql(
            f"""
            INSERT INTO `{self.dataset}.raw_ingestion_log`
                   (id, source, mode, snapshot_date, started_at, status)
            VALUES (@id, @source, @mode, @day, CURRENT_TIMESTAMP(), 'running')
            """,
            typed_params=[
                bigquery.ScalarQueryParameter("id", "STRING", run_id),
                bigquery.ScalarQueryParameter("source", "STRING", source),
                bigquery.ScalarQueryParameter("mode", "STRING", mode),
                bigquery.ScalarQueryParameter("day", "DATE", day),
            ],
        )
        return run_id

    def finish_run(
        self, run_id: str, status: str, rows_loaded: int | None, message: str | None
    ) -> None:
        self.run_sql(
            f"""
            UPDATE `{self.dataset}.raw_ingestion_log`
               SET finished_at = CURRENT_TIMESTAMP(), status = @status,
                   rows_loaded = @rows, message = @message
             WHERE id = @id
            """,
            typed_params=[
                bigquery.ScalarQueryParameter("id", "STRING", run_id),
                bigquery.ScalarQueryParameter("status", "STRING", status),
                bigquery.ScalarQueryParameter("rows", "INT64", rows_loaded),
                bigquery.ScalarQueryParameter("message", "STRING", message),
            ],
        )

    def get_source_hash(self, source: str) -> str | None:
        job = self.run_sql(
            f"SELECT content_hash FROM `{self.dataset}.raw_source_versions` WHERE source = @source",
            {"source": source},
        )
        row = next(iter(job.result()), None)
        return row[0] if row else None

    def set_source_hash(self, source: str, content_hash: str) -> None:
        self.run_sql(
            f"""
            MERGE `{self.dataset}.raw_source_versions` t
            USING (SELECT @source AS source, @hash AS content_hash) s
               ON t.source = s.source
            WHEN MATCHED THEN
              UPDATE SET content_hash = s.content_hash, updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN
              INSERT (source, content_hash, updated_at)
              VALUES (s.source, s.content_hash, CURRENT_TIMESTAMP())
            """,
            {"source": source, "hash": content_hash},
        )

    def latest_hash_before(self, prefix: str, key: str) -> tuple[str, str] | None:
        job = self.run_sql(
            f"""
            SELECT source, content_hash FROM `{self.dataset}.raw_source_versions`
             WHERE STARTS_WITH(source, @prefix) AND source < @key
             ORDER BY source DESC LIMIT 1
            """,
            {"prefix": prefix, "key": key},
        )
        row = next(iter(job.result()), None)
        return (row[0], row[1]) if row else None
