"""Copy a finished Postgres table to BigQuery (`--gcs` on transform and predict).

Postgres stays the place where tables are built. With `--gcs`, the step then
replaces the whole BigQuery copy in one load job (WRITE_TRUNCATE), so a rerun
never duplicates rows. `staging.gpu_deals` becomes `<BQ_DATASET>.staging_gpu_deals`.
"""

from __future__ import annotations

import pandas as pd

from .config import SETTINGS
from .db import get_conn
from .storage import google_client_args

PG_NUMERIC = 1700  # type OID of Postgres NUMERIC


def bq_table(pg_table: str) -> str:
    """BigQuery table ID for a Postgres `schema.table`."""
    return f"{SETTINGS.bq_dataset}.{pg_table.replace('.', '_')}"


def copy_to_bigquery(
    pg_table: str,
    partition_field: str | None = None,
    clustering: list[str] | None = None,
) -> int:
    """Replace the BigQuery copy of `pg_table`. Returns the row count."""
    # Imported here so local runs don't load the Google client.
    from google.cloud import bigquery

    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {pg_table}")
            df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            numeric = [c.name for c in cur.description if c.type_code == PG_NUMERIC]
    finally:
        conn.close()
    # A NUMERIC column that is all NULL (e.g. price_change_7d after an upstream
    # gap) would otherwise load as STRING, and its type would change between runs.
    df[numeric] = df[numeric].astype("float64")

    config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=(bigquery.TimePartitioning(field=partition_field) if partition_field else None        ),
        clustering_fields=clustering,
    )
    client = bigquery.Client(**google_client_args())
    client.load_table_from_dataframe(df, bq_table(pg_table), job_config=config).result()
    print(f"copied {len(df)} rows {pg_table} -> {bq_table(pg_table)}")
    return len(df)
