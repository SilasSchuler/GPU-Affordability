"""Table backends. `get_warehouse()` is the only place that picks one."""

from __future__ import annotations

from .base import Tx, Warehouse

__all__ = ["Tx", "Warehouse", "get_warehouse"]


def get_warehouse(gcs: bool = False) -> Warehouse:
    """Postgres unless `gcs` is set; the local docker stack stays the default."""
    # Imported here so a local run never loads the Google client, and a cloud
    # run never needs psycopg2 to connect anywhere.
    if gcs:
        from .bigquery import BigQueryWarehouse

        return BigQueryWarehouse()
    from .postgres import PostgresWarehouse

    return PostgresWarehouse()
