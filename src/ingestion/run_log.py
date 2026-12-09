"""Record each ingestion run in the warehouse's run log.

The log is raw.ingestion_log in Postgres, or `<dataset>.raw_ingestion_log`
in BigQuery with --gcs (see src/warehouse/).
"""

from __future__ import annotations

import traceback
from datetime import date
from types import TracebackType

from ..warehouse import Warehouse


class IngestionRun:
    """Context manager that logs one run as 'running', then 'success' or 'failed'.

    Usage:
        with IngestionRun(wh, source="gpu_deals", mode="daily", snapshot_date=d) as run:
            ... do the work ...
            run.rows_loaded = n
            run.message = "optional note"
    On exception the run is marked 'failed' with the traceback as message.
    """

    def __init__(
        self,
        wh: Warehouse,
        source: str,
        mode: str,
        snapshot_date: date | None = None,
    ) -> None:
        self.wh = wh
        self.source = source
        self.mode = mode
        self.snapshot_date = snapshot_date
        self.rows_loaded: int | None = None
        self.message: str | None = None
        self._run_id: str | None = None

    def __enter__(self) -> "IngestionRun":
        self._run_id = self.wh.start_run(self.source, self.mode, self.snapshot_date)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        status = "success" if exc_type is None else "failed"
        message = self.message
        if exc_val is not None:
            message = "".join(
                traceback.format_exception(exc_type, exc_val, exc_tb)
            )[-4000:]
        self.wh.finish_run(self._run_id, status, self.rows_loaded, message)
        return False  # never swallow exceptions
