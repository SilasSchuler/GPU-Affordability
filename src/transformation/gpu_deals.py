"""GPU deals -> staging.gpu_deals.

Justification: the Buy/Wait use case needs queryable deal rows with a
release context. The raw layer stores 45-field JSONB payloads; this table
selects the fields used for analysis, computes price per GB, and links each
deal to the latest AI model release on or before its snapshot date.

Operations: select+rename, cast strings to typed columns, validate rows,
deduplicate exact duplicate listings, compute price per GB, and join the
release calendar.

Validation: a row is rejected (not loaded) when title, link, source or price
is missing, or when price is not a plain number after stripping "$", "," and
spaces. A bad currency code rejects the row; a missing currency becomes USD.
A bad vram_gb becomes NULL (the deal is kept). If more than MAX_REJECT_SHARE
of the raw rows are rejected, the build raises and rolls back.

Rerunnable: delete + insert for the full history or for one snapshot date,
in one transaction. Raw stays intact.
SQL: src/warehouse/sql/<postgres|bigquery>/gpu_deals_*.sql. With --gcs the
table is built in BigQuery from the GPU NDJSON files in GCS.

CLI: python -m src.transformation.gpu_deals build [--date YYYY-MM-DD]
[--min-rows N]. Without --date the full history is rebuilt. The build fails
and rolls back when fewer than --min-rows rows are loaded (0 disables it).
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

from ..errors import TooFewRowsError
from ..ingestion.config import MIN_EXPECTED_ROWS
from ..warehouse import Tx, Warehouse, get_warehouse
from .model_releases import build as build_model_releases

TARGET = "staging.gpu_deals"
MAX_REJECT_SHARE = 0.05


class TooManyRejectsError(ValueError):
    """More than MAX_REJECT_SHARE of the raw rows failed validation."""


def _load(tx: Tx, start: date, end: date) -> int:
    """Validate, guard against mass rejection, insert. Returns inserted rows."""
    tx.execute("gpu_deals_stage", start=start, end=end)
    total, valid = tx.fetch_one("gpu_deals_count")
    rejected = total - valid
    print(f"gpu_deals: {rejected} of {total} raw rows rejected as invalid")
    if total and rejected / total > MAX_REJECT_SHARE:
        raise TooManyRejectsError(
            f"{rejected} of {total} raw rows invalid "
            f"(> {MAX_REJECT_SHARE:.0%}); build aborted, staging unchanged"
        )
    return tx.execute("gpu_deals_insert")


def build_history(wh: Warehouse, min_rows: int | None = None) -> int:
    """Rebuild staging.gpu_deals from every raw snapshot."""
    build_model_releases(wh)
    wh.ensure("gpu_deals_ddl")
    with wh.transaction() as tx:
        tx.execute("gpu_deals_delete_all")
        count = _load(tx, date.min, date.max)
        # check before commit so the rollback keeps the old staging rows
        if min_rows is not None and count < min_rows:
            raise TooFewRowsError("transform staging.gpu_deals", count, min_rows)
    return count


def build(wh: Warehouse, day: date, min_rows: int | None = None) -> int:
    """Rebuild the staging.gpu_deals rows of one snapshot day."""
    build_model_releases(wh)
    wh.ensure("gpu_deals_ddl")
    with wh.transaction() as tx:
        tx.execute("gpu_deals_delete_day", day=day)
        count = _load(tx, day, day)
        # check before commit so the rollback keeps the old staging rows
        if min_rows is not None and count < min_rows:
            raise TooFewRowsError("transform staging.gpu_deals", count, min_rows, day)
    return count


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m src.transformation.gpu_deals")
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="rebuild staging.gpu_deals from raw")
    b.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="snapshot date YYYY-MM-DD to rebuild; omit for a full-history rebuild",
    )
    b.add_argument(
        "--min-rows",
        type=int,
        default=MIN_EXPECTED_ROWS,
        help=f"fail and roll back if fewer rows are loaded (default {MIN_EXPECTED_ROWS}; 0 disables)",
    )
    b.add_argument("--gcs", action="store_true",
                   help="build in BigQuery from the raw files in GCS instead of Postgres")
    args = parser.parse_args()
    min_rows = args.min_rows if args.min_rows > 0 else None
    wh = get_warehouse(gcs=args.gcs)
    if args.date is None:
        count = build_history(wh, min_rows)
        print(f"gpu_deals: built {count} rows -> {TARGET}")
    else:
        count = build(wh, args.date, min_rows)
        print(f"gpu_deals: built {count} rows for {args.date} -> {TARGET}")


if __name__ == "__main__":
    sys.exit(main())
