"""Release calendar -> staging.model_releases.

Justification: the pitch defines a release calendar (model_name,
organization, release_date) as input to the Buy/Wait forecast — the raw
table (45 JSONB fields) can't serve that directly.

Operations: select+rename, cast the date string to DATE, drop unparseable
dates, deduplicate, and apply the business rule release_date >= 2020
(the filter that used to be applied manually in the Epoch web UI).

Rerunnable: UPSERT from the latest raw version. Raw stays intact.
SQL: src/warehouse/sql/<postgres|bigquery>/model_releases_*.sql. With --gcs
the table is built in BigQuery from the Epoch NDJSON files in GCS.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

from ..warehouse import Warehouse, get_warehouse

TARGET = "staging.model_releases"
MIN_RELEASE_DATE = date(2020, 1, 1)


class EmptyReleaseCalendarError(ValueError):
    """The latest raw Epoch load produced no release rows."""


def build(wh: Warehouse) -> int:
    """Rebuild staging.model_releases from the latest raw version."""
    wh.ensure("model_releases_ddl")
    with wh.transaction() as tx:
        count = tx.execute("model_releases_build", min_release_date=MIN_RELEASE_DATE)
        if count == 0:
            # raise before commit: nothing changes, caller sees the failure
            raise EmptyReleaseCalendarError(
                "model_releases: 0 rows from the latest raw epoch_models load "
                "(table empty, or every row filtered out)"
            )
    return count


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m src.transformation.model_releases")
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="rebuild staging.model_releases from raw")
    b.add_argument("--gcs", action="store_true",
                   help="build in BigQuery from the raw files in GCS instead of Postgres")
    args = parser.parse_args()
    count = build(get_warehouse(gcs=args.gcs))
    print(f"model_releases: built {count} rows -> {TARGET}")


if __name__ == "__main__":
    sys.exit(main())
