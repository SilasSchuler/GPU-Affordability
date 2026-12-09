"""GPU deals ingestion (source: HardwareDealsCo/gpu-deals on GitHub).

Modes:
  seed [--limit N]
      load the already-downloaded local files data/GPU/GPU-*.json
  daily [--date YYYY-MM-DD]
      load one day; today falls back to current-gpu-deals.json, an upstream
      gap is skipped with a warning (exit 0)
  verify [--date YYYY-MM-DD] [--min-rows N]
      fail if the raw table holds fewer than N rows for the day
  backfill [--start YYYY-MM-DD] [--end YYYY-MM-DD] [--force]
      fetch daily files from the GitHub historical archive for every day
      missing from the target store; a day whose file is stored but whose
      raw rows are missing is landed from the stored file instead;
      --force reloads days that are already present

Every mode takes --gcs to use the cloud instead of the local docker stack.

Every snapshot lands twice:
  1. the untouched bytes: MinIO raw/gpu-deals/date=YYYY-MM-DD/GPU-YYYY-MM-DD.json,
     or gs://<GCS_BUCKET>/gpu-deals/... with --gcs
  2. one row per listing: Postgres raw.gpu_deals (JSONB), or with --gcs
     gs://<GCS_BUCKET>/ndjson/gpu-deals/snapshot_date=YYYY-MM-DD/data.ndjson,
     which BigQuery reads as the external table raw_gpu_deals

Idempotent: each snapshot_date replaces that day's rows (Postgres DELETE +
INSERT in one transaction; GCS overwrites the day's NDJSON file), so
re-running a day never creates duplicates.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import logging
from datetime import date, timedelta

import requests

from ..errors import TooFewRowsError
from .config import GPU_DATA_DIR, GPU_REPO_RAW, MIN_EXPECTED_ROWS
from ..warehouse import Warehouse, get_warehouse
from .run_log import IngestionRun
from .storage import RawStore, get_store

logger = logging.getLogger(__name__)

SOURCE = "gpu_deals"
REQUIRED_KEYS = ("title", "brand", "price", "link", "chipset")
MIN_ROWS, MAX_ROWS = 1_000, 20_000
FILENAME_RE = re.compile(r"GPU-(\d{4}-\d{2}-\d{2})\.json$")
FIRST_KNOWN_DATE = date(2025, 9, 19)  # first snapshot in the upstream archive


def minio_key(day: date) -> str:
    return f"gpu-deals/date={day.isoformat()}/GPU-{day.isoformat()}.json"


def hash_key(day: date) -> str:
    """Key in raw.source_versions for the content hash of one day's snapshot."""
    return f"{SOURCE}:{day.isoformat()}"


def check_not_stale(day: date, raw_bytes: bytes, wh: Warehouse) -> None:
    """Warn if the current-file fallback equals the most recent earlier day.

    Only logs. The upstream source sometimes publishes late, so an identical
    file can still be the latest available. The snapshot loads as normal.
    """
    content_hash = hashlib.sha256(raw_bytes).hexdigest()
    previous = wh.latest_hash_before(f"{SOURCE}:", hash_key(day))
    if previous and previous[1] == content_hash:
        logger.warning(
            "current-gpu-deals.json for %s is identical to %s", day, previous[0]
        )


def run_checks(records: list[dict]) -> str:
    """Lightweight ingest checks — logged, never fixed (transform is W14)."""
    notes = []
    if not (MIN_ROWS <= len(records) <= MAX_ROWS):
        notes.append(f"row count {len(records)} outside [{MIN_ROWS},{MAX_ROWS}]")
    if records:
        missing = {
            k: sum(1 for r in records if r.get(k) in (None, "")) for k in REQUIRED_KEYS
        }
        bad = {k: n for k, n in missing.items() if n}
        if bad:
            notes.append(f"missing/empty required keys: {bad}")
    return "; ".join(notes) if notes else "checks ok"


def parse_snapshot(raw_bytes: bytes) -> list[dict]:
    """The listings of one snapshot file. Raises on a file that can't be loaded."""
    records = json.loads(raw_bytes)  # hard fail if unparseable
    if not isinstance(records, list):
        raise ValueError(f"expected JSON array, got {type(records).__name__}")
    if not records:
        raise ValueError("snapshot contains zero rows")
    return records


def land_snapshot(day: date, raw_bytes: bytes, source_file: str, mode: str, wh: Warehouse) -> None:
    """Write one snapshot's listings as raw rows and record its hash."""
    records = parse_snapshot(raw_bytes)
    with IngestionRun(wh, SOURCE, mode, snapshot_date=day) as run:
        wh.land_raw(SOURCE, day, source_file, records)
        run.rows_loaded = len(records)
        run.message = run_checks(records)
    wh.set_source_hash(hash_key(day), hashlib.sha256(raw_bytes).hexdigest())


def load_snapshot(
    day: date, raw_bytes: bytes, source_file: str, mode: str, store: RawStore, wh: Warehouse
) -> None:
    """Land one daily snapshot in `store` and the raw table. Raises on hard errors."""
    store.upload_bytes(minio_key(day), raw_bytes)
    land_snapshot(day, raw_bytes, source_file, mode, wh)


def stored_dates(store: RawStore) -> set[date]:
    """Snapshot dates whose raw file is in `store`."""
    return {
        date.fromisoformat(m.group(1))
        for key in store.keys("gpu-deals/")
        if (m := FILENAME_RE.search(key))
    }


def stored_without_rows(start: date, end: date, stored: set[date], landed: set[date]) -> list[date]:
    """Days in [start, end] whose raw file is stored but whose raw rows are missing."""
    return sorted(d for d in stored - landed if start <= d <= end)


def verify_snapshot(day: date, wh: Warehouse, min_rows: int = MIN_EXPECTED_ROWS) -> int:
    """Fail loudly if the day's snapshot is missing or suspiciously small."""
    count = wh.raw_row_count(SOURCE, day)
    if count < min_rows:
        raise TooFewRowsError("verify raw gpu_deals", count, min_rows, day)
    print(f"verified {day}: {count} rows")
    return count


def load_mode(day: date, today: date) -> str:
    """Run-log mode for a day: only today's load counts as a daily run."""
    return "daily" if day == today else "backfill"


# ------------------------------------------------------------------ fetch

class UpstreamGapError(Exception):
    """The source has no file for this date (upstream publication gap)."""


def fetch_historical(day: date) -> bytes | None:
    """The archived daily file for `day`, or None if upstream has no gap."""
    url = f"{GPU_REPO_RAW}/historical-gpu-deals-data/GPU-{day.isoformat()}.json"
    resp = requests.get(url, timeout=60)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.content


def fetch_current() -> bytes:
    resp = requests.get(f"{GPU_REPO_RAW}/current-gpu-deals.json", timeout=60)
    resp.raise_for_status()
    return resp.content


def ingest_date(
    day: date, mode: str, store: RawStore, wh: Warehouse, today: date | None = None
) -> None:
    """Load the snapshot for one logical date (used by CLI and Airflow DAG).

    Historical file first; only for today fall back to current-gpu-deals.json
    (the archive file for today may not be published yet). Any other 404 is
    an upstream gap and raises UpstreamGapError.
    """
    today = today or date.today()  # injectable so tests and the CLI share one clock
    raw = fetch_historical(day)
    source_file = f"GPU-{day.isoformat()}.json"
    if raw is None:
        if day == today:
            raw = fetch_current()
            check_not_stale(day, raw, wh)  # before the store and raw table see it
            source_file = "current-gpu-deals.json"
        else:
            raise UpstreamGapError(f"no upstream file for {day}")
    load_snapshot(day, raw, source_file=source_file, mode=mode, store=store, wh=wh)


# ---------------------------------------------------------------- modes

def mode_seed(limit: int | None, store: RawStore, wh: Warehouse) -> None:
    files = sorted(GPU_DATA_DIR.glob("GPU-*.json"))
    if limit:
        files = files[:limit]
    print(f"seed: {len(files)} local files")
    for path in files:
        m = FILENAME_RE.search(path.name)
        if not m:
            print(f"  skip {path.name}: unexpected name")
            continue
        day = date.fromisoformat(m.group(1))
        load_snapshot(
            day, path.read_bytes(), source_file=path.name, mode="seed", store=store, wh=wh
        )
        print(f"  {day} ok")


def mode_daily(day: date, today: date, store: RawStore, wh: Warehouse) -> None:
    try:
        ingest_date(day, load_mode(day, today), store, wh, today)
    except UpstreamGapError as exc:
        # A gap is upstream's fault, not a pipeline failure; verify catches real emptiness.
        logger.warning("skipped %s: %s", day, exc)
        print(f"daily: {day} skipped (upstream gap)")
        return
    print(f"daily: {day} ok, raw file at {store.uri(minio_key(day))}")


def mode_backfill(
    start: date, end: date, store: RawStore, wh: Warehouse, force: bool = False
) -> None:
    loaded: set[date] = set()
    if not force:
        # A day counts as loaded once the target store has its file. A stored
        # file without raw rows is landed from the stored bytes, not refetched:
        # that turns the files already in GCS into NDJSON, and keeps days that
        # came from current-gpu-deals.json, which the archive may lack.
        loaded = stored_dates(store)
        for day in stored_without_rows(start, end, loaded, wh.raw_days(SOURCE)):
            raw = store.read_bytes(minio_key(day))
            land_snapshot(day, raw, f"GPU-{day.isoformat()}.json", "backfill", wh)
            print(f"  {day} landed from {store.uri(minio_key(day))}")

    day = start
    while day <= end:
        if day in loaded:
            day += timedelta(days=1)
            continue
        try:
            ingest_date(day, mode="backfill", store=store, wh=wh)
            print(f"  {day} ok")
        except UpstreamGapError:
            print(f"  {day} upstream gap (404), skipped")
        day += timedelta(days=1)


# ------------------------------------------------------------------ cli

def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="mode", required=True)

    gcs = argparse.ArgumentParser(add_help=False)
    gcs.add_argument(
        "--gcs",
        action="store_true",
        help="use GCS and BigQuery (GCS_BUCKET, BQ_DATASET) instead of MinIO and Postgres",
    )

    sp = sub.add_parser("seed", parents=[gcs], help="load local data/GPU/*.json files")
    sp.add_argument("--limit", type=int, default=None, help="only first N files")

    sp = sub.add_parser("daily", parents=[gcs], help="load one day (default: today)")
    sp.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="logical snapshot date YYYY-MM-DD (default: today)",
    )

    sp = sub.add_parser("verify", parents=[gcs], help="check the row count of one day's snapshot")
    sp.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="snapshot date YYYY-MM-DD (default: today)",
    )
    sp.add_argument(
        "--min-rows",
        type=int,
        default=MIN_EXPECTED_ROWS,
        help=f"minimum rows required (default: {MIN_EXPECTED_ROWS})",
    )

    sp = sub.add_parser("backfill", parents=[gcs], help="fetch missing dates from GitHub archive")

    sp.add_argument(
        "--start",
        type=date.fromisoformat,
        default=None,
        help=f"first date YYYY-MM-DD (default: {FIRST_KNOWN_DATE})",
    )
    sp.add_argument(
        "--end",
        type=date.fromisoformat,
        default=None,
        help="last date YYYY-MM-DD (default: today)",
    )
    sp.add_argument(
        "--force",
        action="store_true",
        help="reload dates that are already in the target store",
    )

    args = p.parse_args()
    today = date.today()
    wh = get_warehouse(gcs=args.gcs)
    wh.ensure("raw")
    # verify only reads the raw table, so it needs no store.
    store = get_store(gcs=args.gcs) if args.mode != "verify" else None
    if args.mode == "seed":
        mode_seed(args.limit, store, wh)
    elif args.mode == "daily":
        mode_daily(args.date or today, today, store, wh)
    elif args.mode == "verify":
        verify_snapshot(args.date or today, wh, args.min_rows)
    elif args.mode == "backfill":
        start = args.start or FIRST_KNOWN_DATE
        end = args.end or today
        if start > end:
            p.error(f"--start {start} is after --end {end}")
        mode_backfill(start, end, store, wh, args.force)


if __name__ == "__main__":
    sys.exit(main())