"""Epoch AI Notable Models ingestion (semi-static CSV source).

Modes:
  fetch    — download epoch.ai/data/notable_ai_models.csv (CC-BY), load only
             when the sha256 changed (tracked in the raw source_versions table)
  snapshot — load a local CSV file (offline fallback / exact reproduction)

Lands the raw file in MinIO (raw/epoch-ai/load_date=...) and one JSONB row per
record in Postgres raw.epoch_models. With --gcs the file goes to the GCS
bucket instead, the records to
gs://<GCS_BUCKET>/ndjson/epoch-ai/load_date=.../data.ndjson (BigQuery external
table raw_epoch_models), and the run log and hash to BigQuery.
Idempotent per load_date; new days = new versions. No filtering here — the
>= 2020 business rule lives in src/transformation/model_releases.py.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import sys
from datetime import date
from pathlib import Path

import requests
from ..warehouse import Warehouse, get_warehouse
from .config import EPOCH_CSV, EPOCH_CSV_URL
from .run_log import IngestionRun
from .storage import RawStore, get_store

SOURCE = "epoch_models"
CSV_NAME = "notable_ai_models.csv"
MIN_ROWS = 500
EXPECTED_COLUMNS = {"Model", "Organization", "Publication date"}


def minio_key(day: date) -> str:
    return f"epoch-ai/load_date={day.isoformat()}/{CSV_NAME}"


def validate(records: list[dict], fieldnames: list[str]) -> None:
    """Hard checks. Raises before anything is written to the store or raw table."""
    problems = []
    if len(records) < MIN_ROWS:
        problems.append(f"too few rows: {len(records)} (< {MIN_ROWS})")
    missing = EXPECTED_COLUMNS - set(fieldnames or [])
    if missing:
        problems.append(f"expected columns missing: {sorted(missing)}")
    if problems:
        raise ValueError("epoch csv rejected: " + "; ".join(problems))


def load_csv(
    raw_bytes: bytes, filename: str, day: date, mode: str, store: RawStore, wh: Warehouse
) -> int:
    """Validate, then land one CSV version in `store` + the raw table. Returns row count.

    Everything runs inside IngestionRun, so a rejected file is logged as
    'failed' in the run log. The caller saves the sha256 only after this
    returns, so a rejected file is retried on the next run.
    """
    with IngestionRun(wh, SOURCE, mode, snapshot_date=day) as run:
        text = raw_bytes.decode("utf-8-sig")  # tolerate BOM
        reader = csv.DictReader(text.splitlines())
        records = list(reader)
        validate(records, reader.fieldnames or [])

        store.upload_bytes(minio_key(day), raw_bytes)
        wh.land_raw(SOURCE, day, filename, records)
        run.rows_loaded = len(records)
        run.message = "checks ok"
    return len(records)


def hash_of(raw_bytes: bytes) -> str:
    return hashlib.sha256(raw_bytes).hexdigest()


def mode_fetch(day: date, store: RawStore, wh: Warehouse) -> None:
    """Download the current upstream CSV; load only if changed."""
    resp = requests.get(EPOCH_CSV_URL, timeout=120)
    resp.raise_for_status()
    raw_bytes = resp.content
    content_hash = hash_of(raw_bytes)

    if wh.get_source_hash(SOURCE) == content_hash:
        with IngestionRun(wh, SOURCE, "fetch", snapshot_date=day) as run:
            run.rows_loaded = 0
            run.message = "unchanged (sha256 match), nothing loaded"
        print(f"fetch: {day} unchanged (sha256 {content_hash[:12]}…)")
        return

    rows = load_csv(raw_bytes, CSV_NAME, day, mode="fetch", store=store, wh=wh)
    wh.set_source_hash(SOURCE, content_hash)
    print(
        f"fetch: {day} changed -> loaded {rows} rows ({content_hash[:12]}…) "
        f"to {store.uri(minio_key(day))}"
    )


def mode_snapshot(csv_path: Path, day: date, store: RawStore, wh: Warehouse) -> None:
    rows = load_csv(
        csv_path.read_bytes(), csv_path.name, day, mode="snapshot", store=store, wh=wh
    )
    print(
        f"snapshot: {day} ok ({rows} rows from {csv_path.name}) "
        f"to {store.uri(minio_key(day))}"
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="mode", required=True)

    gcs = argparse.ArgumentParser(add_help=False)
    gcs.add_argument(
        "--gcs",
        action="store_true",
        help="use GCS and BigQuery (GCS_BUCKET, BQ_DATASET) instead of MinIO and Postgres",
    )

    sp = sub.add_parser(
        "fetch", parents=[gcs], help="download the upstream CSV (hash-checked)"
    )
    sp.add_argument("--date", type=date.fromisoformat, default=None)

    sp = sub.add_parser("snapshot", parents=[gcs], help="load a local CSV file")
    sp.add_argument("--file", type=str, default=str(EPOCH_CSV))
    sp.add_argument("--date", type=date.fromisoformat, default=None)

    args = p.parse_args()
    today = date.today()
    store = get_store(gcs=args.gcs)
    wh = get_warehouse(gcs=args.gcs)
    wh.ensure("raw")
    if args.mode == "fetch":
        mode_fetch(args.date or today, store, wh)
    elif args.mode == "snapshot":
        mode_snapshot(Path(args.file), args.date or today, store, wh)


if __name__ == "__main__":
    sys.exit(main())