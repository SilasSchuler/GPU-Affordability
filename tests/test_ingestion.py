"""Pure ingestion helpers: snapshot parsing, ingest checks, NDJSON layout."""

from __future__ import annotations

import json
from datetime import date

import pytest

from src.ingestion.epoch_models import EXPECTED_COLUMNS, MIN_ROWS as EPOCH_MIN_ROWS, validate
from src.ingestion.gpu_deals import (
    load_mode,
    parse_snapshot,
    run_checks,
    stored_without_rows,
)
from src.ingestion.ndjson import ndjson_days, ndjson_key, to_ndjson

LISTING = {"title": "RTX 4090", "brand": "NVIDIA", "price": "1599", "link": "x", "chipset": "4090"}


# ------------------------------------------------------------- gpu_deals
def test_parse_snapshot_returns_records():
    """A valid JSON array of listings comes back unchanged as a list."""
    assert parse_snapshot(json.dumps([LISTING]).encode()) == [LISTING]


@pytest.mark.parametrize("raw, message",[(b"{}", "expected JSON array"), (b"[]", "zero rows")],)
def test_parse_snapshot_rejects_bad_files(raw, message):
    """A JSON object or an empty array raises ValueError naming the problem."""
    with pytest.raises(ValueError, match=message):
        parse_snapshot(raw)


def test_run_checks_ok():
    """1,000 complete listings pass every ingest check."""
    assert run_checks([LISTING] * 1_000) == "checks ok"


def test_run_checks_reports_row_count():
    """A snapshot below MIN_ROWS reports its row count."""
    assert "row count 5" in run_checks([LISTING] * 5)


def test_run_checks_reports_missing_key():
    """A listing with an empty required field (price) is counted in the report."""
    records = [LISTING] * 999 + [{**LISTING, "price": ""}]
    assert "'price': 1" in run_checks(records)


def test_load_mode():
    """Today's date loads as 'daily', any earlier date as 'backfill'."""
    today = date(2026, 1, 10)
    assert load_mode(today, today) == "daily"
    assert load_mode(date(2026, 1, 9), today) == "backfill"


def test_stored_without_rows():
    """Only days in range whose file is stored but whose raw rows are missing get landed."""
    stored = {date(2026, 1, d) for d in (1, 2, 3, 9)}
    landed = {date(2026, 1, 2)}
    result = stored_without_rows(date(2026, 1, 1), date(2026, 1, 5), stored, landed)
    assert result == [date(2026, 1, 1), date(2026, 1, 3)]


# ---------------------------------------------------------- epoch_models
def test_epoch_validate_accepts_good_csv():
    """An Epoch CSV with enough rows and the expected columns passes validation."""
    validate([{}] * EPOCH_MIN_ROWS, sorted(EXPECTED_COLUMNS))


@pytest.mark.parametrize(
    "rows, columns",
    [
        (EPOCH_MIN_ROWS - 1, sorted(EXPECTED_COLUMNS)),
        (EPOCH_MIN_ROWS, ["Model", "Organization"]),
    ],
)
def test_epoch_validate_rejects_bad_csv(rows, columns):
    """Too few rows or a missing expected column rejects the Epoch CSV."""
    with pytest.raises(ValueError, match="epoch csv rejected"):
        validate([{}] * rows, columns)


# ---------------------------------------------------------------- ndjson
def test_ndjson_key_round_trip():
    """A day written with ndjson_key parses back from the key; unrelated keys are ignored."""
    day = date(2026, 3, 4)
    keys = {ndjson_key("gpu-deals", "snapshot_date", day), "ndjson/other/x=2026-01-01/data.ndjson"}
    assert ndjson_days(keys, "gpu-deals", "snapshot_date") == {day}


def test_to_ndjson_one_line_per_record():
    """Each record becomes one NDJSON line holding source_file and the record as a JSON string."""
    records = [LISTING, {"title": "RX 580", "price": 80}]
    lines = to_ndjson(records, "GPU-2026-03-04.json").decode().splitlines()
    assert len(lines) == 2
    for line, record in zip(lines, records):
        row = json.loads(line)
        assert row["source_file"] == "GPU-2026-03-04.json"
        assert json.loads(row["payload"]) == record
