"""Raw records as newline-delimited JSON, the format BigQuery reads from GCS.

The untouched source files can't serve BigQuery: a GPU snapshot is one JSON
array, and the Epoch file is a CSV with 47 loosely typed columns, some with spaces in
their names. With
`--gcs`, ingestion also writes one NDJSON file per day under `ndjson/`, and
the external tables in src/warehouse/sql/bigquery/raw.sql read those.

Each line holds the record as a JSON *string* in `payload`, so no field type
ever has to be guessed; the SQL reads it with JSON_VALUE, the twin of the
Postgres `payload ->> 'field'`.
"""

from __future__ import annotations

import json
import re
from datetime import date

NDJSON_ROOT = "ndjson"


def ndjson_key(prefix: str, partition_column: str, day: date) -> str:
    """Object key for one day. The `column=value` folder becomes a hive partition.

    One fixed file name per day, so a rerun overwrites the day instead of adding to it.
    """
    return f"{NDJSON_ROOT}/{prefix}/{partition_column}={day.isoformat()}/data.ndjson"


def ndjson_days(keys: set[str], prefix: str, partition_column: str) -> set[date]:
    """Days that have an NDJSON file among `keys`."""
    pattern = re.compile(
        rf"^{NDJSON_ROOT}/{re.escape(prefix)}/{partition_column}=(\d{{4}}-\d{{2}}-\d{{2}})/data\.ndjson$"
    )
    return {date.fromisoformat(m.group(1)) for k in keys if (m := pattern.match(k))}


def to_ndjson(records: list[dict], source_file: str) -> bytes:
    """One line per record: {"source_file": ..., "payload": "<record as JSON>"}."""
    lines = (
        json.dumps({"source_file": source_file, "payload": json.dumps(r, ensure_ascii=False)},
                   ensure_ascii=False)
        for r in records
    )
    return ("\n".join(lines) + "\n").encode("utf-8")
