"""staging.gpu_deals -> staging.gpu_daily_prices.

Justification: the Buy/Wait model predicts the price of a GPU *type*, not
of a single eBay listing (listings appear and vanish daily). This table
aggregates listings to one robust price per chipset and condition per day,
which is the time series the model is trained on.

Operations: normalise chipset casing ("Rx 580" = "RX 580"), map eBay
conditions to 'new' / 'used' (drops "for parts" listings), drop non-USD and
implausible prices, aggregate with the median (robust to outliers), keep
groups with at least MIN_LISTINGS listings.

Grain: one row per (chipset, condition_group, snapshot_date).

Rerunnable: delete all + insert from staging.gpu_deals, in one transaction.
SQL: src/warehouse/sql/<postgres|bigquery>/gpu_daily_prices_*.sql.
"""

from __future__ import annotations

import argparse
import sys

from ..warehouse import Warehouse, get_warehouse

TARGET = "staging.gpu_daily_prices"
MIN_LISTINGS = 3
MIN_PRICE, MAX_PRICE = 20, 20_000  # USD; outside this range a listing is a part or a typo


def build(wh: Warehouse) -> int:
    """Rebuild staging.gpu_daily_prices from staging.gpu_deals."""
    wh.ensure("gpu_daily_prices_ddl")
    with wh.transaction() as tx:
        tx.execute("gpu_daily_prices_delete_all")
        return tx.execute(
            "gpu_daily_prices_build",
            min_listings=MIN_LISTINGS, min_price=MIN_PRICE, max_price=MAX_PRICE,
        )


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m src.transformation.gpu_daily_prices")
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="rebuild staging.gpu_daily_prices from staging.gpu_deals")
    b.add_argument("--gcs", action="store_true",
                   help="build in BigQuery instead of Postgres")
    args = parser.parse_args()
    count = build(get_warehouse(gcs=args.gcs))
    print(f"gpu_daily_prices: built {count} rows -> {TARGET}")


if __name__ == "__main__":
    sys.exit(main())
