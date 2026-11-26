"""Backfills daily_inventory_summary from Shopify's ShopifyQL inventory report.

Environment:
    BACKFILL_START_IST, BACKFILL_END_IST   YYYY-MM-DD[THH:MM:SS]; dates are inclusive and the
                                           end is capped at yesterday (IST).
    BACKFILL_BRAND_INDICES                 comma-separated brand IDs; empty = all active brands.

Usage (from the repository root):
    python "backfill scripts/backfill_daily_inventory_summary.py" [--dry-run]

Rows that already exist are kept. The table is created (or migrated) automatically.

units_sold and the stock behind doh_7d come from Shopify, so backfilled rows can differ from the
nightly job's, which derives units from shopify_orders and returns_fact.
"""

import argparse
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

if __name__ == "__main__":
    # Must happen before the pipeline import, which reads its settings at import time.
    load_dotenv(ROOT / ".env")
    if os.environ.get("TEST_MODE", "").strip().lower() in {"true", "1", "yes", "y"}:
        load_dotenv(ROOT / ".env.local", override=False)

import inventory_trigger_api as pipeline  # noqa: E402
from top_product_sales_worker import TopProductSalesService  # noqa: E402

logger = pipeline.logger

PAGE_SIZE = 1000
CHUNK_DAYS = 7
DRR_WINDOW_DAYS = 7
REQUIRED_COLUMNS = (
    "day",
    "product_id",
    "product_variant_id",
    "inventory_units_sold",
    "ending_inventory_units",
)

VariantKey = Tuple[int, int]
# {variant: {day: (units_sold, ending_inventory_units or None)}}
History = Dict[VariantKey, Dict[date, Tuple[int, Optional[int]]]]


class _RawTableService(TopProductSalesService):
    """Keeps Shopify's values as returned.

    The base formatter turns an empty integer into 0, which would make a missing stock level
    look like zero stock.
    """

    def format_shopifyql_table(self, table_data: Dict[str, Any]) -> List[Dict[str, Any]]:
        if not table_data:
            return []
        names = [column.get("name") for column in table_data.get("columns") or []]
        return [
            dict(row) if isinstance(row, dict) else dict(zip(names, row))
            for row in table_data.get("rows") or []
        ]


SHOPIFY = _RawTableService(
    logger=logger,
    log_prefix=pipeline.log_prefix,
    normalize_shop_domain=pipeline.normalize_shop_domain,
    extract_numeric_gid=pipeline.extract_numeric_gid,
    quantize=pipeline.quantize,
    get_active_brands=pipeline.get_active_brands,
    get_redis_client=pipeline.get_redis_client,
)


def parse_date_range(env: Mapping[str, str], today_ist: date) -> Tuple[date, date]:
    values = []
    for name in ("BACKFILL_START_IST", "BACKFILL_END_IST"):
        raw = (env.get(name) or "").strip()
        if not raw:
            raise ValueError(f"{name} is required.")
        try:
            values.append(datetime.fromisoformat(raw).date())
        except ValueError:
            raise ValueError(f"{name} is not a valid date: {raw!r}") from None

    start, end = values
    if start > end:
        raise ValueError("BACKFILL_START_IST is after BACKFILL_END_IST.")
    end = min(end, today_ist - timedelta(days=1))
    if start > end:
        raise ValueError("The range has no completed day: BACKFILL_START_IST must be before today.")
    return start, end


def parse_brand_ids(env: Mapping[str, str]) -> Set[int]:
    raw = (env.get("BACKFILL_BRAND_INDICES") or "").strip()
    try:
        return {int(part.strip()) for part in raw.split(",") if part.strip()}
    except ValueError:
        raise ValueError(f"BACKFILL_BRAND_INDICES is not a list of brand IDs: {raw!r}") from None


def select_brands(brand_ids: Set[int]) -> List[Any]:
    brands = pipeline.get_active_brands()
    if not brand_ids:
        return brands
    unknown = brand_ids - {brand.brand_id for brand in brands}
    if unknown:
        raise ValueError(
            f"Unknown brand IDs {sorted(unknown)}. "
            f"Active brand IDs: {sorted(brand.brand_id for brand in brands)}"
        )
    return [brand for brand in brands if brand.brand_id in brand_ids]


def build_inventory_query(since: date, until: date, offset: int = 0) -> str:
    offset_clause = f" OFFSET {offset}" if offset > 0 else ""
    return f"""
FROM inventory
  SHOW inventory_units_sold, ending_inventory_units
  WHERE inventory_is_tracked = true
  GROUP BY product_id, product_variant_id, day
  TIMESERIES day
  SINCE {since.isoformat()} UNTIL {until.isoformat()}
  ORDER BY day ASC, product_variant_id ASC
  LIMIT {PAGE_SIZE}{offset_clause}
""".strip()


def _to_int(value: Any) -> Optional[int]:
    text = str(value if value is not None else "").strip().replace(",", "")
    return int(Decimal(text)) if text else None


def fetch_inventory_history(brand: Any, since: date, until: date) -> History:
    """Reads every page of the report for since..until (both inclusive)."""
    history: History = {}
    offset = 0
    while True:
        rows = SHOPIFY.fetch_shopifyql_table_data(
            brand, build_inventory_query(since, until, offset)
        )
        if rows:
            missing = [name for name in REQUIRED_COLUMNS if name not in rows[0]]
            if missing:
                raise ValueError(f"Shopify inventory report is missing columns: {missing}")

        for row in rows:
            try:
                key = (
                    pipeline.extract_numeric_gid(row["product_id"], "product_id"),
                    pipeline.extract_numeric_gid(row["product_variant_id"], "product_variant_id"),
                )
            except ValueError:
                continue
            day = date.fromisoformat(str(row["day"])[:10])
            units = _to_int(row["inventory_units_sold"]) or 0
            ending = _to_int(row["ending_inventory_units"])

            previous_units, previous_ending = history.get(key, {}).get(day, (0, None))
            if previous_ending is not None:
                ending = previous_ending + (ending or 0)
            history.setdefault(key, {})[day] = (previous_units + units, ending)

        if len(rows) < PAGE_SIZE:
            return history
        offset += PAGE_SIZE


def build_summary_rows(
    history: History,
    variants: Set[VariantKey],
    first_day: date,
    last_day: date,
    updated_at: datetime,
) -> List[Tuple[Any, ...]]:
    """One row per variant and day that Shopify returned, within first_day..last_day."""
    rows: List[Tuple[Any, ...]] = []
    day = first_day
    while day <= last_day:
        for key in sorted(variants):
            days = history.get(key, {})
            if day not in days:
                continue
            units_sold, ending = days[day]
            units_7d = sum(
                days.get(day - timedelta(days=back), (0, None))[0]
                for back in range(DRR_WINDOW_DAYS)
            )
            drr_7d = pipeline.compute_drr(units_7d, DRR_WINDOW_DAYS)
            doh_7d = (
                None if ending is None else str(pipeline.compute_doh(max(ending, 0), drr_7d))
            )
            rows.append(
                (day.isoformat(), key[0], key[1], units_sold, str(drr_7d), doh_7d, updated_at)
            )
        day += timedelta(days=1)
    return rows


def insert_missing_rows(brand: Any, rows: List[Tuple[Any, ...]]) -> None:
    if not rows:
        return
    with pipeline.get_db_cursor(brand.brand_id) as (_, cursor, connection):
        # The no-op update keeps whatever row is already there.
        cursor.executemany(
            """
            INSERT INTO daily_inventory_summary (
                date, product_id, variant_id, units_sold, drr_7d, doh_7d, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE date = date
            """,
            rows,
        )
        connection.commit()


def load_variants(brand: Any, dry_run: bool) -> Set[VariantKey]:
    """Ensures the table (unless dry run) and returns the variants the nightly job covers."""
    with pipeline.get_db_cursor(brand.brand_id) as (_, cursor, connection):
        if not dry_run:
            pipeline._ensure_daily_inventory_summary(cursor)
            connection.commit()
        cursor.execute("SELECT product_id, variant_id FROM top_products_inventory")
        keys = (
            pipeline._variant_sales_key(row.get("product_id"), row.get("variant_id"))
            for row in cursor.fetchall()
        )
        return {key for key in keys if key is not None}


def backfill_brand(brand: Any, start: date, end: date, dry_run: bool = False) -> int:
    """Backfills one brand and returns how many rows were built (existing ones included)."""
    prefix = pipeline.log_prefix(brand)
    variants = load_variants(brand, dry_run)
    if not variants:
        logger.info("%s No variants in top_products_inventory. Nothing to backfill.", prefix)
        return 0

    history: History = {}
    total = 0
    # Start early so the first date has a full DRR window.
    chunk_start = start - timedelta(days=DRR_WINDOW_DAYS - 1)
    while chunk_start <= end:
        chunk_end = min(chunk_start + timedelta(days=CHUNK_DAYS - 1), end)
        for key, days in fetch_inventory_history(brand, chunk_start, chunk_end).items():
            if key in variants:
                history.setdefault(key, {}).update(days)

        updated_at = datetime.now(pipeline.IST).replace(tzinfo=None, microsecond=0)
        rows = build_summary_rows(
            history, variants, max(chunk_start, start), chunk_end, updated_at
        )
        total += len(rows)
        if dry_run:
            logger.info(
                "%s Dry run %s to %s: %s rows. Sample: %s",
                prefix,
                chunk_start,
                chunk_end,
                len(rows),
                [row[:6] for row in rows[:5]],
            )
        else:
            insert_missing_rows(brand, rows)
            logger.info("%s Processed %s to %s: %s rows.", prefix, chunk_start, chunk_end, len(rows))

        # Only the last 6 days are needed for the next chunk's windows.
        keep_from = chunk_end - timedelta(days=DRR_WINDOW_DAYS - 2)
        history = {
            key: {day: value for day, value in days.items() if day >= keep_from}
            for key, days in history.items()
        }
        chunk_start = chunk_end + timedelta(days=1)

    return total


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill daily_inventory_summary.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and log sample rows without creating or writing anything.",
    )
    args = parser.parse_args(argv)

    try:
        start, end = parse_date_range(os.environ, datetime.now(pipeline.IST).date())
        brands = select_brands(parse_brand_ids(os.environ))
    except ValueError as exc:
        logger.error("%s", exc)
        return 2

    logger.info(
        "Backfilling daily_inventory_summary %s to %s for brand IDs %s%s",
        start,
        end,
        [brand.brand_id for brand in brands],
        " (dry run)" if args.dry_run else "",
    )

    failed: List[int] = []
    for brand in brands:
        try:
            total = backfill_brand(brand, start, end, dry_run=args.dry_run)
            logger.info("%s Backfill finished: %s rows.", pipeline.log_prefix(brand), total)
        except Exception as exc:
            failed.append(brand.brand_id)
            logger.exception("%s Backfill failed: %s", pipeline.log_prefix(brand), exc)

    if failed:
        logger.error("Backfill failed for brand IDs %s", failed)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
