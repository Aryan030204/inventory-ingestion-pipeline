"""Estimated revenue at risk from variant stockouts.

This is an estimate, not measured lost revenue. It assumes the variant would have kept
selling during the stockout at the rate it sold immediately before it:

    rate      = baseline_revenue / baseline_duration_hours
    estimate  = rate * effective_oos_duration_hours        (units use the same formula)

Baseline: ends at the OOS start. For an effective OOS duration of up to 7 days it is as long
as the OOS; for anything longer it is 30 days. It is clipped so it never includes an earlier
OOS period of the same variant. A baseline under 24 hours, or one
without sales, gives no number (INSUFFICIENT_DATA). Because of the first rule, every stockout
shorter than 24 hours has no estimate.

Revenue is gross merchandise revenue:

    quantity * line_item_price
      - COALESCE(discount_amount_per_line_item, line_item_total_discount, 0)

Both discount columns describe the same line (whole line, not per unit), so they are never
added together. As written by aws_pipeline.transform_orders_to_df_optimized:
  discount_amount_per_line_item  sum of Shopify discount_allocations (includes code
                                 discounts); NULL when there are none. The name is
                                 misleading: it is not per unit.
  line_item_total_discount       Shopify total_discount, which Shopify says must be set
                                 through draft orders, scripts or the API, and recommends
                                 replacing with discount_allocations ("provides the same
                                 information").
Orders
cancelled according to returns_fact are excluded. Refunds are not subtracted (returns_fact
has no variant), and shipping and tax are not added. Substitution between variants is not
modelled.

Currency: Shopify gives line prices and discount allocations in the shop currency, so every
amount is in the store's currency. Nothing is converted. Each brand's ISO 4217 code is read
from shopify_orders.currency (filled on the first line of each order only) and stored on
every estimate, so brands with different currencies must never be summed together.

Time zones: inventory_oos_history holds naive UTC. shopify_orders.created_date and
created_time are assumed to be the store-local wall clock of brand.store_timezone. All
arithmetic here is in naive UTC; windows are half-open, [start, end).

This module only reads inventory_oos_history, shopify_orders and returns_fact. It writes
only oos_lost_revenue_estimates.
"""

import argparse
import logging
import sys
import time as time_module
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

CALC_VERSION = "v1"
# Stockouts up to MATCHED_BASELINE_LIMIT use a baseline of the same length; longer ones use a
# fixed LONG_BASELINE. MAX_BASELINE is the furthest any baseline reaches back.
MATCHED_BASELINE_LIMIT = timedelta(days=7)
LONG_BASELINE = timedelta(days=30)
MAX_BASELINE = max(MATCHED_BASELINE_LIMIT, LONG_BASELINE)
MIN_BASELINE = timedelta(hours=24)
SHORT_OOS_THRESHOLD = timedelta(hours=24)
OPEN_CAP = timedelta(days=30)
RECALC_WINDOW = timedelta(days=7)
# A variant's first recorded stockout this close to the brand's earliest record may have
# started before anything was watching.
START_UNCERTAIN_WINDOW = timedelta(days=7)
# Set to an order count to mark thinner baselines LOW_CONFIDENCE. Off until a backtest on
# real data justifies a value.
MIN_BASELINE_ORDERS_FOR_OK: Optional[int] = None

STATUS_OK = "OK"
STATUS_LOW_CONFIDENCE = "LOW_CONFIDENCE"
STATUS_INSUFFICIENT_DATA = "INSUFFICIENT_DATA"
STATUS_INVALID_HISTORY = "INVALID_HISTORY"

FLAG_PROVISIONAL = "PROVISIONAL"
FLAG_CAPPED = "CAPPED"
FLAG_BASELINE_SHORTENED = "BASELINE_SHORTENED"
FLAG_BASELINE_UNVERIFIED = "BASELINE_UNVERIFIED"
FLAG_START_UNCERTAIN = "START_UNCERTAIN"
FLAG_SALES_DURING_OOS = "SALES_DURING_OOS"
FLAG_SHORT_OOS = "SHORT_OOS"

_LOW_CONFIDENCE_FLAGS = {
    FLAG_BASELINE_SHORTENED,
    FLAG_BASELINE_UNVERIFIED,
    FLAG_START_UNCERTAIN,
    FLAG_SALES_DURING_OOS,
}

VARIANT_CHUNK_SIZE = 200
UPSERT_CHUNK_SIZE = 500

# Matches build_order_lines_query: variant_id IN (...) plus a created_date range.
# created_time is filtered in Python, so it is not part of the index.
ORDERS_INDEX_NAME = "idx_shopify_orders_variant_created_date"
ORDERS_INDEX_COLUMNS = ("variant_id", "created_date")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS oos_lost_revenue_estimates (
    id BIGINT NOT NULL AUTO_INCREMENT,
    oos_period_id BIGINT NOT NULL,
    calc_version VARCHAR(16) NOT NULL,
    product_id BIGINT NULL,
    variant_id BIGINT NULL,
    oos_started_at DATETIME NULL,
    effective_end_at DATETIME NULL,
    is_open TINYINT(1) NOT NULL DEFAULT 0,
    baseline_started_at DATETIME NULL,
    baseline_ended_at DATETIME NULL,
    baseline_duration_hours DECIMAL(10,4) NULL,
    baseline_orders INT NULL,
    baseline_units INT NULL,
    baseline_revenue DECIMAL(16,2) NULL,
    baseline_revenue_rate DECIMAL(18,6) NULL,
    estimated_lost_units DECIMAL(14,2) NULL,
    estimated_lost_revenue DECIMAL(16,2) NULL,
    currency CHAR(3) NULL,
    calculation_status VARCHAR(20) NOT NULL,
    quality_flags VARCHAR(255) NOT NULL DEFAULT '',
    status_reason VARCHAR(255) NULL,
    calculated_at DATETIME NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_oos_period_version (oos_period_id, calc_version),
    KEY idx_variant_started (variant_id, oos_started_at),
    KEY idx_status (calculation_status)
)
""".strip()

ESTIMATE_COLUMNS = (
    "oos_period_id",
    "calc_version",
    "product_id",
    "variant_id",
    "oos_started_at",
    "effective_end_at",
    "is_open",
    "baseline_started_at",
    "baseline_ended_at",
    "baseline_duration_hours",
    "baseline_orders",
    "baseline_units",
    "baseline_revenue",
    "baseline_revenue_rate",
    "estimated_lost_units",
    "estimated_lost_revenue",
    "currency",
    "calculation_status",
    "quality_flags",
    "status_reason",
    "calculated_at",
)

VariantKey = Tuple[int, int]


@dataclass(frozen=True)
class OosPeriod:
    """One inventory_oos_history row. Times are naive UTC."""

    id: int
    product_id: Optional[int]
    variant_id: Optional[int]
    started_at: Optional[datetime]
    ended_at: Optional[datetime]  # None while open
    problem: Optional[str] = None  # set when the row could not be read cleanly

    @property
    def key(self) -> Optional[VariantKey]:
        if self.product_id is None or self.variant_id is None:
            return None
        return self.product_id, self.variant_id


@dataclass(frozen=True)
class OrderLine:
    order_id: str
    ordered_at: datetime  # naive UTC
    quantity: int
    revenue: Decimal


@dataclass(frozen=True)
class SalesTotals:
    orders: int
    units: int
    revenue: Decimal


@dataclass
class Estimate:
    oos_period_id: int
    product_id: Optional[int]
    variant_id: Optional[int]
    oos_started_at: Optional[datetime]
    effective_end_at: Optional[datetime]
    is_open: bool
    calculated_at: datetime
    calculation_status: str = STATUS_INSUFFICIENT_DATA
    flags: List[str] = field(default_factory=list)
    status_reason: Optional[str] = None
    baseline_started_at: Optional[datetime] = None
    baseline_ended_at: Optional[datetime] = None
    baseline_duration_hours: Optional[Decimal] = None
    baseline_orders: Optional[int] = None
    baseline_units: Optional[int] = None
    baseline_revenue: Optional[Decimal] = None
    baseline_revenue_rate: Optional[Decimal] = None
    estimated_lost_units: Optional[Decimal] = None
    estimated_lost_revenue: Optional[Decimal] = None
    currency: Optional[str] = None  # store currency of every amount above
    calc_version: str = CALC_VERSION

    def row(self) -> Tuple[Any, ...]:
        values = dict(self.__dict__)
        values["is_open"] = 1 if self.is_open else 0
        values["quality_flags"] = ",".join(self.flags)
        return tuple(values[column] for column in ESTIMATE_COLUMNS)


# ---------------------------------------------------------------------------
# Time handling
# ---------------------------------------------------------------------------
def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def utc_to_store(value: datetime, store_timezone: str) -> datetime:
    """Naive UTC to naive store-local wall clock."""
    return (
        value.replace(tzinfo=timezone.utc)
        .astimezone(ZoneInfo(store_timezone))
        .replace(tzinfo=None)
    )


def store_to_utc(value: datetime, store_timezone: str) -> datetime:
    """Naive store-local wall clock to naive UTC."""
    return (
        value.replace(tzinfo=ZoneInfo(store_timezone))
        .astimezone(timezone.utc)
        .replace(tzinfo=None)
    )


def parse_db_datetime(value: Any) -> Optional[datetime]:
    """None for NULL. Raises ValueError for anything that is not a timestamp."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.strip())
    else:
        raise ValueError(f"not a timestamp: {value!r}")
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def parse_order_timestamp(created_date: Any, created_time: Any) -> datetime:
    """Combines created_date and created_time (string or native MySQL types)."""
    if isinstance(created_date, datetime):
        day = created_date.date()
    elif isinstance(created_date, date):
        day = created_date
    else:
        day = date.fromisoformat(str(created_date).strip()[:10])

    if isinstance(created_time, timedelta):  # MySQL TIME
        return datetime.combine(day, time()) + created_time
    if isinstance(created_time, time):
        return datetime.combine(day, created_time)
    return datetime.combine(day, time.fromisoformat(str(created_time).strip()[:8]))


def _hours(delta: timedelta) -> Decimal:
    return Decimal(int(delta.total_seconds())) / Decimal(3600)


def _round(value: Decimal, places: str = "0.01") -> Decimal:
    return value.quantize(Decimal(places), rounding=ROUND_HALF_UP)


# ---------------------------------------------------------------------------
# Pure calculation
# ---------------------------------------------------------------------------
def effective_end(period: OosPeriod, now: datetime) -> Tuple[datetime, bool]:
    """Returns (end used for the estimate, whether the open-period cap applied)."""
    if period.ended_at is not None:
        return period.ended_at, False
    cap = period.started_at + OPEN_CAP
    if now > cap:
        return cap, True
    return now, False


def validate_period(
    period: OosPeriod, siblings: Sequence[OosPeriod], now: datetime
) -> Optional[str]:
    """Returns why the period cannot be estimated, or None. siblings are the variant's periods."""
    if period.problem:
        return period.problem
    if period.key is None:
        return "missing or invalid product_id/variant_id"
    if period.started_at is None:
        return "missing out_of_stock_at"
    if period.started_at > now:
        return "out_of_stock_at is in the future"
    if period.ended_at is not None:
        if period.ended_at < period.started_at:
            return "back_in_stock_at is before out_of_stock_at"
        if period.ended_at > now + timedelta(days=1):
            return "back_in_stock_at is in the future"

    end = period.ended_at or datetime.max
    for other in siblings:
        if other.id == period.id or other.started_at is None:
            continue
        other_end = other.ended_at or datetime.max
        same_start = other.started_at == period.started_at
        if same_start or (other.started_at < end and period.started_at < other_end):
            return f"overlaps OOS period {other.id}"
    return None


def baseline_length(duration: timedelta) -> timedelta:
    """Same as the OOS up to 7 days; 30 days for anything longer."""
    if duration <= timedelta(0):
        return timedelta(0)
    return duration if duration <= MATCHED_BASELINE_LIMIT else LONG_BASELINE


def baseline_window(
    oos_start: datetime, duration: timedelta, siblings: Sequence[OosPeriod]
) -> Tuple[datetime, datetime, bool]:
    """Returns (baseline_start, baseline_end, shortened by an earlier OOS period).

    The window ends at oos_start and is as long as the OOS up to 7 days, or 30 days for a
    longer OOS. It is moved forward past the end of any earlier OOS period that reaches into it.
    """
    start = oos_start - baseline_length(duration)
    shortened = False
    for other in siblings:
        if other.started_at is None or other.started_at >= oos_start:
            continue
        other_end = min(other.ended_at or oos_start, oos_start)
        if other_end > start:
            start = other_end
            shortened = True
    return start, oos_start, shortened


def aggregate_sales(
    lines: Iterable[OrderLine], start: datetime, end: datetime
) -> SalesTotals:
    """Totals for lines with start <= ordered_at < end."""
    order_ids = set()
    units = 0
    revenue = Decimal("0")
    for line in lines:
        if start <= line.ordered_at < end and line.quantity > 0:
            order_ids.add(line.order_id)
            units += line.quantity
            revenue += line.revenue
    return SalesTotals(len(order_ids), units, revenue)


def line_discount(allocated: Any, total_discount: Any) -> Decimal:
    """The line's discount: allocations if present, else total_discount. Never both."""
    chosen = allocated if allocated is not None else total_discount
    return Decimal(str(chosen or 0))


def line_revenue(quantity: Any, price: Any, allocated: Any, total_discount: Any) -> Decimal:
    """quantity * unit price - whole-line discount, treating NULL as zero."""
    return Decimal(int(quantity or 0)) * Decimal(str(price or 0)) - line_discount(
        allocated, total_discount
    )


def project(amount: Decimal, baseline: timedelta, duration: timedelta) -> Decimal:
    """amount observed over baseline, scaled to duration."""
    return amount * Decimal(int(duration.total_seconds())) / Decimal(int(baseline.total_seconds()))


def determine_status(
    baseline: timedelta, totals: SalesTotals, flags: Sequence[str]
) -> Tuple[str, Optional[str]]:
    if baseline < MIN_BASELINE:
        return STATUS_INSUFFICIENT_DATA, "baseline shorter than 24 hours"
    if totals.orders == 0 or totals.revenue <= 0:
        return STATUS_INSUFFICIENT_DATA, "no sales revenue in the baseline"
    if _LOW_CONFIDENCE_FLAGS.intersection(flags):
        return STATUS_LOW_CONFIDENCE, None
    if MIN_BASELINE_ORDERS_FOR_OK is not None and totals.orders < MIN_BASELINE_ORDERS_FOR_OK:
        return STATUS_LOW_CONFIDENCE, "few orders in the baseline"
    return STATUS_OK, None


def calculate_estimate(
    period: OosPeriod,
    siblings: Sequence[OosPeriod],
    lines: Sequence[OrderLine],
    tracking_start: Optional[datetime],
    now: datetime,
) -> Estimate:
    """Estimates one OOS period.

    siblings: every recorded period of the same variant. lines: the variant's non-cancelled
    order lines covering at least [baseline start, effective end). tracking_start: the
    brand's earliest recorded out_of_stock_at, the earliest point history can be trusted.
    """
    is_open = period.ended_at is None and not period.problem
    estimate = Estimate(
        oos_period_id=period.id,
        product_id=period.product_id,
        variant_id=period.variant_id,
        oos_started_at=period.started_at,
        effective_end_at=None,
        is_open=is_open,
        calculated_at=now,
    )

    reason = validate_period(period, siblings, now)
    if reason:
        estimate.calculation_status = STATUS_INVALID_HISTORY
        estimate.status_reason = reason[:255]
        return estimate

    end, capped = effective_end(period, now)
    estimate.effective_end_at = end
    duration = end - period.started_at

    flags: List[str] = []
    if is_open:
        flags.append(FLAG_PROVISIONAL)
    if capped:
        flags.append(FLAG_CAPPED)
    if duration < SHORT_OOS_THRESHOLD:
        flags.append(FLAG_SHORT_OOS)

    start, baseline_end, shortened = baseline_window(period.started_at, duration, siblings)
    baseline = baseline_end - start
    if shortened:
        flags.append(FLAG_BASELINE_SHORTENED)

    unreadable_sibling = any(other.id != period.id and other.problem for other in siblings)
    if unreadable_sibling or (tracking_start is not None and start < tracking_start):
        flags.append(FLAG_BASELINE_UNVERIFIED)

    has_earlier_closed = any(
        other.ended_at is not None and other.ended_at <= period.started_at
        for other in siblings
        if other.id != period.id
    )
    if (
        not has_earlier_closed
        and tracking_start is not None
        and period.started_at - tracking_start <= START_UNCERTAIN_WINDOW
    ):
        flags.append(FLAG_START_UNCERTAIN)

    if aggregate_sales(lines, period.started_at, end).orders:
        flags.append(FLAG_SALES_DURING_OOS)

    totals = aggregate_sales(lines, start, baseline_end)
    status, status_reason = determine_status(baseline, totals, flags)

    estimate.flags = flags
    estimate.calculation_status = status
    estimate.status_reason = status_reason
    estimate.baseline_started_at = start
    estimate.baseline_ended_at = baseline_end
    estimate.baseline_duration_hours = _round(_hours(baseline), "0.0001")
    estimate.baseline_orders = totals.orders
    estimate.baseline_units = totals.units
    estimate.baseline_revenue = _round(totals.revenue)

    if status != STATUS_INSUFFICIENT_DATA:
        estimate.baseline_revenue_rate = _round(totals.revenue / _hours(baseline), "0.000001")
        estimate.estimated_lost_revenue = _round(project(totals.revenue, baseline, duration))
        estimate.estimated_lost_units = _round(project(Decimal(totals.units), baseline, duration))
    return estimate


def needs_calculation(
    period: OosPeriod, stored_is_open: Optional[bool], now: datetime
) -> bool:
    """stored_is_open is None when no estimate exists yet.

    Closed periods are recalculated for 7 days after closure, then left frozen.
    """
    if stored_is_open is None or period.ended_at is None or period.problem:
        return True
    if stored_is_open:  # closed since the last run: always write the final figure
        return True
    return now - period.ended_at <= RECALC_WINDOW


# ---------------------------------------------------------------------------
# Database access
# ---------------------------------------------------------------------------
def has_column(cursor, table: str, column: str) -> bool:
    cursor.execute(f"SHOW COLUMNS FROM {table} LIKE '{column}'")
    return bool(cursor.fetchall())


def ensure_table(cursor) -> None:
    cursor.execute(TABLE_DDL)
    # Tables created before currency was stored get the column added in place.
    if not has_column(cursor, "oos_lost_revenue_estimates", "currency"):
        cursor.execute(
            "ALTER TABLE oos_lost_revenue_estimates "
            "ADD COLUMN currency CHAR(3) NULL AFTER estimated_lost_revenue"
        )
        logger.info("Added currency column to oos_lost_revenue_estimates.")


def normalize_currency(value: Any) -> Optional[str]:
    """An ISO 4217 code such as 'INR' or 'USD', or None if the value is not one."""
    if value is None:
        return None
    code = _text(value).strip().upper()
    return code if len(code) == 3 and code.isalpha() else None


def detect_store_currency(cursor) -> Optional[str]:
    """Fallback when the run's own order lines carried no currency.

    Stops at the first order that has one; shops rarely change currency.
    """
    cursor.execute(
        "SELECT currency FROM shopify_orders "
        "WHERE currency IS NOT NULL AND currency <> '' LIMIT 1"
    )
    rows = cursor.fetchall()
    return normalize_currency(rows[0]["currency"]) if rows else None


def choose_store_currency(seen: Dict[str, datetime]) -> Optional[str]:
    """The most recently used code among the order lines read in this run."""
    if not seen:
        return None
    if len(seen) > 1:
        logger.warning(
            "shopify_orders contains several currencies %s; using the most recent one.",
            sorted(seen),
        )
    return max(seen, key=lambda code: (seen[code], code))


class MissingOrdersIndexError(RuntimeError):
    pass


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


def has_orders_index(cursor) -> bool:
    """True if any index on shopify_orders starts with (variant_id, created_date)."""
    cursor.execute("SHOW INDEX FROM shopify_orders")
    indexes: Dict[str, Dict[int, str]] = defaultdict(dict)
    for row in cursor.fetchall():
        indexes[_text(row["Key_name"])][int(row["Seq_in_index"])] = _text(
            row["Column_name"]
        ).lower()
    return any(
        tuple(columns.get(position) for position in (1, 2)) == ORDERS_INDEX_COLUMNS
        for columns in indexes.values()
    )


def ensure_orders_index(cursor) -> bool:
    """Creates the order lookup index unless an equivalent exists. True if created.

    Run deliberately (--ensure-index or the migration), never by the hourly worker:
    shopify_orders belongs to the order pipeline and may be large.
    """
    if has_orders_index(cursor):
        return False
    parts = []
    for column in ORDERS_INDEX_COLUMNS:
        cursor.execute(f"SHOW COLUMNS FROM shopify_orders LIKE '{column}'")
        rows = cursor.fetchall()
        if not rows:
            raise RuntimeError(f"shopify_orders has no column {column}")
        # TEXT columns can only be indexed by prefix.
        is_text = "text" in _text(rows[0]["Type"]).lower()
        parts.append(f"{column}(50)" if is_text else column)
    cursor.execute(
        f"CREATE INDEX {ORDERS_INDEX_NAME} ON shopify_orders ({', '.join(parts)}) "
        "ALGORITHM=INPLACE LOCK=NONE"
    )
    return True


def period_from_row(row: Dict[str, Any]) -> OosPeriod:
    problems: List[str] = []

    def positive_int(name: str) -> Optional[int]:
        try:
            value = int(row.get(name))
        except (TypeError, ValueError):
            return None
        return value if value > 0 else None

    def timestamp(name: str) -> Optional[datetime]:
        try:
            return parse_db_datetime(row.get(name))
        except ValueError:
            problems.append(f"malformed {name}")
            return None

    started_at = timestamp("out_of_stock_at")
    ended_at = timestamp("back_in_stock_at")
    return OosPeriod(
        id=int(row["id"]),
        product_id=positive_int("product_id"),
        variant_id=positive_int("variant_id"),
        started_at=started_at,
        ended_at=ended_at,
        problem="; ".join(problems) or None,
    )


def fetch_periods(cursor) -> Tuple[List[OosPeriod], int]:
    """Returns (periods, number of rows too broken to identify)."""
    cursor.execute(
        "SELECT id, product_id, variant_id, out_of_stock_at, back_in_stock_at "
        "FROM inventory_oos_history"
    )
    periods: List[OosPeriod] = []
    unreadable = 0
    for row in cursor.fetchall():
        try:
            periods.append(period_from_row(row))
        except Exception as exc:
            unreadable += 1
            logger.warning("Unreadable inventory_oos_history row: %s", exc)
    return periods, unreadable


def fetch_stored_state(cursor) -> Dict[int, bool]:
    """oos_period_id -> is_open of the stored estimate."""
    cursor.execute(
        "SELECT oos_period_id, is_open FROM oos_lost_revenue_estimates WHERE calc_version = %s",
        (CALC_VERSION,),
    )
    return {int(row["oos_period_id"]): bool(row["is_open"]) for row in cursor.fetchall()}


def build_order_lines_query(
    variant_ids: Sequence[int],
    first_date: date,
    last_date: date,
    include_currency: bool = True,
) -> Tuple[str, Tuple[Any, ...]]:
    """Non-cancelled lines for the variants between two store-local dates (inclusive).

    product_id and variant_id are strings in shopify_orders, so parameters are strings too.
    """
    placeholders = ", ".join(["%s"] * len(variant_ids))
    currency = "o.currency" if include_currency else "NULL AS currency"
    sql = f"""
        SELECT o.order_id, o.product_id, o.variant_id, o.created_date, o.created_time,
               o.line_item_quantity, o.line_item_price,
               o.discount_amount_per_line_item, o.line_item_total_discount,
               {currency}
        FROM shopify_orders o
        WHERE o.variant_id IN ({placeholders})
          AND o.created_date >= %s
          AND o.created_date <= %s
          AND NOT EXISTS (
              SELECT 1 FROM returns_fact r
              WHERE r.order_id = o.order_id
                AND r.event_type IN ('CANCEL', 'CANCEL (RTO)')
          )
    """
    params = (
        *[str(variant_id) for variant_id in variant_ids],
        first_date.isoformat(),
        last_date.isoformat(),
    )
    return sql, params


def fetch_order_lines(
    cursor,
    ranges: Dict[VariantKey, Tuple[datetime, datetime]],
    store_timezone: str,
    currencies: Optional[Dict[str, datetime]] = None,
    include_currency: bool = True,
) -> Tuple[Dict[VariantKey, List[OrderLine]], Dict[VariantKey, str]]:
    """Fetches lines for each variant's UTC range, in batches.

    Returns (lines per variant, error per variant whose lines could not be read). A variant
    with an error must not be estimated: missing lines would understate it silently.
    If currencies is given, it is filled with each currency code seen -> latest order time.
    """
    lines: Dict[VariantKey, List[OrderLine]] = defaultdict(list)
    errors: Dict[VariantKey, str] = {}
    # Sorted by range start so one batch does not stretch across unrelated dates.
    ordered = sorted(ranges, key=lambda key: (ranges[key][0], key))

    for index in range(0, len(ordered), VARIANT_CHUNK_SIZE):
        chunk = ordered[index : index + VARIANT_CHUNK_SIZE]
        wanted = set(chunk)
        first = utc_to_store(min(ranges[key][0] for key in chunk), store_timezone)
        last = utc_to_store(max(ranges[key][1] for key in chunk), store_timezone)
        sql, params = build_order_lines_query(
            sorted({variant_id for _product_id, variant_id in chunk}),
            first.date(),
            last.date(),
            include_currency,
        )
        try:
            cursor.execute(sql, params)
            rows = cursor.fetchall()
        except Exception as exc:
            logger.exception("Order line query failed for %s variants: %s", len(chunk), exc)
            errors.update({key: str(exc) for key in chunk})
            continue

        for row in rows:
            try:
                key = (int(row["product_id"]), int(row["variant_id"]))
            except (TypeError, ValueError):
                continue
            if key not in wanted:
                continue
            try:
                local = parse_order_timestamp(row["created_date"], row["created_time"])
                ordered_at = store_to_utc(local, store_timezone)
                code = normalize_currency(row.get("currency"))
                if currencies is not None and code is not None:
                    currencies[code] = max(currencies.get(code, ordered_at), ordered_at)
                lines[key].append(
                    OrderLine(
                        order_id=str(row["order_id"]),
                        ordered_at=ordered_at,
                        quantity=int(row["line_item_quantity"] or 0),
                        revenue=line_revenue(
                            row["line_item_quantity"],
                            row["line_item_price"],
                            row["discount_amount_per_line_item"],
                            row["line_item_total_discount"],
                        ),
                    )
                )
            except Exception as exc:
                errors[key] = f"unreadable order line {row.get('order_id')}: {exc}"
    return lines, errors


def build_upsert_sql() -> str:
    columns = ", ".join(ESTIMATE_COLUMNS)
    placeholders = ", ".join(["%s"] * len(ESTIMATE_COLUMNS))
    updates = ", ".join(
        f"{column} = VALUES({column})"
        for column in ESTIMATE_COLUMNS
        if column not in {"oos_period_id", "calc_version"}
    )
    return (
        f"INSERT INTO oos_lost_revenue_estimates ({columns}) VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {updates}"
    )


def upsert_estimates(cursor, estimates: Sequence[Estimate]) -> int:
    """Writes the estimates and returns how many failed. One bad row does not block the rest."""
    sql = build_upsert_sql()
    failed = 0
    for index in range(0, len(estimates), UPSERT_CHUNK_SIZE):
        chunk = estimates[index : index + UPSERT_CHUNK_SIZE]
        try:
            cursor.executemany(sql, [estimate.row() for estimate in chunk])
        except Exception as exc:
            logger.warning("Batch upsert failed, retrying row by row: %s", exc)
            for estimate in chunk:
                try:
                    cursor.execute(sql, estimate.row())
                except Exception as row_exc:
                    failed += 1
                    logger.error(
                        "Could not store estimate for oos_period_id=%s: %s",
                        estimate.oos_period_id,
                        row_exc,
                    )
    return failed


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
def run_for_database(
    cursor,
    connection,
    store_timezone: str,
    now: Optional[datetime] = None,
    recalculate_all: bool = False,
) -> Dict[str, int]:
    """Calculates and stores estimates for one brand database. cursor returns dict rows."""
    now = now or utc_now()
    ensure_table(cursor)
    if not has_orders_index(cursor):
        raise MissingOrdersIndexError(
            "shopify_orders has no (variant_id, created_date) index; refusing to scan the "
            "table. Run: python oos_lost_revenue.py --ensure-index"
        )
    periods, unreadable = fetch_periods(cursor)
    stored = fetch_stored_state(cursor)

    by_variant: Dict[VariantKey, List[OosPeriod]] = defaultdict(list)
    for period in periods:
        if period.key is not None:
            by_variant[period.key].append(period)
    tracking_start = min(
        (period.started_at for period in periods if period.started_at is not None), default=None
    )

    targets = [
        period
        for period in periods
        if recalculate_all or needs_calculation(period, stored.get(period.id), now)
    ]

    ranges: Dict[VariantKey, Tuple[datetime, datetime]] = {}
    for period in targets:
        if period.key is None or validate_period(period, by_variant[period.key], now):
            continue
        end, _capped = effective_end(period, now)
        low = period.started_at - MAX_BASELINE
        current = ranges.get(period.key)
        ranges[period.key] = (
            (low, end) if current is None else (min(current[0], low), max(current[1], end))
        )
    include_currency = has_column(cursor, "shopify_orders", "currency")
    seen_currencies: Dict[str, datetime] = {}
    lines, errors = fetch_order_lines(
        cursor, ranges, store_timezone, seen_currencies, include_currency
    )
    currency = choose_store_currency(seen_currencies)
    if currency is None and include_currency:
        currency = detect_store_currency(cursor)
    if currency is None:
        logger.warning(
            "Store currency unknown (shopify_orders.currency %s); estimates are stored "
            "with currency NULL.",
            "is empty" if include_currency else "does not exist",
        )

    estimates: List[Estimate] = []
    failures = unreadable
    for period in targets:
        try:
            if period.key in errors:
                raise RuntimeError(errors[period.key])
            siblings = by_variant.get(period.key, [period])
            estimate = calculate_estimate(
                period, siblings, lines.get(period.key, []), tracking_start, now
            )
            estimate.currency = currency
            estimates.append(estimate)
        except Exception as exc:
            failures += 1
            logger.error("OOS estimate failed for oos_period_id=%s: %s", period.id, exc)

    write_failures = upsert_estimates(cursor, estimates)
    if currency is not None:
        # Frozen rows written before currency was stored are not recalculated; label them.
        cursor.execute(
            "UPDATE oos_lost_revenue_estimates SET currency = %s WHERE currency IS NULL",
            (currency,),
        )
    connection.commit()
    logger.info("OOS revenue-at-risk amounts are in store currency %s.", currency or "UNKNOWN")

    statuses = Counter(estimate.calculation_status for estimate in estimates)
    return {
        "periods": len(periods) + unreadable,
        "processed": len(targets),
        "skipped_frozen": len(periods) - len(targets),
        "stored": len(estimates) - write_failures,
        "ok": statuses[STATUS_OK],
        "low_confidence": statuses[STATUS_LOW_CONFIDENCE],
        "insufficient_data": statuses[STATUS_INSUFFICIENT_DATA],
        "invalid_history": statuses[STATUS_INVALID_HISTORY],
        "open": sum(1 for estimate in estimates if estimate.is_open),
        "capped": sum(1 for estimate in estimates if FLAG_CAPPED in estimate.flags),
        "failed": failures + write_failures,
    }


def run_oos_revenue_cycle(
    get_active_brands: Callable[[], List[Any]],
    get_db_cursor: Callable[[int], Any],
    log_prefix: Callable[[Any], str],
    brand_ids: Optional[Sequence[int]] = None,
    now: Optional[datetime] = None,
    recalculate_all: bool = False,
) -> Dict[str, int]:
    """Runs the job for every active brand. A failing brand does not stop the others."""
    totals: Counter = Counter()
    for brand in get_active_brands():
        if brand_ids is not None and brand.brand_id not in brand_ids:
            continue
        started = time_module.monotonic()
        try:
            with get_db_cursor(brand.brand_id) as (_, cursor, connection):
                counts = run_for_database(
                    cursor,
                    connection,
                    brand.store_timezone,
                    now=now,
                    recalculate_all=recalculate_all,
                )
        except MissingOrdersIndexError as exc:
            totals["failed_brands"] += 1
            logger.error("%s OOS revenue-at-risk run skipped: %s", log_prefix(brand), exc)
            continue
        except Exception as exc:
            totals["failed_brands"] += 1
            logger.exception("%s OOS revenue-at-risk run failed: %s", log_prefix(brand), exc)
            continue

        totals.update(counts)
        totals["brands"] += 1
        logger.info(
            "%s OOS revenue-at-risk run complete in %.1fs. %s",
            log_prefix(brand),
            time_module.monotonic() - started,
            " ".join(f"{name}={value}" for name, value in counts.items()),
        )
    totals.setdefault("brands", 0)
    totals.setdefault("failed_brands", 0)
    return dict(totals)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Calculate estimated revenue at risk from variant stockouts."
    )
    parser.add_argument("--brand-id", type=int, action="append", help="Limit to this brand.")
    parser.add_argument(
        "--recalculate-all",
        action="store_true",
        help="Also recalculate frozen estimates.",
    )
    parser.add_argument(
        "--ensure-index",
        action="store_true",
        help="Only create the shopify_orders index where it is missing, then exit.",
    )
    args = parser.parse_args(argv)

    import inventory_trigger_api as pipeline  # imported late: it imports this module

    if args.ensure_index:
        failed = False
        for brand in pipeline.get_active_brands():
            if args.brand_id and brand.brand_id not in args.brand_id:
                continue
            try:
                with pipeline.get_db_cursor(brand.brand_id) as (_, cursor, _connection):
                    created = ensure_orders_index(cursor)
                logger.info(
                    "%s Orders index %s.",
                    pipeline.log_prefix(brand),
                    "created" if created else "already present",
                )
            except Exception as exc:
                failed = True
                logger.exception("%s Index creation failed: %s", pipeline.log_prefix(brand), exc)
        return 1 if failed else 0

    result = run_oos_revenue_cycle(
        pipeline.get_active_brands,
        pipeline.get_db_cursor,
        pipeline.log_prefix,
        brand_ids=args.brand_id,
        recalculate_all=args.recalculate_all,
    )
    logger.info("OOS revenue-at-risk totals: %s", result)
    return 1 if result.get("failed") or result.get("failed_brands") else 0


if __name__ == "__main__":
    sys.exit(main())
