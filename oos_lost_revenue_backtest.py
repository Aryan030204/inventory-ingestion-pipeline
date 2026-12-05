"""Backtest and real-data validation for the revenue-at-risk baseline. READ-ONLY.

A window in which the variant was in stock is treated as if it were a stockout. The
revenue predicted from the sales before it is compared with the sales inside it.

Models (D is the simulated stockout duration):
    A   baseline = D up to 7 days, else 30 days    the production rule
    B1  baseline = min(max(D, 24 hours), 7 days)
    B2  baseline = 7 days

Simulated durations go up to 7 days, so 7 days of history before each window is enough for
every model.

"raw" metrics score the rate formula on every window, so durations under 24 hours can still
be compared. "production" metrics score only windows that would get a number under the
production rules (baseline of 24 hours or more, with sales).

A window is eligible only if the variant has no recorded OOS in the 7 days before it or
during it, and that whole span is after the brand's earliest OOS record. All models are
scored on the same windows. Windows of one duration do not overlap.

    python oos_lost_revenue_backtest.py --fixture          synthetic data, no database
    python oos_lost_revenue_backtest.py [--brand-id N] [--csv-out FILE]    real brand data

Real-data mode opens a READ ONLY transaction, allows only SELECT/SHOW/EXPLAIN, writes nothing
to any database and starts no worker. It also reports the orders indexes, the revenue query
plan and how the two discount columns reconcile with the order-level discount.
"""

import argparse
import csv
import json
import random
import sys
from bisect import bisect_left
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence

import oos_lost_revenue as core

DURATIONS = (
    ("1h", timedelta(hours=1)),
    ("6h", timedelta(hours=6)),
    ("12h", timedelta(hours=12)),
    ("24h", timedelta(hours=24)),
    ("3d", timedelta(days=3)),
    ("7d", timedelta(days=7)),
)
# Longest baseline any model needs for the durations above.
LOOKBACK = timedelta(days=7)
MODELS = {
    "A": core.baseline_length,
    "B1": lambda duration: min(max(duration, core.MIN_BASELINE), LOOKBACK),
    "B2": lambda duration: LOOKBACK,
}
# Used only to report a low-confidence share and error by volume; production has no
# order-count threshold.
REPORT_ORDER_THRESHOLD = 5
ORDER_BUCKETS = ((0, 0, "0"), (1, 1, "1"), (2, 4, "2-4"), (5, 9, "5-9"), (10, None, "10+"))
READ_ONLY_PREFIXES = ("select", "show", "explain")
MIN_VARIANT_ORDERS = 10

# How much evidence is needed before recommending a different production model.
MIN_SAMPLES_FOR_VERDICT = 100
MIN_VARIANTS_FOR_VERDICT = 10
MATERIAL_WAPE_IMPROVEMENT = 0.10  # relative
MAX_BIAS_WORSENING = 0.05


@dataclass(frozen=True)
class Sample:
    model: str
    duration: str
    variant: core.VariantKey
    window_start: datetime
    predicted: float
    actual: float
    baseline_orders: int
    insufficient: bool


def generate_samples(
    periods: Sequence[core.OosPeriod],
    lines: Dict[core.VariantKey, Sequence[core.OrderLine]],
    history_start: Optional[datetime],
    data_end: datetime,
    min_variant_orders: int = MIN_VARIANT_ORDERS,
):
    """Returns (samples, exclusion counts)."""
    exclusions: Counter = Counter()
    samples: List[Sample] = []
    if history_start is None:
        exclusions["variants: no trustworthy history start (no OOS records)"] += len(lines)
        return samples, exclusions

    blocked: Dict[core.VariantKey, List] = defaultdict(list)
    for period in periods:
        if period.key is None:
            continue
        # An unreadable or open period blocks everything from its start onwards.
        blocked[period.key].append(
            (
                period.started_at or datetime.min,
                datetime.max if period.problem or period.ended_at is None else period.ended_at,
            )
        )

    for key in sorted(lines):
        variant_lines = sorted(lines[key], key=lambda line: line.ordered_at)
        order_times = [line.ordered_at for line in variant_lines]
        usable = [
            line for line in variant_lines if history_start <= line.ordered_at < data_end
        ]
        if len({line.order_id for line in usable}) < min_variant_orders:
            exclusions["variants: too few orders"] += 1
            continue
        # A variant cannot be assumed in stock before its first sale.
        first_start = max(history_start, usable[0].ordered_at) + LOOKBACK

        for label, duration in DURATIONS:
            window_start = first_start
            if window_start + duration > data_end:
                exclusions[f"variants: not enough history for {label}"] += 1
                continue
            while window_start + duration <= data_end:
                window_end = window_start + duration
                span_start = window_start - LOOKBACK
                if any(
                    start < window_end and end > span_start for start, end in blocked.get(key, [])
                ):
                    exclusions[f"windows: known OOS in baseline or window ({label})"] += 1
                    window_start = window_end
                    continue

                nearby = variant_lines[
                    bisect_left(order_times, span_start) : bisect_left(order_times, window_end)
                ]
                actual = core.aggregate_sales(nearby, window_start, window_end).revenue
                for model, baseline_for in MODELS.items():
                    baseline = baseline_for(duration)
                    totals = core.aggregate_sales(nearby, window_start - baseline, window_start)
                    status, _reason = core.determine_status(baseline, totals, [])
                    samples.append(
                        Sample(
                            model=model,
                            duration=label,
                            variant=key,
                            window_start=window_start,
                            predicted=float(core.project(totals.revenue, baseline, duration)),
                            actual=float(actual),
                            baseline_orders=totals.orders,
                            insufficient=status == core.STATUS_INSUFFICIENT_DATA,
                        )
                    )
                window_start = window_end
    return samples, exclusions


def score(samples: Sequence[Sample]) -> Dict[str, Optional[float]]:
    """WAPE = sum|pred - actual| / sum actual. bias = sum(pred - actual) / sum actual."""
    if not samples:
        return {"wape": None, "bias": None, "mae": None}
    absolute = sum(abs(s.predicted - s.actual) for s in samples)
    signed = sum(s.predicted - s.actual for s in samples)
    actual = sum(s.actual for s in samples)
    return {
        "wape": absolute / actual if actual else None,
        "bias": signed / actual if actual else None,
        "mae": absolute / len(samples),
    }


def _percentage(count: int, total: int) -> Optional[float]:
    return 100.0 * count / total if total else None


def summarize(samples: Sequence[Sample]) -> List[Dict[str, Any]]:
    table = []
    for model in MODELS:
        for label, _duration in DURATIONS:
            group = [s for s in samples if s.model == model and s.duration == label]
            estimated = [s for s in group if not s.insufficient]
            row = {
                "model": model,
                "duration": label,
                "sample_count": len(group),
                "variants": len({s.variant for s in group}),
                "zero_estimate_percentage": _percentage(
                    sum(1 for s in group if s.predicted == 0), len(group)
                ),
                "low_confidence_percentage": _percentage(
                    sum(1 for s in estimated if s.baseline_orders < REPORT_ORDER_THRESHOLD),
                    len(group),
                ),
                "insufficient_data_percentage": _percentage(
                    len(group) - len(estimated), len(group)
                ),
                "production_sample_count": len(estimated),
            }
            row.update(score(group))
            row.update(
                {f"production_{name}": value for name, value in score(estimated).items()}
            )
            table.append(row)
    return table


def by_variant(samples: Sequence[Sample]) -> List[Dict[str, Any]]:
    grouped: Dict[core.VariantKey, List[Sample]] = defaultdict(list)
    for sample in samples:
        grouped[sample.variant].append(sample)
    return [
        {"product_id": key[0], "variant_id": key[1], **row}
        for key in sorted(grouped)
        for row in summarize(grouped[key])
        if row["sample_count"]
    ]


def by_order_bucket(
    samples: Sequence[Sample], production_only: bool = False
) -> List[Dict[str, Any]]:
    """Model A error by baseline order count, to judge a low-confidence threshold."""
    table = []
    for low, high, label in ORDER_BUCKETS:
        group = [
            s
            for s in samples
            if s.model == "A"
            and not (production_only and s.insufficient)
            and s.baseline_orders >= low
            and (high is None or s.baseline_orders <= high)
        ]
        table.append({"baseline_orders": label, "sample_count": len(group), **score(group)})
    return table


def select_model(samples: Sequence[Sample]) -> Dict[str, Any]:
    """Compares each model with A on the windows where both give a production estimate."""
    indexed = {
        model: {
            (s.variant, s.duration, s.window_start): s
            for s in samples
            if s.model == model and not s.insufficient
        }
        for model in MODELS
    }
    comparisons = []
    better = []
    enough_for_all = True
    for model in ("B1", "B2"):
        shared = sorted(set(indexed["A"]) & set(indexed[model]))
        a = score([indexed["A"][k] for k in shared])
        b = score([indexed[model][k] for k in shared])
        variants = len({k[0] for k in shared})
        enough = (
            len(shared) >= MIN_SAMPLES_FOR_VERDICT
            and variants >= MIN_VARIANTS_FOR_VERDICT
            and a["wape"] is not None
        )
        enough_for_all = enough_for_all and enough
        improvement = None
        if a["wape"]:
            improvement = (a["wape"] - b["wape"]) / a["wape"]
        comparisons.append(
            {
                "model": model,
                "shared_samples": len(shared),
                "variants": variants,
                "wape_A": a["wape"],
                "wape_model": b["wape"],
                "bias_A": a["bias"],
                "bias_model": b["bias"],
                "relative_wape_improvement": improvement,
            }
        )
        if (
            enough
            and improvement is not None
            and improvement >= MATERIAL_WAPE_IMPROVEMENT
            and abs(b["bias"]) - abs(a["bias"]) <= MAX_BIAS_WORSENING
        ):
            better.append((improvement, model))

    if better:
        verdict = f"{max(better)[1]} is materially better than A; review before changing production"
    elif enough_for_all:
        verdict = "no model is materially better; keep Model A"
    else:
        verdict = "not enough data for a conclusion; keep Model A"
    return {"verdict": verdict, "comparisons": comparisons}


def run_backtest(periods, lines, history_start, data_end, min_variant_orders=MIN_VARIANT_ORDERS):
    samples, exclusions = generate_samples(
        periods, lines, history_start, data_end, min_variant_orders
    )
    return {
        "history_start": str(history_start) if history_start else None,
        "data_end": str(data_end),
        "table": summarize(samples),
        "by_baseline_orders": by_order_bucket(samples),
        "by_baseline_orders_production": by_order_bucket(samples, production_only=True),
        "per_variant": by_variant(samples),
        "selection": select_model(samples),
        "exclusions": dict(exclusions),
    }


def load_database(cursor, store_timezone: str, now: datetime, history_start=None):
    """Reads periods and order lines for one brand (SELECT only)."""
    periods, _unreadable = core.fetch_periods(cursor)
    history_start = history_start or min(
        (p.started_at for p in periods if p.started_at is not None), default=None
    )
    if history_start is None:
        return periods, {}, None, now

    cursor.execute(
        "SELECT DISTINCT product_id, variant_id FROM shopify_orders "
        "WHERE created_date >= %s AND variant_id IS NOT NULL AND product_id IS NOT NULL",
        (core.utc_to_store(history_start, store_timezone).date().isoformat(),),
    )
    ranges = {}
    for row in cursor.fetchall():
        try:
            ranges[(int(row["product_id"]), int(row["variant_id"]))] = (history_start, now)
        except (TypeError, ValueError):
            continue
    lines, errors = core.fetch_order_lines(cursor, ranges, store_timezone)
    for key in errors:
        lines.pop(key, None)
    # Stop at the last ingested order, so an ingestion delay is not read as zero demand.
    latest = max((line.ordered_at for group in lines.values() for line in group), default=now)
    return periods, dict(lines), history_start, min(latest, now)


class ReadOnlyCursor:
    """Refuses anything but a single SELECT, SHOW or EXPLAIN."""

    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, sql, params=()):
        words = sql.split(None, 1)
        if not words or words[0].lower() not in READ_ONLY_PREFIXES or ";" in sql:
            raise PermissionError(f"read-only mode refused: {sql[:60]!r}")
        return self._cursor.execute(sql, params)

    def fetchall(self):
        return self._cursor.fetchall()


@contextmanager
def read_only(cursor, connection, timeout_ms: int = 120_000):
    """A cursor inside a READ ONLY transaction, so the server refuses writes as well."""
    cursor.execute("SET SESSION max_execution_time = %s", (timeout_ms,))
    connection.start_transaction(isolation_level="READ COMMITTED", readonly=True)
    try:
        yield ReadOnlyCursor(cursor)
    finally:
        connection.rollback()


def inspect_orders(cursor, since: str, sample_variants: Sequence[int]) -> Dict[str, Any]:
    """Schema and discount facts from the real database. Aggregates only."""
    cursor.execute("SHOW INDEX FROM shopify_orders")
    indexes: Dict[str, List[str]] = defaultdict(list)
    for row in cursor.fetchall():
        indexes[str(row["Key_name"])].append(str(row["Column_name"]))

    plan: List[Dict[str, Any]] = []
    if sample_variants:
        day = date.fromisoformat(since)
        sql, params = core.build_order_lines_query(
            sample_variants, day, day + timedelta(days=14)
        )
        cursor.execute("EXPLAIN " + sql.strip(), params)
        plan = [
            {name: str(row.get(name)) for name in ("table", "type", "key", "rows")}
            for row in cursor.fetchall()
        ]

    # For discounted orders: which representation adds up to the order's total_discounts?
    cursor.execute(
        """SELECT
            COUNT(*) AS discounted_orders,
            SUM(ABS(allocated - order_discount) <= 0.05) AS allocations_match,
            SUM(ABS(line_total - order_discount) <= 0.05) AS total_discount_match,
            SUM(ABS(chosen - order_discount) <= 0.05) AS chosen_formula_match,
            SUM(max_quantity > 1) AS multi_quantity_orders,
            SUM(max_quantity > 1 AND ABS(chosen - order_discount) <= 0.05)
                AS multi_quantity_match,
            SUM(differing_lines) AS lines_where_both_set_and_differ
        FROM (
            SELECT order_id,
                   MAX(total_discounts) AS order_discount,
                   SUM(COALESCE(discount_amount_per_line_item, 0)) AS allocated,
                   SUM(COALESCE(line_item_total_discount, 0)) AS line_total,
                   SUM(COALESCE(discount_amount_per_line_item, line_item_total_discount, 0))
                       AS chosen,
                   MAX(line_item_quantity) AS max_quantity,
                   SUM(CASE WHEN discount_amount_per_line_item > 0
                             AND line_item_total_discount > 0
                             AND ABS(discount_amount_per_line_item
                                     - line_item_total_discount) > 0.05
                            THEN 1 ELSE 0 END) AS differing_lines
            FROM shopify_orders
            WHERE created_date >= %s
            GROUP BY order_id
        ) per_order
        WHERE order_discount > 0""",
        (since,),
    )
    row = cursor.fetchall()[0]
    discounts = {name: (None if value is None else int(value)) for name, value in row.items()}
    return {"indexes": dict(indexes), "revenue_query_plan": plan, "discount_check": discounts}


def build_fixture(seed: int = 7, variants: int = 24, days: int = 70):
    """Deterministic synthetic sales with a daily cycle and busier weekends.

    It checks that the backtest works. It says nothing about accuracy on real stores.
    """
    rng = random.Random(seed)
    start = datetime(2026, 9, 1)
    end = start + timedelta(days=days)
    hour_weights = [1, 1, 0.5, 0.5, 0.5, 1, 2, 3, 4, 5, 6, 6, 7, 6, 5, 5, 6, 7, 8, 9, 10, 9, 6, 3]
    mean_weight = sum(hour_weights) / 24

    lines: Dict[core.VariantKey, List[core.OrderLine]] = {}
    periods: List[core.OosPeriod] = []
    for index in range(variants):
        key = (1000 + index // 3, 5000 + index)
        daily_rate = rng.choice([0.2, 1, 3, 8, 20])
        price = Decimal(rng.choice([199, 499, 999, 1499]))
        group = []
        order_number = 0
        moment = start
        while moment < end:
            weekend = 1.35 if moment.weekday() >= 5 else 1.0
            chance = daily_rate / 24 * hour_weights[moment.hour] / mean_weight * weekend
            while chance > 0:
                if rng.random() < min(chance, 1.0):
                    order_number += 1
                    quantity = 2 if rng.random() < 0.1 else 1
                    group.append(
                        core.OrderLine(
                            order_id=f"{key[1]}-{order_number}",
                            ordered_at=moment + timedelta(seconds=rng.randrange(3600)),
                            quantity=quantity,
                            revenue=price * quantity,
                        )
                    )
                chance -= 1.0
            moment += timedelta(hours=1)
        lines[key] = group
        if index % 4 == 0:
            oos_start = start + timedelta(days=rng.randrange(10, days - 10))
            oos_end = oos_start + timedelta(hours=rng.choice([5, 30, 72]))
            periods.append(core.OosPeriod(len(periods) + 1, key[0], key[1], oos_start, oos_end))
            lines[key] = [x for x in group if not (oos_start <= x.ordered_at < oos_end)]
    return periods, lines, start, end


def format_report(title: str, report: Dict[str, Any]) -> str:
    def number(value, digits=3):
        return "-" if value is None else f"{value:.{digits}f}"

    out = [
        f"=== {title} ===",
        f"history_start={report['history_start']} data_end={report['data_end']}",
    ]
    if "currency" in report:
        out.append(f"MAE in store currency: {report['currency'] or 'UNKNOWN'}")
    out += [
        "",
        "RAW MODEL ACCURACY (24h floor not applied)",
        "model dur  samples variants   WAPE    bias       MAE  zero%",
    ]
    for r in report["table"]:
        out.append(
            f"{r['model']:<5} {r['duration']:<4} {r['sample_count']:>7} {r['variants']:>8} "
            f"{number(r['wape']):>6} {number(r['bias']):>7} {number(r['mae'], 1):>9} "
            f"{number(r['zero_estimate_percentage'], 1):>6}"
        )
    out += [
        "",
        "PRODUCTION ELIGIBILITY (baseline >= 24h with sales)",
        "model dur  eligible  insuff%  lowconf%*   WAPE    bias       MAE",
    ]
    for r in report["table"]:
        out.append(
            f"{r['model']:<5} {r['duration']:<4} {r['production_sample_count']:>8} "
            f"{number(r['insufficient_data_percentage'], 1):>8} "
            f"{number(r['low_confidence_percentage'], 1):>10} "
            f"{number(r['production_wape']):>6} {number(r['production_bias']):>7} "
            f"{number(r['production_mae'], 1):>9}"
        )
    out.append(
        f"* share with fewer than {REPORT_ORDER_THRESHOLD} baseline orders; reporting only, "
        "production applies no order threshold"
    )
    for heading, name in (
        ("raw, all windows", "by_baseline_orders"),
        ("production-eligible windows", "by_baseline_orders_production"),
    ):
        out += ["", f"Model A by orders in the baseline ({heading}):"]
        for r in report[name]:
            out.append(
                f"  {r['baseline_orders']:<4} samples={r['sample_count']} "
                f"WAPE={number(r['wape'])} bias={number(r['bias'])} MAE={number(r['mae'], 1)}"
            )
    out += ["", "Compared with A on shared production-eligible windows:"]
    for c in report["selection"]["comparisons"]:
        out.append(
            f"  {c['model']}: samples={c['shared_samples']} variants={c['variants']} "
            f"WAPE A={number(c['wape_A'])} model={number(c['wape_model'])} "
            f"bias A={number(c['bias_A'])} model={number(c['bias_model'])} "
            f"relative_improvement={number(c['relative_wape_improvement'])}"
        )
    out += ["", f"Verdict: {report['selection']['verdict']}", "", "Exclusions:"]
    out += [f"  {name}: {count}" for name, count in sorted(report["exclusions"].items())] or [
        "  none"
    ]
    if "database" in report:
        facts = report["database"]
        out += ["", f"shopify_orders indexes: {facts['indexes']}"]
        out += [f"revenue query plan: {step}" for step in facts["revenue_query_plan"]]
        out.append(f"discount check (discounted orders): {facts['discount_check']}")
    return "\n".join(out)


def write_csv(path: str, reports: Dict[str, Dict[str, Any]]) -> None:
    """Per brand, variant, model and duration."""
    rows = [
        {"brand": brand, **row}
        for brand, report in reports.items()
        for row in report["per_variant"]
    ]
    with open(path, "w", newline="", encoding="utf-8") as handle:
        if rows:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Backtest the revenue-at-risk baseline.")
    parser.add_argument("--fixture", action="store_true", help="Use synthetic data.")
    parser.add_argument("--brand-id", type=int, action="append", help="Limit to this brand.")
    parser.add_argument(
        "--history-start",
        type=datetime.fromisoformat,
        help="UTC time from which stock history is known to be reliable.",
    )
    parser.add_argument("--min-variant-orders", type=int, default=MIN_VARIANT_ORDERS)
    parser.add_argument("--json", action="store_true", help="Print JSON.")
    parser.add_argument("--csv-out", help="Write per-variant results to this CSV file.")
    args = parser.parse_args(argv)

    reports: Dict[str, Dict[str, Any]] = {}
    failed = False
    if args.fixture:
        periods, lines, history_start, data_end = build_fixture()
        reports["SYNTHETIC FIXTURE (not evidence about real stores)"] = run_backtest(
            periods, lines, history_start, data_end, args.min_variant_orders
        )
    else:
        import inventory_trigger_api as pipeline

        print("READ-ONLY real-data backtest: no database writes, no worker.", file=sys.stderr)
        for brand in pipeline.get_active_brands():
            if args.brand_id and brand.brand_id not in args.brand_id:
                continue
            try:
                with pipeline.get_db_cursor(brand.brand_id) as (_, cursor, connection):
                    with read_only(cursor, connection) as reader:
                        periods, lines, history_start, data_end = load_database(
                            reader, brand.store_timezone, core.utc_now(), args.history_start
                        )
                        facts = inspect_orders(
                            reader,
                            (history_start or data_end).date().isoformat(),
                            sorted({variant for _, variant in lines})[:200],
                        )
                        currency = core.detect_store_currency(reader)
                reports[brand.brand_name] = run_backtest(
                    periods, lines, history_start, data_end, args.min_variant_orders
                )
                reports[brand.brand_name]["database"] = facts
                reports[brand.brand_name]["currency"] = currency
            except Exception as exc:
                failed = True
                pipeline.logger.exception("%s Backtest failed: %s", pipeline.log_prefix(brand), exc)

    if args.csv_out:
        write_csv(args.csv_out, reports)
    if args.json:
        print(json.dumps(reports, indent=2))
    else:
        print("\n\n".join(format_report(name, report) for name, report in reports.items()))
    return 1 if failed or not reports else 0


if __name__ == "__main__":
    sys.exit(main())
