"""Tests for estimated revenue at risk from variant stockouts.

Unit tests use in-memory SQLite. MySqlIntegrationTests run only when OOS_TEST_MYSQL_HOST is
set (with OOS_TEST_MYSQL_PORT/USER/PASSWORD/DATABASE) and DROP and recreate the tables in
that database, so point them at a throwaway server only.
"""

import os
import re
import sqlite3
import unittest
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import inventory_trigger_api as pipeline
import oos_lost_revenue as core
import oos_lost_revenue_backtest as backtest

H = timedelta(hours=1)
D = timedelta(days=1)
OOS_START = datetime(2026, 11, 20, 14, 0)
NOW = datetime(2026, 12, 1, 12, 0)
OLD_TRACKING = datetime(2026, 9, 1)
IST = "Asia/Kolkata"


def period(pid=1, start=OOS_START, end=OOS_START + 3 * D, product=10, variant=100, problem=None):
    return core.OosPeriod(pid, product, variant, start, end, problem)


def line(at, order="o1", quantity=1, revenue="100"):
    return core.OrderLine(order, at, quantity, Decimal(revenue))


def calculate(target, siblings=None, lines=(), tracking=OLD_TRACKING, now=NOW):
    return core.calculate_estimate(
        target, siblings or [target], list(lines), tracking, now
    )


class BaselineDurationTests(unittest.TestCase):
    def test_baseline_matches_duration_up_to_seven_days_then_thirty_days(self):
        cases = [(H, H), (12 * H, 12 * H), (24 * H, 24 * H), (3 * D, 3 * D),
                 (7 * D, 7 * D), (7 * D + H, 30 * D), (10 * D, 30 * D), (20 * D, 30 * D),
                 (30 * D, 30 * D)]
        for duration, expected in cases:
            with self.subTest(duration=duration):
                start, end, shortened = core.baseline_window(OOS_START, duration, [])
                self.assertEqual((end - start, end, shortened), (expected, OOS_START, False))

    def test_formula_for_revenue_and_units(self):
        estimate = calculate(
            period(end=OOS_START + 10 * D),
            lines=[line(OOS_START - D, quantity=7, revenue="700")],
        )
        # 10-day OOS: 30-day baseline. 700 / 720 h * 240 h.
        self.assertEqual(estimate.baseline_duration_hours, Decimal("720.0000"))
        self.assertEqual(estimate.estimated_lost_revenue, Decimal("233.33"))
        self.assertEqual(estimate.estimated_lost_units, Decimal("2.33"))
        self.assertEqual(estimate.baseline_revenue_rate, Decimal("0.972222"))
        self.assertEqual(estimate.calculation_status, "OK")


class PreviousOosTests(unittest.TestCase):
    def test_clean_baseline(self):
        far = period(2, OOS_START - 20 * D, OOS_START - 19 * D)
        _start, _end, shortened = core.baseline_window(OOS_START, 3 * D, [far])
        self.assertFalse(shortened)

    def test_previous_oos_clips_baseline_and_excludes_its_sales(self):
        earlier = period(2, OOS_START - 5 * D, OOS_START - 2 * D)
        target = period()
        estimate = calculate(
            target,
            [earlier, target],
            [line(OOS_START - 3 * D, "during-earlier", revenue="999"),
             line(OOS_START - D, "clean", revenue="200")],
        )
        self.assertEqual(estimate.baseline_started_at, OOS_START - 2 * D)
        self.assertEqual(estimate.baseline_revenue, Decimal("200.00"))
        self.assertEqual(estimate.estimated_lost_revenue, Decimal("300.00"))
        self.assertIn(core.FLAG_BASELINE_SHORTENED, estimate.flags)
        self.assertEqual(estimate.calculation_status, "LOW_CONFIDENCE")

    def test_latest_of_multiple_previous_periods_wins(self):
        others = [period(2, OOS_START - 3 * D, OOS_START - 2.5 * D),
                  period(3, OOS_START - 2 * D, OOS_START - 1.5 * D)]
        start, _end, shortened = core.baseline_window(OOS_START, 3 * D, others)
        self.assertEqual((start, shortened), (OOS_START - 1.5 * D, True))

    def test_clipped_below_24h_gives_no_number(self):
        earlier = period(2, OOS_START - 2 * D, OOS_START - 23 * H)
        target = period()
        estimate = calculate(target, [earlier, target], [line(OOS_START - H)])
        self.assertEqual(estimate.calculation_status, "INSUFFICIENT_DATA")
        self.assertIsNone(estimate.estimated_lost_revenue)
        self.assertIsNone(estimate.estimated_lost_units)

    def test_no_valid_baseline_at_all(self):
        earlier = period(2, OOS_START - 2 * D, OOS_START)
        target = period()
        estimate = calculate(target, [earlier, target])
        self.assertEqual(estimate.baseline_duration_hours, Decimal("0.0000"))
        self.assertEqual(estimate.calculation_status, "INSUFFICIENT_DATA")


class ValidityTests(unittest.TestCase):
    def assert_invalid(self, target, siblings=None, text=""):
        estimate = calculate(target, siblings)
        self.assertEqual(estimate.calculation_status, "INVALID_HISTORY")
        self.assertIsNone(estimate.estimated_lost_revenue)
        self.assertIn(text, estimate.status_reason)

    def test_normal_and_open_intervals_are_valid(self):
        self.assertIsNone(core.validate_period(period(), [period()], NOW))
        self.assertIsNone(core.validate_period(period(end=None), [period(end=None)], NOW))

    def test_malformed_timestamp_and_missing_identifiers(self):
        row = {"id": 5, "product_id": 10, "variant_id": 100,
               "out_of_stock_at": "yesterday", "back_in_stock_at": None}
        bad = core.period_from_row(row)
        self.assert_invalid(bad, text="malformed out_of_stock_at")
        self.assertFalse(calculate(bad).is_open)
        self.assert_invalid(period(product=None), text="product_id")
        self.assert_invalid(period(start=None), text="missing out_of_stock_at")

    def test_end_before_start_and_future_times(self):
        self.assert_invalid(period(end=OOS_START - H), text="before")
        self.assert_invalid(period(start=NOW + D, end=None), text="future")
        self.assert_invalid(period(end=NOW + 3 * D), text="future")

    def test_overlapping_intervals_invalidate_both(self):
        first = period(1, OOS_START, OOS_START + 2 * D)
        second = period(2, OOS_START + D, OOS_START + 3 * D)
        for target in (first, second):
            self.assert_invalid(target, [first, second], "overlaps")

    def test_touching_intervals_do_not_overlap(self):
        first = period(1, OOS_START, OOS_START + D)
        second = period(2, OOS_START + D, OOS_START + 2 * D)
        self.assertIsNone(core.validate_period(second, [first, second], NOW))


class RevenueTests(unittest.TestCase):
    def test_discount_cases(self):
        # (name, quantity, price, allocations, total_discount, expected)
        cases = [
            ("no discount", 1, 100, None, 0, "100"),
            ("both NULL", 2, 100, None, None, "200"),
            ("code discount in allocations only", 1, 100, 20, 0, "80"),
            ("line discount in total_discount only", 1, 100, None, 15, "85"),
            ("both set and equal: subtracted once", 1, 100, 15, 15, "85"),
            ("both set and different: allocations win", 1, 100, 25, 15, "75"),
            ("multiple quantity: discount is per line", 3, 100, 45.5, 0, "254.5"),
            ("explicit zero allocation is not replaced", 1, 100, 0, 15, "100"),
            ("all NULL", None, None, None, None, "0"),
        ]
        for name, quantity, price, allocated, total, expected in cases:
            with self.subTest(name):
                self.assertEqual(
                    core.line_revenue(quantity, price, allocated, total), Decimal(expected)
                )

    def test_multiple_orders_and_lines(self):
        totals = core.aggregate_sales(
            [line(OOS_START, "a", 2, "200"), line(OOS_START, "a", 1, "100"),
             line(OOS_START + H, "b", 1, "100")],
            OOS_START, OOS_START + D,
        )
        self.assertEqual(totals, core.SalesTotals(orders=2, units=4, revenue=Decimal("400")))

    def test_zero_orders_is_insufficient_not_zero(self):
        estimate = calculate(period())
        self.assertEqual(estimate.calculation_status, "INSUFFICIENT_DATA")
        self.assertIsNone(estimate.estimated_lost_revenue)
        self.assertEqual(estimate.baseline_orders, 0)

    def test_fully_discounted_baseline_is_insufficient(self):
        estimate = calculate(period(), lines=[line(OOS_START - D, revenue="0")])
        self.assertEqual(estimate.calculation_status, "INSUFFICIENT_DATA")


class TimeTests(unittest.TestCase):
    def test_ist_conversion_both_ways(self):
        utc = datetime(2026, 11, 28, 14, 17)
        local = core.utc_to_store(utc, IST)
        self.assertEqual(local, datetime(2026, 11, 28, 19, 47))
        self.assertEqual(core.store_to_utc(local, IST), utc)

    def test_dst_store(self):
        zone = "Europe/Berlin"
        self.assertEqual(core.store_to_utc(datetime(2026, 7, 1, 12), zone), datetime(2026, 7, 1, 10))
        self.assertEqual(core.store_to_utc(datetime(2026, 12, 1, 12), zone), datetime(2026, 12, 1, 11))

    def test_order_timestamp_accepts_string_and_mysql_types(self):
        expected = datetime(2026, 11, 28, 9, 5, 7)
        for day, clock in [("2026-11-28", "09:05:07"),
                           (date(2026, 11, 28), timedelta(hours=9, minutes=5, seconds=7)),
                           (date(2026, 11, 28), time(9, 5, 7))]:
            self.assertEqual(core.parse_order_timestamp(day, clock), expected)

    def test_half_open_boundaries(self):
        end = OOS_START + D
        totals = core.aggregate_sales(
            [line(OOS_START, "at-start"), line(end, "at-end")], OOS_START, end
        )
        self.assertEqual(totals.orders, 1)
        self.assertEqual(core.aggregate_sales([line(end, "at-end")], end, end + D).orders, 1)


class OpenOosTests(unittest.TestCase):
    LINES = [line(OOS_START - H, revenue="2400")]

    def test_provisional_estimate_grows_on_recalculation(self):
        target = period(end=None)
        first = calculate(target, lines=self.LINES, now=OOS_START + 24 * H)
        later = calculate(target, lines=self.LINES, now=OOS_START + 48 * H)
        self.assertTrue(first.is_open)
        self.assertIn(core.FLAG_PROVISIONAL, first.flags)
        self.assertEqual(first.calculation_status, "OK")
        self.assertEqual(first.estimated_lost_revenue, Decimal("2400.00"))
        # The baseline grows with the duration, and now holds the same single order.
        self.assertEqual(later.effective_end_at, OOS_START + 48 * H)
        self.assertGreaterEqual(later.estimated_lost_revenue, first.estimated_lost_revenue)

    def test_thirty_day_cap(self):
        start = NOW - 45 * D
        target = period(start=start, end=None)
        estimate = calculate(target, lines=[line(start - D, revenue="700")], tracking=start - 60 * D)
        self.assertEqual(estimate.effective_end_at, start + 30 * D)
        self.assertIn(core.FLAG_CAPPED, estimate.flags)
        self.assertEqual(estimate.baseline_started_at, start - 30 * D)
        self.assertEqual(estimate.estimated_lost_revenue, Decimal("700.00"))

    def test_exactly_thirty_days_is_not_capped_and_closed_is_never_capped(self):
        self.assertFalse(core.effective_end(period(start=NOW - 30 * D, end=None), NOW)[1])
        closed = period(start=NOW - 45 * D, end=NOW - D)
        self.assertEqual(core.effective_end(closed, NOW), (NOW - D, False))


class ClosedOosTests(unittest.TestCase):
    def test_uses_back_in_stock_time(self):
        estimate = calculate(period(end=OOS_START + 43 * H + 25 * timedelta(minutes=1)))
        self.assertFalse(estimate.is_open)
        self.assertEqual(estimate.effective_end_at, datetime(2026, 11, 22, 9, 25))
        self.assertNotIn(core.FLAG_PROVISIONAL, estimate.flags)

    def test_recalculation_window_and_freeze(self):
        recent = period(end=NOW - 7 * D)
        old = period(end=NOW - 7 * D - H)
        self.assertTrue(core.needs_calculation(recent, False, NOW))
        self.assertFalse(core.needs_calculation(old, False, NOW))
        self.assertTrue(core.needs_calculation(old, None, NOW), "never calculated")
        self.assertTrue(core.needs_calculation(old, True, NOW), "closed while job was down")
        self.assertTrue(core.needs_calculation(period(end=None), True, NOW))


class QualityTests(unittest.TestCase):
    def test_short_oos_has_flag_and_no_number(self):
        estimate = calculate(period(end=OOS_START + 12 * H), lines=[line(OOS_START - H)])
        self.assertIn(core.FLAG_SHORT_OOS, estimate.flags)
        self.assertEqual(estimate.calculation_status, "INSUFFICIENT_DATA")
        self.assertEqual(estimate.baseline_duration_hours, Decimal("12.0000"))

    def test_sales_during_oos(self):
        sold = [line(OOS_START - D, "before"), line(OOS_START + H, "during")]
        estimate = calculate(period(), lines=sold)
        self.assertIn(core.FLAG_SALES_DURING_OOS, estimate.flags)
        self.assertEqual(estimate.calculation_status, "LOW_CONFIDENCE")
        self.assertEqual(estimate.baseline_orders, 1)

    def test_start_of_tracking_uncertainty(self):
        estimate = calculate(period(), lines=[line(OOS_START - H)], tracking=OOS_START - D)
        self.assertIn(core.FLAG_START_UNCERTAIN, estimate.flags)
        self.assertIn(core.FLAG_BASELINE_UNVERIFIED, estimate.flags)
        self.assertEqual(estimate.calculation_status, "LOW_CONFIDENCE")

    def test_earlier_closed_period_removes_start_uncertainty(self):
        earlier = period(2, OOS_START - 5 * D, OOS_START - 4 * D)
        target = period()
        estimate = calculate(target, [earlier, target], tracking=earlier.started_at)
        self.assertNotIn(core.FLAG_START_UNCERTAIN, estimate.flags)

    def test_order_threshold_is_off_by_default_and_works_when_set(self):
        lines = [line(OOS_START - H)]
        self.assertEqual(calculate(period(), lines=lines).calculation_status, "OK")
        with mock.patch.object(core, "MIN_BASELINE_ORDERS_FOR_OK", 5):
            self.assertEqual(
                calculate(period(), lines=lines).calculation_status, "LOW_CONFIDENCE"
            )


# ---------------------------------------------------------------------------
# Database behaviour (SQLite)
# ---------------------------------------------------------------------------
class _SqliteCursor:
    """Lets the job's MySQL-style SQL run on SQLite."""

    def __init__(self, connection):
        self._connection = connection
        self._cursor = connection.cursor()
        self._rows = None
        self.queries = []
        self.fail_variant_id = None

    def _translate(self, sql):
        if "CREATE TABLE IF NOT EXISTS oos_lost_revenue_estimates" in sql:
            columns = ", ".join(core.ESTIMATE_COLUMNS)
            return (
                f"CREATE TABLE IF NOT EXISTS oos_lost_revenue_estimates ({columns}, "
                "UNIQUE (oos_period_id, calc_version))"
            )
        if "ON DUPLICATE KEY UPDATE" in sql:
            head, updates = sql.split("ON DUPLICATE KEY UPDATE")
            for column in core.ESTIMATE_COLUMNS:
                updates = updates.replace(f"VALUES({column})", f"excluded.{column}")
            sql = f"{head} ON CONFLICT (oos_period_id, calc_version) DO UPDATE SET {updates}"
        return sql.replace("%s", "?")

    @staticmethod
    def _adapt(params):
        return tuple(
            value.isoformat(" ") if isinstance(value, datetime)
            else float(value) if isinstance(value, Decimal) else value
            for value in params
        )

    def execute(self, sql, params=()):
        self.queries.append(sql)
        self._rows = None
        if sql == "SHOW INDEX FROM shopify_orders":
            self._rows = [
                {"Key_name": index["name"], "Seq_in_index": column["seqno"] + 1,
                 "Column_name": column["name"]}
                for index in self._connection.execute("PRAGMA index_list(shopify_orders)")
                for column in self._connection.execute(f"PRAGMA index_info({index['name']})")
            ]
            return
        shown = re.match(r"SHOW COLUMNS FROM (\w+) LIKE '(\w+)'", sql)
        if shown:
            table, column = shown.groups()
            names = [row["name"] for row in self._connection.execute(f"PRAGMA table_info({table})")]
            self._rows = [{"Field": column, "Type": "varchar(50)"}] if column in names else []
            return
        sql = sql.replace(" ALGORITHM=INPLACE LOCK=NONE", "")
        sql = re.sub(r" AFTER \w+$", "", sql)
        if self.fail_variant_id and params and str(self.fail_variant_id) == params[0]:
            raise RuntimeError("boom")
        self._cursor.execute(self._translate(sql), self._adapt(params))

    def executemany(self, sql, rows):
        self._cursor.executemany(self._translate(sql), [self._adapt(row) for row in rows])

    def fetchall(self):
        if self._rows is not None:
            return self._rows
        return [dict(row) for row in self._cursor.fetchall()]


def _make_database(with_index=True):
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.executescript(
        """
        CREATE TABLE inventory_oos_history (
            id INTEGER PRIMARY KEY, product_id INTEGER, variant_id INTEGER,
            out_of_stock_at TEXT, back_in_stock_at TEXT);
        CREATE TABLE shopify_orders (
            order_id TEXT, product_id TEXT, variant_id TEXT, created_date TEXT,
            created_time TEXT, line_item_quantity INTEGER, line_item_price REAL,
            line_item_total_discount REAL, discount_amount_per_line_item REAL,
            total_discounts REAL, currency TEXT);
        CREATE TABLE returns_fact (order_id TEXT, event_type TEXT);
        """
    )
    if with_index:
        connection.execute(
            f"CREATE INDEX {core.ORDERS_INDEX_NAME} ON shopify_orders (variant_id, created_date)"
        )
    return connection, _SqliteCursor(connection)


def _add_period(db, pid, start, end, product=10, variant=100):
    db.execute(
        "INSERT INTO inventory_oos_history VALUES (?, ?, ?, ?, ?)",
        (pid, product, variant,
         start.isoformat(" ") if isinstance(start, datetime) else start,
         end.isoformat(" ") if end else None),
    )


ORDER_COLUMNS = (
    "order_id, product_id, variant_id, created_date, created_time, line_item_quantity, "
    "line_item_price, line_item_total_discount, discount_amount_per_line_item, "
    "total_discounts, currency"
)


def _add_line(db, order, utc, quantity=1, price=100.0, discount=None, product=10, variant=100,
              allocated=None, order_discount=None, currency="INR"):
    local = core.utc_to_store(utc, IST)
    db.execute(
        f"INSERT INTO shopify_orders ({ORDER_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (order, str(product), str(variant), local.date().isoformat(),
         local.time().isoformat(), quantity, price, discount, allocated, order_discount,
         currency),
    )


def _estimates(db):
    return {
        row["oos_period_id"]: dict(row)
        for row in db.execute("SELECT * FROM oos_lost_revenue_estimates")
    }


class DatabaseTests(unittest.TestCase):
    START = datetime(2026, 11, 28, 14, 17)
    END = datetime(2026, 11, 30, 9, 42)

    def setUp(self):
        self.db, self.cursor = _make_database()

    def run_job(self, now=NOW, **kwargs):
        return core.run_for_database(self.cursor, self.db, IST, now=now, **kwargs)

    def test_timezone_boundaries_discounts_cancellations_and_variants(self):
        _add_period(self.db, 1, self.START, self.END)
        baseline_start = self.START - (self.END - self.START)
        second = timedelta(seconds=1)
        _add_line(self.db, "at-start", baseline_start, quantity=2, price=100, discount=30)
        _add_line(self.db, "last-second", self.START - second)
        _add_line(self.db, "too-early", baseline_start - second, price=5000)
        _add_line(self.db, "at-oos-start", self.START, price=5000)
        _add_line(self.db, "cancelled", self.START - H, price=5000)
        _add_line(self.db, "rto", self.START - H, price=5000)
        _add_line(self.db, "refunded", self.START - H, price=10)
        # Same order, another variant.
        _add_line(self.db, "last-second", self.START - second, price=5000, variant=101)
        self.db.executemany(
            "INSERT INTO returns_fact VALUES (?, ?)",
            [("cancelled", "CANCEL"), ("rto", "CANCEL (RTO)"), ("refunded", "REFUND")],
        )

        self.run_job()
        row = _estimates(self.db)[1]

        self.assertEqual(row["baseline_started_at"], baseline_start.isoformat(" "))
        self.assertEqual(row["baseline_orders"], 3)
        self.assertEqual(row["baseline_units"], 4)
        self.assertEqual(row["baseline_revenue"], 280.0)  # 170 + 100 + 10
        self.assertEqual(row["estimated_lost_revenue"], 280.0)
        self.assertIn("SALES_DURING_OOS", row["quality_flags"])

    def test_running_twice_creates_no_duplicates_and_updates_open_rows(self):
        _add_period(self.db, 1, NOW - 3 * D, None)
        _add_line(self.db, "a", NOW - 3 * D - H, price=300)
        self.run_job(now=NOW - D)
        first = _estimates(self.db)[1]
        self.run_job(now=NOW)
        count = self.db.execute("SELECT COUNT(*) FROM oos_lost_revenue_estimates").fetchone()[0]
        self.assertEqual(count, 1)
        self.assertEqual(_estimates(self.db)[1]["effective_end_at"], NOW.isoformat(" "))
        self.assertNotEqual(first["effective_end_at"], _estimates(self.db)[1]["effective_end_at"])

    def test_open_row_is_finalised_after_closing_then_frozen(self):
        _add_period(self.db, 1, NOW - 40 * D, None)
        self.run_job(now=NOW - 30 * D)
        self.db.execute(
            "UPDATE inventory_oos_history SET back_in_stock_at = ?",
            ((NOW - 20 * D).isoformat(" "),),
        )
        self.assertEqual(self.run_job()["processed"], 1)
        self.assertEqual(_estimates(self.db)[1]["is_open"], 0)
        counts = self.run_job()
        self.assertEqual((counts["processed"], counts["skipped_frozen"]), (0, 1))
        self.assertEqual(self.run_job(recalculate_all=True)["processed"], 1)

    def test_repeated_periods_are_separate_estimates(self):
        _add_period(self.db, 1, NOW - 10 * D, NOW - 9 * D)
        _add_period(self.db, 2, NOW - 5 * D, NOW - 4 * D)
        self.run_job()
        self.assertEqual(sorted(_estimates(self.db)), [1, 2])

    def test_malformed_rows_do_not_stop_other_variants(self):
        _add_period(self.db, 1, "garbage", None)
        _add_period(self.db, 2, NOW - 3 * D, NOW - 2 * D, product=None, variant=None)
        _add_period(self.db, 3, NOW - 5 * D, NOW - 4 * D, variant=300)
        _add_line(self.db, "a", NOW - 5 * D - H, variant=300)
        counts = self.run_job()
        self.assertEqual(counts["invalid_history"], 2)
        self.assertEqual(_estimates(self.db)[3]["estimated_lost_revenue"], 100.0)

    def test_unreadable_order_line_fails_only_that_variant(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D, variant=100)
        _add_period(self.db, 2, NOW - 5 * D, NOW - 4 * D, variant=200)
        self.db.execute(
            f"INSERT INTO shopify_orders ({ORDER_COLUMNS}) "
            "VALUES ('x', '10', '100', ?, 'noon', 1, 1, 0, 0, 0, 'INR')",
            ((NOW - 5 * D).date().isoformat(),),
        )
        counts = self.run_job()
        self.assertEqual(counts["failed"], 1)
        self.assertEqual(sorted(_estimates(self.db)), [2])

    def test_failed_batch_query_is_counted_and_writes_nothing_for_it(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        self.cursor.fail_variant_id = 100
        counts = self.run_job()
        self.assertEqual((counts["failed"], counts["stored"]), (1, 0))

    def test_order_lines_are_fetched_in_batches(self):
        for index in range(1, 451):
            _add_period(self.db, index, NOW - 5 * D, NOW - 4 * D, variant=index)
        self.run_job()
        queries = [q for q in self.cursor.queries if "SELECT o.order_id" in q]
        self.assertEqual(len(queries), 3)
        self.assertEqual(len(_estimates(self.db)), 450)

    def test_one_failing_brand_does_not_stop_others(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        brands = [SimpleNamespace(brand_id=i, store_timezone=IST) for i in (1, 2)]

        @contextmanager
        def get_cursor(brand_id):
            if brand_id == 1:
                raise RuntimeError("no connection")
            yield brands[1], self.cursor, self.db

        totals = core.run_oos_revenue_cycle(
            lambda: brands, get_cursor, lambda brand: "[t]", now=NOW
        )
        self.assertEqual((totals["brands"], totals["failed_brands"], totals["stored"]), (1, 1, 1))


class DiscountQueryTests(unittest.TestCase):
    def test_multiple_lines_and_both_discount_columns_through_the_job(self):
        db, cursor = _make_database()
        start = NOW - 5 * D
        _add_period(db, 1, start, start + D)
        at = start - H
        _add_line(db, "a", at, quantity=3, price=100, allocated=45, discount=0)  # 255
        _add_line(db, "a", at, quantity=1, price=100, discount=10)  # 90
        _add_line(db, "b", at, quantity=2, price=100, allocated=20, discount=20)  # 180
        _add_line(db, "c", at, quantity=1, price=100, allocated=30, discount=5)  # 70
        _add_line(db, "d", at, quantity=1, price=100)  # 100
        core.run_for_database(cursor, db, IST, now=NOW)
        row = _estimates(db)[1]
        self.assertEqual(row["baseline_revenue"], 695.0)
        self.assertEqual((row["baseline_orders"], row["baseline_units"]), (4, 8))


class OrdersIndexTests(unittest.TestCase):
    def test_job_refuses_to_run_without_the_index(self):
        db, cursor = _make_database(with_index=False)
        with self.assertRaises(core.MissingOrdersIndexError):
            core.run_for_database(cursor, db, IST, now=NOW)
        self.assertFalse(any("SELECT o.order_id" in q for q in cursor.queries))

    def test_index_is_created_once(self):
        _db, cursor = _make_database(with_index=False)
        self.assertTrue(core.ensure_orders_index(cursor))
        self.assertFalse(core.ensure_orders_index(cursor))
        self.assertTrue(core.has_orders_index(cursor))

    def test_equivalent_index_under_another_name_is_not_duplicated(self):
        db, cursor = _make_database(with_index=False)
        db.execute("CREATE INDEX other ON shopify_orders (variant_id, created_date, order_id)")
        self.assertFalse(core.ensure_orders_index(cursor))

    def test_partial_or_reversed_index_does_not_count(self):
        for columns in ("variant_id", "created_date, variant_id"):
            db, cursor = _make_database(with_index=False)
            db.execute(f"CREATE INDEX other ON shopify_orders ({columns})")
            self.assertFalse(core.has_orders_index(cursor), columns)

    def test_query_filters_the_indexed_columns(self):
        sql, params = core.build_order_lines_query([100, 101], date(2026, 1, 1), date(2026, 1, 8))
        self.assertIn("o.variant_id IN (%s, %s)", sql)
        self.assertIn("o.created_date >= %s", sql)
        self.assertEqual(params, ("100", "101", "2026-01-01", "2026-01-08"))


class ReadOnlyValidationTests(unittest.TestCase):
    def test_writes_are_refused(self):
        inner = mock.Mock()
        cursor = backtest.ReadOnlyCursor(inner)
        for sql in ("INSERT INTO x VALUES (1)", "  update x set a=1", "DELETE FROM x",
                    "CREATE TABLE x (a int)", "SET autocommit=1", "SELECT 1; DELETE FROM x"):
            with self.assertRaises(PermissionError, msg=sql):
                cursor.execute(sql)
        inner.execute.assert_not_called()
        cursor.execute("\n  SELECT 1")
        inner.execute.assert_called_once()

    def test_loading_real_data_only_reads_inside_a_read_only_transaction(self):
        db, cursor = _make_database()
        _add_period(db, 1, NOW - 20 * D, NOW - 19 * D)
        _add_line(db, "a", NOW - 5 * D, allocated=10, order_discount=10)
        connection = mock.Mock()
        proxy = mock.Mock()
        proxy.execute.side_effect = lambda sql, params=(): (
            None if sql.startswith("SET SESSION") else cursor.execute(sql, params)
        )
        proxy.fetchall.side_effect = cursor.fetchall
        before = db.total_changes
        with backtest.read_only(proxy, connection) as reader:
            periods, lines, history_start, _end = backtest.load_database(reader, IST, NOW)
        connection.start_transaction.assert_called_once_with(
            isolation_level="READ COMMITTED", readonly=True
        )
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
        self.assertEqual(db.total_changes, before)
        self.assertEqual((len(periods), list(lines)), (1, [(10, 100)]))
        self.assertEqual(history_start, NOW - 20 * D)

    def test_order_count_buckets_and_per_variant_rows(self):
        periods, lines, start, end = backtest.build_fixture(variants=3, days=30)
        report = backtest.run_backtest(periods, lines, start, end)
        for name in ("by_baseline_orders", "by_baseline_orders_production"):
            self.assertEqual(
                [row["baseline_orders"] for row in report[name]],
                ["0", "1", "2-4", "5-9", "10+"],
            )
        self.assertEqual({row["variant_id"] for row in report["per_variant"]}, {5000, 5001, 5002})
        text = backtest.format_report("x", report)
        self.assertIn("RAW MODEL ACCURACY", text)
        self.assertIn("PRODUCTION ELIGIBILITY", text)


class IntegrationWiringTests(unittest.TestCase):
    def test_service_starts_the_worker(self):
        with mock.patch.object(pipeline, "BACKFILL_MODE", False), \
             mock.patch.object(pipeline, "_background_workers_started", False), \
             mock.patch.object(pipeline, "validate_environment"), \
             mock.patch.object(pipeline, "load_brand_context_cache"), \
             mock.patch.object(pipeline.threading, "Thread") as thread:
            pipeline.start_background_workers()
        targets = [call.kwargs["target"] for call in thread.call_args_list]
        self.assertIn(pipeline.oos_revenue_worker, targets)

    def test_worker_does_nothing_when_stopped_during_startup_wait(self):
        stop = mock.Mock()
        stop.wait.return_value = True
        with mock.patch.object(pipeline, "run_oos_revenue_cycle") as cycle:
            pipeline.oos_revenue_worker(stop)
        cycle.assert_not_called()

    def test_migration_file_matches_the_runtime_table(self):
        sql = (Path(__file__).parent / "migrations" /
               "001_oos_lost_revenue_estimates.sql").read_text(encoding="utf-8")
        self.assertIn(core.TABLE_DDL + ";", sql.replace("\r\n", "\n"))

    def test_dockerfile_copies_the_new_modules(self):
        dockerfile = (Path(__file__).parent / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("COPY oos_lost_revenue.py .", dockerfile)
        self.assertIn("COPY oos_lost_revenue_backtest.py .", dockerfile)


class BacktestTests(unittest.TestCase):
    def test_constant_demand_is_predicted_exactly(self):
        start = datetime(2026, 10, 1)
        lines = [line(start + i * H, f"o{i}") for i in range(24 * 40)]
        report = backtest.run_backtest([], {(10, 100): lines}, start, start + 40 * D)
        for row in report["table"]:
            self.assertAlmostEqual(row["wape"], 0.0, places=6, msg=row)
            self.assertAlmostEqual(row["bias"], 0.0, places=6)

    def test_production_floor_marks_short_model_a_insufficient(self):
        periods, lines, start, end = backtest.build_fixture(variants=4, days=30)
        report = backtest.run_backtest(periods, lines, start, end)
        for row in report["table"]:
            if row["model"] == "A" and row["duration"] in {"1h", "6h", "12h"}:
                self.assertEqual(row["insufficient_data_percentage"], 100.0)
                self.assertEqual(row["production_sample_count"], 0)
                self.assertIsNone(row["production_wape"])

    def test_windows_do_not_overlap_and_avoid_known_oos(self):
        start = datetime(2026, 10, 1)
        lines = [line(start + i * H, f"o{i}") for i in range(24 * 40)]
        oos = period(1, start + 20 * D, start + 21 * D)
        samples, exclusions = backtest.generate_samples(
            [oos], {(10, 100): lines}, start, start + 40 * D
        )
        for label, duration in backtest.DURATIONS:
            starts = sorted(s.window_start for s in samples
                            if s.model == "A" and s.duration == label)
            for earlier, later in zip(starts, starts[1:]):
                self.assertGreaterEqual(later - earlier, duration)
            for window in starts:
                self.assertFalse(
                    oos.started_at < window + duration and oos.ended_at > window - 7 * D
                )
        self.assertTrue(any("known OOS" in name for name in exclusions))

    def test_exclusions_and_weak_evidence(self):
        report = backtest.run_backtest([], {(10, 100): [line(OOS_START)]}, None, NOW)
        self.assertTrue(report["exclusions"])
        self.assertIn("not enough data", report["selection"]["verdict"])

    def test_metric_definitions(self):
        samples = [
            backtest.Sample("A", "1h", (1, 1), NOW, 15.0, 10.0, 1, False),
            backtest.Sample("A", "1h", (1, 1), NOW, 0.0, 10.0, 0, True),
        ]
        self.assertEqual(backtest.score(samples), {"wape": 0.75, "bias": -0.25, "mae": 7.5})


class CurrencyTests(unittest.TestCase):
    def setUp(self):
        self.db, self.cursor = _make_database()

    def run_job(self, now=NOW):
        return core.run_for_database(self.cursor, self.db, IST, now=now)

    def test_normalize_currency(self):
        self.assertEqual(core.normalize_currency(" usd "), "USD")
        self.assertEqual(core.normalize_currency(b"EUR"), "EUR")
        for bad in (None, "", "US", "USDX", "12$"):
            self.assertIsNone(core.normalize_currency(bad), bad)

    def test_store_currency_is_stored_on_every_estimate(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        _add_period(self.db, 2, NOW - 5 * D, NOW - 4 * D, variant=200)  # no sales
        _add_line(self.db, "a", NOW - 5 * D - H, price=40, currency="USD")
        self.run_job()
        rows = _estimates(self.db)
        self.assertEqual({row["currency"] for row in rows.values()}, {"USD"})
        self.assertEqual(rows[1]["estimated_lost_revenue"], 40.0)

    def test_currency_comes_from_first_line_of_an_order(self):
        # Later lines of an order have currency NULL, as aws_pipeline writes them.
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        _add_line(self.db, "a", NOW - 5 * D - H, currency=None)
        _add_line(self.db, "a", NOW - 5 * D - H, variant=300, currency="GBP")
        self.run_job()
        self.assertEqual(_estimates(self.db)[1]["currency"], "GBP")

    def test_fallback_when_no_line_in_the_run_carries_a_currency(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        _add_line(self.db, "a", NOW - 5 * D - H, currency=None)
        _add_line(self.db, "old", NOW - 90 * D, variant=999, currency="AED")
        self.run_job()
        self.assertEqual(_estimates(self.db)[1]["currency"], "AED")

    def test_most_recent_currency_wins_when_several_exist(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        _add_line(self.db, "a", NOW - 5 * D - 3 * H, currency="INR")
        _add_line(self.db, "b", NOW - 5 * D - H, currency="USD")
        with self.assertLogs(core.logger, "WARNING"):
            self.run_job()
        self.assertEqual(_estimates(self.db)[1]["currency"], "USD")

    def test_unknown_currency_is_null_not_guessed(self):
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        _add_line(self.db, "a", NOW - 5 * D - H, currency=None)
        self.run_job()
        row = _estimates(self.db)[1]
        self.assertIsNone(row["currency"])
        self.assertEqual(row["estimated_lost_revenue"], 100.0)

    def test_orders_table_without_currency_column_still_works(self):
        self.db.execute("ALTER TABLE shopify_orders DROP COLUMN currency")
        _add_period(self.db, 1, NOW - 5 * D, NOW - 4 * D)
        self.db.execute(
            "INSERT INTO shopify_orders (order_id, product_id, variant_id, created_date, "
            "created_time, line_item_quantity, line_item_price) VALUES ('a', '10', '100', ?, ?, 1, 100)",
            ((NOW - 5 * D).date().isoformat(), "10:00:00"),
        )
        self.run_job()
        self.assertIsNone(_estimates(self.db)[1]["currency"])
        sql = [q for q in self.cursor.queries if "SELECT o.order_id" in q][0]
        self.assertIn("NULL AS currency", sql)

    def test_existing_table_gets_column_and_frozen_rows_are_backfilled(self):
        old_columns = ", ".join(c for c in core.ESTIMATE_COLUMNS if c != "currency")
        self.db.execute(
            f"CREATE TABLE oos_lost_revenue_estimates ({old_columns}, "
            "UNIQUE (oos_period_id, calc_version))"
        )
        # Closed long ago and already estimated: frozen, never recalculated.
        _add_period(self.db, 1, NOW - 60 * D, NOW - 50 * D)
        self.db.execute(
            "INSERT INTO oos_lost_revenue_estimates (oos_period_id, calc_version, is_open, "
            "calculation_status, calculated_at) VALUES (1, 'v1', 0, 'OK', ?)",
            ((NOW - 40 * D).isoformat(" "),),
        )
        _add_period(self.db, 2, NOW - 5 * D, NOW - 4 * D)
        _add_line(self.db, "a", NOW - 5 * D - H, currency="SGD")
        counts = self.run_job()
        self.assertEqual(counts["skipped_frozen"], 1)
        rows = _estimates(self.db)
        self.assertEqual((rows[1]["currency"], rows[2]["currency"]), ("SGD", "SGD"))
        self.assertEqual(rows[1]["calculated_at"], (NOW - 40 * D).isoformat(" "))
        self.run_job()  # column already there: no second ALTER
        alters = [q for q in self.cursor.queries if q.startswith("ALTER TABLE")]
        self.assertEqual(len(alters), 1)

    def test_backtest_report_names_the_currency(self):
        periods, lines, start, end = backtest.build_fixture(variants=2, days=20)
        report = backtest.run_backtest(periods, lines, start, end)
        self.assertNotIn("store currency", backtest.format_report("x", report))
        report["currency"] = "CAD"
        self.assertIn("MAE in store currency: CAD", backtest.format_report("x", report))


# ---------------------------------------------------------------------------
# MySQL (opt-in, throwaway server)
# ---------------------------------------------------------------------------
@unittest.skipUnless(os.environ.get("OOS_TEST_MYSQL_HOST"), "OOS_TEST_MYSQL_HOST not set")
class MySqlIntegrationTests(unittest.TestCase):
    def setUp(self):
        import mysql.connector

        self.db = mysql.connector.connect(
            host=os.environ["OOS_TEST_MYSQL_HOST"],
            port=int(os.environ.get("OOS_TEST_MYSQL_PORT", "3306")),
            user=os.environ.get("OOS_TEST_MYSQL_USER", "root"),
            password=os.environ.get("OOS_TEST_MYSQL_PASSWORD", ""),
            database=os.environ["OOS_TEST_MYSQL_DATABASE"],
        )
        self.cursor = self.db.cursor(dictionary=True)
        for table in ("oos_lost_revenue_estimates", "inventory_oos_history",
                      "shopify_orders", "returns_fact"):
            self.cursor.execute(f"DROP TABLE IF EXISTS {table}")
        # Column types as the repository declares or implies them.
        self.cursor.execute(
            "CREATE TABLE inventory_oos_history (id BIGINT AUTO_INCREMENT PRIMARY KEY, "
            "product_id BIGINT NOT NULL, variant_id BIGINT NOT NULL, "
            "out_of_stock_at DATETIME NOT NULL, back_in_stock_at DATETIME NULL)"
        )
        self.cursor.execute(
            "CREATE TABLE shopify_orders (order_id VARCHAR(50), product_id VARCHAR(50), "
            "variant_id VARCHAR(50), created_date VARCHAR(10), created_time VARCHAR(8), "
            "line_item_quantity INT, line_item_price FLOAT, line_item_total_discount FLOAT, "
            "discount_amount_per_line_item DOUBLE, total_discounts FLOAT, currency VARCHAR(10))"
        )
        self.cursor.execute(
            "CREATE TABLE returns_fact (order_id BIGINT NOT NULL, event_date DATE NOT NULL, "
            "event_type ENUM('CANCEL','REFUND') NOT NULL, amount DECIMAL(12,2) NOT NULL, "
            "PRIMARY KEY (order_id, event_type, event_date))"
        )

    def tearDown(self):
        self.cursor.close()
        self.db.close()

    def test_read_only_transaction_and_inspection(self):
        import mysql.connector

        core.ensure_orders_index(self.cursor)
        self.cursor.execute(
            f"INSERT INTO shopify_orders ({ORDER_COLUMNS}) VALUES "
            "('1','10','100','2026-11-01','10:00:00',3,100,0,45,45,'USD')"
        )
        self.db.commit()
        with backtest.read_only(self.cursor, self.db) as reader:
            facts = backtest.inspect_orders(reader, "2026-11-01", [100])
            with self.assertRaises(PermissionError):
                reader.execute("DELETE FROM shopify_orders")
            # The server refuses too, even past the wrapper.
            with self.assertRaises(mysql.connector.Error):
                self.cursor.execute("DELETE FROM shopify_orders")
        self.assertIn(core.ORDERS_INDEX_NAME, facts["indexes"])
        self.assertEqual(facts["discount_check"]["chosen_formula_match"], 1)
        self.assertEqual(facts["discount_check"]["multi_quantity_match"], 1)

    def test_index_migration_file_is_rerunnable(self):
        text = (Path(__file__).parent / "migrations" /
                "002_shopify_orders_variant_created_date_index.sql").read_text(encoding="utf-8")
        body = "\n".join(x for x in text.splitlines() if not x.startswith("--"))
        for _ in range(2):
            for statement in filter(str.strip, body.split(";\n")):
                self.cursor.execute(statement.strip().rstrip(";"))
                if self.cursor.with_rows:
                    self.cursor.fetchall()
        self.assertTrue(core.has_orders_index(self.cursor))

    def test_job_end_to_end_and_idempotent(self):
        start, end = NOW - 5 * D, NOW - 3 * D
        self.cursor.execute(
            "INSERT INTO inventory_oos_history "
            "(product_id, variant_id, out_of_stock_at, back_in_stock_at) VALUES "
            "(10, 100, %s, %s), (10, 101, %s, NULL), (10, 102, %s, %s)",
            (start, end, NOW - 45 * D, start, start - H),
        )
        self.assertTrue(core.ensure_orders_index(self.cursor))
        self.assertFalse(core.ensure_orders_index(self.cursor))
        for order, at, variant, price, discount in [
            ("6000000000001", start - H, 100, 500, 50),
            ("6000000000002", start - 2 * H, 100, 500, None),
            ("6000000000003", start - 2 * H, 100, 9999, None),
            ("6000000000004", NOW - 46 * D, 101, 700, None),
        ]:
            local = core.utc_to_store(at, IST)
            self.cursor.execute(
                f"INSERT INTO shopify_orders ({ORDER_COLUMNS}) "
                "VALUES (%s, '10', %s, %s, %s, 1, %s, 0, %s, NULL, 'USD')",
                (order, str(variant), local.date().isoformat(), local.time().isoformat(),
                 price, discount),
            )
        self.cursor.execute(
            "INSERT INTO returns_fact VALUES (6000000000003, %s, 'CANCEL', 1)", (NOW.date(),)
        )
        self.db.commit()

        first = core.run_for_database(self.cursor, self.db, IST, now=NOW)
        second = core.run_for_database(self.cursor, self.db, IST, now=NOW)
        self.assertEqual((first["stored"], first["failed"], second["failed"]), (3, 0, 0))

        self.cursor.execute("SELECT * FROM oos_lost_revenue_estimates ORDER BY oos_period_id")
        rows = self.cursor.fetchall()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["baseline_orders"], 2)
        self.assertEqual(rows[0]["estimated_lost_revenue"], Decimal("950.00"))
        self.assertEqual(rows[0]["calculated_at"], NOW)
        self.assertIn("CAPPED", rows[1]["quality_flags"])
        self.assertEqual(rows[1]["estimated_lost_revenue"], Decimal("700.00"))
        self.assertEqual(rows[2]["calculation_status"], "INVALID_HISTORY")
        self.assertEqual({row["currency"] for row in rows}, {"USD"})

    def test_existing_table_without_currency_gets_the_column_and_a_backfill(self):
        old_ddl = core.TABLE_DDL.replace("    currency CHAR(3) NULL,\n", "")
        self.assertNotIn("currency", old_ddl)
        self.cursor.execute(old_ddl)
        self.cursor.execute(
            "INSERT INTO oos_lost_revenue_estimates "
            "(oos_period_id, calc_version, calculation_status, calculated_at) "
            "VALUES (99, 'v1', 'INSUFFICIENT_DATA', %s)",
            (NOW,),
        )
        self.cursor.execute(
            f"INSERT INTO shopify_orders ({ORDER_COLUMNS}) "
            "VALUES ('1','10','100','2026-11-01','10:00:00',1,100,0,NULL,NULL,'EUR')"
        )
        core.ensure_orders_index(self.cursor)
        self.db.commit()
        core.run_for_database(self.cursor, self.db, IST, now=NOW)
        core.ensure_table(self.cursor)  # second call is a no-op
        self.cursor.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = 'oos_lost_revenue_estimates' "
            "ORDER BY ordinal_position"
        )
        columns = [list(row.values())[0] for row in self.cursor.fetchall()]
        self.assertEqual(columns[columns.index("estimated_lost_revenue") + 1], "currency")
        self.cursor.execute("SELECT currency FROM oos_lost_revenue_estimates")
        self.assertEqual({row["currency"] for row in self.cursor.fetchall()}, {"EUR"})

    def test_currency_migration_file_is_rerunnable(self):
        self.cursor.execute(core.TABLE_DDL.replace("    currency CHAR(3) NULL,\n", ""))
        text = (Path(__file__).parent / "migrations" /
                "003_oos_lost_revenue_estimates_currency.sql").read_text(encoding="utf-8")
        body = "\n".join(x for x in text.splitlines() if not x.startswith("--"))
        for _ in range(2):
            for statement in filter(str.strip, body.split(";\n")):
                self.cursor.execute(statement.strip().rstrip(";"))
                if self.cursor.with_rows:
                    self.cursor.fetchall()
        self.assertTrue(core.has_column(self.cursor, "oos_lost_revenue_estimates", "currency"))


if __name__ == "__main__":
    unittest.main()
