"""Tests for the order generator (pure Python, no AWS or Spark needed)."""
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import generate_orders as gen  # noqa: E402

NOW = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
REQUIRED_FIELDS = {
    "order_id", "customer_id", "store_id", "channel", "product_id", "product_name", "category",
    "quantity", "unit_price", "discount", "payment_method", "country", "status", "order_timestamp",
}


def violations(order):
    """Independent Python version of the ETL validation rules (see glue/transforms.py)."""
    found = []
    if not order.get("order_id"):
        found.append("missing_order_id")
    if not isinstance(order.get("quantity"), int) or order["quantity"] <= 0:
        found.append("invalid_quantity")
    if order.get("channel") not in gen_channels():
        found.append("invalid_channel")
    try:
        datetime.strptime(order["order_timestamp"], "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        found.append("invalid_timestamp")
    if isinstance(order.get("quantity"), int) and order["discount"] > order["quantity"] * order["unit_price"]:
        found.append("discount_exceeds_total")
    return found


def gen_channels():
    return {name for name, _ in gen.CHANNELS}


class GeneratorTests(unittest.TestCase):
    def test_valid_orders_follow_the_rules(self):
        orders = gen.generate_orders(500, seed=1, days=14, now=NOW)
        self.assertEqual(len(orders), 500)
        for order in orders:
            self.assertEqual(set(order), REQUIRED_FIELDS)
            self.assertEqual(violations(order), [], order)
            self.assertIn(order["status"], {"completed", "cancelled", "refunded"})
            when = datetime.strptime(order["order_timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            self.assertLessEqual(when, NOW)
            self.assertGreaterEqual(when, NOW - timedelta(days=14))

    def test_order_ids_are_unique(self):
        orders = gen.generate_orders(2000, seed=2, now=NOW)
        self.assertEqual(len({o["order_id"] for o in orders}), 2000)

    def test_same_seed_gives_same_orders(self):
        self.assertEqual(gen.generate_orders(50, seed=3, now=NOW), gen.generate_orders(50, seed=3, now=NOW))
        self.assertNotEqual(gen.generate_orders(50, seed=3, now=NOW), gen.generate_orders(50, seed=4, now=NOW))

    def test_store_orders_have_a_store_and_online_orders_do_not(self):
        for order in gen.generate_orders(300, seed=5, now=NOW):
            if order["channel"] == "store":
                self.assertTrue(order["store_id"].startswith("S-"))
            else:
                self.assertEqual(order["store_id"], "ONLINE")

    def test_every_broken_record_breaks_a_rule(self):
        orders = gen.generate_orders(600, seed=6, now=NOW, bad_rate=1.0)
        for order in orders:
            bad_type = isinstance(order["quantity"], str)  # "two": the choice-type case handled by resolveChoice
            self.assertTrue(violations(order) or bad_type, order)

    def test_bad_rate_zero_gives_no_broken_records(self):
        for order in gen.generate_orders(300, seed=7, now=NOW, bad_rate=0.0):
            self.assertEqual(violations(order), [])

    def test_duplicates_are_added(self):
        orders = gen.generate_orders(1000, seed=8, now=NOW, duplicate_rate=0.2)
        self.assertGreater(len(orders), 1000)
        self.assertLess(len({o["order_id"] for o in orders}), len(orders))


class OutputFormatTests(unittest.TestCase):
    def test_lines_are_json_with_trailing_newline(self):
        lines = gen.to_lines(gen.generate_orders(10, seed=9, now=NOW))
        for line in lines:
            self.assertTrue(line.endswith("\n"))
            self.assertEqual(line.count("\n"), 1)
            json.loads(line)

    def test_batches_respect_record_and_size_limits(self):
        lines = ["x" * 100 + "\n"] * 1234
        groups = list(gen.batches(lines, max_records=500))
        self.assertEqual([len(g) for g in groups], [500, 500, 234])
        by_size = list(gen.batches(lines, max_records=500, max_bytes=1010))
        self.assertTrue(all(sum(len(r) for r in g) <= 1010 for g in by_size))
        self.assertEqual(sum(len(g) for g in by_size), 1234)

    def test_empty_input_gives_no_batches(self):
        self.assertEqual(list(gen.batches([])), [])


class ArgumentTests(unittest.TestCase):
    def test_needs_a_destination(self):
        with self.assertRaises(SystemExit):
            gen.parse_args(["--count", "5"])

    def test_rates_are_validated(self):
        with self.assertRaises(SystemExit):
            gen.parse_args(["--dry-run", "--bad-rate", "1.5"])
        with self.assertRaises(SystemExit):
            gen.parse_args(["--dry-run", "--count", "0"])

    def test_dry_run_needs_no_stream(self):
        self.assertTrue(gen.parse_args(["--dry-run"]).dry_run)

    def test_output_file(self):
        import tempfile

        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "orders.jsonl")
            gen.main(["--count", "20", "--seed", "1", "--output", path])
            with open(path, encoding="utf-8") as handle:
                self.assertEqual(len(handle.readlines()), 20)


if __name__ == "__main__":
    unittest.main()
