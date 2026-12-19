"""Tests for the Spark transformations in glue/transforms.py.

They run on a local Spark session (Java and `pip install pyspark` required; the Glue 4.0 runtime uses Spark 3.3)
and are skipped automatically when PySpark is not installed.
"""
import os
import sys
import unittest
from decimal import Decimal

try:
    from pyspark.sql import SparkSession
except ImportError:  # pragma: no cover
    SparkSession = None

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "glue"))


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class TransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import transforms

        cls.t = transforms
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("transform-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    SCHEMA = (
        "order_id string, customer_id string, store_id string, channel string, product_id string, product_name string, "
        "category string, quantity string, unit_price double, discount double, payment_method string, country string, "
        "status string, order_timestamp string, ingest_date string"
    )

    def row(self, **overrides):
        base = dict(
            order_id="ORD-1", customer_id="C-1", store_id="ONLINE", channel="web", product_id="P-1", product_name="Mug",
            category="Home", quantity="2", unit_price=10.0, discount=1.0, payment_method="card", country="us",
            status="completed", order_timestamp="2026-12-18T10:15:30Z", ingest_date="2026-12-19",
        )
        base.update(overrides)
        return tuple(base[name.split()[0]] for name in self.SCHEMA.split(", "))

    def frame(self, *rows):
        return self.spark.createDataFrame(list(rows), self.SCHEMA)

    def curate(self, *rows):
        valid, invalid = self.t.curate(self.frame(*rows))
        return [r.asDict() for r in valid.collect()], [r.asDict() for r in invalid.collect()]

    # --- curate ---------------------------------------------------------------------------------------------

    def test_valid_row_is_typed_and_normalised(self):
        valid, invalid = self.curate(self.row())
        self.assertEqual(invalid, [])
        self.assertEqual(len(valid), 1)
        row = valid[0]
        self.assertEqual(row["revenue"], Decimal("19.00"))  # 2 x 10.00 - 1.00
        self.assertEqual(row["order_date"], "2026-12-18")
        self.assertEqual(row["country"], "US")
        self.assertEqual(row["category"], "home")
        self.assertEqual(row["quantity"], 2)

    def test_curated_columns_and_order(self):
        valid, _ = self.t.curate(self.frame(self.row()))
        self.assertEqual(valid.columns, self.t.CURATED_COLUMNS)

    def test_each_rule_rejects_with_its_reason(self):
        cases = {
            "missing_order_id": dict(order_id="  "),
            "invalid_quantity": dict(quantity="0"),
            "invalid_unit_price": dict(unit_price=-1.0),
            "discount_exceeds_total": dict(discount=500.0),
            "invalid_timestamp": dict(order_timestamp="not-a-date"),
            "invalid_channel": dict(channel="fax"),
            "invalid_status": dict(status="lost"),
        }
        for reason, overrides in cases.items():
            valid, invalid = self.curate(self.row(**overrides))
            self.assertEqual(valid, [], reason)
            self.assertEqual(len(invalid), 1, reason)
            self.assertIn(reason, invalid[0]["rejection_reasons"].split(","), reason)

    def test_text_in_a_numeric_column_is_quarantined_not_fatal(self):
        valid, invalid = self.curate(self.row(quantity="two"))
        self.assertEqual(valid, [])
        self.assertIn("invalid_quantity", invalid[0]["rejection_reasons"])
        self.assertIn('"quantity":"two"', invalid[0]["raw_record"])

    def test_duplicates_are_removed(self):
        valid, _ = self.curate(self.row(), self.row(), self.row(order_id="ORD-2"))
        self.assertEqual(sorted(r["order_id"] for r in valid), ["ORD-1", "ORD-2"])

    def test_missing_discount_counts_as_zero(self):
        valid, _ = self.curate(self.row(discount=None))
        self.assertEqual(valid[0]["discount"], Decimal("0.00"))
        self.assertEqual(valid[0]["revenue"], Decimal("20.00"))

    def test_missing_column_is_reported_not_a_crash(self):
        frame = self.frame(self.row()).drop("customer_id")
        valid, invalid = self.t.curate(frame)
        self.assertEqual(valid.count(), 0)
        self.assertIn("missing_customer_id", invalid.collect()[0]["rejection_reasons"])

    # --- aggregations ---------------------------------------------------------------------------------------

    def curated_frame(self, *rows):
        valid, _ = self.t.curate(self.frame(*rows))
        return valid

    def test_daily_sales_counts_statuses_and_revenue(self):
        frame = self.curated_frame(
            self.row(order_id="A", quantity="2", unit_price=10.0, discount=0.0),  # 20.00 completed
            self.row(order_id="B", quantity="1", unit_price=30.0, discount=5.0, customer_id="C-2"),  # 25.00 completed
            self.row(order_id="C", status="cancelled", unit_price=99.0),
            self.row(order_id="D", status="refunded", unit_price=50.0),
        )
        rows = self.t.daily_sales(frame).collect()
        self.assertEqual(len(rows), 1)
        r = rows[0].asDict()
        self.assertEqual((r["orders"], r["completed_orders"], r["cancelled_orders"], r["refunded_orders"]), (4, 2, 1, 1))
        self.assertEqual(r["net_revenue"], Decimal("45.00"))
        self.assertEqual(r["units_sold"], 3)
        self.assertEqual(r["total_discount"], Decimal("5.00"))
        self.assertEqual(r["avg_order_value"], Decimal("22.50"))
        self.assertEqual(r["unique_customers"], 2)
        self.assertEqual(r["order_date"], "2026-12-18")

    def test_daily_sales_groups_by_channel_and_date(self):
        frame = self.curated_frame(
            self.row(order_id="A", channel="web"),
            self.row(order_id="B", channel="store"),
            self.row(order_id="C", channel="web", order_timestamp="2026-12-17T08:00:00Z"),
        )
        self.assertEqual(self.t.daily_sales(frame).count(), 3)

    def test_avg_order_value_is_null_without_completed_orders(self):
        frame = self.curated_frame(self.row(status="cancelled"))
        self.assertIsNone(self.t.daily_sales(frame).collect()[0]["avg_order_value"])

    def test_product_daily_only_counts_completed_orders(self):
        frame = self.curated_frame(
            self.row(order_id="A", quantity="3", unit_price=10.0, discount=0.0),
            self.row(order_id="B", quantity="1", unit_price=10.0, discount=0.0),
            self.row(order_id="C", status="cancelled"),
        )
        rows = self.t.product_daily(frame).collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["orders"], rows[0]["units_sold"], rows[0]["net_revenue"]), (2, 4, Decimal("40.00")))


if __name__ == "__main__":
    unittest.main()
