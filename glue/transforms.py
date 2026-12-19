"""Spark transformations shared by the Glue jobs.

Kept free of any `awsglue` imports so they can be unit tested with plain PySpark.
The Glue jobs receive this file through `--extra-py-files`.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ALLOWED_CHANNELS = ["web", "store", "mobile"]
ALLOWED_STATUSES = ["completed", "cancelled", "refunded"]

# Fields the raw JSON is expected to carry. Missing ones are added as NULL so validation reports them
# instead of the job failing with an AnalysisException.
EXPECTED_RAW_COLUMNS = [
    "order_id",
    "customer_id",
    "store_id",
    "channel",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "discount",
    "payment_method",
    "country",
    "status",
    "order_timestamp",
]

# Order of columns in the curated Parquet files (the partition column order_date is written last by Spark)
CURATED_COLUMNS = [
    "order_id",
    "customer_id",
    "store_id",
    "channel",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "discount",
    "revenue",
    "payment_method",
    "country",
    "status",
    "order_ts",
    "ingest_date",
    "processed_at",
    "order_date",
]


def _clean_string(column):
    """Trim and turn empty strings into NULL."""
    trimmed = F.trim(F.col(column).cast("string"))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def curate(raw: DataFrame):
    """Clean, type and validate raw order events.

    Returns (valid, invalid):
      valid   - typed, de-duplicated rows with the derived columns `revenue` and `order_date`
      invalid - rows that broke at least one rule, with `rejection_reasons` and the original record as JSON
    """
    original_columns = list(raw.columns)
    for missing in EXPECTED_RAW_COLUMNS:
        if missing not in raw.columns:
            raw = raw.withColumn(missing, F.lit(None).cast("string"))
    typed = raw.select(
        F.to_json(F.struct(*[F.col(c) for c in original_columns])).alias("raw_record"),
        _clean_string("order_id").alias("order_id"),
        _clean_string("customer_id").alias("customer_id"),
        _clean_string("store_id").alias("store_id"),
        F.lower(_clean_string("channel")).alias("channel"),
        _clean_string("product_id").alias("product_id"),
        _clean_string("product_name").alias("product_name"),
        F.lower(_clean_string("category")).alias("category"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.coalesce(F.col("discount").cast("decimal(12,2)"), F.lit(0).cast("decimal(12,2)")).alias("discount"),
        F.lower(_clean_string("payment_method")).alias("payment_method"),
        F.upper(_clean_string("country")).alias("country"),
        F.lower(_clean_string("status")).alias("status"),
        F.to_timestamp(F.col("order_timestamp").cast("string")).alias("order_ts"),
        F.col("ingest_date").cast("string").alias("ingest_date")
        if "ingest_date" in original_columns
        else F.lit(None).cast("string").alias("ingest_date"),
    )

    typed = typed.withColumn(
        "revenue",
        (F.col("quantity") * F.col("unit_price") - F.col("discount")).cast("decimal(14,2)"),
    )

    rules = {
        "missing_order_id": F.col("order_id").isNull(),
        "missing_customer_id": F.col("customer_id").isNull(),
        "missing_product_id": F.col("product_id").isNull(),
        "invalid_quantity": F.col("quantity").isNull() | (F.col("quantity") <= 0),
        "invalid_unit_price": F.col("unit_price").isNull() | (F.col("unit_price") < 0),
        "invalid_discount": F.col("discount") < 0,
        "discount_exceeds_total": F.col("revenue") < 0,
        "invalid_timestamp": F.col("order_ts").isNull(),
        "invalid_channel": F.col("channel").isNull() | ~F.col("channel").isin(ALLOWED_CHANNELS),
        "invalid_status": F.col("status").isNull() | ~F.col("status").isin(ALLOWED_STATUSES),
    }
    # A rule that evaluates to NULL (e.g. revenue when quantity is missing) is not reported twice: the rule
    # for the missing field already flags the row. concat_ws skips NULLs, so only failed rules remain.
    reasons = F.concat_ws(",", *[F.when(F.coalesce(condition, F.lit(False)), F.lit(name)) for name, condition in rules.items()])
    flagged = typed.withColumn("rejection_reasons", reasons)

    invalid = flagged.filter(F.col("rejection_reasons") != "").select(
        "rejection_reasons", "raw_record", F.current_timestamp().alias("quarantined_at")
    )

    valid = (
        flagged.filter(F.col("rejection_reasons") == "")
        .dropDuplicates(["order_id"])
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("order_date", F.date_format("order_ts", "yyyy-MM-dd"))
        .select(*CURATED_COLUMNS)
    )
    return valid, invalid


def _status_count(status):
    return F.sum(F.when(F.col("status") == status, 1).otherwise(0))


def daily_sales(curated: DataFrame) -> DataFrame:
    """KPIs per day, channel, country and category.

    net_revenue only counts completed orders; cancelled and refunded orders are counted separately.
    """
    completed_revenue = F.sum(F.when(F.col("status") == "completed", F.col("revenue")).otherwise(F.lit(0)))
    completed_discount = F.sum(F.when(F.col("status") == "completed", F.col("discount")).otherwise(F.lit(0)))
    completed_units = F.sum(F.when(F.col("status") == "completed", F.col("quantity")).otherwise(F.lit(0)))
    return (
        curated.groupBy(F.col("order_date").cast("string").alias("order_date"), "channel", "country", "category")
        .agg(
            F.count("*").alias("orders"),
            _status_count("completed").alias("completed_orders"),
            _status_count("cancelled").alias("cancelled_orders"),
            _status_count("refunded").alias("refunded_orders"),
            completed_units.cast("long").alias("units_sold"),
            F.countDistinct("customer_id").alias("unique_customers"),
            completed_revenue.cast("decimal(18,2)").alias("net_revenue"),
            completed_discount.cast("decimal(18,2)").alias("total_discount"),
        )
        .withColumn(
            "avg_order_value",
            F.when(
                F.col("completed_orders") > 0,
                (F.col("net_revenue") / F.col("completed_orders")).cast("decimal(18,2)"),
            ),
        )
        .select(
            "channel",
            "country",
            "category",
            "orders",
            "completed_orders",
            "cancelled_orders",
            "refunded_orders",
            "units_sold",
            "unique_customers",
            "net_revenue",
            "total_discount",
            "avg_order_value",
            "order_date",
        )
    )


def product_daily(curated: DataFrame) -> DataFrame:
    """Completed sales per product and day."""
    completed = curated.filter(F.col("status") == "completed")
    return (
        completed.groupBy(F.col("order_date").cast("string").alias("order_date"), "product_id", "product_name", "category")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").cast("long").alias("units_sold"),
            F.sum("revenue").cast("decimal(18,2)").alias("net_revenue"),
        )
        .select("product_id", "product_name", "category", "orders", "units_sold", "net_revenue", "order_date")
    )
