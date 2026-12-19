"""Glue job 2: curated Parquet -> daily KPI tables (aggregated zone).

Recomputes the last LOOKBACK_DAYS days. Dynamic partition overwrite replaces only the days that were
recomputed, so the job is idempotent: running it twice gives the same result.
To rebuild everything, run it with --LOOKBACK_DAYS 3650.
"""
import sys
from datetime import datetime, timedelta, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

import transforms

args = getResolvedOptions(sys.argv, ["JOB_NAME", "DATABASE", "CURATED_TABLE", "AGGREGATED_PATH", "LOOKBACK_DAYS"])

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

cutoff = (datetime.now(timezone.utc) - timedelta(days=int(args["LOOKBACK_DAYS"]))).strftime("%Y-%m-%d")
print(f"Recomputing KPIs for order_date >= {cutoff}")



def read_curated(cutoff_date):
    """Read only the partitions inside the lookback window.

    The push-down predicate is evaluated by the Data Catalog, so older days are never listed or read.
    If the catalog rejects the predicate (for example because the crawler typed order_date as a date),
    fall back to reading everything and filtering in Spark: slower, but the result is identical.
    """
    try:
        frame = glue_context.create_dynamic_frame.from_catalog(
            database=args["DATABASE"],
            table_name=args["CURATED_TABLE"],
            push_down_predicate=f"order_date >= '{cutoff_date}'",
            transformation_ctx="curated_orders_source",
        ).toDF()
        frame.head(1)  # force evaluation so a bad predicate fails here, inside the try block
        return frame
    except Exception as error:  # noqa: BLE001 - Py4J wraps catalog errors in several exception types
        print(f"Partition predicate failed ({error}); reading all partitions instead")
        frame = glue_context.create_dynamic_frame.from_catalog(
            database=args["DATABASE"],
            table_name=args["CURATED_TABLE"],
            transformation_ctx="curated_orders_source_full",
        ).toDF()
        return frame.filter(F.col("order_date").cast("string") >= cutoff_date)


curated_df = read_curated(cutoff)

if curated_df.rdd.isEmpty():
    print("No curated rows in the lookback window - nothing to do.")
else:
    base = args["AGGREGATED_PATH"].rstrip("/")
    for name, frame in (
        ("daily_sales", transforms.daily_sales(curated_df)),
        ("product_daily", transforms.product_daily(curated_df)),
    ):
        (
            frame.repartition("order_date")
            .write.mode("overwrite")
            .partitionBy("order_date")
            .option("compression", "snappy")
            .parquet(f"{base}/{name}")
        )
        print(f"Wrote {name}")

job.commit()
