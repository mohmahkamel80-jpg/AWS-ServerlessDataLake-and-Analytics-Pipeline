"""Glue job 1: raw JSON orders -> validated, partitioned Parquet (curated zone).

Reads the Data Catalog table registered by the raw crawler. Job bookmarks make every run process only
the files that arrived since the previous successful run. Rows that fail validation are written to the
quarantine/ prefix with the reasons, so nothing is silently dropped.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

import transforms

args = getResolvedOptions(sys.argv, ["JOB_NAME", "DATABASE", "RAW_TABLE", "CURATED_PATH", "QUARANTINE_PATH"])

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")  # order_date is derived from the UTC timestamp
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# transformation_ctx is what the job bookmark uses to remember which files were already read
raw_dyf = glue_context.create_dynamic_frame.from_catalog(
    database=args["DATABASE"],
    table_name=args["RAW_TABLE"],
    transformation_ctx="raw_orders_source",
)
# A column that holds numbers in some files and text in others becomes a "choice" type; read those as strings
# so the validation step can reject the bad values instead of the job failing.
raw_df = raw_dyf.resolveChoice(choice="project:string").toDF()

if raw_df.rdd.isEmpty():
    print("No new raw files since the last run - nothing to do.")
else:
    valid, invalid = transforms.curate(raw_df)
    valid.cache()
    invalid.cache()
    valid_count, invalid_count = valid.count(), invalid.count()
    print(f"Valid rows: {valid_count}, quarantined rows: {invalid_count}")

    if valid_count:
        # One file per day and run instead of one per Spark task (avoids lots of tiny files)
        (
            valid.repartition("order_date")
            .write.mode("append")
            .partitionBy("order_date")
            .option("compression", "snappy")
            .parquet(args["CURATED_PATH"])
        )
    if invalid_count:
        invalid.coalesce(1).write.mode("append").option("compression", "gzip").json(args["QUARANTINE_PATH"])

job.commit()
