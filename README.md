# Serverless Data Lake and Analytics Pipeline

A fully serverless data lake on Amazon S3 for a retail use case. Order events are streamed into S3 by Kinesis Data Firehose. AWS Glue crawlers infer the schemas and fill the Data Catalog, and Glue Spark jobs turn the raw JSON into partitioned Parquet and daily KPI tables. Amazon Athena queries the lake with no infrastructure to manage, and Amazon QuickSight shows an executive dashboard served from SPICE.

There are no servers, clusters or databases to run. Everything is defined as code in one CloudFormation template.

![Solution architecture](architecture/architecture.png)

*The editable source is [`architecture/architecture.drawio`](architecture/architecture.drawio). Open it at [app.diagrams.net](https://app.diagrams.net). A vector copy is in [`architecture.svg`](architecture/architecture.svg).*

## Table of contents

1. [How it works](#how-it-works)
2. [AWS services and why each one is used](#aws-services-and-why-each-one-is-used)
3. [The data lake zones](#the-data-lake-zones)
4. [Glue workflow](#glue-workflow)
5. [Data model](#data-model)
6. [Design decisions](#design-decisions)
7. [Security](#security)
8. [Repository structure](#repository-structure)
9. [Deploy](#deploy)
10. [Try it](#try-it)
11. [QuickSight dashboard](#quicksight-dashboard)
12. [Configuration](#configuration)
13. [Operations and troubleshooting](#operations-and-troubleshooting)
14. [Cost](#cost)
15. [Tests](#tests)
16. [Clean up](#clean-up)
17. [Learning outcomes](#learning-outcomes)
18. [Limitations and next steps](#limitations-and-next-steps)

## How it works

The numbers match the badges in the diagram.

| # | Step |
|---|------|
| 1 | Retail applications (point of sale, web shop, mobile app) send order events to a **Kinesis Data Firehose** delivery stream. |
| 2 | Firehose buffers the records (60 seconds or 5 MB), compresses them with gzip and writes them to the **raw zone** of the S3 lake in `raw/orders/ingest_date=YYYY-MM-DD/`. |
| 3 | A **Glue Spark job** reads the new raw files. It trims and types every field, derives revenue, validates each row and removes duplicates. |
| 4 | It writes the valid rows as **Snappy Parquet partitioned by `order_date`** to the **curated zone**. Invalid rows go to `quarantine/` together with the reason they were rejected. |
| 5 | A second Glue job reads the curated table. |
| 6 | It writes the **KPI tables** (`daily_sales`, `product_daily`) to the **aggregated zone**. |
| 7 | **Athena** queries the curated and aggregated tables and writes results to a separate S3 bucket. Its results are imported into **SPICE**. |
| 8 | **QuickSight** serves its dashboards from SPICE, so viewers get instant responses and Athena is not queried on every click. |
| 9 | Executives open the **KPI dashboard**. |

The dashed lines in the diagram are metadata flows. **Glue crawlers** infer the schema of each zone and register the tables and partitions in the **Glue Data Catalog**. The ETL jobs and Athena read their schemas from that catalog.

## AWS services and why each one is used

| Service | Role in this project | Key configuration |
|---|---|---|
| **S3, data lake bucket** | Raw, curated and aggregated zones, plus `quarantine/`, `errors/`, `scripts/` and `tmp/` | Public access blocked, SSE-S3, TLS-only bucket policy, lifecycle rules per zone (see below) |
| **Kinesis Data Firehose** | Real-time ingestion with buffering, compression and delivery to S3 | Direct PUT, 60 s / 5 MB buffer, gzip, Hive-style date prefix, separate error prefix, CloudWatch logging |
| **AWS Glue crawlers (3)** | Schema discovery for the raw, curated and aggregated zones | One crawler per zone with its own table prefix (`raw_`, `curated_`, `agg_`) |
| **AWS Glue Data Catalog** | Central metadata store used by Glue and Athena | Database `retail_lake` |
| **AWS Glue ETL jobs (2)** | Spark jobs: raw JSON to Parquet, and Parquet to KPI tables | Glue 4.0, 2 G.1X workers, job bookmarks on the ingest job |
| **AWS Glue workflow** | Runs crawlers and jobs in order and can run on a schedule | Conditional triggers, optional daily schedule |
| **Amazon Athena** | Serverless SQL on the lake | Dedicated workgroup, engine v3, 10 GB scan limit per query, enforced result location |
| **S3, results bucket** | Athena query output | Results expire after 7 days |
| **Amazon QuickSight** | Executive dashboard | Athena data source, SPICE datasets with a daily refresh |
| **IAM** | Least-privilege roles for Firehose and Glue, plus policies for producers and analysts | Separate role per service |

## The data lake zones

All zones live in one bucket, separated by prefix, so each can have its own lifecycle rule and permissions.

| Prefix | Content | Format | Lifecycle |
|---|---|---|---|
| `raw/orders/ingest_date=…/` | Events exactly as received (immutable source of truth) | gzip JSON lines | Intelligent-Tiering immediately, Glacier Instant Retrieval after 180 days, deleted after 730 days (parameter) |
| `curated/orders/order_date=…/` | Cleaned, typed, de-duplicated orders | Snappy Parquet | Intelligent-Tiering immediately |
| `aggregated/daily_sales/`, `aggregated/product_daily/` | Pre-computed daily KPIs | Snappy Parquet, partitioned by `order_date` | Stays in S3 Standard (see [design decisions](#design-decisions)) |
| `quarantine/orders/` | Rows that failed validation, with `rejection_reasons` | gzip JSON | Deleted after 90 days |
| `errors/orders/` | Records Firehose could not deliver | as received | Deleted after 30 days |
| `scripts/` | Glue job scripts | Python | none |
| `tmp/` | Glue temporary files | various | Deleted after 7 days |

Incomplete multipart uploads are aborted after 7 days.

## Glue workflow

The `retail-lake-pipeline` workflow chains five steps with conditional triggers. Each step starts only when the previous one succeeded.

```mermaid
flowchart LR
    S([Start: manual or schedule]) --> A[Raw crawler]
    A --> B[Job: raw to curated]
    B --> C[Curated crawler]
    C --> D[Job: curated to aggregated]
    D --> E[Aggregated crawler]
    E --> F([Tables ready for Athena and QuickSight])
```

- **Raw crawler** registers `raw_orders` and any new `ingest_date` partitions.
- **Raw to curated** processes only the files that arrived since the last successful run (job bookmarks), so reruns never reprocess old data.
- **Curated crawler** registers `curated_orders` and the new `order_date` partitions.
- **Curated to aggregated** recomputes the last 7 days (parameter) of KPIs and overwrites only those days, so it can be rerun safely.
- **Aggregated crawler** registers `agg_daily_sales` and `agg_product_daily`.

By default the workflow is started manually (`scripts/run_pipeline.sh`). Deploy with `EnableSchedule=true` to run it daily at 01:00 UTC.

## Data model

### Raw event (one JSON object per line)

| Field | Example | Notes |
|---|---|---|
| `order_id` | `ORD-6f03675a-…` | Unique per order line |
| `customer_id` | `C-00429` | |
| `store_id` | `S-BER01` or `ONLINE` | |
| `channel` | `web`, `store`, `mobile` | |
| `product_id`, `product_name`, `category` | `P-2001`, `Running Shoes`, `apparel` | |
| `quantity`, `unit_price`, `discount` | `2`, `84.99`, `10.00` | `discount` is the total discount for the line |
| `payment_method` | `card`, `paypal`, `cash`, `gift_card` | |
| `country` | `DE` | |
| `status` | `completed`, `cancelled`, `refunded` | |
| `order_timestamp` | `2026-12-18T10:15:30Z` | ISO 8601, UTC |

### Validation rules (raw to curated)

A row is quarantined, with every broken rule listed in `rejection_reasons`, when:

`missing_order_id`, `missing_customer_id`, `missing_product_id`, `invalid_quantity` (not a number or not above 0), `invalid_unit_price`, `invalid_discount`, `discount_exceeds_total` (revenue below 0), `invalid_timestamp`, `invalid_channel`, `invalid_status`.

Valid rows get `revenue = quantity * unit_price - discount` and `order_date` (the UTC date of `order_timestamp`). Rows with a repeated `order_id` inside a batch are collapsed to one.

### Tables in the Data Catalog (database `retail_lake`)

| Table | Zone | Partition | Description |
|---|---|---|---|
| `raw_orders` | raw | `ingest_date` | Source events as received |
| `curated_orders` | curated | `order_date` | One row per valid order, with `revenue`, `order_ts`, `processed_at` |
| `agg_daily_sales` | aggregated | `order_date` | Per day, channel, country and category: `orders`, `completed_orders`, `cancelled_orders`, `refunded_orders`, `units_sold`, `unique_customers`, `net_revenue`, `total_discount`, `avg_order_value` |
| `agg_product_daily` | aggregated | `order_date` | Per day and product: `orders`, `units_sold`, `net_revenue` |

`net_revenue` and `units_sold` count **completed** orders only. Cancelled and refunded orders are counted separately.

## Design decisions

**Why Firehose?** It is a managed buffer: no shards to size, it scales automatically, compresses, batches small records into larger S3 objects and retries failed deliveries (undeliverable records go to `errors/`). Larger, compressed files are cheaper to store and faster to read than millions of tiny objects. The Hive-style `ingest_date=` folder lets the crawler register a partition per day with no extra code.

**Why Parquet partitioned by date?** Parquet is columnar and compressed, so a query that needs three columns reads only those three. Partitioning by `order_date` lets Athena skip every folder outside the date range in the `WHERE` clause. Both reduce the data scanned, which is what Athena bills for. Each ETL run writes one file per day (`repartition("order_date")`) to avoid thousands of tiny files.

**Why three zones?** Raw is never modified, so any bug in the ETL can be fixed and the data reprocessed. Curated is the trusted, query-friendly table. Aggregated holds answers that are asked constantly (daily KPIs), so dashboards read kilobytes instead of scanning the order history.

**Why crawlers and a Data Catalog?** The catalog is the single description of the data that Glue, Athena and QuickSight all share. Crawlers keep it current when new partitions appear, so nobody writes `ALTER TABLE ADD PARTITION` by hand. One crawler per zone keeps the table names predictable (`raw_orders`, `curated_orders`, `agg_*`).

**Why job bookmarks on the first job only?** Bookmarks make the ingest job incremental. The aggregation job instead recomputes the last N days and overwrites those partitions, which makes it idempotent and lets late-arriving orders correct the KPIs.

**Quarantine instead of dropping.** Bad rows are never lost and never silently ignored. They are written with the reasons, so a data engineer can fix the source and reprocess them. The generator can inject broken records on purpose (`--bad-rate`) to demonstrate this.

**Why is the aggregated zone not in Intelligent-Tiering?** The KPI tables are tiny and read all the time. S3 Intelligent-Tiering does not monitor or tier objects smaller than 128 KB and charges a per-object monitoring fee, so it would add cost with no benefit. Raw and curated are large and their access pattern is uneven (recent data is hot, history is cold), which is exactly what Intelligent-Tiering is for. Raw data also moves to Glacier Instant Retrieval after 180 days. Note that Firehose files under 128 KB (very low traffic) stay in the frequent-access tier.

**Why SPICE?** SPICE is QuickSight's in-memory cache. Dashboards load instantly, many viewers do not multiply Athena queries, and the cost of querying is paid once per refresh (daily, after the pipeline finishes) instead of on every dashboard view. The trade-off is that the data is as fresh as the last refresh. Use direct query mode if you need live numbers.

**Athena workgroup guard rails.** The workgroup enforces the result location and encryption and stops any single query that would scan more than 10 GB, so a missing `WHERE` clause cannot create a surprise bill.

**Why one bucket with prefixes?** Zones are separated by prefix, with different lifecycle rules and IAM permissions per prefix (for example the Glue role can read but never write `raw/`). One bucket keeps the template small. For stricter separation, give each zone its own bucket.

## Security

- The lake bucket and the results bucket block all public access, encrypt data at rest (SSE-S3) and deny non-TLS requests.
- The Firehose role can only write to `raw/` and `errors/`. The Glue role can read every zone but can write only `curated/`, `aggregated/`, `quarantine/` and `tmp/`, never `raw/`.
- Producers get a managed policy (`ProducerPolicy`) that allows only `firehose:PutRecord(Batch)` on this one stream.
- Analysts get a managed policy (`AnalystPolicy`) that allows queries in one Athena workgroup, catalog read access, and read access to the curated and aggregated zones only. They cannot read `raw/`.
- The Firehose stream is encrypted at rest, and its role trust policy is restricted to this account.
- Raw data keeps the customer ID. Add a masking step (or Lake Formation column-level permissions) before opening the curated zone to a wider audience.

## Repository structure

```
.
├── template.yaml                  # CloudFormation: all infrastructure
├── glue/
│   ├── transforms.py              # Spark transformations (validation, KPIs), unit tested
│   ├── etl_raw_to_curated.py      # Glue job 1
│   └── etl_curated_to_aggregated.py   # Glue job 2
├── athena/queries/                # Sample SQL for the KPIs
├── scripts/
│   ├── deploy.sh                  # deploy the stack and upload the Glue scripts
│   ├── generate_orders.py         # synthetic retail orders -> Firehose
│   ├── run_pipeline.sh            # start the Glue workflow and wait for it
│   ├── run_query.sh               # run an Athena query from the terminal
│   └── cleanup.sh                 # empty the buckets and delete the stack
├── docs/quicksight.md             # QuickSight setup and dashboard build guide
├── tests/                         # unit and consistency tests
├── architecture/                  # diagram (draw.io, SVG, PNG) and its generator
└── .github/workflows/ci.yml       # runs the tests and cfn-lint on every push
```

## Deploy

### Prerequisites

- An AWS account and the [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) configured (`aws configure`)
- Python 3.9 or newer and `pip install boto3` for the data generator
- Permission to create IAM roles, S3, Firehose, Glue, Athena and CloudFormation resources
- Optional: an active [QuickSight](https://quicksight.aws.amazon.com/) subscription in the same region (see [docs/quicksight.md](docs/quicksight.md))

### Steps

```bash
git clone <your-repository-url>
cd serverless-data-lake

scripts/deploy.sh
```

The script deploys the stack and uploads the Glue scripts to `s3://<lake bucket>/scripts/`. It takes about two minutes and prints the stack outputs. Useful options:

```bash
scripts/deploy.sh EnableSchedule=true                  # run the pipeline daily
scripts/deploy.sh GlueNumberOfWorkers=4                # bigger jobs
STACK_NAME=my-lake AWS_REGION=eu-west-1 scripts/deploy.sh ProjectName=my-lake
```

## Try it

**1. Send some orders.** This generates 5,000 orders spread over the last 14 days, 5% of them deliberately broken and 2% duplicated:

```bash
STREAM=$(aws cloudformation describe-stacks --stack-name serverless-data-lake \
  --query "Stacks[0].Outputs[?OutputKey=='FirehoseStreamName'].OutputValue" --output text)

python3 scripts/generate_orders.py --stream "$STREAM" --count 5000 --days 14 --bad-rate 0.05 --duplicate-rate 0.02
```

Preview the data first with `python3 scripts/generate_orders.py --count 5 --dry-run`. After about a minute, files appear under `raw/orders/` in the lake bucket.

**2. Run the pipeline.**

```bash
scripts/run_pipeline.sh
```

It starts the Glue workflow and prints the progress of the five steps. A first run takes roughly 8 to 12 minutes, mostly Glue job start-up time.

**3. Query the lake.** In the Athena console choose the workgroup `retail-lake-analytics` and the database `retail_lake`. Three saved queries are already there (**Saved queries** tab). Or use the terminal:

```bash
scripts/run_query.sh -f athena/queries/01_daily_revenue.sql
scripts/run_query.sh "SELECT status, COUNT(*) FROM curated_orders GROUP BY 1"
```

Compare the amount of data scanned when querying `agg_daily_sales` (kilobytes) with `curated_orders`. Then look at `quarantine/orders/` in S3 to see the rejected rows and their reasons.

**4. Build the dashboard.** Follow [docs/quicksight.md](docs/quicksight.md).

## QuickSight dashboard

QuickSight needs a subscription, which cannot be created from a template, so the dashboard is set up in two parts:

- **Optional, as code:** deploy with `QuickSightPrincipalArn=<your QuickSight user ARN>` to create the Athena data source, two SPICE datasets and a daily refresh at 03:00 UTC (two hours after the default pipeline schedule).
- **In the console:** give QuickSight access to the buckets, then build the analysis and publish the dashboard. [docs/quicksight.md](docs/quicksight.md) lists every step, the visuals to create and the calculated fields.

Suggested executive dashboard: KPI tiles (net revenue, completed orders, average order value, cancellation rate), a revenue trend line, revenue by channel and by country, category mix, a top-products table and date and country filters.

## Configuration

Set these with `scripts/deploy.sh Name=Value`.

| Parameter | Default | Description |
|---|---|---|
| `ProjectName` | `retail-lake` | Prefix for resource names |
| `DatabaseName` | `retail_lake` | Glue Data Catalog database |
| `FirehoseBufferSeconds` | `60` | Maximum time Firehose buffers before writing to S3 |
| `FirehoseBufferMB` | `5` | Maximum size Firehose buffers before writing to S3 |
| `RawRetentionDays` | `730` | Raw zone objects are deleted after this many days |
| `GlueWorkerType` | `G.1X` | `G.1X` or `G.2X` |
| `GlueNumberOfWorkers` | `2` | Workers per Glue job (minimum 2) |
| `AggregationLookbackDays` | `7` | Days of KPIs recomputed on each run |
| `EnableSchedule` | `false` | `true` runs the workflow on `ScheduleExpression` |
| `ScheduleExpression` | `cron(0 1 * * ? *)` | Schedule in UTC |
| `QuickSightPrincipalArn` | *(empty)* | Creates the QuickSight data source and datasets for this user |

To rebuild all KPI tables after fixing a bug, start the aggregation job manually with a long look-back:

```bash
aws glue start-job-run --job-name retail-lake-curated-to-aggregated --arguments '{"--LOOKBACK_DAYS":"3650"}'
```

## Operations and troubleshooting

| Situation | What to check |
|---|---|
| No files in `raw/` | Firehose delivers after the buffer interval (60 s). Check the log group `/aws/kinesisfirehose/retail-lake-orders` and `errors/` in the bucket. |
| `Table not found: raw_orders` | The raw crawler has not run yet. Run the workflow. |
| Job succeeds but curated is empty | Look in `quarantine/orders/`: every row may have failed validation. The `rejection_reasons` field says why. |
| Reprocess raw data | Reset the job bookmark (`aws glue reset-job-bookmark --job-name retail-lake-raw-to-curated`), empty `curated/orders/` and run the workflow. |
| Athena query is blocked | The workgroup stops queries that would scan more than 10 GB. Add a partition filter or raise `BytesScannedCutoffPerQuery`. |
| Query on a partition column fails with a type error | Crawlers can type `order_date` as `string` or `date`. The saved queries use `CAST(order_date AS …)` so they work either way. |
| Workflow shows ERROR | Open the Glue console, **Workflows**, the failed run, and follow the link to the job run. Driver logs are in CloudWatch (`/aws-glue/jobs/`). |
| QuickSight cannot read the data | Grant QuickSight access to the Athena workgroup, both S3 buckets and the Glue catalog (see the guide). |

**Duplicates:** Firehose delivers at least once. The ETL job removes duplicate `order_id`s within one run. A duplicate that arrives in a later run would add a second row; if that matters for your data, deduplicate in the aggregation job or merge into the curated table with Apache Iceberg or Hudi.

**Late data:** orders older than `AggregationLookbackDays` that arrive late are written to the curated table but only reach the KPI tables on the next full rebuild.

## Cost

Everything is pay-per-use, so an idle stack costs almost nothing. The main items:

- **Glue jobs and crawlers:** billed per DPU-hour with a one-minute minimum per run. Two small jobs and three crawlers per daily run are the largest cost of a light project.
- **Firehose:** billed per GB ingested.
- **S3:** storage plus requests. Parquet, compression and lifecycle rules keep this small.
- **Athena:** billed per TB scanned. The aggregated tables make most queries scan kilobytes.
- **QuickSight:** a per-user subscription plus SPICE capacity beyond the included allowance.

Check current prices on the AWS pricing pages and set up an [AWS Budget](https://console.aws.amazon.com/billing/home#/budgets) alert before you start. **Delete the stack when you are done** (see below).

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest tests -v
```

| Test file | What it checks | Needs |
|---|---|---|
| `test_generator.py` | The data generator: valid records follow the rules, broken records break one, seeds are repeatable, Firehose batch limits | Python only |
| `test_template.py` | The template agrees with itself and the repo: all references resolve, lifecycle and security settings, the Firehose prefix, crawler table names match the table names the jobs and SQL use, trigger chain order, the QuickSight columns exist in the Spark code | Python and PyYAML |
| `test_transforms.py` | The Spark logic on a local Spark session: every validation rule, typing, de-duplication and the KPI maths | Java and `pyspark` (skipped when not installed) |

The GitHub Actions workflow runs all of them, plus `cfn-lint`, on every push.

## Clean up

```bash
scripts/cleanup.sh
```

The script asks for confirmation, empties both buckets (CloudFormation cannot delete non-empty buckets) and deletes the stack. Delete any QuickSight dashboard and analysis you created in the console yourself, because they are not part of the stack.

## Learning outcomes

| Outcome | Where to look |
|---|---|
| Real-time ingestion with buffering, compression and S3 delivery | `OrdersDeliveryStream` in `template.yaml` |
| Organising a lake into raw, curated and aggregated zones | [The data lake zones](#the-data-lake-zones) |
| S3 Intelligent-Tiering and lifecycle policies | `LifecycleConfiguration` on `LakeBucket` |
| Schema discovery and a central Data Catalog | `RawCrawler`, `CuratedCrawler`, `AggregatedCrawler`, `GlueDatabase` |
| Spark ETL from JSON to partitioned Parquet | `glue/etl_raw_to_curated.py`, `glue/transforms.py` |
| Incremental processing and idempotent aggregation | job bookmarks, dynamic partition overwrite in `glue/etl_curated_to_aggregated.py` |
| Orchestrating crawlers and jobs | `PipelineWorkflow` and its triggers |
| Serverless SQL with cost guard rails | `AthenaWorkGroup`, `athena/queries/` |
| Dashboards with SPICE caching | [docs/quicksight.md](docs/quicksight.md) |

## Limitations and next steps

- Duplicates that span two ETL runs are not removed (see [Operations](#operations-and-troubleshooting)).
- Add **AWS Lake Formation** for column-level and row-level permissions and data sharing.
- Convert the curated table to **Apache Iceberg** for upserts, time travel and automatic compaction.
- Add alerts: an EventBridge rule on failed Glue job runs that publishes to SNS, and a CloudWatch alarm on Firehose delivery errors.
- Add **Glue Data Quality** rules for statistical checks (for example unusual daily volumes).
- Replace the generator with a real source, for example a Kinesis Data Stream fed by the shop back end, or AWS DMS from the orders database.
- Use **Amazon Athena partition projection** if the number of partitions grows large enough that crawling becomes slow.

## License

MIT, see [LICENSE](LICENSE).
