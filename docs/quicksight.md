# QuickSight executive dashboard

This guide connects Amazon QuickSight to the data lake and builds an executive dashboard served from SPICE.

QuickSight is an account-level subscription, so some steps happen in the console. The template can create the data source, the SPICE datasets and their daily refresh for you (step 3 shows both ways).

## 1. Prerequisites

- The stack is deployed and the pipeline has run at least once, so the tables `agg_daily_sales` and `agg_product_daily` exist (check in the Athena console).
- An active QuickSight subscription **in the same region as the stack**. Choose the **Enterprise** edition if you want to see the refresh schedules and sharing options described here. Sign-up is at [quicksight.aws.amazon.com](https://quicksight.aws.amazon.com/).

## 2. Give QuickSight access to the data

Without this step datasets fail with a "no permission" or "access denied" message.

1. In QuickSight choose your profile (top right), then **Manage QuickSight**, then **Security & permissions**.
2. Under **QuickSight access to AWS services** choose **Manage**.
3. Tick **Amazon Athena**.
4. Tick **Amazon S3**, choose **Select S3 buckets** and tick **both** buckets from the stack outputs: the lake bucket (`retail-lake-lake-…`) and the Athena results bucket (`retail-lake-athena-results-…`). Tick *Write permission for Athena Workgroup* for the results bucket.
5. Choose **Finish**, then **Save**.

## 3. Create the data source and datasets

### Option A: from the template

Find your QuickSight user ARN:

```bash
aws quicksight list-users --aws-account-id <account-id> --namespace default --region <quicksight-region>
```

Redeploy with that ARN:

```bash
scripts/deploy.sh QuickSightPrincipalArn=arn:aws:quicksight:us-east-1:111122223333:user/default/your-user
```

This creates the Athena data source, the datasets **Daily sales KPIs** and **Daily product performance**, and a full refresh of both every day at 03:00 UTC. In QuickSight, open **Datasets** to see them.

### Option B: in the console

1. **Datasets**, **New dataset**, **Athena**.
2. Name the data source `retail-lake-athena` and choose the workgroup `retail-lake-analytics`. Choose **Create data source**.
3. Choose the catalog `AwsDataCatalog`, the database `retail_lake` and the table `agg_daily_sales`. Choose **Select**.
4. Choose **Import to SPICE for quicker analytics**, then **Visualize**.
5. Repeat for `agg_product_daily`.
6. For each dataset open **Datasets**, select it, then **Refresh** and **Add new schedule**. Choose a daily refresh a couple of hours after the pipeline runs.

If the `order_date` column shows as text, open the dataset, choose the field's menu and **Change data type** to **Date**.

## 4. Build the analysis

Open the dataset **Daily sales KPIs** and choose **Use in analysis**. Create these calculated fields (**Add**, **Add calculated field**):

| Name | Formula |
|---|---|
| `avg_order_value_calc` | `sum({net_revenue}) / sum({completed_orders})` |
| `cancellation_rate` | `sum({cancelled_orders}) / sum({orders})` |
| `refund_rate` | `sum({refunded_orders}) / sum({orders})` |

Then add the visuals:

| Visual | Type | Fields |
|---|---|---|
| Net revenue | KPI | Value: `net_revenue` (sum), trend group: `order_date` (day) |
| Completed orders | KPI | Value: `completed_orders` (sum), trend group: `order_date` |
| Average order value | KPI | Value: `avg_order_value_calc` |
| Cancellation rate | KPI | Value: `cancellation_rate`, format as percentage |
| Revenue trend | Line chart | X: `order_date` (day), value: `net_revenue`, colour: `channel` |
| Revenue by channel | Donut or bar | Group: `channel`, value: `net_revenue` |
| Revenue by country | Horizontal bar | Group: `country`, value: `net_revenue`, sorted descending |
| Category mix | Stacked bar | X: `order_date` (week), value: `net_revenue`, group: `category` |

For the top-products table, add the dataset **Daily product performance** (**Edit**, **Add dataset** in the analysis). Create a **Table** visual with `product_name`, `category`, `units_sold` and `net_revenue`, sorted by `net_revenue` descending and limited to the top 10.

### Filters and controls

- A **date range** filter on `order_date`, added as a sheet control (**Add control**), defaulting to the last 30 days.
- A **dropdown** control for `country` and one for `channel`.

## 5. Publish and share

1. Choose **Publish**, then **Publish dashboard as**, and give it a name such as `Retail executive KPIs`.
2. Choose **Share** and add the executives (QuickSight users or groups) as **viewers**.
3. Optional: in the dashboard's **Manage dashboard** menu, add an email report so executives receive a daily snapshot.

## Why SPICE

The visuals read from SPICE, QuickSight's in-memory store, not from Athena. Dashboards respond in milliseconds and ten viewers do not run ten Athena queries. The data is as fresh as the last refresh, so schedule the refresh after the Glue workflow. If a refresh fails, check that step 2 was completed and that the Athena workgroup has not blocked the query.

## Clean up

The dashboard and analysis are not part of the stack. Delete them in QuickSight (**Dashboards** and **Analyses**), and delete the datasets and data source if you created them in the console. Datasets created by the template are deleted with the stack. SPICE capacity beyond the included allowance is billed until the datasets are deleted.
