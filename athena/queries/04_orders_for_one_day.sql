-- Drill down into the curated Parquet table. Filtering on the partition column order_date
-- means Athena only reads that day's folder instead of scanning the whole table.
-- Replace the date with one that exists in your data.
SELECT order_id, customer_id, channel, product_name, quantity, unit_price, discount, revenue, status, order_ts
FROM curated_orders
WHERE CAST(order_date AS varchar) = '2026-12-18'
ORDER BY order_ts
LIMIT 100;
