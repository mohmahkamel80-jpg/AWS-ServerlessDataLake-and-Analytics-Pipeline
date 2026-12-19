-- Daily net revenue for the last 30 days (aggregated zone: tiny scan, instant)
SELECT CAST(order_date AS date) AS order_date,
       SUM(net_revenue)         AS net_revenue,
       SUM(completed_orders)    AS completed_orders
FROM agg_daily_sales
WHERE CAST(order_date AS date) >= date_add('day', -30, current_date)
GROUP BY 1
ORDER BY 1;
