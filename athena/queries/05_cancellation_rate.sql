-- Share of cancelled and refunded orders per category
SELECT category,
       SUM(orders)                                                         AS orders,
       ROUND(100.0 * SUM(cancelled_orders) / NULLIF(SUM(orders), 0), 1)    AS cancelled_pct,
       ROUND(100.0 * SUM(refunded_orders)  / NULLIF(SUM(orders), 0), 1)    AS refunded_pct
FROM agg_daily_sales
GROUP BY 1
ORDER BY cancelled_pct DESC;
