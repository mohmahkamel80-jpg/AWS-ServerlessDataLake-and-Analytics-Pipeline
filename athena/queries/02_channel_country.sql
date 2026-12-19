-- Where does the revenue come from? Channel x country with average order value
SELECT channel,
       country,
       SUM(net_revenue)      AS net_revenue,
       SUM(completed_orders) AS completed_orders,
       ROUND(SUM(net_revenue) / NULLIF(SUM(completed_orders), 0), 2) AS avg_order_value
FROM agg_daily_sales
GROUP BY 1, 2
ORDER BY net_revenue DESC;
