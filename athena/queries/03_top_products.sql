-- Top 10 products by revenue
SELECT product_id,
       product_name,
       category,
       SUM(units_sold)  AS units_sold,
       SUM(net_revenue) AS net_revenue
FROM agg_product_daily
GROUP BY 1, 2, 3
ORDER BY net_revenue DESC
LIMIT 10;
