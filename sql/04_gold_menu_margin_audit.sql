USE CATALOG workspace;

CREATE OR REPLACE TABLE gold.menu_margin_audit AS
SELECT
  channel,
  category,
  item_name,
  COUNT(DISTINCT order_id) AS completed_orders,
  SUM(qty) AS units_sold,
  ROUND(SUM(gross_revenue), 2) AS total_gross_revenue,
  ROUND(SUM(platform_fee), 2) AS total_platform_fees,
  ROUND(SUM(total_cogs), 2) AS total_cogs,
  ROUND(SUM(net_margin), 2) AS total_net_margin,
  ROUND(SUM(net_margin) / NULLIF(SUM(gross_revenue), 0) * 100, 1) AS net_margin_pct
FROM silver.orders_cleaned
GROUP BY channel, category, item_name;

SELECT *
FROM gold.menu_margin_audit
ORDER BY channel, total_net_margin DESC;