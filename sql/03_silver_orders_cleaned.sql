USE CATALOG workspace;

CREATE OR REPLACE TABLE silver.orders_cleaned AS
SELECT
  order_id,
  CAST(order_ts AS TIMESTAMP) AS order_ts,
  CAST(order_ts AS DATE) AS order_date,
  channel,
  item_name,
  category,
  CAST(qty AS INT) AS qty,
  CAST(unit_price AS DOUBLE) AS unit_price,
  CAST(unit_cogs AS DOUBLE) AS unit_cogs,
  currency,
  status,
  CAST(gross_revenue AS DOUBLE) AS gross_revenue,
  CAST(platform_fee_rate AS DOUBLE) AS platform_fee_rate,
  CAST(platform_fee AS DOUBLE) AS platform_fee,
  CAST(total_cogs AS DOUBLE) AS total_cogs,
  CAST(net_margin AS DOUBLE) AS net_margin,
  venue_location
FROM bronze.orders_raw
WHERE status = 'COMPLETED'
QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC) = 1;

SELECT * FROM silver.orders_cleaned LIMIT 10;