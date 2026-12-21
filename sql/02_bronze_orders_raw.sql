USE CATALOG workspace;

CREATE OR REPLACE TABLE bronze.orders_raw AS
SELECT
  *,
  current_timestamp() AS _ingested_at,
  _metadata.file_path AS _source_file
FROM read_files(
  '/Volumes/workspace/bronze/raw_landing/pos_ubereats_orders_bronze.csv',
  format => 'csv',
  header => true,
  inferSchema => true
);

SELECT COUNT(*) AS row_count FROM bronze.orders_raw;