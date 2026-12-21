# Databricks Medallion Margin Audit

A workspace for learning Databricks using a medallion architecture and margin-audit use case.

## Project files

- `data/pos_ubereats_orders_bronze.csv` is the small sample dataset for testing.
- `sql/01_setup_schemas_volume.sql` creates the `bronze`, `silver`, and `gold` schemas and the `bronze.raw_landing` volume in the existing `workspace` catalog.
- `sql/02_bronze_orders_raw.sql` loads the CSV into `bronze.orders_raw` and adds ingestion time and source-file metadata.
- `sql/03_silver_orders_cleaned.sql` cleans and type-casts completed orders into `silver.orders_cleaned`.
- `sql/04_gold_menu_margin_audit.sql` aggregates menu margins by sales channel, category, and item.

Run the scripts in numerical order in the Databricks SQL editor. After running `01_setup_schemas_volume.sql`, upload the CSV to the `raw_landing` volume in Catalog Explorer. Its volume path is `/Volumes/workspace/bronze/raw_landing/pos_ubereats_orders_bronze.csv`. Then run the Bronze, Silver, and Gold scripts in sequence.

The CSV is tracked here as project input; adding it to GitHub does not upload it to your Databricks volume. The Bronze script uses `CREATE OR REPLACE TABLE`, so each run replaces the existing Bronze table with the current file contents.
