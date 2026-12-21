# Databricks Canadian Housing-Supply Learning Project

A workspace for learning Databricks using public Canadian housing-supply data and a medallion architecture.

The current implementation includes an ingestion notebook for the City of Vancouver issued-building-permit dataset.

## Project files

- `sql/01_setup_schemas_volume.sql` creates the `bronze`, `silver`, and `gold` schemas and an optional raw landing volume in the existing `workspace` catalog.
- `sql/02_bronze_vancouver_permits.sql` creates the Bronze Delta table for issued building permits.
- `notebooks/01_vancouver_issued_building_permits.py` ingests permit-level records from the City of Vancouver Open Data API and creates Silver and Gold tables in the `workspace` catalog.

## Vancouver issued building permits

The source contains issued permit records from 2017 onward. It is permit-level, but it is not unit-level: one permit can cover a building or multiple dwelling units, and the source does not expose a dwelling-unit count.

The notebook:

1. Downloads the complete JSON export.
2. Stores raw payload data and source metadata in `workspace.bronze.vancouver_issued_building_permits`.
3. Creates typed permit records and a quality-status field in `workspace.silver.vancouver_issued_building_permits`.
4. Aggregates permit counts and project values by issue month and Vancouver local area in `workspace.gold.vancouver_monthly_permit_activity`.

The prior-year extract is static, while the current-year extract is updated daily. The notebook merges by `permit_number`, so reruns can refresh existing permits without duplicating them.

Official source: https://opendata.vancouver.ca/explore/dataset/issued-building-permits/
