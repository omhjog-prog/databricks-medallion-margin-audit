# Databricks Canadian Housing-Supply Learning Project

A workspace for learning Databricks using public Canadian housing-supply data and a medallion architecture.

The current implementation includes an ingestion notebook for the City of Vancouver issued-building-permit dataset.

## Project files

- `sql/01_setup_schemas_volume.sql` creates the `bronze`, `silver`, and `gold` schemas and an optional raw landing volume in the existing `workspace` catalog.
- `sql/02_bronze_vancouver_permits.sql` creates the Bronze permit table and the ingestion audit table.
- `notebooks/01_bronze_vancouver_issued_permits.py` downloads permit records from the City of Vancouver Open Data API and merges them into the Bronze table.
- `notebooks/02_silver_vancouver_issued_permits.py` creates typed permit records and data-quality statuses in Silver.
- `notebooks/03_gold_vancouver_issued_permits.py` aggregates valid permits into monthly, local-area activity in Gold.

## Vancouver issued building permits

The source contains issued permit records from 2017 onward. It is permit-level, but it is not unit-level: one permit can cover a building or multiple dwelling units, and the source does not expose a dwelling-unit count.

The notebooks run in this dependency order:

1. Bronze downloads the complete JSON export and merges raw permit data into `workspace.bronze.vancouver_issued_building_permits`.
2. Silver creates typed permit records and a quality-status field in `workspace.silver.vancouver_issued_building_permits`.
3. Gold aggregates permit counts and project values by issue month and Vancouver local area in `workspace.gold.vancouver_monthly_permit_activity`.

The prior-year extract is static, while the current-year extract is updated daily. The Bronze notebook retries the API request up to three times, merges by `permit_number`, and records each run in `workspace.bronze.vancouver_ingestion_audit`. Reruns refresh existing permits without duplicating them.

The audit table records the run ID, source, start/retrieval timestamps, source and post-load row counts, status, and error text. Query it with:

```sql
SELECT *
FROM workspace.bronze.vancouver_ingestion_audit
ORDER BY retrieved_at DESC;
```

## Dashboard

The Databricks dashboard **Vancouver Monthly Permit Activity** provides:

- Total issued permits
- Total declared project value
- Demolition permit count
- New-construction permit count
- Monthly permit activity
- Monthly declared project value
- Permit activity by Vancouver local area
- Declared project value by Vancouver local area
- Issue-month and local-area filters

The dashboard uses `workspace.gold.vancouver_monthly_permit_activity`. The source and README distinguish issued permits from dwelling units and completed construction.

## Current pipeline status

- Bronze row count: 53,071 issued permit records
- Silver row count: 53,071 normalized permit records
- Gold grain: issue month and Vancouver local area
- Gold validation: 2,751 month/local-area rows
- Databricks Job: `Bronze -> Silver -> Gold`
- Schedule: daily at 07:00
- Bronze ingestion audit: successful runs recorded in `workspace.bronze.vancouver_ingestion_audit`

## Data limitations

- One permit record is not one dwelling unit or one completed building.
- The source includes additions, alterations, demolitions, and other permitted work.
- `project_value` is applicant-declared value, not an independent appraisal or completed construction cost.
- December 2026 is partial and should be excluded from complete-month trend comparisons.
- Current-year data is refreshed daily, while prior-year extracts are static.

Official source: https://opendata.vancouver.ca/explore/dataset/issued-building-permits/
