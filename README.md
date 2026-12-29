# Metro Vancouver Civic Data Medallion Pipeline (Databricks)

A portfolio-ready Databricks medallion pipeline integrating **live open data across three Metro Vancouver municipalities** (**City of Vancouver**, **City of Surrey**, and **City of Burnaby**), demonstrating multi-platform API ingestion, cross-city schema harmonization, data-quality auditing, and analytical marts on Databricks Serverless.

> **Archived experiment:** [00_statcan_api_exploration.ipynb](notebooks/00_statcan_api_exploration.ipynb) is retained as an archived Statistics Canada WDS exploration notebook. StatCan was deprioritized because monthly/annual release cadence is slow compared to daily municipal APIs.

---

## Live data inventory (verified 2026-12-22)

| Municipality | Dataset | API Platform | Approx. Rows | Load Mode | Key Notes |
| --- | --- | --- | ---: | --- | --- |
| **Vancouver** | `issued-building-permits` | Opendatasoft v2.1 | 53,070 | `MERGE` (`permit_number`) | Full 2017–present history; 22 local areas; no dwelling-unit count |
| **Vancouver** | `business-licences` | Opendatasoft v2.1 | 208,338 | `MERGE` (`licence_rsn`) | Status, type/subtype (incl. STR), `localarea`, fee, employees, lat/lon |
| **Vancouver** | `local-area-boundary` | Opendatasoft v2.1 | 22 | `SNAPSHOT_REPLACE` | Polygon GeoJSON + centroids for all 22 official local areas |
| **Surrey** | `IssuedBuildingPermits` (`FeatureServer/0`) | ArcGIS REST | 2,369 | `MERGE` (`permit_number`) | Rolling window; `MERGE` accumulates history daily; **includes `DwellingUnits`** |
| **Surrey** | `Business Licenses` (`FeatureServer/0`) | ArcGIS REST | 27,192 | `SNAPSHOT_REPLACE` | Active business directory (`TownCentre`, category, type, postal code, lat/lon) |
| **Surrey** | `Development Applications` (`FeatureServer/0`) | ArcGIS REST | 13,934 | `MERGE` (`project_no`) | Pre-permit rezoning/development/variance applications with portal links |
| **Burnaby** | `Business Licences` (`MapServer/17`) | ArcGIS REST | 20,179 | `MERGE` (`licence_number`) | Active licences (2026–2027); Unix epoch ms dates; no public permit API |

*Phase 2 candidate:* City of Vancouver `3-1-1-service-requests` (~1.1M rows, daily refresh).

---

## Project files

- `databricks.yml` — minimal Databricks Asset Bundle configuration (`dev` target, Serverless).
- `sql/01_setup_schemas_volume.sql` — creates `bronze`, `silver`, `gold` schemas and `bronze.raw_landing` volume in `workspace`.
- `sql/02_bronze_vancouver_permits.sql` — original Vancouver permits & audit DDL.
- `sql/03_bronze_metro_vancouver.sql` — unified `workspace.bronze.metro_ingestion_audit` and Bronze tables for Vancouver, Surrey, and Burnaby.
- `notebooks/ingestion_utils.py` — shared Python module (retry/backoff, Opendatasoft + ArcGIS paginated loaders, date parsers, explicit audit writer).
- `notebooks/00_metro_vancouver_api_discovery.py` — live endpoint/schema discovery notebook.
- `notebooks/01_bronze_vancouver_issued_permits.py` — original Vancouver permits Bronze notebook.
- `notebooks/01_bronze_vancouver_business_licences.py` — Vancouver business licences + 22 local area boundaries.
- `notebooks/01_bronze_surrey_open_data.py` — Surrey permits, business directory, and development applications.
- `notebooks/01_bronze_burnaby_business_licences.py` — Burnaby business licences.
- `notebooks/02_silver_metro_vancouver.py` — harmonized cross-city Silver tables + data-quality summary.
- `notebooks/03_gold_metro_vancouver.py` — cross-city & Vancouver 22-local-area Gold analytics marts.
- `notebooks/02_silver_vancouver_issued_permits.py` / `notebooks/03_gold_vancouver_issued_permits.py` — original Vancouver-only Silver/Gold notebooks.
- `notebooks/00_statcan_api_exploration.ipynb` — archived StatCan API exploration.

---

## Execution order (Bronze → Silver → Gold)

1. Run `sql/03_bronze_metro_vancouver.sql` once to initialize tables (notebooks also run `CREATE TABLE IF NOT EXISTS`).
2. Run Bronze notebooks in parallel or sequence:
   - `01_bronze_vancouver_issued_permits.py`
   - `01_bronze_vancouver_business_licences.py`
   - `01_bronze_surrey_open_data.py`
   - `01_bronze_burnaby_business_licences.py`
3. Run `02_silver_metro_vancouver.py`:
   - `workspace.silver.dim_vancouver_local_area`
   - `workspace.silver.building_permits_harmonized` (Vancouver + Surrey)
   - `workspace.silver.business_licences_harmonized` (Vancouver + Surrey + Burnaby)
   - `workspace.silver.surrey_development_applications`
4. Run `03_gold_metro_vancouver.py`:
   - `workspace.gold.metro_monthly_permits`
   - `workspace.gold.metro_business_licences_summary`
   - `workspace.gold.vancouver_local_area_monthly`
   - `workspace.gold.surrey_development_pipeline_summary`

Query unified ingestion history:

```sql
SELECT *
FROM workspace.bronze.metro_ingestion_audit
ORDER BY retrieved_at DESC;
```

---

## Key modeling & data-quality decisions

- **Three date formats standardized in Silver:** ISO `YYYY-MM-DD` (Vancouver), compact `YYYYMMDD` (Surrey permits), and Unix epoch milliseconds (Burnaby licences).
- **Explicit Spark schemas** on every `createDataFrame` call to prevent type-inference failures on nullable/all-null columns.
- **No fabricated dwelling units:** `dwelling_units` is populated for Surrey and stays `NULL` (never `0`) for Vancouver.
- **Partial months & rolling coverage flagged:** `is_partial_month` flags the current month; `coverage_note` distinguishes Vancouver's 2017+ history from Surrey's rolling API window accumulated via `MERGE`.
- **Snapshot vs. history honesty:** `vancouver_local_area_monthly` labels current active business/STR licence counts explicitly as a snapshot alongside monthly permit flows.
- **Project values are applicant-declared** construction values, not independent appraisals or final completed costs.
