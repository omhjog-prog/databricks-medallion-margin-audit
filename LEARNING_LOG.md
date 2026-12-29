# Databricks Learning Project: Progress Notes

Last updated: 2026-12-22

## Goal

Learn Databricks by building a portfolio-ready, end-to-end data pipeline using public Canadian data from Statistics Canada (StatCan). The current product direction is a Canadian housing-supply and rental-market trends explorer.

This is an educational data project, not a housing forecast or investment recommendation. It should clearly identify the source, reference period, geographic coverage, and release frequency of every metric.

## Repository and workspace

- The GitHub repository is connected to a Databricks Git folder.
- The local repository currently contains the original sample medallion exercise: a synthetic restaurant-orders CSV and SQL definitions for setup, Bronze, Silver, and Gold.
- Those restaurant files are an earlier learning exercise. They are not the data source for the new StatCan direction.
- A Databricks notebook named `00_statcan_api_exploration` has been used to test the StatCan API. Confirm that it is present in the local repository and pushed to GitHub before treating it as version-controlled project code.

## StatCan API tests completed

The Web Data Service (WDS) is a public REST API. No API key is needed for the requests tested so far.

1. Called `getChangedCubeList` for `2026-12-21`.
   - API status: `SUCCESS`
   - Tables reported as changed that day: `29`
   - This is a release/change list, not a promise that every dataset has daily observations.
2. Called `getCubeMetadata` for selected product IDs to inspect titles, latest reference periods, and frequency codes.
3. Confirmed StatCan frequency codes used in the selected results:
   - `9` = quarterly
   - `12` = annual
   - Housing starts tables are monthly.
4. Retrieved 12 latest observations for one series from product `34100143`.
   - Product: CMHC housing starts, under construction, and completions in centres of 10,000 and over.
   - Selection: Canada, housing starts, total units.
   - Coordinate: `1.1.1.0.0.0.0.0.0.0`
   - Vector ID: `729949`
   - Latest observation returned: November 2026, raw API value `22785`, status code `0`.
   - The scalar factor for this observation still needs to be inspected before interpreting the raw value as a final count.
5. Queried under-construction and completions in product `34100143` for Canada and total units.
   - Vector IDs `730976` and `731911` match the requested measures and coordinates.
   - Returned values were `None` with status code `1` for the requested 12 periods. StatCan defines status `1` as unavailable for a specific reference period; it is not zero and is not an API failure.
6. Inspected product `34100151`: CMHC housing starts, under construction, and completions in all centres of 50,000 and over for Canada and provinces.
   - Geography IDs: Canada `1`, Newfoundland and Labrador `2`, Prince Edward Island `3`, Nova Scotia `4`, New Brunswick `5`, Quebec `6`, Ontario `7`, Manitoba `8`, Saskatchewan `9`, Alberta `10`, British Columbia `11`.
   - Housing estimate IDs: starts `1`, under construction `2`, completions `3`.
   - Type of unit IDs: total units `1`, single-detached `2`, semi-detached `3`, row `4`, apartment and other `5`.
   - Tested Canada, under construction, total units (vector `15819164`) and Canada, completions, total units (vector `15819849`).
   - Both returned `None` with status code `1` for December 2025 through November 2026. These periods are unavailable, not zero.
   - Both returned scalar factor code `0`, which the StatCan code set defines as units. This does not make unavailable values usable.

## How to read StatCan observations

- A **product ID** identifies a published table, such as `34100151`.
- A table has ordered **dimensions**. In these CMHC tables they include Geography, Housing estimates, and Type of unit.
- A **coordinate** selects one member from each dimension, in that dimension order. For example, `1.1.1.0.0.0.0.0.0.0` means Canada / Housing starts / Total units, followed by zero placeholders for unused positions.
- A **vector ID** is StatCan's identifier for the resulting individual time series. Metadata lookup confirmed vector IDs for selected coordinates.
- **Frequency code** describes how often the underlying series is observed: code `6` monthly, `9` quarterly, `12` annual. A table being reported in the daily changed-table feed does not make the underlying series daily.
- A **reference period** is the month, quarter, or year the observation describes. It is distinct from the API release date and the time the pipeline retrieves it.
- API-level `status: SUCCESS` and `responseStatusCode: 0` mean the request succeeded. Each datapoint has its own `statusCode`; code `0` is normal, while code `1` means unavailable for that reference period. Never turn `None`/status `1` into zero.
- **scalarFactorCode** specifies the scale. Code `0` means units; other codes can mean tens, hundreds, thousands, and so on. Retain the code and apply the corresponding multiplier before interpreting values.

## Candidate datasets

### Monthly housing-supply series

Product `34100143` is the current leading candidate. Its dimensions are:

- Geography: Canada, provinces, selected census metropolitan areas, and other groupings.
- Housing estimate: starts, units under construction, completions.
- Type of unit: total units, single-detached, multiples, semi-detached, row, apartment and other.

The table title limits this product to centres with populations of 10,000 and over. Its “Canada” geography should therefore not be described as including every settlement in the country.

Other current monthly candidates found in the catalogue include products `34100148`, `34100151` through `34100161`, new housing price index `18100205`, and building permits `34100292`. Validate each table's definition and geography before selecting it.

### Annual rental vacancy context

- `34100127`: CMHC vacancy rates for privately initiated apartment structures of six units and over in census metropolitan areas; latest reference period seen: January 2026; annual.
- `34100128`: corresponding vacancy rates for urban centres of 50,000 and over; latest reference period seen: January 2026; annual.

These could provide annual rental-market context alongside monthly housing construction data. They are not current listing-level rents or apartment availability.

## Important ingestion notes

- Running a daily check of the StatCan API does not make monthly or annual observations daily. A scheduled job may find no new observations on most days.
- `latestN: 12` is useful for initial exploration/backfill. Appending that rolling 12-period response every run would create duplicates.
- Preserve `scalarFactorCode` from every observation. StatCan does not automatically apply the scalar to the returned value; resolve the code through `getCodeSets` and apply its multiplier in Silver while retaining the raw value and code.
- `getChangedSeriesList` reports changes for the current day. Track the last successful run date; after missed runs, check `getChangedCubeList` for each missed date, re-fetch an overlapping recent observation window for affected series, and upsert idempotently so revisions replace prior versions.
- For incremental updates, preserve the source response and retrieval metadata. Design Silver/Delta upserts to handle corrected observations, using stable product/vector (or coordinate) identity and reference period as the key.
- Inspect response `status`, `responseStatusCode`, `statusCode`, and symbols. Do not silently treat every numeric-looking value as an ordinary observation.
- Validate measure definitions, units, seasonal adjustment, geography coverage, and reference period before comparing series.
- Databricks Free Edition is quota-limited; schedule work according to the source release cadence and available quota.

## Vancouver permit-level source test

- Official source: City of Vancouver `issued-building-permits` Open Data dataset.
- The source contains about 53,000 issued permit records beginning in 2017.
- The current-year extract is updated daily; prior-year extracts are static.
- The API is the Opendatasoft Explore v2.1 API and supports JSON/CSV export endpoints.
- Verified fields include permit number, created date, issue date, elapsed days, project value, work type, address, description, permit category, property use, specific use category, local area, and coordinates.
- The record grain is one permit, not one dwelling unit. The dataset does not expose a reliable dwelling-unit count, so it must not be used to infer unit counts.
- Bronze will preserve permit-number identity, raw payload, source URL, and retrieval timestamp.
- Silver will type permit dates and values and retain a data-quality status.
- Gold will aggregate permit count and project value by month and Vancouver local area.

## Vancouver pipeline implementation - 2026-12-21

- Split the original monolithic permit notebook into three task notebooks:
  - `01_bronze_vancouver_issued_permits.py` downloads and merges source records.
  - `02_silver_vancouver_issued_permits.py` normalizes permits and applies quality status.
  - `03_gold_vancouver_issued_permits.py` aggregates permits by issue month and Vancouver local area.
- Added an audit table at `workspace.bronze.vancouver_ingestion_audit`.
- Audit fields include run ID, source, start/retrieval timestamps, source and post-load row counts, status, and error text.
- Bronze API requests now retry up to three attempts and use an explicit Spark schema for audit writes.
- Created a Databricks Job/DAG with Bronze → Silver → Gold task dependencies.
- Configured the Job to use Serverless compute and a daily 07:00 schedule.
- Verified a complete successful Bronze run with 53,071 source and post-load records.
- Verified the Gold table contains 2,751 issue-month/local-area rows.
- Created a Databricks dashboard named `Vancouver Monthly Permit Activity` with permit-count, project-value, demolition, new-construction, monthly, and local-area views.
- Confirmed the dashboard's permit count is issued permit records, not dwelling units or completed construction.
- Confirmed the project-value measure is applicant-declared and should not be described as an independent appraisal or completed cost.
- A December 2026 month must be marked partial when reporting trends.

## Git and Databricks workflow - 2026-12-22

- Renamed and split old Uber-era files out of the repository.
- Resolved a delete/modify Git conflict by keeping the deleted monolithic permit notebook replaced by the three split notebooks.
- Confirmed `main` can use feature branches for isolated work:
  - `git switch -c feature/housing-data-quality-audit`
  - merge into `main` after review and successful Databricks validation.
- Verified local `master` and `origin/master` synchronization after the merge commit.
- The Databricks VS Code extension connected successfully using OAuth.
- Its useful features include opening notebooks from Databricks, workspace/catalog browsing, Serverless execution, debugging, and Job-oriented development.
- The repository requires a bundle file for Asset Bundle deployment, but it is not required for normal Git and notebook editing.
- Renamed project directions should be pushed as normal Git changes after confirming Databricks has no unresolved merge state.

## Proposed medallion design

- **Bronze:** preserve raw StatCan API responses, product/vector identifiers, coordinates, retrieval timestamp, and response status.
- **Silver:** normalize observations into typed rows with product, series, geography, measure, unit type, reference period, value, release metadata, and quality/status fields; upsert revisions idempotently.
- **Gold:** produce clear time-series summaries for starts, completions, and units under construction by supported geography, with annual vacancy indicators kept at their actual annual grain.
- **Orchestration:** create a Databricks job to check for changed series and process new or revised observations on a suitable schedule.

## Next steps

1. Use the working Canada housing-starts series as the initial numeric signal; test provincial starts coordinates.
2. Search other current CMHC housing tables for numeric under-construction and completion series; the tested Canada series in `34100143` and `34100151` are unavailable across the last 12 months.
3. Confirm selected series' units, scalar factors, seasonal adjustment, geography coverage, and reference-period semantics.
4. Choose the initial product scope and identify which vacancy and monthly housing geographies can be compared responsibly.
5. Implement Bronze API ingestion with raw responses, scalar codes, and request/run metadata.
6. Add Silver normalization, scalar application, deduplication/upsert behavior, missed-run recovery, and data-quality checks.
7. Build Gold housing-supply trends, then create a dashboard and document limitations.
8. Update the main README once the new StatCan project scope is settled; retain the restaurant sample only as a clearly labeled earlier exercise or remove it in a deliberate cleanup.

## Metro Vancouver multi-city pivot - 2026-12-22

- Deprioritized StatCan macro series because monthly/annual update cadence is slow; kept `notebooks/00_statcan_api_exploration.ipynb` as an archived experiment.
- Expanded scope to three Metro Vancouver municipalities: **Vancouver + Surrey + Burnaby** (keeping Vancouver `3-1-1-service-requests` ~1.1M rows for Phase 2).
- Added minimal `databricks.yml` (`dev` target, `workspace.host`, Serverless) so the Databricks VS Code extension binds the `DEFAULT` OAuth connection and exposes **Run File as Workflow** directly on Serverless.
  - Note: **Run File as Workflow** runs remotely on Serverless (no local `requests` needed), whereas **Databricks Connect** executes the driver locally.
  - `Run File as Workflow` succeeded in 18s on Serverless for `00_metro_vancouver_api_discovery.py`.
- Verified live endpoints via `notebooks/00_metro_vancouver_api_discovery.py` (all current as of Dec 2026):
  - Vancouver Opendatasoft v2.1: `issued-building-permits` (53,070), `business-licences` (208,338), `local-area-boundary` (22), `3-1-1-service-requests` (1,096,756 — Phase 2).
  - Surrey ArcGIS Hub (`opendata-surrey.hub.arcgis.com` -> `services5.arcgis.com`): `IssuedBuildingPermits` (2,369 rolling window, `type: Table`, includes `DwellingUnits`), `Business Licenses` (27,192 snapshot), `Development Applications` (13,934).
  - Burnaby ArcGIS MapServer (`gis.burnaby.ca/.../OpenData1/MapServer/17`): `Business Licences` (20,179; 2026–2027 epoch ms dates; no public building-permit layer).
- Implemented shared helpers (`notebooks/ingestion_utils.py`), unified DDL (`sql/03_bronze_metro_vancouver.sql`), Bronze loaders for Vancouver/Surrey/Burnaby, Silver harmonization (`02_silver_metro_vancouver.py`), and Gold analytics marts (`03_gold_metro_vancouver.py`).
- Key engineering decisions documented:
  - Kept `workspace.bronze.vancouver_ingestion_audit` untouched for the existing Vancouver permits Job; added `workspace.bronze.metro_ingestion_audit` (adds `municipality`, `dataset_name`, `api_platform`, `load_mode`) for all new Bronze loaders.
  - Three date formats standardized in Silver: ISO `YYYY-MM-DD` (Vancouver), compact `YYYYMMDD` (Surrey permits), and Unix epoch milliseconds (Burnaby licences).
  - Explicit Spark `StructType` schemas on every `createDataFrame` call and source-key deduplication prior to Delta `MERGE`.
  - Surrey permits use `MERGE` on `permit_number` to accumulate rolling-window history over time; `dwelling_units` stays `NULL` (never `0`) for Vancouver.
  - Surrey business directory uses `SNAPSHOT_REPLACE` with a deterministic `record_hash` so removed/closed businesses do not linger as active.
- Planned daily Databricks Job DAG (after individual notebook validation):
  - Parallel Bronze tasks: `01_bronze_vancouver_issued_permits`, `01_bronze_vancouver_business_licences`, `01_bronze_surrey_open_data`, `01_bronze_burnaby_business_licences`
  - Downstream: `02_silver_metro_vancouver` -> `03_gold_metro_vancouver`
  - Optional follow-up: point `01_bronze_vancouver_issued_permits.py` at `metro_ingestion_audit` too and define the DAG as code under `resources.jobs` in `databricks.yml`.
- Updated `README.md` to reflect the Metro Vancouver multi-city architecture.
- Also noted: **SpannerCG** (Google's open-source code-graph MCP tool) is designed for large multi-repo codebases and is not needed inside this compact Databricks medallion project.

### Current next steps (Metro Vancouver)

1. Run & validate `01_bronze_burnaby_business_licences.py`, `01_bronze_surrey_open_data.py`, and `01_bronze_vancouver_business_licences.py` on Serverless.
2. Run & validate `02_silver_metro_vancouver.py` and `03_gold_metro_vancouver.py`; verify row counts and `workspace.bronze.metro_ingestion_audit`.
3. Fold all 4 Bronze notebooks -> Silver -> Gold into one daily Serverless Databricks Job DAG.
4. Build the cross-city + Vancouver 22-local-area dashboard (or web frontend showcase).
5. Phase 2: ingest City of Vancouver `3-1-1-service-requests` (~1.1M rows) into the same medallion pipeline.

### Dashboard cross-city licence map repair - 2026-12-22

- The published `Metro Vancouver Activity` dashboard initially showed `TABLE_OR_VIEW_NOT_FOUND` for `workspace.gold.metro_business_licence_map_points`.
- The dashboard SQL and local `.lvdash.json` file were already correctly qualified and named the table. The problem was that the live Gold relation did not exist in `workspace.gold`.
- A live `SHOW TABLES IN workspace.gold` check confirmed that several Gold tables existed, but `metro_business_licence_map_points` was absent.
- Ran the isolated Gold map-table `CREATE OR REPLACE TABLE` statement directly against the Serverless SQL warehouse. The command succeeded and the dashboard dataset subsequently returned data.
- Direct SQL validation returned 14 map rows for Vancouver with usable latitude/longitude values. The displayed points included Riley Park, Kitsilano, Sunset, Downtown, Strathcona, Fairview, and other Vancouver local areas.
- Surrey and Burnaby records are not represented in this map because their current harmonized licence data does not provide usable latitude/longitude fields. The map query intentionally filters rows where both coordinates are populated.
- The map should therefore be described as **Vancouver business licences with valid coordinates**, not yet as a complete three-municipality licence map.
- The durable fix is to ensure the cross-city Gold notebook is redeployed and successfully executed before publishing or refreshing the dashboard. Adding a post-Gold validation that checks for `metro_business_licence_map_points` would catch this condition earlier.

## Lead digest & Asset Bundle deployment - 2026-12-29

- Validated Silver data-quality summary across all three cities:
  - **Business licences:** Burnaby `18,940` valid (from `20,179` fetched, deduplicated on `licence_number`); Surrey `27,192` valid; Vancouver `194,626` valid / `13,712` `missing_name`.
  - **Development applications (Surrey):** `11,209` valid / `2,712` `missing_description`.
  - **Building permits:** Vancouver `53,071` valid; Surrey `2,054` valid / `315` `missing_project_value`.
- Built `notebooks/03b_gold_recent_leads.py` to generate record-level 30-day leads (`workspace.gold.lead_digest_recent_permits` and `workspace.gold.lead_digest_summary`) for two core commercial niches:
  - `commercial_ti_reno` (commercial TI & major renovations >= `$100k`, tightened to exclude pure residential interiors without commercial keywords)
  - `demolition` (abatement, bin-rental, excavation, and pre-rebuild signal)
  - `new_multiplex_multifamily` (new multiplex/multi-family construction; includes `dwelling_units` for Surrey)
- Verified initial 30-day volume: **198 leads / ~$532.8M declared construction value** (Vancouver + Surrey).
- Updated HTML digest query to use `ROW_NUMBER() OVER (PARTITION BY municipality ORDER BY issue_date DESC, project_value DESC)` (top 10 per city) so Surrey (`<= 2026-12-07`) always appears alongside Vancouver (`<= 2026-12-23`); noted Burnaby does not publish permits via API.
- Added automated HTML email-digest preview (`displayHTML`) plus `.html` and `.csv` export to `/Volumes/workspace/bronze/raw_landing/lead_digests/<YYYY-MM-DD>/`.
- Operational troubleshooting notes:
  - Databricks Free Edition paused new runs (`Triggering new runs ... is currently disabled temporarily`) until completing **Verify identity** in the UI header (resolved via LinkedIn verification).
  - VS Code extension OAuth `invalid_grant` / `Refresh token is invalid` resolved via **Command Palette → `Databricks: Sign in to Workspace`**.
- Added `gold_recent_leads` task to `databricks.yml` inside `metro_daily_medallion` (runs daily at 07:00 UTC in parallel with `gold_metro` after `silver_metro`) and deployed the bundle to the `dev` target.
- Committed and pushed all Metro Vancouver pipeline files, Asset Bundle, dashboards, docs, and lead digest to `origin/master` (`2fa3c77`).

## Official references

- [Statistics Canada Web Data Service](https://www.statcan.gc.ca/en/developers/wds)
- [WDS user guide](https://www.statcan.gc.ca/en/developers/wds/user-guide)
- [Statistics Canada housing statistics](https://www.statcan.gc.ca/en/subjects-start/housing)