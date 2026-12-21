# Databricks Learning Project: Progress Notes

Last updated: 2026-12-21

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

## Official references

- [Statistics Canada Web Data Service](https://www.statcan.gc.ca/en/developers/wds)
- [WDS user guide](https://www.statcan.gc.ca/en/developers/wds/user-guide)
- [Statistics Canada housing statistics](https://www.statcan.gc.ca/en/subjects-start/housing)