# Capstone: Metro Vancouver Civic Data Lakehouse

## Project summary

This project is an end-to-end Databricks lakehouse pipeline for public building-permit and business-licence data from Vancouver, Surrey, and Burnaby. It replaces the original sample project with live municipal APIs and turns source records into governed analytical tables for a published AI/BI dashboard. The Bronze through Gold implementation is complete for the primary datasets; Unity Catalog table grants and some future quality controls are design-only items identified below.

## 1. Pipeline map

1. **Ingestion:** Python paginates the Vancouver Opendatasoft and Surrey/Burnaby ArcGIS REST APIs, applies retries, validates explicit schemas, and writes source records and retrieval metadata to Bronze.
2. **Bronze:** Delta tables preserve source identities and payload fields. New and changed permit/licence keys are applied with `MERGE`; Surrey/Vancouver snapshots are replaced where appropriate. A unified ingestion-audit table records source count, post-load count, status, and errors.
3. **Silver:** `02_silver_metro_vancouver.py` standardizes municipality names, dates, status values, licence categories, permit values, and coordinates. It adds `data_quality_status` and harmonizes permit/licence grains across municipalities.
4. **Gold:** `03_gold_metro_vancouver.py` creates analytics tables for monthly permits, licence summaries, Vancouver local-area monthly activity, Surrey development applications, and map points.
5. **Governance:** Unity Catalog stores the implemented tables under the `workspace` catalog and `bronze`, `silver`, and `gold` schemas. Explicit table grants are design-only and are specified below.
6. **Scheduling:** A Databricks Workflows job runs the four Bronze tasks in parallel, then Silver, then Gold at 07:00 UTC daily.

```mermaid
flowchart LR
    A[Municipal REST APIs] -->|Paginated ingestion| B[Bronze<br/>Delta tables]
    B -->|Harmonize and validate| C[Silver<br/>Delta tables]
    C -->|Filter quality and aggregate| D[Gold<br/>governed analytics]
    D -->|Dashboard queries| E[Unity Catalog + AI/BI]
    F[Databricks Workflows<br/>07:00 UTC daily] -.-> B
```

## 2. Feature mapping

| Stage | Databricks feature used | Why it fits |
| --- | --- | --- |
| Ingestion | Python REST/API pagination with retries and explicit Spark schemas | The source is exposed through Opendatasoft and ArcGIS REST APIs; pagination and schema control handle different payload sizes and nullable fields. Auto Loader/COPY INTO is a design target for cloud-object ingestion, not yet implemented because these sources are API-based. |
| Bronze | Delta Lake tables in `workspace.bronze` | Delta provides ACID writes and supports idempotent `MERGE` updates and source snapshot replacement. |
| Silver | Spark transformations plus Delta tables in `workspace.silver` | Spark performs cross-source type and schema harmonization, while Delta preserves a typed, queryable refinement layer. |
| Gold | Medallion Gold Delta tables in `workspace.gold` | Gold tables are reusable, aggregate or geospatial marts optimized for dashboard and analytical queries. |
| Governance | Unity Catalog with the `workspace` catalog and bronze/silver/gold schemas | Unity Catalog centralizes names, object ownership, schema-level organization, access controls, and lineage for governed users. |
| Scheduling | Databricks Workflows using a daily Quartz schedule | Workflows coordinates task dependencies and retries for the Bronze, Silver, and Gold notebook sequence. |

## 3. Data quality and governance

The implemented catalog is `workspace`. Bronze, Silver, and Gold objects are organized into the schemas `workspace.bronze`, `workspace.silver`, and `workspace.gold`.

The concrete Silver-to-Gold check is explicit: Silver assigns `data_quality_status = 'valid'` only when required identity and event fields are present. For example, permits are invalid when `permit_number`, `issue_date`, or `project_value` is missing, while the monthly-permit Gold tables filter `WHERE data_quality_status = 'valid'`. Gold also removes rows with missing permit months or licence coordinates where those fields are required. Bronze source-key deduplication and Delta `MERGE` operations provide additional protection against duplicate records.

Explicit privilege grants are **design-only** in the current repository. The intended least-privilege configuration is:

```sql
GRANT USE CATALOG ON CATALOG workspace TO `data-readers`;
GRANT USE SCHEMA ON SCHEMA workspace.gold TO `data-readers`;
GRANT SELECT ON TABLE workspace.gold.metro_monthly_permits TO `data-readers`;
GRANT SELECT ON TABLE workspace.gold.metro_business_licences_summary TO `data-readers`;
```

Additional Gold tables and dashboard users can be granted `SELECT` as they are onboarded. This should ensure consumers can read only the Gold analytical layer, subject to workspace and Unity Catalog settings; Bronze/Silver source data should remain restricted to pipeline operators.

## 4. Scheduling

The `metro-daily-medallion` Databricks Job is defined in `databricks.yml` and uses Serverless compute. It runs daily with the Quartz cron `0 0 7 * * ?` in UTC; it is currently unpaused.

Task order is:

1. Run four Bronze notebooks in parallel: Vancouver permits, Vancouver licences, Surrey open data, and Burnaby licences.
2. After all four tasks succeed, run `02_silver_metro_vancouver.py`.
3. After Silver succeeds, run `03_gold_metro_vancouver.py`.

This is a scheduled trigger, not file-arrival triggering. Each successful source refresh should be validated with the audit and Gold row-count checks before consumers query the result.

## 5. Next steps: first 30 days

1. **Add real change detection:** Within 30 days, implement source change markers or `last_modified` filtering for Vancouver Opendatasoft and measure the number of changed versus full-history source records; publish results in the ingestion audit.
2. **Strengthen data quality gates:** Within 30 days, add an automated Gold validation task that fails the Job when required tables are absent, monthly permit totals are negative, or invalid Silver-row percentages exceed an agreed threshold. The threshold and exceptions will be documented.
3. **Improve security and geospatial coverage:** Within 30 days, apply and verify Unity Catalog grants for at least two reader roles and add usable latitude/longitude coverage for the Surrey/Burnaby licence data or document the remaining limitation.

**Certification goal:** pursue the **Databricks Certified Data Engineer Associate** certification. It matches this project’s use of Delta Lake, Spark transformations, Databricks SQL, Unity Catalog, and Workflows, and it gives the lakehouse work a recognized data-engineering validation.
