# Databricks notebook source

# This notebook is for Databricks runtime and uses Spark SQL/Python.
import json
import requests
from datetime import date, datetime, timezone

DATASET_ID = "issued-building-permits"
API_BASE = f"https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/{DATASET_ID}"
JSON_EXPORT_URL = f"{API_BASE}/exports/json"

# COMMAND ----------

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

# COMMAND ----------

# Fetch the complete current extract. The source updates the current year daily;
# prior-year extracts are static, so reruns can refresh the snapshot safely.
response = requests.get(JSON_EXPORT_URL, timeout=120)
response.raise_for_status()
raw_records = response.json()

print(f"Fetched {len(raw_records)} issued-building-permit records")

# COMMAND ----------

def parse_date(value):
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None

normalized = []
retrieved_at = datetime.now(timezone.utc).replace(tzinfo=None)

for record in raw_records:
    geo = record.get("geo_point_2d") or {}
    normalized.append({
        "permit_number": record.get("permitnumber"),
        "permit_number_created_date": parse_date(record.get("permitnumbercreateddate")),
        "issue_date": parse_date(record.get("issuedate")),
        "permit_elapsed_days": record.get("permitelapseddays"),
        "project_value": record.get("projectvalue"),
        "type_of_work": record.get("typeofwork"),
        "address": record.get("address"),
        "project_description": record.get("projectdescription"),
        "permit_category": record.get("permitcategory"),
        "applicant": record.get("applicant"),
        "applicant_address": record.get("applicantaddress"),
        "property_use": ", ".join(record.get("propertyuse") or []) if isinstance(record.get("propertyuse"), list) else record.get("propertyuse"),
        "specific_use_category": ", ".join(record.get("specificusecategory") or []) if isinstance(record.get("specificusecategory"), list) else record.get("specificusecategory"),
        "building_contractor": record.get("buildingcontractor"),
        "building_contractor_address": record.get("buildingcontractoraddress"),
        "issue_year": record.get("issueyear"),
        "local_area": record.get("geolocalarea"),
        "year_month": record.get("yearmonth"),
        "latitude": geo.get("lat"),
        "longitude": geo.get("lon"),
        "raw_payload": json.dumps(record, ensure_ascii=False),
        "source_url": JSON_EXPORT_URL,
        "retrieved_at": retrieved_at,
    })

bronze_df = spark.createDataFrame(normalized)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bronze.vancouver_issued_building_permits (
  permit_number STRING,
  permit_number_created_date DATE,
  issue_date DATE,
  permit_elapsed_days INT,
  project_value DOUBLE,
  type_of_work STRING,
  address STRING,
  project_description STRING,
  permit_category STRING,
  applicant STRING,
  applicant_address STRING,
  property_use STRING,
  specific_use_category STRING,
  building_contractor STRING,
  building_contractor_address STRING,
  issue_year STRING,
  local_area STRING,
  year_month STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA
""")

bronze_df.createOrReplaceTempView("incoming_vancouver_permits")

spark.sql("""
MERGE INTO workspace.bronze.vancouver_issued_building_permits AS target
USING incoming_vancouver_permits AS source
ON target.permit_number = source.permit_number
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.vancouver_issued_building_permits AS
SELECT
  permit_number,
  CAST(permit_number_created_date AS DATE) AS permit_number_created_date,
  CAST(issue_date AS DATE) AS issue_date,
  permit_elapsed_days,
  project_value,
  type_of_work,
  address,
  project_description,
  permit_category,
  applicant,
  applicant_address,
  property_use,
  specific_use_category,
  building_contractor,
  building_contractor_address,
  CAST(issue_year AS INT) AS issue_year,
  local_area,
  to_date(concat(year_month, '-01')) AS issue_month,
  latitude,
  longitude,
  retrieved_at,
  CASE
    WHEN permit_number IS NULL THEN 'missing_permit_number'
    WHEN issue_date IS NULL THEN 'missing_issue_date'
    WHEN project_value IS NULL THEN 'missing_project_value'
    ELSE 'valid'
  END AS data_quality_status
FROM workspace.bronze.vancouver_issued_building_permits
WHERE permit_number IS NOT NULL
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.vancouver_monthly_permit_activity AS
SELECT
  issue_month,
  local_area,
  count(*) AS permit_count,
  sum(project_value) AS total_project_value,
  round(avg(project_value), 2) AS average_project_value,
  round(percentile(project_value, 0.5), 2) AS median_project_value,
  sum(CASE WHEN lower(coalesce(type_of_work, '')) LIKE '%demolition%' THEN 1 ELSE 0 END) AS demolition_permit_count,
  sum(CASE WHEN lower(coalesce(type_of_work, '')) LIKE '%new%' THEN 1 ELSE 0 END) AS new_construction_permit_count
FROM workspace.silver.vancouver_issued_building_permits
WHERE data_quality_status = 'valid'
GROUP BY issue_month, local_area
""")

print("Wrote workspace.bronze.vancouver_issued_building_permits")
print("Wrote workspace.silver.vancouver_issued_building_permits")
print("Wrote workspace.gold.vancouver_monthly_permit_activity")
