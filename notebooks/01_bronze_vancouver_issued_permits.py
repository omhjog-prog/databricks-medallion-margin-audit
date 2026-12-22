# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

import json
import requests
from datetime import date, datetime, timezone

DATASET_ID = "issued-building-permits"
API_BASE = f"https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/{DATASET_ID}"
JSON_EXPORT_URL = f"{API_BASE}/exports/json"

# COMMAND ----------

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")

# COMMAND ----------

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

print("Wrote workspace.bronze.vancouver_issued_building_permits")
