# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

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

print("Wrote workspace.silver.vancouver_issued_building_permits")
