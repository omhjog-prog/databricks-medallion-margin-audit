# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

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

print("Wrote workspace.gold.vancouver_monthly_permit_activity")
