# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Gold analytics marts for Metro Vancouver (Vancouver + Surrey + Burnaby).

Creates:
- workspace.gold.metro_monthly_permits
- workspace.gold.metro_business_licences_summary
- workspace.gold.vancouver_local_area_monthly
- workspace.gold.surrey_development_pipeline_summary
"""

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Cross-City Monthly Building Permits (Vancouver + Surrey)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.metro_monthly_permits AS
SELECT
  municipality,
  issue_month,
  is_partial_month,
  count(*) AS permit_count,
  sum(project_value) AS total_project_value,
  round(avg(project_value), 2) AS average_project_value,
  round(percentile(project_value, 0.5), 2) AS median_project_value,
  sum(CASE WHEN work_type_harmonized = 'demolition' THEN 1 ELSE 0 END) AS demolition_permit_count,
  sum(CASE WHEN work_type_harmonized = 'new_construction' THEN 1 ELSE 0 END) AS new_construction_permit_count,
  sum(CASE WHEN work_type_harmonized = 'addition_alteration' THEN 1 ELSE 0 END) AS addition_alteration_permit_count,
  -- Dwelling units are NULL (not 0) for Vancouver because the City does not publish unit counts.
  CASE
    WHEN municipality = 'Surrey' THEN sum(dwelling_units)
    ELSE CAST(NULL AS BIGINT)
  END AS dwelling_units_sum,
  CASE
    WHEN municipality = 'Vancouver' THEN 'Full Open Data history (2017-present); no dwelling unit count'
    WHEN municipality = 'Surrey' THEN 'Rolling API window accumulated from Dec 2026 via MERGE; includes dwelling units'
    ELSE 'Other'
  END AS coverage_note
FROM workspace.silver.building_permits_harmonized
WHERE data_quality_status = 'valid'
  AND issue_month IS NOT NULL
GROUP BY municipality, issue_month, is_partial_month
""")

print("Wrote workspace.gold.metro_monthly_permits")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cross-City Business Licences Summary (Vancouver + Surrey + Burnaby)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.metro_business_licences_summary AS
SELECT
  municipality,
  status_harmonized,
  coalesce(business_category, 'Unspecified') AS business_category,
  is_short_term_rental,
  count(*) AS licence_record_count,
  count(DISTINCT licence_number) AS distinct_licence_number_count,
  sum(CASE WHEN status_harmonized = 'active' THEN 1 ELSE 0 END) AS active_licence_record_count
FROM workspace.silver.business_licences_harmonized
WHERE data_quality_status = 'valid'
GROUP BY municipality, status_harmonized, coalesce(business_category, 'Unspecified'), is_short_term_rental
""")

print("Wrote workspace.gold.metro_business_licences_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Vancouver 22 Local Area Monthly Drill-Down (Permits + Current Business Context)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.vancouver_local_area_monthly AS
WITH monthly_permits AS (
  SELECT
    issue_month,
    local_area,
    is_partial_month,
    count(*) AS permit_count,
    sum(project_value) AS total_project_value,
    round(avg(project_value), 2) AS average_project_value,
    round(percentile(project_value, 0.5), 2) AS median_project_value,
    sum(CASE WHEN work_type_harmonized = 'demolition' THEN 1 ELSE 0 END) AS demolition_permit_count,
    sum(CASE WHEN work_type_harmonized = 'new_construction' THEN 1 ELSE 0 END) AS new_construction_permit_count
  FROM workspace.silver.building_permits_harmonized
  WHERE municipality = 'Vancouver'
    AND data_quality_status = 'valid'
    AND issue_month IS NOT NULL
    AND local_area IS NOT NULL
  GROUP BY issue_month, local_area, is_partial_month
),
active_licences_snapshot AS (
  -- Snapshot metric: active business & STR licences currently registered per local area.
  -- Kept explicitly labeled as a snapshot (not historical monthly active counts).
  SELECT
    local_area_or_town_centre AS local_area,
    count(*) AS current_active_business_licences,
    sum(CASE WHEN is_short_term_rental THEN 1 ELSE 0 END) AS current_active_str_licences
  FROM workspace.silver.business_licences_harmonized
  WHERE municipality = 'Vancouver'
    AND status_harmonized = 'active'
    AND data_quality_status = 'valid'
    AND local_area_or_town_centre IS NOT NULL
    AND (licence_year IS NULL OR licence_year >= year(current_date()) - 1)
  GROUP BY local_area_or_town_centre
)
SELECT
  p.issue_month,
  p.local_area,
  p.is_partial_month,
  p.permit_count,
  p.total_project_value,
  p.average_project_value,
  p.median_project_value,
  p.demolition_permit_count,
  p.new_construction_permit_count,
  coalesce(l.current_active_business_licences, 0) AS current_active_business_licences_snapshot,
  coalesce(l.current_active_str_licences, 0) AS current_active_str_licences_snapshot,
  d.centroid_lat,
  d.centroid_lon
FROM monthly_permits p
LEFT JOIN active_licences_snapshot l
  ON p.local_area = l.local_area
LEFT JOIN workspace.silver.dim_vancouver_local_area d
  ON p.local_area = d.local_area
""")

print("Wrote workspace.gold.vancouver_local_area_monthly")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Surrey Development Applications Pipeline Summary

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.surrey_development_pipeline_summary AS
SELECT
  status_harmonized,
  application_category,
  count(*) AS application_count,
  round(sum(shape_area), 2) AS total_site_area_sq_units
FROM workspace.silver.surrey_development_applications
WHERE data_quality_status = 'valid'
GROUP BY status_harmonized, application_category
""")

print("Wrote workspace.gold.surrey_development_pipeline_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Cross-City Business Licence Map Points

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.metro_business_licence_map_points AS
SELECT
  municipality,
  coalesce(local_area_or_town_centre, 'Unspecified') AS area_name,
  round(latitude, 6) AS latitude,
  round(longitude, 6) AS longitude,
  count(*) AS licence_record_count,
  sum(CASE WHEN status_harmonized = 'active' THEN 1 ELSE 0 END) AS active_licence_record_count,
  sum(CASE WHEN is_short_term_rental THEN 1 ELSE 0 END) AS short_term_rental_record_count
FROM workspace.silver.business_licences_harmonized
WHERE data_quality_status = 'valid'
  AND latitude IS NOT NULL
  AND longitude IS NOT NULL
GROUP BY
  municipality,
  coalesce(local_area_or_town_centre, 'Unspecified'),
  round(latitude, 6),
  round(longitude, 6)
""")

print("Wrote workspace.gold.metro_business_licence_map_points")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Quick Validation Preview

# COMMAND ----------

display(spark.sql("""
  SELECT municipality, min(issue_month) AS min_month, max(issue_month) AS max_month,
         sum(permit_count) AS total_permits, round(sum(total_project_value), 0) AS total_value
  FROM workspace.gold.metro_monthly_permits
  GROUP BY municipality
  ORDER BY municipality
"""))

display(spark.sql("""
  SELECT municipality, status_harmonized, sum(licence_record_count) AS licence_records
  FROM workspace.gold.metro_business_licences_summary
  GROUP BY municipality, status_harmonized
  ORDER BY municipality, status_harmonized
"""))
