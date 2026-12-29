# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Silver harmonization layer for Metro Vancouver (Vancouver + Surrey + Burnaby).

Creates:
- workspace.silver.dim_vancouver_local_area
- workspace.silver.building_permits_harmonized        (Vancouver + Surrey)
- workspace.silver.business_licences_harmonized       (Vancouver + Surrey + Burnaby)
- workspace.silver.surrey_development_applications
"""

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dimension: City of Vancouver 22 Local Areas

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.dim_vancouver_local_area AS
SELECT
  local_area,
  centroid_lat,
  centroid_lon,
  geom_geojson,
  retrieved_at
FROM workspace.bronze.vancouver_local_area_boundaries
WHERE local_area IS NOT NULL
""")

print("Wrote workspace.silver.dim_vancouver_local_area")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Harmonized Building Permits (Vancouver + Surrey)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.building_permits_harmonized AS
WITH vancouver AS (
  SELECT
    'Vancouver' AS municipality,
    permit_number,
    CAST(issue_date AS DATE) AS issue_date,
    trunc(CAST(issue_date AS DATE), 'MM') AS issue_month,
    year(CAST(issue_date AS DATE)) AS issue_year,
    CAST(project_value AS DOUBLE) AS project_value,
    type_of_work AS work_type_raw,
    CASE
      WHEN lower(coalesce(type_of_work, '')) LIKE '%demolition%' THEN 'demolition'
      WHEN lower(coalesce(type_of_work, '')) LIKE '%new%' THEN 'new_construction'
      WHEN lower(coalesce(type_of_work, '')) LIKE '%addition%'
        OR lower(coalesce(type_of_work, '')) LIKE '%alteration%' THEN 'addition_alteration'
      ELSE 'other'
    END AS work_type_harmonized,
    specific_use_category AS sub_category,
    CAST(NULL AS INT) AS dwelling_units,
    address,
    local_area,
    CAST(latitude AS DOUBLE) AS latitude,
    CAST(longitude AS DOUBLE) AS longitude,
    applicant,
    building_contractor AS contractor,
    permit_elapsed_days,
    project_description,
    CASE
      WHEN permit_number IS NULL THEN 'missing_permit_number'
      WHEN issue_date IS NULL THEN 'missing_issue_date'
      WHEN project_value IS NULL THEN 'missing_project_value'
      ELSE 'valid'
    END AS data_quality_status,
    'vancouver_issued_building_permits' AS source_dataset,
    retrieved_at
  FROM workspace.bronze.vancouver_issued_building_permits
  WHERE permit_number IS NOT NULL
),
surrey AS (
  SELECT
    'Surrey' AS municipality,
    permit_number,
    issued_date AS issue_date,
    trunc(issued_date, 'MM') AS issue_month,
    year(issued_date) AS issue_year,
    CAST(value_of_construction AS DOUBLE) AS project_value,
    work_description AS work_type_raw,
    CASE
      WHEN lower(coalesce(work_description, '')) LIKE '%demolit%' THEN 'demolition'
      WHEN lower(coalesce(work_description, '')) LIKE '%new%' THEN 'new_construction'
      WHEN lower(coalesce(work_description, '')) LIKE '%add%'
        OR lower(coalesce(work_description, '')) LIKE '%alter%'
        OR lower(coalesce(work_description, '')) LIKE '%reno%'
        OR lower(coalesce(work_description, '')) LIKE '%tenant%' THEN 'addition_alteration'
      ELSE 'other'
    END AS work_type_harmonized,
    sub_description AS sub_category,
    CAST(dwelling_units AS INT) AS dwelling_units,
    project_address AS address,
    CAST(NULL AS STRING) AS local_area,
    CAST(NULL AS DOUBLE) AS latitude,
    CAST(NULL AS DOUBLE) AS longitude,
    applicant_organization AS applicant,
    building_general_contractor_organization AS contractor,
    CAST(NULL AS INT) AS permit_elapsed_days,
    concat_ws(' - ', work_description, sub_description) AS project_description,
    CASE
      WHEN permit_number IS NULL THEN 'missing_permit_number'
      WHEN issued_date IS NULL THEN 'missing_issue_date'
      WHEN value_of_construction IS NULL THEN 'missing_project_value'
      ELSE 'valid'
    END AS data_quality_status,
    'surrey_issued_building_permits' AS source_dataset,
    retrieved_at
  FROM workspace.bronze.surrey_issued_building_permits
  WHERE permit_number IS NOT NULL
)
SELECT
  *,
  CASE
    WHEN issue_month IS NOT NULL AND issue_month >= trunc(current_date(), 'MM') THEN true
    ELSE false
  END AS is_partial_month
FROM vancouver
UNION ALL
SELECT
  *,
  CASE
    WHEN issue_month IS NOT NULL AND issue_month >= trunc(current_date(), 'MM') THEN true
    ELSE false
  END AS is_partial_month
FROM surrey
""")

print("Wrote workspace.silver.building_permits_harmonized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Harmonized Business Licences (Vancouver + Surrey + Burnaby)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.business_licences_harmonized AS
WITH vancouver AS (
  SELECT
    'Vancouver' AS municipality,
    licence_rsn AS licence_id,
    licence_number,
    CASE
      WHEN folder_year RLIKE '^[0-9]{2}$' THEN 2000 + CAST(folder_year AS INT)
      WHEN folder_year RLIKE '^[0-9]{4}$' THEN CAST(folder_year AS INT)
      ELSE year(issued_date)
    END AS licence_year,
    business_name,
    business_trade_name AS trade_name,
    status AS status_raw,
    CASE
      WHEN lower(coalesce(status, '')) = 'issued' THEN 'active'
      WHEN lower(coalesce(status, '')) LIKE '%pending%' THEN 'pending'
      WHEN lower(coalesce(status, '')) LIKE '%inactive%'
        OR lower(coalesce(status, '')) LIKE '%gone out%'
        OR lower(coalesce(status, '')) LIKE '%cancel%'
        OR lower(coalesce(status, '')) LIKE '%expired%' THEN 'inactive'
      ELSE 'other'
    END AS status_harmonized,
    issued_date AS effective_date,
    expired_date AS expiry_date,
    business_type AS business_category,
    business_subtype AS business_subtype,
    CASE
      WHEN lower(concat_ws(' ', business_type, business_subtype)) LIKE '%short-term rental%'
        OR lower(concat_ws(' ', business_type, business_subtype)) LIKE '%short term rental%'
      THEN true
      ELSE false
    END AS is_short_term_rental,
    trim(concat_ws(' ', unit, house, street)) AS address,
    local_area AS local_area_or_town_centre,
    postal_code,
    latitude,
    longitude,
    number_of_employees,
    fee_paid,
    CASE
      WHEN business_name IS NULL AND business_trade_name IS NULL THEN 'missing_name'
      WHEN status IS NULL THEN 'missing_status'
      ELSE 'valid'
    END AS data_quality_status,
    'vancouver_business_licences' AS source_dataset,
    retrieved_at
  FROM workspace.bronze.vancouver_business_licences
),
surrey AS (
  SELECT
    'Surrey' AS municipality,
    record_hash AS licence_id,
    CAST(NULL AS STRING) AS licence_number,
    CAST(NULL AS INT) AS licence_year,
    business_name,
    business_name AS trade_name,
    'Active Directory Listing' AS status_raw,
    -- Surrey's Business Directory publishes active licensed businesses with no status column.
    'active' AS status_harmonized,
    CAST(NULL AS DATE) AS effective_date,
    CAST(NULL AS DATE) AS expiry_date,
    business_category,
    license_type AS business_subtype,
    CASE
      WHEN lower(concat_ws(' ', business_category, license_type)) LIKE '%short-term rental%'
        OR lower(concat_ws(' ', business_category, license_type)) LIKE '%short term rental%'
      THEN true
      ELSE false
    END AS is_short_term_rental,
    address,
    town_centre AS local_area_or_town_centre,
    postal_code,
    latitude,
    longitude,
    CAST(NULL AS INT) AS number_of_employees,
    CAST(NULL AS DOUBLE) AS fee_paid,
    CASE
      WHEN business_name IS NULL THEN 'missing_name'
      ELSE 'valid'
    END AS data_quality_status,
    'surrey_business_licences' AS source_dataset,
    retrieved_at
  FROM workspace.bronze.surrey_business_licences
),
burnaby AS (
  SELECT
    'Burnaby' AS municipality,
    licence_number AS licence_id,
    licence_number,
    year(covers_from) AS licence_year,
    account_name AS business_name,
    coalesce(trade_name, account_name) AS trade_name,
    licence_status AS status_raw,
    CASE
      WHEN lower(coalesce(licence_status, '')) IN ('approved', 'issued', 'active') THEN 'active'
      WHEN lower(coalesce(licence_status, '')) LIKE '%pending%' THEN 'pending'
      WHEN lower(coalesce(licence_status, '')) LIKE '%inactive%'
        OR lower(coalesce(licence_status, '')) LIKE '%cancel%'
        OR lower(coalesce(licence_status, '')) LIKE '%expired%'
        OR lower(coalesce(licence_status, '')) LIKE '%closed%' THEN 'inactive'
      ELSE 'other'
    END AS status_harmonized,
    covers_from AS effective_date,
    covers_to AS expiry_date,
    licence_type_name AS business_category,
    legal_type AS business_subtype,
    CASE
      WHEN lower(coalesce(licence_type_name, '')) LIKE '%short-term rental%'
        OR lower(coalesce(licence_type_name, '')) LIKE '%short term rental%'
      THEN true
      ELSE false
    END AS is_short_term_rental,
    trim(concat_ws(' ', unit, house, street)) AS address,
    CAST(NULL AS STRING) AS local_area_or_town_centre,
    CAST(NULL AS STRING) AS postal_code,
    latitude,
    longitude,
    CAST(NULL AS INT) AS number_of_employees,
    CAST(NULL AS DOUBLE) AS fee_paid,
    CASE
      WHEN licence_number IS NULL THEN 'missing_licence_number'
      WHEN trade_name IS NULL AND account_name IS NULL THEN 'missing_name'
      ELSE 'valid'
    END AS data_quality_status,
    'burnaby_business_licences' AS source_dataset,
    retrieved_at
  FROM workspace.bronze.burnaby_business_licences
)
SELECT * FROM vancouver
UNION ALL
SELECT * FROM surrey
UNION ALL
SELECT * FROM burnaby
""")

print("Wrote workspace.silver.business_licences_harmonized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Surrey Development Applications

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.surrey_development_applications AS
SELECT
  project_no,
  description,
  status AS status_raw,
  CASE
    WHEN lower(coalesce(status, '')) LIKE '%conclud%'
      OR lower(coalesce(status, '')) LIKE '%approv%'
      OR lower(coalesce(status, '')) LIKE '%complet%' THEN 'concluded'
    WHEN lower(coalesce(status, '')) LIKE '%cancel%'
      OR lower(coalesce(status, '')) LIKE '%withdraw%'
      OR lower(coalesce(status, '')) LIKE '%reject%' THEN 'cancelled_withdrawn'
    WHEN status IS NULL THEN 'unknown'
    ELSE 'active'
  END AS status_harmonized,
  CASE
    WHEN lower(coalesce(description, '')) LIKE '%rezon%' THEN 'rezoning'
    WHEN lower(coalesce(description, '')) LIKE '%variance%' THEN 'development_variance'
    WHEN lower(coalesce(description, '')) LIKE '%subdiv%' THEN 'subdivision'
    WHEN lower(coalesce(description, '')) LIKE '%development permit%' THEN 'development_permit'
    ELSE 'other'
  END AS application_category,
  weblink,
  application_documents_weblink,
  shape_area,
  shape_length,
  CASE
    WHEN project_no IS NULL THEN 'missing_project_no'
    WHEN description IS NULL THEN 'missing_description'
    ELSE 'valid'
  END AS data_quality_status,
  retrieved_at
FROM workspace.bronze.surrey_development_applications
WHERE project_no IS NOT NULL
""")

print("Wrote workspace.silver.surrey_development_applications")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Data Quality Summary

# COMMAND ----------

display(spark.sql("""
  SELECT 'permits' AS domain, municipality, data_quality_status, count(*) AS row_count
  FROM workspace.silver.building_permits_harmonized
  GROUP BY municipality, data_quality_status
  UNION ALL
  SELECT 'business_licences' AS domain, municipality, data_quality_status, count(*) AS row_count
  FROM workspace.silver.business_licences_harmonized
  GROUP BY municipality, data_quality_status
  UNION ALL
  SELECT 'dev_applications' AS domain, 'Surrey' AS municipality, data_quality_status, count(*) AS row_count
  FROM workspace.silver.surrey_development_applications
  GROUP BY data_quality_status
  ORDER BY domain, municipality, data_quality_status
"""))
