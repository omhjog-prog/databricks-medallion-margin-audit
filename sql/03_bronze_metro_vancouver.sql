USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Unified audit log for all Metro Vancouver ingestion pipelines.
-- Existing workspace.bronze.vancouver_ingestion_audit is kept untouched for the
-- original Vancouver permits job.
CREATE TABLE IF NOT EXISTS workspace.bronze.metro_ingestion_audit (
  run_id STRING,
  municipality STRING,
  dataset_name STRING,
  api_platform STRING,
  load_mode STRING,
  source_url STRING,
  started_at TIMESTAMP,
  retrieved_at TIMESTAMP,
  source_row_count BIGINT,
  bronze_row_count_after BIGINT,
  status STRING,
  error_message STRING
) USING DELTA;

-- Vancouver Business Licences (Opendatasoft v2.1; ~208k rows)
CREATE TABLE IF NOT EXISTS workspace.bronze.vancouver_business_licences (
  licence_rsn STRING,
  folder_year STRING,
  licence_number STRING,
  licence_revision_number STRING,
  business_name STRING,
  business_trade_name STRING,
  status STRING,
  issued_date DATE,
  expired_date DATE,
  business_type STRING,
  business_subtype STRING,
  unit STRING,
  unit_type STRING,
  house STRING,
  street STRING,
  city STRING,
  province STRING,
  country STRING,
  postal_code STRING,
  local_area STRING,
  number_of_employees INT,
  fee_paid DOUBLE,
  extract_date TIMESTAMP,
  latitude DOUBLE,
  longitude DOUBLE,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;

-- Vancouver 22 Local Area Boundaries (Opendatasoft v2.1; 22 rows, static reference)
CREATE TABLE IF NOT EXISTS workspace.bronze.vancouver_local_area_boundaries (
  local_area STRING,
  centroid_lat DOUBLE,
  centroid_lon DOUBLE,
  geom_geojson STRING,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;

-- Surrey Issued Building Permits (ArcGIS FeatureServer/0; rolling window)
-- MERGE on permit_number preserves historical rows as daily runs accumulate.
CREATE TABLE IF NOT EXISTS workspace.bronze.surrey_issued_building_permits (
  permit_number STRING,
  source_object_id BIGINT,
  issued_date_raw STRING,
  issued_date DATE,
  value_of_construction DOUBLE,
  project_address STRING,
  work_description STRING,
  sub_description STRING,
  dwelling_units INT,
  applicant_organization STRING,
  building_general_contractor_organization STRING,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;

-- Surrey Business Directory / Licenses (ArcGIS FeatureServer/0; ~27k rows, snapshot)
CREATE TABLE IF NOT EXISTS workspace.bronze.surrey_business_licences (
  record_hash STRING,
  source_object_id BIGINT,
  town_centre STRING,
  business_name STRING,
  address STRING,
  business_category STRING,
  license_type STRING,
  postal_code STRING,
  phone_number STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;

-- Surrey Development Applications (ArcGIS FeatureServer/0; ~13.9k rows)
CREATE TABLE IF NOT EXISTS workspace.bronze.surrey_development_applications (
  project_no STRING,
  source_object_id BIGINT,
  description STRING,
  status STRING,
  weblink STRING,
  application_documents_weblink STRING,
  shape_area DOUBLE,
  shape_length DOUBLE,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;

-- Burnaby Business Licences (ArcGIS MapServer/17; ~20k rows)
CREATE TABLE IF NOT EXISTS workspace.bronze.burnaby_business_licences (
  licence_number STRING,
  legacy_licence_number STRING,
  source_object_id BIGINT,
  property_number STRING,
  unit STRING,
  house STRING,
  street STRING,
  trade_name STRING,
  account_name STRING,
  licence_type_name STRING,
  legal_type STRING,
  licence_status STRING,
  covers_from_ms BIGINT,
  covers_to_ms BIGINT,
  covers_from DATE,
  covers_to DATE,
  lgllot_propnum STRING,
  geo_id STRING,
  parent_propnum STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  raw_payload STRING,
  source_url STRING,
  retrieved_at TIMESTAMP
) USING DELTA;
