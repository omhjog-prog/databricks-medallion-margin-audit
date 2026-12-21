USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- The ingestion notebook creates and merges this table.
-- Run the notebook after this setup script.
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
) USING DELTA;
