# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Bronze ingestion for City of Surrey (ArcGIS REST FeatureServer):
1. IssuedBuildingPermits (rolling window; MERGE on permit_number to accumulate history)
2. Business Licenses / Directory (~27k rows; SNAPSHOT_REPLACE with record_hash)
3. Development Applications (~13.9k rows; MERGE on project_no)
"""

import json
import os
import sys

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if os.getcwd() not in sys.path:
    sys.path.insert(0, os.getcwd())

import ingestion_utils as iu

SURREY_PERMITS_URL = (
    "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/"
    "IssuedBuildingPermits/FeatureServer/0"
)
SURREY_LICENCES_URL = (
    "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/"
    "Business%20Licenses/FeatureServer/0"
)
SURREY_DEV_APPS_URL = (
    "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/"
    "Development%20Applications/FeatureServer/0"
)

PERMITS_TABLE = "workspace.bronze.surrey_issued_building_permits"
LICENCES_TABLE = "workspace.bronze.surrey_business_licences"
DEV_APPS_TABLE = "workspace.bronze.surrey_development_applications"

run_id = iu.get_run_id(globals().get("dbutils"))
iu.ensure_audit_table(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Surrey Issued Building Permits (MERGE to preserve rolling history)

# COMMAND ----------

started_at = iu.utc_now_naive()
try:
    features = iu.fetch_arcgis_all_features(SURREY_PERMITS_URL, return_geometry=False)
    retrieved_at = iu.utc_now_naive()

    deduped = {}
    for feat in features:
        attrs = feat.get("attributes") or {}
        permit_number = iu.to_str(attrs.get("PermitNumber"))
        if not permit_number:
            continue
        raw_issued = iu.to_str(attrs.get("IssuedDate"))
        deduped[permit_number] = (
            permit_number,
            iu.to_long(attrs.get("ObjectId")),
            raw_issued,
            iu.parse_compact_date(raw_issued),
            iu.to_float(attrs.get("ValueOfConstruction")),
            iu.to_str(attrs.get("ProjectAddress")),
            iu.to_str(attrs.get("WorkDescription")),
            iu.to_str(attrs.get("SubDescription")),
            iu.to_int(attrs.get("DwellingUnits")),
            iu.to_str(attrs.get("ApplicantOrganization")),
            iu.to_str(attrs.get("BuildingGeneralContractorOrganization")),
            json.dumps(attrs, ensure_ascii=False),
            SURREY_PERMITS_URL,
            retrieved_at,
        )

    permits_schema = StructType([
        StructField("permit_number", StringType(), True),
        StructField("source_object_id", LongType(), True),
        StructField("issued_date_raw", StringType(), True),
        StructField("issued_date", DateType(), True),
        StructField("value_of_construction", DoubleType(), True),
        StructField("project_address", StringType(), True),
        StructField("work_description", StringType(), True),
        StructField("sub_description", StringType(), True),
        StructField("dwelling_units", IntegerType(), True),
        StructField("applicant_organization", StringType(), True),
        StructField("building_general_contractor_organization", StringType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {PERMITS_TABLE} (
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
        ) USING DELTA
    """)

    spark.createDataFrame(list(deduped.values()), schema=permits_schema).createOrReplaceTempView(
        "incoming_surrey_permits"
    )
    spark.sql(f"""
        MERGE INTO {PERMITS_TABLE} AS target
        USING incoming_surrey_permits AS source
        ON target.permit_number = source.permit_number
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    count_after = spark.table(PERMITS_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="issued-building-permits",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=SURREY_PERMITS_URL,
        started_at=started_at,
        source_row_count=len(features),
        bronze_row_count_after=count_after,
        status="SUCCEEDED",
    )
    print(f"Wrote {PERMITS_TABLE}: fetched={len(features)}, table_rows={count_after}")
except Exception as exc:
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="issued-building-permits",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=SURREY_PERMITS_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Surrey Business Directory / Licenses (SNAPSHOT_REPLACE)

# COMMAND ----------

started_at = iu.utc_now_naive()
try:
    features = iu.fetch_arcgis_all_features(SURREY_LICENCES_URL, return_geometry=True, out_sr=4326)
    retrieved_at = iu.utc_now_naive()

    rows = []
    for feat in features:
        attrs = feat.get("attributes") or {}
        lat, lon = iu.extract_arcgis_point(feat.get("geometry"))
        business_name = iu.to_str(attrs.get("BusinessName"))
        address = iu.to_str(attrs.get("Address"))
        business_category = iu.to_str(attrs.get("BusinessCategory"))
        license_type = iu.to_str(attrs.get("LicenseType"))
        postal_code = iu.to_str(attrs.get("PostalCode"))
        rec_hash = iu.stable_hash(
            business_name, address, business_category, license_type, postal_code
        )
        rows.append((
            rec_hash,
            iu.to_long(attrs.get("OBJECTID")),
            iu.to_str(attrs.get("TownCentre")),
            business_name,
            address,
            business_category,
            license_type,
            postal_code,
            iu.to_str(attrs.get("PhoneNumber")),
            lat,
            lon,
            json.dumps(attrs, ensure_ascii=False),
            SURREY_LICENCES_URL,
            retrieved_at,
        ))

    licences_schema = StructType([
        StructField("record_hash", StringType(), True),
        StructField("source_object_id", LongType(), True),
        StructField("town_centre", StringType(), True),
        StructField("business_name", StringType(), True),
        StructField("address", StringType(), True),
        StructField("business_category", StringType(), True),
        StructField("license_type", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("phone_number", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.createDataFrame(rows, schema=licences_schema).write.format("delta").mode(
        "overwrite"
    ).option("overwriteSchema", "true").saveAsTable(LICENCES_TABLE)

    count_after = spark.table(LICENCES_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="business-licences",
        api_platform="arcgis_rest",
        load_mode="SNAPSHOT_REPLACE",
        source_url=SURREY_LICENCES_URL,
        started_at=started_at,
        source_row_count=len(features),
        bronze_row_count_after=count_after,
        status="SUCCEEDED",
    )
    print(f"Wrote {LICENCES_TABLE}: fetched={len(features)}, table_rows={count_after}")
except Exception as exc:
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="business-licences",
        api_platform="arcgis_rest",
        load_mode="SNAPSHOT_REPLACE",
        source_url=SURREY_LICENCES_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Surrey Development Applications (MERGE on project_no)

# COMMAND ----------

started_at = iu.utc_now_naive()
try:
    features = iu.fetch_arcgis_all_features(SURREY_DEV_APPS_URL, return_geometry=False)
    retrieved_at = iu.utc_now_naive()

    # Deduplicate by project_no, keeping highest OBJECTID if duplicated in source.
    deduped = {}
    for feat in features:
        attrs = feat.get("attributes") or {}
        project_no = iu.to_str(attrs.get("PROJECT_NO"))
        if not project_no:
            continue
        object_id = iu.to_long(attrs.get("OBJECTID")) or -1
        existing = deduped.get(project_no)
        if existing is not None and (existing[1] or -1) >= object_id:
            continue
        deduped[project_no] = (
            project_no,
            object_id if object_id >= 0 else None,
            iu.to_str(attrs.get("DESCRIPTION")),
            iu.to_str(attrs.get("STATUS")),
            iu.to_str(attrs.get("WEBLINK")),
            iu.to_str(attrs.get("APPLICATION_DOCUMENTS_WEBLINK")),
            iu.to_float(attrs.get("SHAPE__Area")),
            iu.to_float(attrs.get("SHAPE__Length")),
            json.dumps(attrs, ensure_ascii=False),
            SURREY_DEV_APPS_URL,
            retrieved_at,
        )

    dev_apps_schema = StructType([
        StructField("project_no", StringType(), True),
        StructField("source_object_id", LongType(), True),
        StructField("description", StringType(), True),
        StructField("status", StringType(), True),
        StructField("weblink", StringType(), True),
        StructField("application_documents_weblink", StringType(), True),
        StructField("shape_area", DoubleType(), True),
        StructField("shape_length", DoubleType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DEV_APPS_TABLE} (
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
        ) USING DELTA
    """)

    spark.createDataFrame(list(deduped.values()), schema=dev_apps_schema).createOrReplaceTempView(
        "incoming_surrey_dev_apps"
    )
    spark.sql(f"""
        MERGE INTO {DEV_APPS_TABLE} AS target
        USING incoming_surrey_dev_apps AS source
        ON target.project_no = source.project_no
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    count_after = spark.table(DEV_APPS_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="development-applications",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=SURREY_DEV_APPS_URL,
        started_at=started_at,
        source_row_count=len(features),
        bronze_row_count_after=count_after,
        status="SUCCEEDED",
    )
    print(f"Wrote {DEV_APPS_TABLE}: fetched={len(features)}, table_rows={count_after}")
except Exception as exc:
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Surrey",
        dataset_name="development-applications",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=SURREY_DEV_APPS_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise
