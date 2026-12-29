# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Bronze ingestion for City of Vancouver:
1. business-licences (~208k rows, Opendatasoft v2.1; MERGE on licence_rsn)
2. local-area-boundary (22 rows, Opendatasoft v2.1; SNAPSHOT_REPLACE)

Note: issued-building-permits continues to run in 01_bronze_vancouver_issued_permits.py.
"""

import json
import os
import sys

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if os.getcwd() not in sys.path:
    sys.path.insert(0, os.getcwd())

import ingestion_utils as iu

# Exclude the heavy `geom` column on business-licences to keep the export fast;
# `geo_point_2d` already provides lat/lon for mapping.
BUSINESS_LICENCE_FIELDS = (
    "folderyear,licencersn,licencenumber,licencerevisionnumber,"
    "businessname,businesstradename,status,issueddate,expireddate,"
    "businesstype,businesssubtype,unit,unittype,house,street,city,"
    "province,country,postalcode,localarea,numberofemployees,feepaid,"
    "extractdate,geo_point_2d"
)

LICENCES_URL = (
    "https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/"
    f"business-licences/exports/json?select={BUSINESS_LICENCE_FIELDS}"
)
LOCAL_AREAS_URL = (
    "https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/"
    "local-area-boundary/exports/json"
)

LICENCES_TABLE = "workspace.bronze.vancouver_business_licences"
LOCAL_AREAS_TABLE = "workspace.bronze.vancouver_local_area_boundaries"

run_id = iu.get_run_id(globals().get("dbutils"))
iu.ensure_audit_table(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Vancouver Business Licences

# COMMAND ----------

started_at = iu.utc_now_naive()
try:
    raw_licences = iu.request_json_with_retry(LICENCES_URL, timeout=180)
    retrieved_at = iu.utc_now_naive()

    # Deduplicate by licence_rsn (fallback composite key) so Delta MERGE is deterministic.
    deduped = {}
    for rec in raw_licences:
        folder_year = iu.to_str(rec.get("folderyear"))
        licence_number = iu.to_str(rec.get("licencenumber"))
        revision_number = iu.to_str(rec.get("licencerevisionnumber"))
        licence_rsn = iu.to_str(rec.get("licencersn")) or (
            f"{folder_year or 'na'}_{licence_number or 'na'}_{revision_number or '00'}"
        )
        geo = rec.get("geo_point_2d") or {}
        deduped[licence_rsn] = (
            licence_rsn,
            folder_year,
            licence_number,
            revision_number,
            iu.to_str(rec.get("businessname")),
            iu.to_str(rec.get("businesstradename")),
            iu.to_str(rec.get("status")),
            iu.parse_iso_date(rec.get("issueddate")),
            iu.parse_iso_date(rec.get("expireddate")),
            iu.to_str(rec.get("businesstype")),
            iu.to_str(rec.get("businesssubtype")),
            iu.to_str(rec.get("unit")),
            iu.to_str(rec.get("unittype")),
            iu.to_str(rec.get("house")),
            iu.to_str(rec.get("street")),
            iu.to_str(rec.get("city")),
            iu.to_str(rec.get("province")),
            iu.to_str(rec.get("country")),
            iu.to_str(rec.get("postalcode")),
            iu.to_str(rec.get("localarea")),
            iu.to_int(rec.get("numberofemployees")),
            iu.to_float(rec.get("feepaid")),
            iu.parse_iso_timestamp(rec.get("extractdate")),
            iu.to_float(geo.get("lat")),
            iu.to_float(geo.get("lon")),
            json.dumps(rec, ensure_ascii=False),
            LICENCES_URL,
            retrieved_at,
        )

    licences_schema = StructType([
        StructField("licence_rsn", StringType(), True),
        StructField("folder_year", StringType(), True),
        StructField("licence_number", StringType(), True),
        StructField("licence_revision_number", StringType(), True),
        StructField("business_name", StringType(), True),
        StructField("business_trade_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("issued_date", DateType(), True),
        StructField("expired_date", DateType(), True),
        StructField("business_type", StringType(), True),
        StructField("business_subtype", StringType(), True),
        StructField("unit", StringType(), True),
        StructField("unit_type", StringType(), True),
        StructField("house", StringType(), True),
        StructField("street", StringType(), True),
        StructField("city", StringType(), True),
        StructField("province", StringType(), True),
        StructField("country", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("local_area", StringType(), True),
        StructField("number_of_employees", IntegerType(), True),
        StructField("fee_paid", DoubleType(), True),
        StructField("extract_date", TimestampType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {LICENCES_TABLE} (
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
        ) USING DELTA
    """)

    df_licences = spark.createDataFrame(list(deduped.values()), schema=licences_schema)
    df_licences.createOrReplaceTempView("incoming_vancouver_licences")

    spark.sql(f"""
        MERGE INTO {LICENCES_TABLE} AS target
        USING incoming_vancouver_licences AS source
        ON target.licence_rsn = source.licence_rsn
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    count_after = spark.table(LICENCES_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Vancouver",
        dataset_name="business-licences",
        api_platform="opendatasoft_v2.1",
        load_mode="MERGE",
        source_url=LICENCES_URL,
        started_at=started_at,
        source_row_count=len(raw_licences),
        bronze_row_count_after=count_after,
        status="SUCCEEDED",
    )
    print(f"Wrote {LICENCES_TABLE}: fetched={len(raw_licences)}, table_rows={count_after}")
except Exception as exc:
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Vancouver",
        dataset_name="business-licences",
        api_platform="opendatasoft_v2.1",
        load_mode="MERGE",
        source_url=LICENCES_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Vancouver 22 Local Area Boundaries

# COMMAND ----------

started_at = iu.utc_now_naive()
try:
    raw_areas = iu.request_json_with_retry(LOCAL_AREAS_URL, timeout=60)
    retrieved_at = iu.utc_now_naive()

    area_rows = []
    for rec in raw_areas:
        local_area = iu.to_str(rec.get("name"))
        if not local_area:
            continue
        centroid = rec.get("geo_point_2d") or {}
        geom = rec.get("geom")
        area_rows.append((
            local_area,
            iu.to_float(centroid.get("lat")),
            iu.to_float(centroid.get("lon")),
            json.dumps(geom, ensure_ascii=False) if geom is not None else None,
            json.dumps(rec, ensure_ascii=False),
            LOCAL_AREAS_URL,
            retrieved_at,
        ))

    areas_schema = StructType([
        StructField("local_area", StringType(), True),
        StructField("centroid_lat", DoubleType(), True),
        StructField("centroid_lon", DoubleType(), True),
        StructField("geom_geojson", StringType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.createDataFrame(area_rows, schema=areas_schema).write.format("delta").mode(
        "overwrite"
    ).option("overwriteSchema", "true").saveAsTable(LOCAL_AREAS_TABLE)

    count_after = spark.table(LOCAL_AREAS_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Vancouver",
        dataset_name="local-area-boundary",
        api_platform="opendatasoft_v2.1",
        load_mode="SNAPSHOT_REPLACE",
        source_url=LOCAL_AREAS_URL,
        started_at=started_at,
        source_row_count=len(raw_areas),
        bronze_row_count_after=count_after,
        status="SUCCEEDED",
    )
    print(f"Wrote {LOCAL_AREAS_TABLE}: fetched={len(raw_areas)}, table_rows={count_after}")
except Exception as exc:
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Vancouver",
        dataset_name="local-area-boundary",
        api_platform="opendatasoft_v2.1",
        load_mode="SNAPSHOT_REPLACE",
        source_url=LOCAL_AREAS_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise
