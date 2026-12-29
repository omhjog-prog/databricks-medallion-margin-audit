# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Bronze ingestion for City of Burnaby (ArcGIS REST MapServer/17):
- Business Licences (~20k rows; MERGE on licence_number)

Note: Burnaby does not expose a building-permits layer on data.burnaby.ca.
"""

import json
import os
import sys

from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if os.getcwd() not in sys.path:
    sys.path.insert(0, os.getcwd())

import ingestion_utils as iu

BURNABY_LICENCES_URL = (
    "https://gis.burnaby.ca/arcgis/rest/services/OpenData/OpenData1/MapServer/17"
)
LICENCES_TABLE = "workspace.bronze.burnaby_business_licences"

run_id = iu.get_run_id(globals().get("dbutils"))
iu.ensure_audit_table(spark)

started_at = iu.utc_now_naive()
try:
    features = iu.fetch_arcgis_all_features(BURNABY_LICENCES_URL, return_geometry=True, out_sr=4326)
    retrieved_at = iu.utc_now_naive()

    # Deduplicate by licence_number, keeping latest covers_to then highest OBJECTID.
    deduped = {}
    for feat in features:
        attrs = feat.get("attributes") or {}
        licence_number = iu.to_str(attrs.get("LICENCE_NUMBER"))
        if not licence_number:
            continue
        object_id = iu.to_long(attrs.get("OBJECTID")) or -1
        covers_to_ms = iu.to_long(attrs.get("COVERS_TO"))
        sort_key = (covers_to_ms or -1, object_id)

        existing = deduped.get(licence_number)
        if existing is not None and existing[0] >= sort_key:
            continue

        covers_from_ms = iu.to_long(attrs.get("COVERS_FROM"))
        lat, lon = iu.extract_arcgis_point(feat.get("geometry"))
        deduped[licence_number] = (
            sort_key,
            (
                licence_number,
                iu.to_str(attrs.get("LEGACY_LICENCE_NUMBER")),
                object_id if object_id >= 0 else None,
                iu.to_str(attrs.get("PROPERTY_NUMBER")),
                iu.to_str(attrs.get("UNIT")),
                iu.to_str(attrs.get("HOUSE")),
                iu.to_str(attrs.get("STREET")),
                iu.to_str(attrs.get("TRADE_NAME")),
                iu.to_str(attrs.get("ACCOUNT_NAME")),
                iu.to_str(attrs.get("LICENCE_TYPE_NAME")),
                iu.to_str(attrs.get("LEGAL_TYPE")),
                iu.to_str(attrs.get("LICENCE_STATUS")),
                covers_from_ms,
                covers_to_ms,
                iu.parse_epoch_ms_date(covers_from_ms),
                iu.parse_epoch_ms_date(covers_to_ms),
                iu.to_str(attrs.get("LGLLOT_PROPNUM")),
                iu.to_str(attrs.get("GEO_ID")),
                iu.to_str(attrs.get("PARENT_PROPNUM")),
                lat,
                lon,
                json.dumps(attrs, ensure_ascii=False),
                BURNABY_LICENCES_URL,
                retrieved_at,
            ),
        )

    rows = [entry[1] for entry in deduped.values()]

    licences_schema = StructType([
        StructField("licence_number", StringType(), True),
        StructField("legacy_licence_number", StringType(), True),
        StructField("source_object_id", LongType(), True),
        StructField("property_number", StringType(), True),
        StructField("unit", StringType(), True),
        StructField("house", StringType(), True),
        StructField("street", StringType(), True),
        StructField("trade_name", StringType(), True),
        StructField("account_name", StringType(), True),
        StructField("licence_type_name", StringType(), True),
        StructField("legal_type", StringType(), True),
        StructField("licence_status", StringType(), True),
        StructField("covers_from_ms", LongType(), True),
        StructField("covers_to_ms", LongType(), True),
        StructField("covers_from", DateType(), True),
        StructField("covers_to", DateType(), True),
        StructField("lgllot_propnum", StringType(), True),
        StructField("geo_id", StringType(), True),
        StructField("parent_propnum", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("source_url", StringType(), True),
        StructField("retrieved_at", TimestampType(), True),
    ])

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {LICENCES_TABLE} (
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
        ) USING DELTA
    """)

    spark.createDataFrame(rows, schema=licences_schema).createOrReplaceTempView(
        "incoming_burnaby_licences"
    )
    spark.sql(f"""
        MERGE INTO {LICENCES_TABLE} AS target
        USING incoming_burnaby_licences AS source
        ON target.licence_number = source.licence_number
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    count_after = spark.table(LICENCES_TABLE).count()
    iu.write_audit_row(
        spark,
        run_id=run_id,
        municipality="Burnaby",
        dataset_name="business-licences",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=BURNABY_LICENCES_URL,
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
        municipality="Burnaby",
        dataset_name="business-licences",
        api_platform="arcgis_rest",
        load_mode="MERGE",
        source_url=BURNABY_LICENCES_URL,
        started_at=started_at,
        source_row_count=0,
        bronze_row_count_after=0,
        status="FAILED",
        error_message=exc,
    )
    raise
