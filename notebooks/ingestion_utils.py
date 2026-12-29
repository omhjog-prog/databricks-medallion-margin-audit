"""Shared ingestion, parsing, pagination, and audit helpers for Metro Vancouver pipelines.

Imported by Bronze notebooks running on Databricks Serverless (bundles or Git folders).
"""

from datetime import date, datetime, timezone
import hashlib
import time
import uuid
import requests
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

HEADERS = {"User-Agent": "metro-vancouver-medallion-capstone/1.0"}

AUDIT_TABLE = "workspace.bronze.metro_ingestion_audit"

AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("municipality", StringType(), True),
    StructField("dataset_name", StringType(), True),
    StructField("api_platform", StringType(), True),
    StructField("load_mode", StringType(), True),
    StructField("source_url", StringType(), True),
    StructField("started_at", TimestampType(), True),
    StructField("retrieved_at", TimestampType(), True),
    StructField("source_row_count", LongType(), True),
    StructField("bronze_row_count_after", LongType(), True),
    StructField("status", StringType(), True),
    StructField("error_message", StringType(), True),
])


def utc_now_naive():
    """Return current UTC timestamp without tzinfo (compatible with Spark TIMESTAMP)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def get_run_id(dbutils_obj=None):
    """Best-effort Databricks job run ID, falling back to a random UUID."""
    if dbutils_obj is not None:
        try:
            tag = (
                dbutils_obj.notebook.entry_point.getDbutils()
                .notebook()
                .getContext()
                .tags()
                .get("runId")
            )
            if tag:
                return str(tag)
        except Exception:
            pass
    return str(uuid.uuid4())


def ensure_audit_table(spark):
    spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
    spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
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
        ) USING DELTA
    """)


def write_audit_row(
    spark,
    *,
    run_id,
    municipality,
    dataset_name,
    api_platform,
    load_mode,
    source_url,
    started_at,
    source_row_count,
    bronze_row_count_after,
    status,
    error_message=None,
):
    ensure_audit_table(spark)
    row = [(
        str(run_id),
        municipality,
        dataset_name,
        api_platform,
        load_mode,
        source_url,
        started_at,
        utc_now_naive(),
        int(source_row_count) if source_row_count is not None else 0,
        int(bronze_row_count_after) if bronze_row_count_after is not None else 0,
        status,
        str(error_message)[:4000] if error_message else None,
    )]
    spark.createDataFrame(row, schema=AUDIT_SCHEMA).write.format("delta").mode("append").saveAsTable(
        AUDIT_TABLE
    )


def request_json_with_retry(url, params=None, timeout=120, attempts=3):
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            response = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            response.raise_for_status()
            payload = response.json()
            # ArcGIS REST APIs often return HTTP 200 with {"error": {...}}
            if isinstance(payload, dict) and payload.get("error"):
                raise RuntimeError(f"API error payload: {payload['error']}")
            return payload
        except Exception as exc:
            last_error = exc
            if attempt == attempts:
                raise
            time.sleep(2 ** attempt)
    raise last_error


def fetch_arcgis_all_features(
    layer_url,
    *,
    where="1=1",
    out_fields="*",
    return_geometry=False,
    out_sr=4326,
    page_size=None,
    timeout=90,
):
    """Paginate through an ArcGIS FeatureServer/MapServer layer or table."""
    base = layer_url.rstrip("/")
    meta = request_json_with_retry(base, params={"f": "json"}, timeout=timeout)
    max_record_count = int(meta.get("maxRecordCount") or 1000)
    batch_size = min(page_size or max_record_count, max_record_count)

    # Tables (like Surrey IssuedBuildingPermits) do not support returnGeometry/outSR
    is_table = (meta.get("type") or "").lower() == "table"
    include_geom = bool(return_geometry) and not is_table

    count_resp = request_json_with_retry(
        f"{base}/query",
        params={"where": where, "returnCountOnly": "true", "f": "json"},
        timeout=timeout,
    )
    expected_count = int(count_resp.get("count") or 0)

    features = []
    offset = 0
    while True:
        params = {
            "where": where,
            "outFields": out_fields,
            "returnGeometry": "true" if include_geom else "false",
            "resultOffset": offset,
            "resultRecordCount": batch_size,
            "f": "json",
        }
        if include_geom:
            params["outSR"] = out_sr

        page = request_json_with_retry(f"{base}/query", params=params, timeout=timeout)
        batch = page.get("features") or []
        if not batch:
            break
        features.extend(batch)
        offset += len(batch)

        if len(batch) < batch_size and not page.get("exceededTransferLimit"):
            break
        if expected_count and offset >= expected_count:
            break

    print(
        f"Fetched {len(features)} ArcGIS features from {base} "
        f"(expected_count={expected_count}, batch_size={batch_size}, is_table={is_table})"
    )
    return features


def to_str(value):
    if value is None:
        return None
    text = str(value).strip()
    return text if text != "" else None


def to_int(value):
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except (ValueError, TypeError):
        return None


def to_long(value):
    return to_int(value)


def to_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def parse_iso_date(value):
    text = to_str(value)
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def parse_iso_timestamp(value):
    text = to_str(value)
    if not text:
        return None
    try:
        normalized = text.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except ValueError:
        return None


def parse_compact_date(value):
    """Parse YYYYMMDD string (e.g. Surrey IssuedDate '20261207')."""
    text = to_str(value)
    if not text:
        return None
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        try:
            return date(int(digits[0:4]), int(digits[4:6]), int(digits[6:8]))
        except ValueError:
            return None
    return parse_iso_date(text)


def parse_epoch_ms_date(value):
    """Parse Unix epoch milliseconds (e.g. Burnaby COVERS_FROM / COVERS_TO)."""
    ms = to_long(value)
    if ms is None:
        return None
    try:
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).date()
    except (ValueError, OSError, OverflowError):
        return None


def stable_hash(*parts):
    joined = "|".join("" if p is None else str(p).strip().lower() for p in parts)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def extract_arcgis_point(geometry):
    """Return (latitude, longitude) from an ArcGIS WGS84 point geometry."""
    if not isinstance(geometry, dict):
        return None, None
    x = to_float(geometry.get("x"))
    y = to_float(geometry.get("y"))
    if x is None or y is None:
        return None, None
    return y, x
