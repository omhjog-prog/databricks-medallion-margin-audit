# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Discovery notebook for Metro Vancouver open data APIs:
- City of Vancouver (Opendatasoft Explore v2.1)
- City of Surrey (ArcGIS Hub / Esri REST FeatureServer)
- City of Burnaby (ArcGIS Hub / Esri REST FeatureServer)

Run this in Databricks Serverless to verify live endpoints, record counts,
field names, and sample records before building Bronze/Silver/Gold pipelines.
"""

import json
import requests

TIMEOUT = 30
HEADERS = {"User-Agent": "metro-vancouver-medallion-capstone/1.0"}


def fetch_json(url, params=None):
    resp = requests.get(url, params=params, headers=HEADERS, timeout=TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def print_section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. City of Vancouver (Opendatasoft Explore v2.1)

# COMMAND ----------

VANCOUVER_DATASETS = [
    "issued-building-permits",
    "business-licences",
    "local-area-boundary",
    "3-1-1-service-requests",
]

print_section("CITY OF VANCOUVER — OPENDATASOFT")
for dataset_id in VANCOUVER_DATASETS:
    base = f"https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/{dataset_id}"
    try:
        meta = fetch_json(base)
        count_resp = fetch_json(f"{base}/records", params={"limit": 1})
        total = count_resp.get("total_count")
        fields = [f.get("name") for f in meta.get("fields", [])]
        modified = (meta.get("metas") or {}).get("default", {}).get("modified")
        print(f"\nDataset: {dataset_id}")
        print(f"  total_count: {total}")
        print(f"  last_modified: {modified}")
        print(f"  fields ({len(fields)}): {fields}")
        results = count_resp.get("results") or []
        if results:
            sample = {k: v for k, v in results[0].items() if k not in ("geom",)}
            print(f"  sample_keys_preview: {json.dumps(sample, default=str)[:500]}")
    except Exception as exc:
        print(f"\nDataset: {dataset_id} -> ERROR: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ArcGIS Hub Discovery Helper (Surrey & Burnaby)

# COMMAND ----------

def discover_arcgis_hub(city_name, base_url, keywords):
    print_section(f"{city_name.upper()} — ARCGIS HUB ({base_url})")
    feed_url = f"{base_url.rstrip('/')}/api/feed/dcat-us/1.1.json"
    try:
        catalog = fetch_json(feed_url)
    except Exception as exc:
        print(f"Failed to fetch DCAT feed {feed_url}: {exc}")
        return []

    datasets = catalog.get("dataset", [])
    print(f"Total datasets in DCAT catalog: {len(datasets)}")

    matches = []
    for ds in datasets:
        title = ds.get("title") or ""
        desc = ds.get("description") or ""
        haystack = f"{title} {desc}".lower()
        if any(kw in haystack for kw in keywords):
            dists = ds.get("distribution") or []
            service_urls = []
            for d in dists:
                access = d.get("accessURL") or d.get("downloadURL") or ""
                if any(tok in access for tok in ("FeatureServer", "MapServer")):
                    service_urls.append(access)
            matches.append({
                "title": title,
                "modified": ds.get("modified"),
                "service_urls": service_urls,
                "landing_page": ds.get("landingPage"),
            })

    print(f"Matched {len(matches)} datasets for keywords {keywords}:")
    for m in matches:
        print(f"\n- {m['title']} (modified: {m['modified']})")
        print(f"  landingPage: {m['landing_page']}")
        for url in m["service_urls"][:3]:
            print(f"  service_url: {url}")
    return matches


def inspect_arcgis_layer(label, layer_url):
    print(f"\nInspecting layer: {label}")
    print(f"  URL: {layer_url}")
    try:
        clean_url = layer_url.rstrip("/")
        meta = fetch_json(clean_url, params={"f": "json"})
        fields = [f.get("name") for f in meta.get("fields", [])]
        max_records = meta.get("maxRecordCount")
        edit_info = meta.get("editingInfo") or {}
        print(f"  name: {meta.get('name')} | type: {meta.get('type')} | maxRecordCount: {max_records}")
        print(f"  lastEditDate: {edit_info.get('lastEditDate')}")
        print(f"  fields ({len(fields)}): {fields}")

        # Some MapServer root URLs need /0 appended; skip query if no fields
        if not fields:
            layers = [f"{l.get('id')}: {l.get('name')}" for l in meta.get("layers", [])]
            print(f"  sublayers: {layers}")
            return

        count_resp = fetch_json(f"{clean_url}/query", params={
            "where": "1=1",
            "returnCountOnly": "true",
            "f": "json",
        })
        print(f"  total_count: {count_resp.get('count')}")

        sample_resp = fetch_json(f"{clean_url}/query", params={
            "where": "1=1",
            "outFields": "*",
            "resultRecordCount": 1,
            "returnGeometry": "false",
            "f": "json",
        })
        features = sample_resp.get("features") or []
        if features:
            attrs = features[0].get("attributes") or {}
            print(f"  sample_row: {json.dumps(attrs, default=str)[:600]}")
    except Exception as exc:
        print(f"  ERROR: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. City of Surrey — Exact Permits, Business Licences & Dev Applications

# COMMAND ----------

print_section("CITY OF SURREY — CONFIRMED ENDPOINTS")

SURREY_LAYERS = [
    ("Issued Building Permits (FeatureServer/0)", "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/IssuedBuildingPermits/FeatureServer/0"),
    ("Issued Building Permits (FeatureServer root)", "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/IssuedBuildingPermits/FeatureServer"),
    ("Surrey Business Directory (FeatureServer/0)", "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/Business%20Licenses/FeatureServer/0"),
    ("Development Applications (MapServer/167)", "https://gisservices.surrey.ca/arcgis/rest/services/OpenData/MapServer/167"),
    ("Development Applications (FeatureServer/0)", "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/Development%20Applications/FeatureServer/0"),
]

for label, layer_url in SURREY_LAYERS:
    if layer_url.endswith("/FeatureServer"):
        # Check both layers and tables on FeatureServer root
        try:
            root = fetch_json(layer_url, params={"f": "json"})
            print(f"\nRoot: {label}")
            print(f"  layers: {[(l.get('id'), l.get('name')) for l in root.get('layers', [])]}")
            print(f"  tables: {[(t.get('id'), t.get('name')) for t in root.get('tables', [])]}")
        except Exception as exc:
            print(f"\nRoot {label} -> ERROR: {exc}")
    else:
        inspect_arcgis_layer(label, layer_url)

# Also check Surrey's OpenData MapServer for community/neighbourhood/permit/licence layers
print_section("CITY OF SURREY — OPENDATA MAPSERVER LAYER INDEX")
try:
    ms = fetch_json("https://gisservices.surrey.ca/arcgis/rest/services/OpenData/MapServer", params={"f": "json"})
    for lyr in ms.get("layers", []):
        name = lyr.get("name") or ""
        if any(k in name.lower() for k in ("permit", "licen", "business", "community", "town", "neighbourhood", "neighborhood", "develop", "boundar")):
            print(f"  {lyr.get('id')}: {name}")
except Exception as exc:
    print(f"OpenData MapServer -> ERROR: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. City of Burnaby — Discover Business Licences & Any Permit / Dev Layers

# COMMAND ----------

burnaby_matches = discover_arcgis_hub(
    "City of Burnaby",
    "https://data.burnaby.ca",
    keywords=["building permit", "business licence", "business license", "permit", "rezoning", "development"],
)

for m in burnaby_matches:
    title_low = m["title"].lower()
    if any(k in title_low for k in ("business licence", "business license", "permit", "rezoning")):
        for svc_url in m["service_urls"][:1]:
            inspect_arcgis_layer(m["title"], svc_url)
