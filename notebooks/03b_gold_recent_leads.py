# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
Gold record-level lead digest for the top 2 Metro Vancouver permit niches:
1. commercial_ti_reno          — Commercial Tenant Improvements & Major Renovations (>= $100k)
2. demolition                  — Demolitions (hazmat/abatement/bin rental + pre-rebuild signal)
3. new_multiplex_multifamily   — New Multiplex / Multi-Family Construction

Creates:
- workspace.gold.lead_digest_recent_permits   (last 30 days, record-level actionable leads)
- workspace.gold.lead_digest_summary          (volume & value by niche and municipality)
"""

spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build Record-Level Lead Table (`last 30 days`)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.lead_digest_recent_permits AS
WITH tagged AS (
  SELECT
    municipality,
    permit_number,
    issue_date,
    issue_month,
    project_value,
    work_type_harmonized,
    work_type_raw,
    sub_category,
    dwelling_units,
    address,
    local_area,
    applicant,
    contractor,
    project_description,
    latitude,
    longitude,
    CASE
      WHEN work_type_harmonized = 'demolition' THEN 'demolition'
      WHEN work_type_harmonized = 'new_construction'
        AND (
          coalesce(dwelling_units, 0) >= 2
          OR lower(concat_ws(' ', sub_category, project_description)) RLIKE
            'multiplex|multiple dwelling|multi-family|multifamily|apartment|townhouse|townhome|condo|mixed use|rowhouse|row house|duplex|triplex|fourplex'
        )
        THEN 'new_multiplex_multifamily'
      WHEN work_type_harmonized = 'addition_alteration'
        AND coalesce(project_value, 0) >= 100000
        AND lower(concat_ws(' ', sub_category, project_description)) RLIKE
          'commercial|retail|office|tenant|improvement|restaurant|cafe|food|store|warehouse|industrial|clinic|salon|medical|hospital|day care|daycare|fitness|pharmacy|hotel|change of use|interior alteration|dealership|cr[u ]'
        AND NOT (
          lower(coalesce(sub_category, '')) RLIKE 'single detached|single family|multiple dwelling|duplex|laneway|coach house'
          AND NOT lower(concat_ws(' ', sub_category, project_description)) RLIKE 'commercial|retail|office|tenant|restaurant|cafe|clinic|daycare|day care|hotel|store'
        )
        THEN 'commercial_ti_reno'
      ELSE NULL
    END AS lead_niche,
    retrieved_at
  FROM workspace.silver.building_permits_harmonized
  WHERE data_quality_status = 'valid'
    AND issue_date >= date_sub(current_date(), 30)
)
SELECT *
FROM tagged
WHERE lead_niche IS NOT NULL
ORDER BY lead_niche, issue_date DESC, project_value DESC
""")

print("Wrote workspace.gold.lead_digest_recent_permits")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Niche Volume & Value Summary

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.lead_digest_summary AS
SELECT
  lead_niche,
  municipality,
  count(*) AS lead_count_30d,
  round(sum(project_value), 0) AS total_project_value_30d,
  round(avg(project_value), 0) AS avg_project_value_30d,
  min(issue_date) AS earliest_issue_date,
  max(issue_date) AS latest_issue_date
FROM workspace.gold.lead_digest_recent_permits
GROUP BY lead_niche, municipality
ORDER BY lead_niche, municipality
""")

display(spark.table("workspace.gold.lead_digest_summary"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Sample Digest Preview — Commercial TI & Major Renovations

# COMMAND ----------

display(spark.sql("""
  SELECT
    municipality,
    issue_date,
    permit_number,
    round(project_value, 0) AS project_value,
    address,
    local_area,
    sub_category,
    applicant,
    contractor,
    left(project_description, 160) AS description_preview
  FROM workspace.gold.lead_digest_recent_permits
  WHERE lead_niche = 'commercial_ti_reno'
  ORDER BY issue_date DESC, project_value DESC
  LIMIT 25
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Sample Digest Preview — Demolitions & New Multiplex / Multi-Family

# COMMAND ----------

display(spark.sql("""
  SELECT
    lead_niche,
    municipality,
    issue_date,
    permit_number,
    round(project_value, 0) AS project_value,
    dwelling_units,
    address,
    local_area,
    applicant,
    contractor,
    left(project_description, 160) AS description_preview
  FROM workspace.gold.lead_digest_recent_permits
  WHERE lead_niche IN ('demolition', 'new_multiplex_multifamily')
  ORDER BY issue_date DESC, project_value DESC
  LIMIT 25
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Render Outreach-Ready HTML Weekly Digest & Save CSV/HTML to Volume

# COMMAND ----------

import html
from datetime import datetime, timezone

summary_rows = spark.table("workspace.gold.lead_digest_summary").collect()
total_leads = sum(r["lead_count_30d"] or 0 for r in summary_rows)
total_value = sum(r["total_project_value_30d"] or 0 for r in summary_rows)

def fmt_money(val):
    if val is None:
        return "N/A"
    if val >= 1_000_000:
        return f"${val / 1_000_000:,.2f}M"
    return f"${val:,.0f}"

def fetch_niche_rows(niche, per_city_limit=10):
    return spark.sql(f"""
        WITH ranked AS (
          SELECT
            municipality,
            issue_date,
            permit_number,
            project_value,
            dwelling_units,
            address,
            local_area,
            sub_category,
            applicant,
            contractor,
            left(regexp_replace(coalesce(project_description, ''), '[\\r\\n]+', ' '), 140) AS desc_short,
            ROW_NUMBER() OVER (
              PARTITION BY municipality
              ORDER BY issue_date DESC, project_value DESC
            ) AS rn
          FROM workspace.gold.lead_digest_recent_permits
          WHERE lead_niche = '{niche}'
        )
        SELECT *
        FROM ranked
        WHERE rn <= {per_city_limit}
        ORDER BY municipality, issue_date DESC, project_value DESC
    """).collect()

def render_table(title, subtitle, rows, show_units=False):
    unit_header = "<th style='text-align:right;'>Units</th>" if show_units else ""
    body_rows = []
    for r in rows:
        area = r["local_area"] or r["municipality"]
        unit_cell = f"<td style='text-align:right;'>{r['dwelling_units'] if r['dwelling_units'] is not None else '-'}</td>" if show_units else ""
        body_rows.append(
            f"<tr>"
            f"<td>{html.escape(str(r['issue_date'] or ''))}</td>"
            f"<td><strong>{html.escape(str(r['municipality'] or ''))}</strong><br><span style='color:#64748b;font-size:11px;'>{html.escape(str(area or ''))}</span></td>"
            f"<td style='text-align:right;white-space:nowrap;'><strong>{fmt_money(r['project_value'])}</strong></td>"
            f"{unit_cell}"
            f"<td>{html.escape(str(r['address'] or ''))}<br><span style='color:#64748b;font-size:11px;'>{html.escape(str(r['permit_number'] or ''))}</span></td>"
            f"<td>{html.escape(str(r['contractor'] or 'Not listed'))}<br><span style='color:#64748b;font-size:11px;'>App: {html.escape(str(r['applicant'] or 'N/A'))}</span></td>"
            f"<td style='font-size:11px;color:#334155;'>{html.escape(str(r['desc_short'] or ''))}</td>"
            f"</tr>"
        )
    if not body_rows:
        colspan = 7 if show_units else 6
        body_rows.append(f"<tr><td colspan='{colspan}' style='color:#64748b;'>No matching permits in this window.</td></tr>")
    return f"""
    <h2 style="margin:24px 0 4px;font-size:16px;color:#0f172a;">{html.escape(title)}</h2>
    <p style="margin:0 0 8px;font-size:12px;color:#64748b;">{html.escape(subtitle)}</p>
    <table style="width:100%;border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
      <thead>
        <tr style="background:#f1f5f9;text-align:left;color:#334155;">
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;">Issued</th>
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;">City / Area</th>
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;text-align:right;">Value</th>
          {unit_header}
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;">Address / Permit</th>
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;">Contractor / Applicant</th>
          <th style="padding:8px;border-bottom:1px solid #cbd5e1;">Scope</th>
        </tr>
      </thead>
      <tbody style="vertical-align:top;">
        {''.join(body_rows).replace('<td>', '<td style="padding:8px;border-bottom:1px solid #e2e8f0;">').replace("<td style='", "<td style='padding:8px;border-bottom:1px solid #e2e8f0;")}
      </tbody>
    </table>
    """

commercial_rows = fetch_niche_rows("commercial_ti_reno", 10)
multifamily_rows = fetch_niche_rows("new_multiplex_multifamily", 10)
demo_rows = fetch_niche_rows("demolition", 10)

generated_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

digest_html = f"""
<div style="font-family:Inter,Segoe UI,Arial,sans-serif;max-width:1020px;margin:0 auto;padding:20px;color:#0f172a;background:#ffffff;">
  <div style="border-bottom:3px solid #0f172a;padding-bottom:12px;margin-bottom:16px;">
    <h1 style="margin:0;font-size:22px;">Metro Vancouver Construction Lead Digest</h1>
    <p style="margin:4px 0 0;font-size:13px;color:#475569;">Last 30 days &bull; City of Vancouver &amp; City of Surrey (Burnaby does not publish permits via API) &bull; Generated {generated_date}</p>
  </div>

  <div style="display:flex;gap:12px;margin-bottom:18px;flex-wrap:wrap;">
    <div style="flex:1;min-width:160px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
      <div style="font-size:11px;color:#64748b;text-transform:uppercase;">Actionable Leads</div>
      <div style="font-size:22px;font-weight:700;">{total_leads:,}</div>
    </div>
    <div style="flex:1;min-width:160px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
      <div style="font-size:11px;color:#64748b;text-transform:uppercase;">Declared Value</div>
      <div style="font-size:22px;font-weight:700;">{fmt_money(total_value)}</div>
    </div>
  </div>

  {render_table("1. Commercial Tenant Improvements & Major Renovations (>= $100k)", "Showing top 10 per city (most recent & highest-value commercial TI / retail / office / clinic / restaurant permits).", commercial_rows)}
  {render_table("2. New Multiplex & Multi-Family Construction", "Showing top 10 per city (Surrey includes dwelling units).", multifamily_rows, show_units=True)}
  {render_table("3. Demolitions (Abatement / Excavation / Pre-Rebuild Signal)", "Showing top 10 per city (recent demolition permits).", demo_rows)}

  <p style="margin-top:24px;font-size:11px;color:#64748b;border-top:1px solid #e2e8f0;padding-top:10px;">
    Source: Public City of Vancouver (Opendatasoft) &amp; City of Surrey (ArcGIS REST) Open Data APIs. Project values are applicant-declared construction values, not independent appraisals.
  </p>
</div>
"""

displayHTML(digest_html)

# Best-effort save to Unity Catalog volume if it exists
volume_dir = f"/Volumes/workspace/bronze/raw_landing/lead_digests/{generated_date}"
try:
    import os
    os.makedirs(volume_dir, exist_ok=True)
    html_path = f"{volume_dir}/metro_vancouver_lead_digest_{generated_date}.html"
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(digest_html)
    print(f"Saved HTML digest to {html_path}")

    csv_path = f"{volume_dir}/metro_vancouver_lead_digest_{generated_date}.csv"
    spark.table("workspace.gold.lead_digest_recent_permits").toPandas().to_csv(csv_path, index=False)
    print(f"Saved CSV export to {csv_path}")
except Exception as exc:
    print(f"Skipped volume export ({exc}) — HTML preview above is still ready.")
