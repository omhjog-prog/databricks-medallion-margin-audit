# Databricks notebook source

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.metro_ingestion_audit
# MAGIC ORDER BY retrieved_at DESC;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT 'Surrey permits' AS source, COUNT(*) AS row_count
# MAGIC FROM workspace.bronze.surrey_issued_building_permits
# MAGIC UNION ALL
# MAGIC SELECT 'Surrey licences', COUNT(*)
# MAGIC FROM workspace.bronze.surrey_business_licences
# MAGIC UNION ALL
# MAGIC SELECT 'Surrey development applications', COUNT(*)
# MAGIC FROM workspace.bronze.surrey_development_applications
# MAGIC UNION ALL
# MAGIC SELECT 'Burnaby licences', COUNT(*)
# MAGIC FROM workspace.bronze.burnaby_business_licences
# MAGIC UNION ALL
# MAGIC SELECT 'Vancouver licences', COUNT(*)
# MAGIC FROM workspace.bronze.vancouver_business_licences
# MAGIC UNION ALL
# MAGIC SELECT 'Vancouver permits', COUNT(*)
# MAGIC FROM workspace.bronze.vancouver_issued_building_permits;
# COMMAND ----------


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC   'Silver licences' AS source,
# MAGIC   COUNT(*) AS row_count,
# MAGIC   SUM(CASE WHEN data_quality_status = 'valid' THEN 1 ELSE 0 END) AS valid_rows,
# MAGIC   SUM(CASE WHEN data_quality_status <> 'valid' THEN 1 ELSE 0 END) AS invalid_rows
# MAGIC FROM workspace.silver.business_licences_harmonized
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'Silver permits',
# MAGIC   COUNT(*),
# MAGIC   SUM(CASE WHEN data_quality_status = 'valid' THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN data_quality_status <> 'valid' THEN 1 ELSE 0 END)
# MAGIC FROM workspace.silver.building_permits_harmonized
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'Gold monthly permits',
# MAGIC   COUNT(*),
# MAGIC   COUNT(*),
# MAGIC   0
# MAGIC FROM workspace.gold.metro_monthly_permits
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'Gold licence summary',
# MAGIC   COUNT(*),
# MAGIC   COUNT(*),
# MAGIC   0
# MAGIC FROM workspace.gold.metro_business_licences_summary
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'Gold Vancouver local areas',
# MAGIC   COUNT(*),
# MAGIC   COUNT(*),
# MAGIC   0
# MAGIC FROM workspace.gold.vancouver_local_area_monthly;


#COMMAND ----------
# MAGIC %sql
# MAGIC SELECT
# MAGIC   municipality,
# MAGIC   dataset_name,
# MAGIC   load_mode,
# MAGIC   source_row_count,
# MAGIC   bronze_row_count_after,
# MAGIC   status,
# MAGIC   error_message,
# MAGIC   retrieved_at
# MAGIC FROM workspace.bronze.metro_ingestion_audit
# MAGIC ORDER BY retrieved_at DESC;