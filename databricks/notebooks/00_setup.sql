-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Environment Setup
-- MAGIC
-- MAGIC Creates the Unity Catalog catalog + medallion schemas and a managed Volume that
-- MAGIC holds the raw `flipkard.csv` file.
-- MAGIC
-- MAGIC | Object | Purpose |
-- MAGIC |---|---|
-- MAGIC | `flipkart_retail` (catalog) | Isolates the POC |
-- MAGIC | `flipkart_retail.bronze` | Raw, as-ingested data |
-- MAGIC | `flipkart_retail.silver` | Cleaned, typed, deduped, conformed |
-- MAGIC | `flipkart_retail.gold`   | Star schema (dims + fact) + BI aggregates |
-- MAGIC | `flipkart_retail.bronze.raw_files` (Volume) | Landing zone for the CSV |
-- MAGIC
-- MAGIC > **Community Edition / no Unity Catalog?** Replace every `flipkart_retail.<schema>`
-- MAGIC > reference with `hive_metastore.flipkart_<schema>` and skip the `VOLUME` step —
-- MAGIC > upload the CSV to `/FileStore/flipkart/flipkard.csv` instead (see RUN_ON_DATABRICKS.md).

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS flipkart_retail
  COMMENT 'Flipkart synthetic retail product dataset - POC (80k product listings)';

CREATE SCHEMA IF NOT EXISTS flipkart_retail.bronze COMMENT 'Raw ingested data';
CREATE SCHEMA IF NOT EXISTS flipkart_retail.silver COMMENT 'Cleaned / typed / conformed';
CREATE SCHEMA IF NOT EXISTS flipkart_retail.gold   COMMENT 'Dimensional model + BI aggregates';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS flipkart_retail.bronze.raw_files
  COMMENT 'Landing zone for source CSV files';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Upload the CSV into the Volume
-- MAGIC After running the cell above, upload `flipkard.csv` to:
-- MAGIC ```
-- MAGIC /Volumes/flipkart_retail/bronze/raw_files/flipkard.csv
-- MAGIC ```
-- MAGIC via **Catalog Explorer → flipkart_retail → bronze → raw_files → Upload to volume**,
-- MAGIC or the CLI:
-- MAGIC ```bash
-- MAGIC databricks fs cp ./flipkard.csv \
-- MAGIC   dbfs:/Volumes/flipkart_retail/bronze/raw_files/flipkard.csv
-- MAGIC ```

-- COMMAND ----------

LIST '/Volumes/flipkart_retail/bronze/raw_files/';
