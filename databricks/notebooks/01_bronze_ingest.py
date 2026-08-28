# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — Raw Ingest
# MAGIC
# MAGIC **Goal:** land `flipkard.csv` into a Delta table exactly as received, plus ingest
# MAGIC lineage columns. No cleaning, no type coercion beyond what the reader infers.
# MAGIC
# MAGIC **Grain:** 1 row = 1 raw CSV record (80,000 rows).
# MAGIC
# MAGIC **Idempotency:** full `overwrite` — safe to re-run. Swap the reader for Auto Loader
# MAGIC (`cloudFiles`) if you want incremental file ingestion (snippet at the bottom).

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "flipkart_retail"
RAW_PATH = "/Volumes/flipkart_retail/bronze/raw_files/flipkard.csv"
BRONZE_TABLE = f"{CATALOG}.bronze.product_listing_raw"

# COMMAND ----------

raw_df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .load(RAW_PATH)
)

bronze_df = (
    raw_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_batch_id", F.lit(spark.conf.get("spark.databricks.job.runId", "manual")))
)

# COMMAND ----------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_TABLE)
)

spark.sql(f"COMMENT ON TABLE {BRONZE_TABLE} IS 'Raw Flipkart product listings, as ingested from CSV. Grain: 1 row per source record.'")

# COMMAND ----------

# MAGIC %md ### Sanity checks

# COMMAND ----------

display(spark.sql(f"SELECT COUNT(*) AS row_count, COUNT(DISTINCT product_id) AS distinct_products FROM {BRONZE_TABLE}"))

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {BRONZE_TABLE}"))

# COMMAND ----------

display(spark.table(BRONZE_TABLE).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Optional: incremental ingest with Auto Loader
# MAGIC ```python
# MAGIC (spark.readStream.format("cloudFiles")
# MAGIC   .option("cloudFiles.format", "csv")
# MAGIC   .option("cloudFiles.schemaLocation", "/Volumes/flipkart_retail/bronze/raw_files/_schema")
# MAGIC   .option("header", "true")
# MAGIC   .load("/Volumes/flipkart_retail/bronze/raw_files/")
# MAGIC   .withColumn("_ingested_at", F.current_timestamp())
# MAGIC   .withColumn("_source_file", F.input_file_name())
# MAGIC   .writeStream.format("delta")
# MAGIC   .option("checkpointLocation", "/Volumes/flipkart_retail/bronze/raw_files/_ckpt_bronze")
# MAGIC   .trigger(availableNow=True)
# MAGIC   .toTable("flipkart_retail.bronze.product_listing_raw"))
# MAGIC ```
