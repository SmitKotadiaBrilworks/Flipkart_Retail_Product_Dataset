# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — Clean, Type & Conform
# MAGIC
# MAGIC **Goal:** one trustworthy, strongly-typed row per product listing.
# MAGIC
# MAGIC **Grain:** 1 row = 1 product listing, keyed by `product_id` (unchanged from bronze).
# MAGIC
# MAGIC ### Transformations applied
# MAGIC | # | Rule | Rationale |
# MAGIC |---|---|---|
# MAGIC | 1 | Trim strings, cast numerics/dates explicitly | Remove reader-inference drift |
# MAGIC | 2 | De-duplicate on `product_id` (keep latest `_ingested_at`) | Enforce grain |
# MAGIC | 3 | `size = 'N/A'` → `NULL` + `size_is_applicable` flag | `N/A` is a sentinel, not a value |
# MAGIC | 4 | `is_returnable` → boolean | Was string `True`/`False` |
# MAGIC | 5 | Recompute `final_price_calc = round(price*(1-discount_percent/100), 2)` and keep `final_price_matches_calc` flag (±₹0.05 tol.) | Source-integrity check downstream |
# MAGIC | 6 | Derived: `discount_amount`, `est_revenue`, `est_list_revenue`, `sell_through_rate`, `price_band`, `rating_band`, `listing_year/month` | Reused by every gold table |
# MAGIC | 7 | `payment_modes` kept as raw string **and** array `payment_modes_arr` | Array feeds the payment bridge |
# MAGIC | 8 | Reject rows failing hard rules into `silver.product_listing_rejects` | Keep silver clean |
# MAGIC
# MAGIC ### Hard reject rules (row dropped from good set)
# MAGIC - `product_id IS NULL`
# MAGIC - `price <= 0` OR `final_price <= 0`
# MAGIC - `discount_percent NOT BETWEEN 0 AND 100`
# MAGIC - `rating NOT BETWEEN 1 AND 5`
# MAGIC - `listing_date` not a valid date / in the future

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

CATALOG = "flipkart_retail"
BRONZE_TABLE = f"{CATALOG}.bronze.product_listing_raw"
SILVER_TABLE = f"{CATALOG}.silver.product_listing"
REJECT_TABLE = f"{CATALOG}.silver.product_listing_rejects"

# COMMAND ----------

b = spark.table(BRONZE_TABLE)

typed = (
    b.select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("product_name")).alias("product_name"),
        F.trim(F.col("category")).alias("category"),
        F.trim(F.col("brand")).alias("brand"),
        F.trim(F.col("seller")).alias("seller"),
        F.trim(F.col("seller_city")).alias("seller_city"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("discount_percent").cast("int").alias("discount_percent"),
        F.col("final_price").cast("decimal(12,2)").alias("final_price"),
        F.col("rating").cast("decimal(3,1)").alias("rating"),
        F.col("review_count").cast("int").alias("review_count"),
        F.col("stock_available").cast("int").alias("stock_available"),
        F.col("units_sold").cast("int").alias("units_sold"),
        F.to_date(F.col("listing_date")).alias("listing_date"),
        F.col("delivery_days").cast("int").alias("delivery_days"),
        F.col("weight_g").cast("decimal(10,2)").alias("weight_g"),
        F.col("warranty_months").cast("int").alias("warranty_months"),
        F.trim(F.col("color")).alias("color"),
        F.trim(F.col("size")).alias("size_raw"),
        F.col("return_policy_days").cast("int").alias("return_policy_days"),
        F.col("is_returnable").cast("string").alias("is_returnable_raw"),
        F.trim(F.col("payment_modes")).alias("payment_modes"),
        F.col("shipping_weight_g").cast("decimal(12,4)").alias("shipping_weight_g"),
        F.col("product_score").cast("decimal(5,2)").alias("product_score"),
        F.col("seller_rating").cast("decimal(3,2)").alias("seller_rating"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
)

# COMMAND ----------

# --- 2. de-dupe on grain key -------------------------------------------------
dedup_w = W.partitionBy("product_id").orderBy(F.col("_ingested_at").desc())
deduped = (
    typed.withColumn("_rn", F.row_number().over(dedup_w))
    .filter("_rn = 1")
    .drop("_rn")
)

# COMMAND ----------

# --- 3-7. cleanse + derive -------------------------------------------------
clean = (
    deduped
    .withColumn("size", F.when(F.col("size_raw") == "N/A", None).otherwise(F.col("size_raw")))
    .withColumn("size_is_applicable", (F.col("size_raw") != "N/A"))
    .withColumn("is_returnable", F.col("is_returnable_raw") == "True")
    .withColumn("final_price_calc",
               F.round(F.col("price") * (F.lit(1) - F.col("discount_percent") / F.lit(100)), 2).cast("decimal(12,2)"))
    # tolerance = ₹0.05: source is derived but generated with half-up rounding while
    # Spark uses half-even, so ~2.7% of rows differ by exactly ±₹0.01. Not a data defect.
    .withColumn("final_price_matches_calc",
               F.abs(F.col("final_price") - F.col("final_price_calc")) <= F.lit(0.05))
    .withColumn("discount_amount", (F.col("price") - F.col("final_price")).cast("decimal(12,2)"))
    .withColumn("est_revenue", (F.col("final_price") * F.col("units_sold")).cast("decimal(18,2)"))
    .withColumn("est_list_revenue", (F.col("price") * F.col("units_sold")).cast("decimal(18,2)"))
    .withColumn("sell_through_rate",
               F.when((F.col("units_sold") + F.col("stock_available")) > 0,
                      F.round(F.col("units_sold") / (F.col("units_sold") + F.col("stock_available")), 4))
                .otherwise(F.lit(None)).cast("decimal(6,4)"))
    .withColumn("price_band",
               F.when(F.col("final_price") < 500, "0. <₹500")
                .when(F.col("final_price") < 2000, "1. ₹500–2K")
                .when(F.col("final_price") < 5000, "2. ₹2K–5K")
                .when(F.col("final_price") < 15000, "3. ₹5K–15K")
                .when(F.col("final_price") < 30000, "4. ₹15K–30K")
                .otherwise("5. ₹30K+"))
    .withColumn("rating_band",
               F.when(F.col("rating") < 2, "1. Poor (1–2)")
                .when(F.col("rating") < 3, "2. Below Avg (2–3)")
                .when(F.col("rating") < 4, "3. Average (3–4)")
                .when(F.col("rating") < 4.5, "4. Good (4–4.5)")
                .otherwise("5. Excellent (4.5–5)"))
    .withColumn("discount_bucket", F.concat(F.col("discount_percent").cast("string"), F.lit("%")))
    .withColumn("payment_modes_arr", F.split(F.col("payment_modes"), ","))
    .withColumn("listing_year", F.year("listing_date"))
    .withColumn("listing_month", F.date_format("listing_date", "yyyy-MM"))
    .withColumn("days_since_listing", F.datediff(F.current_date(), F.col("listing_date")))
    .drop("size_raw", "is_returnable_raw")
)

# COMMAND ----------

# --- 8. split good vs rejects -------------------------------------------------
reject_cond = (
    F.col("product_id").isNull()
    | (F.col("price") <= 0)
    | (F.col("final_price") <= 0)
    | ~F.col("discount_percent").between(0, 100)
    | ~F.col("rating").between(1, 5)
    | F.col("listing_date").isNull()
    | (F.col("listing_date") > F.current_date())
)

rejects = clean.filter(reject_cond).withColumn("_rejected_at", F.current_timestamp())
good = clean.filter(~reject_cond)

# COMMAND ----------

(good.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .clusterBy("category", "brand")          # Liquid Clustering for BI filters
   .saveAsTable(SILVER_TABLE))

(rejects.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .saveAsTable(REJECT_TABLE))

spark.sql(f"COMMENT ON TABLE {SILVER_TABLE} IS 'Cleaned, typed, deduped product listings. Grain: 1 row per product_id.'")

# COMMAND ----------

# MAGIC %md ### Reconciliation

# COMMAND ----------

display(spark.sql(f"""
SELECT
  (SELECT COUNT(*) FROM {BRONZE_TABLE})  AS bronze_rows,
  (SELECT COUNT(*) FROM {SILVER_TABLE})  AS silver_good_rows,
  (SELECT COUNT(*) FROM {REJECT_TABLE})  AS silver_reject_rows,
  (SELECT COUNT(*) FROM {SILVER_TABLE} WHERE NOT final_price_matches_calc) AS final_price_mismatches
"""))
