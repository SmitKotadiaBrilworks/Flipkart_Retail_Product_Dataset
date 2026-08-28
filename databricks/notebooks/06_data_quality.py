# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Data Quality Gate
# MAGIC
# MAGIC Runs assertion-style checks across bronze → silver → gold. Fails the job (raises)
# MAGIC if any **blocking** check fails, so a bad load never reaches the dashboard.
# MAGIC Results are also written to `gold.dq_check_results` for a DQ dashboard tile.
# MAGIC
# MAGIC | # | Check | Layer | Blocking |
# MAGIC |---|---|---|---|
# MAGIC | 1 | Row count bronze == silver_good + rejects | bronze/silver | yes |
# MAGIC | 2 | `product_id` unique in silver | silver | yes |
# MAGIC | 3 | No NULL in NOT-NULL business columns | silver | yes |
# MAGIC | 4 | `final_price` within ₹0.01 of recomputed value | silver | no (report %) |
# MAGIC | 5 | `discount_percent` in [0,100]; `rating` in [1,5]; `seller_rating` in [3,5] | silver | yes |
# MAGIC | 6 | `final_price` <= `price` | silver | yes |
# MAGIC | 7 | Fact grain: rows == distinct product_sk | gold | yes |
# MAGIC | 8 | Zero orphan FKs in fact | gold | yes |
# MAGIC | 9 | Fact revenue == silver revenue (reconciliation) | gold | yes |
# MAGIC | 10 | Bridge: every fact row has >=1 payment method | gold | yes |

# COMMAND ----------

from pyspark.sql import functions as F, Row
from datetime import datetime

CAT = "flipkart_retail"
results = []

def check(name, layer, blocking, passed, detail=""):
    results.append(Row(check_name=name, layer=layer, blocking=blocking,
                       passed=bool(passed), detail=str(detail), run_at=datetime.utcnow()))
    print(f"[{'PASS' if passed else 'FAIL'}] {name} :: {detail}")

# COMMAND ----------

bronze_n = spark.table(f"{CAT}.bronze.product_listing_raw").count()
silver_n = spark.table(f"{CAT}.silver.product_listing").count()
rej_n    = spark.table(f"{CAT}.silver.product_listing_rejects").count()
check("row_count_reconciliation", "silver", True, bronze_n == silver_n + rej_n,
      f"bronze={bronze_n} silver={silver_n} rejects={rej_n}")

# COMMAND ----------

dup = (spark.table(f"{CAT}.silver.product_listing")
       .groupBy("product_id").count().filter("count > 1").count())
check("silver_pk_unique", "silver", True, dup == 0, f"duplicate product_id groups={dup}")

# COMMAND ----------

not_null_cols = ["product_id","product_name","category","brand","seller","seller_city",
                 "price","final_price","discount_percent","rating","listing_date"]
s = spark.table(f"{CAT}.silver.product_listing")
null_counts = {c: s.filter(F.col(c).isNull()).count() for c in not_null_cols}
check("silver_no_unexpected_nulls", "silver", True, all(v == 0 for v in null_counts.values()),
      {k: v for k, v in null_counts.items() if v})

# COMMAND ----------

mismatch = s.filter(~F.col("final_price_matches_calc")).count()
exact_mismatch = s.filter(F.abs(F.col("final_price") - F.col("final_price_calc")) > 0.001).count()
check("final_price_integrity", "silver", False, mismatch == 0,
      f"{mismatch} rows outside ±0.05 tol; {exact_mismatch} "
      f"({100.0*exact_mismatch/max(silver_n,1):.2f}%) differ on exact equality (half-even vs half-up rounding)")

# COMMAND ----------

bad_ranges = s.filter(
    ~F.col("discount_percent").between(0, 100)
    | ~F.col("rating").between(1, 5)
    | ~F.col("seller_rating").between(3, 5)
).count()
check("silver_value_ranges", "silver", True, bad_ranges == 0, f"out-of-range rows={bad_ranges}")

check("final_price_le_price", "silver", True,
      s.filter(F.col("final_price") > F.col("price")).count() == 0)

# COMMAND ----------

f = spark.table(f"{CAT}.gold.fct_product_listing")
fact_n = f.count()
distinct_sk = f.select("product_sk").distinct().count()
check("fact_grain_unique", "gold", True, fact_n == distinct_sk,
      f"rows={fact_n} distinct_product_sk={distinct_sk}")

# COMMAND ----------

orphans = f.filter(
    (F.col("category_sk") == -1) | (F.col("brand_sk") == -1) |
    (F.col("seller_sk") == -1) | (F.col("location_sk") == -1)
).count()
check("fact_no_orphan_fks", "gold", True, orphans == 0, f"orphan rows={orphans}")

# COMMAND ----------

fact_rev = f.agg(F.sum("est_revenue")).first()[0] or 0
silver_rev = s.agg(F.sum(F.col("final_price") * F.col("units_sold"))).first()[0] or 0
check("revenue_reconciliation", "gold", True, abs(float(fact_rev) - float(silver_rev)) < 1.0,
      f"fact={float(fact_rev):.2f} silver={float(silver_rev):.2f}")

# COMMAND ----------

br = spark.table(f"{CAT}.gold.bridge_listing_payment")
fact_no_pay = f.join(br.select("product_sk").distinct(), "product_sk", "left_anti").count()
check("bridge_covers_all_listings", "gold", True, fact_no_pay == 0,
      f"listings with no payment method={fact_no_pay}")

# COMMAND ----------

res_df = spark.createDataFrame(results)
(res_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .saveAsTable(f"{CAT}.gold.dq_check_results"))
display(res_df.orderBy("passed", "layer"))

# COMMAND ----------

failed_blocking = [r for r in results if r.blocking and not r.passed]
if failed_blocking:
    raise Exception(f"DATA QUALITY GATE FAILED: {[r.check_name for r in failed_blocking]}")
print("All blocking data-quality checks passed ✅")
