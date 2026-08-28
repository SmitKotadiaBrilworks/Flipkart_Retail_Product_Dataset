-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 · Gold — BI Aggregates (dashboard-serving)
-- MAGIC
-- MAGIC Pre-aggregated, dashboard-shaped tables. Each one states its **grain** explicitly.
-- MAGIC The Lakeview dashboard reads only from these + `fct_product_listing` for detail drill.
-- MAGIC All weighted metrics are recomputed from summed helper columns — never `AVG(AVG)`.
-- MAGIC
-- MAGIC | Table | Grain | Rows (≈) | Feeds dashboard page |
-- MAGIC |---|---|---|---|
-- MAGIC | `agg_kpi_overview` | whole dataset (1 row) | 1 | Executive Overview KPI tiles |
-- MAGIC | `agg_category_performance` | category | 8 | Category Analytics |
-- MAGIC | `agg_brand_category_performance` | brand × category | ~120 | Brand Performance |
-- MAGIC | `agg_seller_city_performance` | seller × city | 64 | Seller & Geography |
-- MAGIC | `agg_monthly_listing_trend` | listing month × category | ~520 | Overview trend |
-- MAGIC | `agg_price_band_performance` | price_band × category | ~48 | Pricing & Discount |
-- MAGIC | `agg_payment_mode_performance` | payment method | 4 | Fulfillment / payments |

-- COMMAND ----------

USE CATALOG flipkart_retail;

-- COMMAND ----------
-- MAGIC %md ## agg_kpi_overview — grain: entire dataset (single row)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_kpi_overview
COMMENT 'Headline KPIs for the whole catalog. Grain: 1 row.'
AS
SELECT
  COUNT(*)                                             AS total_listings,
  COUNT(DISTINCT brand_sk)                             AS distinct_brands,
  COUNT(DISTINCT seller_sk)                            AS distinct_sellers,
  COUNT(DISTINCT category_sk)                          AS distinct_categories,
  SUM(units_sold)                                      AS total_units_sold,
  SUM(review_count)                                    AS total_reviews,
  SUM(stock_available)                                 AS total_stock_on_hand,
  ROUND(SUM(est_revenue), 2)                           AS total_est_revenue,
  ROUND(SUM(discount_amount * units_sold), 2)          AS total_discount_given,
  ROUND(AVG(final_price), 2)                           AS avg_selling_price,
  ROUND(SUM(rating_x_reviews) / NULLIF(SUM(review_count),0), 2)  AS wtd_avg_rating,
  ROUND(AVG(rating), 2)                                AS simple_avg_rating,
  ROUND(AVG(discount_percent), 1)                      AS avg_discount_percent,
  ROUND(AVG(delivery_days), 1)                         AS avg_delivery_days,
  ROUND(SUM(units_sold) / NULLIF(SUM(units_sold + stock_available),0), 4) AS overall_sell_through_rate,
  ROUND(100.0 * SUM(CASE WHEN is_returnable THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_returnable,
  ROUND(100.0 * SUM(CASE WHEN NOT final_price_matches_calc THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_price_integrity_fail
FROM gold.fct_product_listing;

-- COMMAND ----------
-- MAGIC %md ## agg_category_performance — grain: one category

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_category_performance
COMMENT 'Category scorecard. Grain: one row per category.'
AS
SELECT
  c.category_name,
  c.category_group,
  COUNT(*)                                             AS listings,
  SUM(f.units_sold)                                    AS units_sold,
  ROUND(SUM(f.est_revenue), 2)                         AS est_revenue,
  ROUND(100.0 * SUM(f.est_revenue) / SUM(SUM(f.est_revenue)) OVER (), 2) AS pct_of_total_revenue,
  ROUND(AVG(f.price), 2)                               AS avg_list_price,
  ROUND(AVG(f.final_price), 2)                         AS avg_selling_price,
  ROUND(AVG(f.discount_percent), 1)                    AS avg_discount_percent,
  ROUND(SUM(f.rating_x_reviews) / NULLIF(SUM(f.review_count),0), 2) AS wtd_avg_rating,
  ROUND(AVG(f.product_score), 1)                       AS avg_product_score,
  ROUND(AVG(f.delivery_days), 1)                       AS avg_delivery_days,
  SUM(f.stock_available)                               AS stock_on_hand,
  ROUND(SUM(f.units_sold) / NULLIF(SUM(f.units_sold + f.stock_available),0), 4) AS sell_through_rate,
  ROUND(100.0 * AVG(CASE WHEN f.is_returnable THEN 1 ELSE 0 END), 1) AS pct_returnable
FROM gold.fct_product_listing f
JOIN gold.dim_category c ON c.category_sk = f.category_sk
GROUP BY c.category_name, c.category_group;

-- COMMAND ----------
-- MAGIC %md ## agg_brand_category_performance — grain: brand × category

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_brand_category_performance
COMMENT 'Brand performance split by category. Grain: one row per (brand, category).'
AS
SELECT
  b.brand_name,
  b.brand_segment,
  b.brand_tier,
  c.category_name,
  COUNT(*)                                             AS listings,
  SUM(f.units_sold)                                    AS units_sold,
  ROUND(SUM(f.est_revenue), 2)                         AS est_revenue,
  ROUND(AVG(f.final_price), 2)                         AS avg_selling_price,
  ROUND(AVG(f.discount_percent), 1)                    AS avg_discount_percent,
  ROUND(SUM(f.rating_x_reviews) / NULLIF(SUM(f.review_count),0), 2) AS wtd_avg_rating,
  ROUND(AVG(f.product_score), 1)                       AS avg_product_score,
  RANK() OVER (PARTITION BY c.category_name ORDER BY SUM(f.est_revenue) DESC) AS revenue_rank_in_category
FROM gold.fct_product_listing f
JOIN gold.dim_brand    b ON b.brand_sk    = f.brand_sk
JOIN gold.dim_category c ON c.category_sk = f.category_sk
GROUP BY b.brand_name, b.brand_segment, b.brand_tier, c.category_name;

-- COMMAND ----------
-- MAGIC %md ## agg_seller_city_performance — grain: seller × city

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_seller_city_performance
COMMENT 'Seller performance by dispatch city. Grain: one row per (seller, city).'
AS
SELECT
  s.seller_name,
  l.city,
  l.region,
  l.city_tier,
  COUNT(*)                                             AS listings,
  SUM(f.units_sold)                                    AS units_sold,
  ROUND(SUM(f.est_revenue), 2)                         AS est_revenue,
  ROUND(AVG(f.seller_rating), 2)                       AS avg_seller_rating,
  ROUND(AVG(f.delivery_days), 1)                       AS avg_delivery_days,
  ROUND(SUM(f.rating_x_reviews) / NULLIF(SUM(f.review_count),0), 2) AS wtd_avg_product_rating,
  ROUND(SUM(f.units_sold) / NULLIF(SUM(f.units_sold + f.stock_available),0), 4) AS sell_through_rate
FROM gold.fct_product_listing f
JOIN gold.dim_seller   s ON s.seller_sk   = f.seller_sk
JOIN gold.dim_location l ON l.location_sk = f.location_sk
GROUP BY s.seller_name, l.city, l.region, l.city_tier;

-- COMMAND ----------
-- MAGIC %md ## agg_monthly_listing_trend — grain: listing month × category

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_monthly_listing_trend
COMMENT 'Catalog growth over time. Grain: one row per (listing year-month, category).'
AS
SELECT
  d.year_month,
  d.year,
  d.month,
  c.category_name,
  COUNT(*)                                             AS listings_added,
  SUM(COUNT(*)) OVER (PARTITION BY c.category_name ORDER BY d.year_month) AS cumulative_listings,
  SUM(f.units_sold)                                    AS units_sold,
  ROUND(SUM(f.est_revenue), 2)                         AS est_revenue,
  ROUND(AVG(f.final_price), 2)                         AS avg_selling_price,
  ROUND(AVG(f.discount_percent), 1)                    AS avg_discount_percent
FROM gold.fct_product_listing f
JOIN gold.dim_date     d ON d.date_sk     = f.listing_date_sk
JOIN gold.dim_category c ON c.category_sk = f.category_sk
GROUP BY d.year_month, d.year, d.month, c.category_name;

-- COMMAND ----------
-- MAGIC %md ## agg_price_band_performance — grain: price_band × category

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_price_band_performance
COMMENT 'Price-band mix and discount behaviour. Grain: one row per (price_band, category).'
AS
SELECT
  f.price_band,
  c.category_name,
  COUNT(*)                                             AS listings,
  SUM(f.units_sold)                                    AS units_sold,
  ROUND(SUM(f.est_revenue), 2)                         AS est_revenue,
  ROUND(AVG(f.discount_percent), 1)                    AS avg_discount_percent,
  ROUND(SUM(f.rating_x_reviews) / NULLIF(SUM(f.review_count),0), 2) AS wtd_avg_rating,
  ROUND(AVG(f.sell_through_rate), 4)                   AS avg_sell_through_rate
FROM gold.fct_product_listing f
JOIN gold.dim_category c ON c.category_sk = f.category_sk
GROUP BY f.price_band, c.category_name;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## agg_payment_mode_performance — grain: one payment method
-- MAGIC Uses the bridge + `payment_weight` so listing measures are not multi-counted.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.agg_payment_mode_performance
COMMENT 'Reach and performance by payment method. Grain: one row per payment method.'
AS
SELECT
  pm.payment_mode,
  pm.payment_mode_group,
  pm.is_prepaid,
  COUNT(*)                                                       AS listings_accepting,
  ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM gold.fct_product_listing), 1) AS pct_catalog_coverage,
  ROUND(SUM(f.est_revenue * br.payment_weight), 2)               AS revenue_share_weighted,
  ROUND(SUM(f.units_sold  * br.payment_weight), 0)               AS units_share_weighted,
  ROUND(AVG(f.final_price), 2)                                   AS avg_selling_price
FROM gold.bridge_listing_payment br
JOIN gold.dim_payment_mode  pm ON pm.payment_mode_sk = br.payment_mode_sk
JOIN gold.fct_product_listing f ON f.product_sk      = br.product_sk
GROUP BY pm.payment_mode, pm.payment_mode_group, pm.is_prepaid;

-- COMMAND ----------

OPTIMIZE gold.fct_product_listing;

SELECT 'agg_kpi_overview' t, COUNT(*) n FROM gold.agg_kpi_overview UNION ALL
SELECT 'agg_category_performance', COUNT(*) FROM gold.agg_category_performance UNION ALL
SELECT 'agg_brand_category_performance', COUNT(*) FROM gold.agg_brand_category_performance UNION ALL
SELECT 'agg_seller_city_performance', COUNT(*) FROM gold.agg_seller_city_performance UNION ALL
SELECT 'agg_monthly_listing_trend', COUNT(*) FROM gold.agg_monthly_listing_trend UNION ALL
SELECT 'agg_price_band_performance', COUNT(*) FROM gold.agg_price_band_performance UNION ALL
SELECT 'agg_payment_mode_performance', COUNT(*) FROM gold.agg_payment_mode_performance
ORDER BY t;
