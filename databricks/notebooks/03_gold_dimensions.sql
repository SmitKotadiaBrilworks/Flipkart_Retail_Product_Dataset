-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold — Dimensions
-- MAGIC
-- MAGIC Builds the conformed dimensions of the star schema. All dimensions are **SCD Type 1**
-- MAGIC (overwrite) for this POC — the source is a single snapshot with no change history.
-- MAGIC Surrogate keys are generated deterministically so re-runs are stable and the fact
-- MAGIC can be rebuilt independently.
-- MAGIC
-- MAGIC | Dimension | Grain | Rows (≈) | SK strategy |
-- MAGIC |---|---|---|---|
-- MAGIC | `dim_date` | 1 calendar day | ~2,600 | `yyyymmdd` int |
-- MAGIC | `dim_category` | 1 category | 8 | hash |
-- MAGIC | `dim_brand` | 1 brand | 15 | hash |
-- MAGIC | `dim_seller` | 1 seller | 8 | hash |
-- MAGIC | `dim_location` | 1 seller city | 8 | hash |
-- MAGIC | `dim_product` | 1 product listing | 80,000 | hash of `product_id` |
-- MAGIC | `dim_payment_mode` | 1 payment method | 4 | hash |
-- MAGIC
-- MAGIC A `-1` "Unknown" member is added to every non-product dimension for safe fact joins.

-- COMMAND ----------

USE CATALOG flipkart_retail;

-- COMMAND ----------
-- MAGIC %md ## dim_date — grain: one calendar day (min listing_date → today)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_date
COMMENT 'Calendar dimension. Grain: one row per calendar day.'
AS
WITH bounds AS (
  SELECT date'2018-01-01' AS d0, current_date() AS d1
),
days AS (
  SELECT explode(sequence(d0, d1, interval 1 day)) AS date_key_dt FROM bounds
)
SELECT
  CAST(date_format(date_key_dt, 'yyyyMMdd') AS INT)            AS date_sk,
  date_key_dt                                                  AS date,
  year(date_key_dt)                                            AS year,
  quarter(date_key_dt)                                         AS quarter,
  month(date_key_dt)                                           AS month,
  date_format(date_key_dt, 'MMMM')                             AS month_name,
  date_format(date_key_dt, 'yyyy-MM')                          AS year_month,
  weekofyear(date_key_dt)                                      AS week_of_year,
  dayofmonth(date_key_dt)                                      AS day_of_month,
  dayofweek(date_key_dt)                                       AS day_of_week,
  date_format(date_key_dt, 'EEEE')                             AS day_name,
  CASE WHEN dayofweek(date_key_dt) IN (1,7) THEN true ELSE false END AS is_weekend,
  CASE WHEN month(date_key_dt) IN (10,11) THEN true ELSE false END   AS is_festive_season  -- Flipkart Big Billion Days window
FROM days
UNION ALL
SELECT -1, NULL, NULL, NULL, NULL, 'Unknown', 'Unknown', NULL, NULL, NULL, 'Unknown', false, false;

-- COMMAND ----------
-- MAGIC %md ## dim_category — grain: one product category

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_category
COMMENT 'Product category. Grain: one row per category.'
AS
SELECT
  xxhash64(category)                                           AS category_sk,
  category                                                     AS category_name,
  CASE category
    WHEN 'Mobiles'      THEN 'Technology'
    WHEN 'Electronics'  THEN 'Technology'
    WHEN 'Appliances'   THEN 'Home'
    WHEN 'Home & Kitchen' THEN 'Home'
    WHEN 'Fashion'      THEN 'Lifestyle'
    WHEN 'Beauty'       THEN 'Lifestyle'
    WHEN 'Sports'       THEN 'Leisure'
    WHEN 'Toys'         THEN 'Leisure'
    ELSE 'Other'
  END                                                          AS category_group,
  CASE WHEN category IN ('Mobiles','Electronics','Appliances') THEN true ELSE false END AS is_high_value_category
FROM (SELECT DISTINCT category FROM silver.product_listing)
UNION ALL SELECT -1, 'Unknown', 'Unknown', false;

-- COMMAND ----------
-- MAGIC %md ## dim_brand — grain: one brand

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_brand
COMMENT 'Brand. Grain: one row per brand.'
AS
SELECT
  xxhash64(brand)                                              AS brand_sk,
  brand                                                        AS brand_name,
  CASE
    WHEN brand IN ('Nike','Adidas','Puma','Reebok')            THEN 'Sportswear'
    WHEN brand IN ('Apple','Samsung','Redmi','Sony','Boat')    THEN 'Consumer Electronics'
    WHEN brand IN ('Dell','HP')                                THEN 'Computing'
    WHEN brand IN ('LG','Whirlpool','Philips','Prestige')      THEN 'Appliances'
    ELSE 'Other'
  END                                                          AS brand_segment,
  CASE WHEN brand IN ('Apple','Sony','Samsung') THEN 'Premium' ELSE 'Mainstream' END AS brand_tier
FROM (SELECT DISTINCT brand FROM silver.product_listing)
UNION ALL SELECT -1, 'Unknown', 'Unknown', 'Unknown';

-- COMMAND ----------
-- MAGIC %md ## dim_seller — grain: one marketplace seller

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_seller
COMMENT 'Marketplace seller / storefront. Grain: one row per seller.'
AS
SELECT
  xxhash64(seller)                                             AS seller_sk,
  seller                                                       AS seller_name
FROM (SELECT DISTINCT seller FROM silver.product_listing)
UNION ALL SELECT -1, 'Unknown';

-- COMMAND ----------
-- MAGIC %md ## dim_location — grain: one seller city

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_location
COMMENT 'Seller dispatch city. Grain: one row per city.'
AS
SELECT
  xxhash64(seller_city)                                        AS location_sk,
  seller_city                                                  AS city,
  CASE seller_city
    WHEN 'Delhi'     THEN 'North' WHEN 'Mumbai'    THEN 'West'
    WHEN 'Pune'      THEN 'West'  WHEN 'Ahmedabad' THEN 'West'
    WHEN 'Bengaluru' THEN 'South' WHEN 'Chennai'   THEN 'South'
    WHEN 'Hyderabad' THEN 'South' WHEN 'Kolkata'   THEN 'East'
    ELSE 'Unknown'
  END                                                          AS region,
  CASE WHEN seller_city IN ('Delhi','Mumbai','Bengaluru') THEN 'Metro' ELSE 'Tier-1' END AS city_tier
FROM (SELECT DISTINCT seller_city FROM silver.product_listing)
UNION ALL SELECT -1, 'Unknown', 'Unknown', 'Unknown';

-- COMMAND ----------
-- MAGIC %md ## dim_payment_mode — grain: one payment method

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_payment_mode
COMMENT 'Accepted payment method. Grain: one row per method.'
AS
SELECT
  xxhash64(mode)                                               AS payment_mode_sk,
  mode                                                         AS payment_mode,
  CASE mode
    WHEN 'COD'    THEN 'Cash'
    WHEN 'UPI'    THEN 'Instant Transfer'
    WHEN 'CARD'   THEN 'Card'
    WHEN 'Wallet' THEN 'Wallet'
    ELSE 'Other'
  END                                                          AS payment_mode_group,
  CASE WHEN mode = 'COD' THEN false ELSE true END              AS is_prepaid
FROM (SELECT DISTINCT explode(payment_modes_arr) AS mode FROM silver.product_listing)
UNION ALL SELECT -1, 'Unknown', 'Unknown', false;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## dim_product — grain: one product listing
-- MAGIC Holds the descriptive attributes of the listing that do not warrant their own table.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_product
COMMENT 'Product listing descriptive attributes. Grain: one row per product_id.'
AS
SELECT
  xxhash64(product_id)                                         AS product_sk,
  product_id                                                   AS product_id,      -- natural / business key
  product_name,
  color,
  size,
  size_is_applicable,
  weight_g,
  shipping_weight_g,
  warranty_months,
  CASE WHEN warranty_months = 0 THEN false ELSE true END       AS has_warranty,
  return_policy_days,
  is_returnable,
  price_band,
  rating_band,
  payment_modes                                               AS payment_modes_raw,
  listing_date,
  listing_year,
  listing_month
FROM silver.product_listing;

-- COMMAND ----------
-- MAGIC %md ## Row-count checks

-- COMMAND ----------

SELECT 'dim_date' t, COUNT(*) n FROM gold.dim_date UNION ALL
SELECT 'dim_category',  COUNT(*) FROM gold.dim_category UNION ALL
SELECT 'dim_brand',     COUNT(*) FROM gold.dim_brand UNION ALL
SELECT 'dim_seller',    COUNT(*) FROM gold.dim_seller UNION ALL
SELECT 'dim_location',  COUNT(*) FROM gold.dim_location UNION ALL
SELECT 'dim_payment_mode', COUNT(*) FROM gold.dim_payment_mode UNION ALL
SELECT 'dim_product',   COUNT(*) FROM gold.dim_product
ORDER BY t;
