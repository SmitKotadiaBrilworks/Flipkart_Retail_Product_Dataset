-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold — Fact + Payment Bridge
-- MAGIC
-- MAGIC ## `gold.fct_product_listing`
-- MAGIC **Grain:** exactly **one row per product listing** (`product_id`) — a *listing snapshot*
-- MAGIC fact. 80,000 rows. This is a **factless-ish / snapshot fact**: it records the state of
-- MAGIC each listing at extract time, not individual transactions.
-- MAGIC
-- MAGIC ### Measure additivity (critical for the dashboard)
-- MAGIC | Measure | Type | Safe to SUM? | Notes |
-- MAGIC |---|---|---|---|
-- MAGIC | `units_sold`, `review_count`, `stock_available` | additive | ✅ across every dim | lifetime counters |
-- MAGIC | `est_revenue`, `est_list_revenue`, `discount_amount` | additive | ✅ | derived money amounts |
-- MAGIC | `price`, `final_price` | non-additive | ❌ SUM · ✅ AVG/MIN/MAX | per-unit price |
-- MAGIC | `discount_percent`, `rating`, `seller_rating`, `product_score` | non-additive | ❌ SUM · use AVG (ideally weighted) | rates / scores |
-- MAGIC | `delivery_days`, `warranty_months`, `return_policy_days` | non-additive | ❌ SUM · ✅ AVG | durations |
-- MAGIC | `sell_through_rate` | non-additive | ❌ | recompute from SUM(units_sold)/SUM(units_sold+stock) at the target grain |
-- MAGIC
-- MAGIC > **Weighted averages**: `rating` should be weighted by `review_count`,
-- MAGIC > `final_price` by `units_sold`. Helper columns `rating_x_reviews` and
-- MAGIC > `finalprice_x_units` are materialised so the dashboard can do
-- MAGIC > `SUM(rating_x_reviews)/SUM(review_count)`.
-- MAGIC
-- MAGIC ## `gold.bridge_listing_payment`
-- MAGIC **Grain:** one row per (`product_sk`, `payment_mode_sk`). ~180,000 rows.
-- MAGIC Resolves the many-to-many between a listing and its accepted payment methods.
-- MAGIC Use `payment_weight` (= 1 / #methods on the listing) to avoid double-counting
-- MAGIC listing measures when slicing by payment method.

-- COMMAND ----------

USE CATALOG flipkart_retail;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.fct_product_listing
COMMENT 'Product-listing snapshot fact. Grain: one row per product_id (80k).'
CLUSTER BY (category_sk, brand_sk, listing_date_sk)
AS
SELECT
  -- ---------- surrogate + degenerate keys ----------
  xxhash64(s.product_id)                               AS product_sk,
  s.product_id                                         AS product_id,          -- degenerate dimension
  COALESCE(dc.category_sk, -1)                         AS category_sk,
  COALESCE(db.brand_sk, -1)                            AS brand_sk,
  COALESCE(ds.seller_sk, -1)                           AS seller_sk,
  COALESCE(dl.location_sk, -1)                         AS location_sk,
  COALESCE(CAST(date_format(s.listing_date,'yyyyMMdd') AS INT), -1) AS listing_date_sk,

  -- ---------- additive measures ----------
  s.units_sold,
  s.review_count,
  s.stock_available,
  s.est_revenue,
  s.est_list_revenue,
  s.discount_amount,
  (s.units_sold + s.stock_available)                   AS total_inventory_position,
  1                                                    AS listing_count,        -- for easy COUNT via SUM

  -- ---------- non-additive measures ----------
  s.price,
  s.final_price,
  s.discount_percent,
  s.rating,
  s.seller_rating,
  s.product_score,
  s.delivery_days,
  s.weight_g,
  s.shipping_weight_g,
  s.warranty_months,
  s.return_policy_days,
  s.sell_through_rate,

  -- ---------- pre-weighted helpers for correct roll-ups ----------
  (s.rating      * s.review_count)                     AS rating_x_reviews,
  (s.final_price * s.units_sold)                       AS finalprice_x_units,
  (s.seller_rating * 1)                                AS seller_rating_x_1,

  -- ---------- flags / low-cardinality attrs (also in dims; kept for fast filters) ----------
  s.is_returnable,
  s.size_is_applicable,
  s.final_price_matches_calc,
  s.price_band,
  s.rating_band,
  s.discount_bucket,

  -- ---------- lineage ----------
  current_timestamp()                                  AS _gold_loaded_at
FROM silver.product_listing s
LEFT JOIN gold.dim_category dc ON dc.category_name = s.category
LEFT JOIN gold.dim_brand    db ON db.brand_name    = s.brand
LEFT JOIN gold.dim_seller   ds ON ds.seller_name   = s.seller
LEFT JOIN gold.dim_location  dl ON dl.city          = s.seller_city;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.bridge_listing_payment
COMMENT 'Listing <-> payment method bridge. Grain: one row per (product_sk, payment_mode_sk).'
AS
WITH exploded AS (
  SELECT
    xxhash64(product_id)                       AS product_sk,
    product_id,
    trim(mode)                                 AS payment_mode,
    size(payment_modes_arr)                    AS n_modes
  FROM silver.product_listing
  LATERAL VIEW explode(payment_modes_arr) t AS mode
)
SELECT
  e.product_sk,
  COALESCE(pm.payment_mode_sk, -1)             AS payment_mode_sk,
  e.product_id,
  e.payment_mode,
  CAST(1.0 / e.n_modes AS decimal(6,4))        AS payment_weight
FROM exploded e
LEFT JOIN gold.dim_payment_mode pm ON pm.payment_mode = e.payment_mode;

-- COMMAND ----------
-- MAGIC %md ## Referential-integrity & grain checks

-- COMMAND ----------

SELECT
  (SELECT COUNT(*) FROM gold.fct_product_listing)                              AS fact_rows,
  (SELECT COUNT(DISTINCT product_sk) FROM gold.fct_product_listing)            AS distinct_product_sk,   -- must equal fact_rows
  (SELECT COUNT(*) FROM gold.fct_product_listing WHERE category_sk = -1)       AS orphan_category,
  (SELECT COUNT(*) FROM gold.fct_product_listing WHERE brand_sk    = -1)       AS orphan_brand,
  (SELECT COUNT(*) FROM gold.fct_product_listing WHERE seller_sk   = -1)       AS orphan_seller,
  (SELECT COUNT(*) FROM gold.fct_product_listing WHERE location_sk = -1)       AS orphan_location,
  (SELECT COUNT(*) FROM gold.fct_product_listing f
     LEFT JOIN gold.dim_date d ON d.date_sk = f.listing_date_sk
     WHERE d.date_sk IS NULL)                                                  AS orphan_date,
  (SELECT COUNT(*) FROM gold.bridge_listing_payment)                          AS bridge_rows;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## (Optional) primary / foreign key constraints — informational in Delta, used by BI tools
-- MAGIC
-- MAGIC A Delta/Unity Catalog `PRIMARY KEY` requires its columns to be `NOT NULL`. Columns created
-- MAGIC by `CREATE TABLE ... AS SELECT` are nullable by default, so we tighten the surrogate keys
-- MAGIC first. The keys are `xxhash64(...)` values or the `-1` Unknown member — never null — so
-- MAGIC `SET NOT NULL` validates cleanly.

-- COMMAND ----------

ALTER TABLE gold.dim_category     ALTER COLUMN category_sk     SET NOT NULL;
ALTER TABLE gold.dim_brand        ALTER COLUMN brand_sk        SET NOT NULL;
ALTER TABLE gold.dim_seller       ALTER COLUMN seller_sk       SET NOT NULL;
ALTER TABLE gold.dim_location     ALTER COLUMN location_sk     SET NOT NULL;
ALTER TABLE gold.dim_date         ALTER COLUMN date_sk         SET NOT NULL;
ALTER TABLE gold.dim_product      ALTER COLUMN product_sk      SET NOT NULL;
ALTER TABLE gold.dim_payment_mode ALTER COLUMN payment_mode_sk SET NOT NULL;

-- COMMAND ----------

ALTER TABLE gold.dim_category     ADD CONSTRAINT pk_dim_category     PRIMARY KEY (category_sk);
ALTER TABLE gold.dim_brand        ADD CONSTRAINT pk_dim_brand        PRIMARY KEY (brand_sk);
ALTER TABLE gold.dim_seller       ADD CONSTRAINT pk_dim_seller       PRIMARY KEY (seller_sk);
ALTER TABLE gold.dim_location     ADD CONSTRAINT pk_dim_location     PRIMARY KEY (location_sk);
ALTER TABLE gold.dim_date         ADD CONSTRAINT pk_dim_date         PRIMARY KEY (date_sk);
ALTER TABLE gold.dim_product      ADD CONSTRAINT pk_dim_product      PRIMARY KEY (product_sk);
ALTER TABLE gold.dim_payment_mode ADD CONSTRAINT pk_dim_payment_mode PRIMARY KEY (payment_mode_sk);

ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_category FOREIGN KEY (category_sk)      REFERENCES gold.dim_category(category_sk)      NOT ENFORCED RELY;
ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_brand    FOREIGN KEY (brand_sk)         REFERENCES gold.dim_brand(brand_sk)            NOT ENFORCED RELY;
ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_seller   FOREIGN KEY (seller_sk)        REFERENCES gold.dim_seller(seller_sk)          NOT ENFORCED RELY;
ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_location FOREIGN KEY (location_sk)      REFERENCES gold.dim_location(location_sk)      NOT ENFORCED RELY;
ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_date     FOREIGN KEY (listing_date_sk)  REFERENCES gold.dim_date(date_sk)              NOT ENFORCED RELY;
ALTER TABLE gold.fct_product_listing ADD CONSTRAINT fk_fct_product  FOREIGN KEY (product_sk)       REFERENCES gold.dim_product(product_sk)        NOT ENFORCED RELY;
