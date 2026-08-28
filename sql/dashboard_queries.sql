-- ============================================================================
--  Flipkart Retail POC — Dashboard query library
--  Every query is annotated with: [PAGE] widget · GRAIN of the result set
--  Bind :param_* filters as Databricks SQL dashboard parameters (all optional).
-- ============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 1 · EXECUTIVE OVERVIEW
-- ─────────────────────────────────────────────────────────────────────────────

-- [P1] KPI tiles · GRAIN: 1 row (whole catalog)
SELECT * FROM flipkart_retail.gold.agg_kpi_overview;

-- [P1] Catalog growth (listings added per month, all categories) · GRAIN: month
SELECT year_month,
       SUM(listings_added)                                   AS listings_added,
       SUM(SUM(listings_added)) OVER (ORDER BY year_month)    AS cumulative_listings,
       ROUND(SUM(est_revenue), 0)                            AS est_revenue
FROM   flipkart_retail.gold.agg_monthly_listing_trend
GROUP  BY year_month
ORDER  BY year_month;

-- [P1] Revenue & listings mix by category · GRAIN: category
SELECT category_name, listings, units_sold, est_revenue, pct_of_total_revenue,
       wtd_avg_rating, avg_discount_percent
FROM   flipkart_retail.gold.agg_category_performance
ORDER  BY est_revenue DESC;

-- [P1] Revenue by region (map / bar) · GRAIN: region
SELECT region,
       SUM(listings)      AS listings,
       SUM(units_sold)    AS units_sold,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(AVG(avg_delivery_days), 1) AS avg_delivery_days
FROM   flipkart_retail.gold.agg_seller_city_performance
GROUP  BY region
ORDER  BY est_revenue DESC;

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 2 · CATEGORY ANALYTICS
-- ─────────────────────────────────────────────────────────────────────────────

-- [P2] Category scorecard table · GRAIN: category
SELECT * FROM flipkart_retail.gold.agg_category_performance ORDER BY est_revenue DESC;

-- [P2] Selling-price distribution by category (box-plot source) · GRAIN: listing
SELECT c.category_name, f.final_price, f.discount_percent, f.rating
FROM   flipkart_retail.gold.fct_product_listing f
JOIN   flipkart_retail.gold.dim_category c ON c.category_sk = f.category_sk
WHERE  (:param_category IS NULL OR c.category_name = :param_category);

-- [P2] Price band × category heat-map (listing counts) · GRAIN: price_band × category
SELECT price_band, category_name, listings, units_sold, est_revenue
FROM   flipkart_retail.gold.agg_price_band_performance
ORDER  BY price_band, category_name;

-- [P2] Rating vs discount by category · GRAIN: category
SELECT category_name, wtd_avg_rating, avg_discount_percent, avg_product_score, sell_through_rate
FROM   flipkart_retail.gold.agg_category_performance;

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 3 · BRAND PERFORMANCE
-- ─────────────────────────────────────────────────────────────────────────────

-- [P3] Brand leaderboard (rolled to brand) · GRAIN: brand
SELECT brand_name, brand_segment, brand_tier,
       SUM(listings)   AS listings,
       SUM(units_sold) AS units_sold,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(SUM(est_revenue) / NULLIF(SUM(listings), 0), 0) AS revenue_per_listing,
       ROUND(SUM(wtd_avg_rating * listings) / NULLIF(SUM(listings), 0), 2) AS wtd_avg_rating
FROM   flipkart_retail.gold.agg_brand_category_performance
GROUP  BY brand_name, brand_segment, brand_tier
ORDER  BY est_revenue DESC;

-- [P3] Brand × category revenue matrix · GRAIN: brand × category
SELECT brand_name, category_name, est_revenue, units_sold, revenue_rank_in_category
FROM   flipkart_retail.gold.agg_brand_category_performance
WHERE  (:param_category IS NULL OR category_name = :param_category)
ORDER  BY brand_name, category_name;

-- [P3] #1 brand in each category · GRAIN: category
SELECT category_name, brand_name AS top_brand, est_revenue, units_sold, wtd_avg_rating
FROM   flipkart_retail.gold.agg_brand_category_performance
WHERE  revenue_rank_in_category = 1
ORDER  BY est_revenue DESC;

-- [P3] Premium vs Mainstream split · GRAIN: brand_tier
SELECT brand_tier,
       SUM(listings) AS listings,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(AVG(avg_selling_price), 0) AS avg_selling_price,
       ROUND(SUM(wtd_avg_rating * listings) / NULLIF(SUM(listings),0), 2) AS wtd_avg_rating
FROM   flipkart_retail.gold.agg_brand_category_performance
GROUP  BY brand_tier;

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 4 · SELLER & GEOGRAPHY
-- ─────────────────────────────────────────────────────────────────────────────

-- [P4] Seller leaderboard · GRAIN: seller
SELECT seller_name,
       SUM(listings)   AS listings,
       SUM(units_sold) AS units_sold,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(AVG(avg_seller_rating), 2) AS avg_seller_rating,
       ROUND(AVG(avg_delivery_days), 1) AS avg_delivery_days,
       ROUND(AVG(sell_through_rate), 4) AS sell_through_rate
FROM   flipkart_retail.gold.agg_seller_city_performance
GROUP  BY seller_name
ORDER  BY est_revenue DESC;

-- [P4] Seller × city revenue matrix · GRAIN: seller × city
SELECT seller_name, city, region, listings, units_sold, est_revenue,
       avg_seller_rating, avg_delivery_days
FROM   flipkart_retail.gold.agg_seller_city_performance
ORDER  BY seller_name, city;

-- [P4] City scorecard · GRAIN: city
SELECT city, region, city_tier,
       SUM(listings)   AS listings,
       SUM(units_sold) AS units_sold,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(AVG(avg_delivery_days), 1) AS avg_delivery_days,
       ROUND(AVG(wtd_avg_product_rating), 2) AS avg_product_rating
FROM   flipkart_retail.gold.agg_seller_city_performance
GROUP  BY city, region, city_tier
ORDER  BY est_revenue DESC;

-- [P4] Delivery SLA distribution · GRAIN: delivery_days bucket
SELECT delivery_days,
       COUNT(*)                AS listings,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_listings
FROM   flipkart_retail.gold.fct_product_listing
GROUP  BY delivery_days
ORDER  BY delivery_days;

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 5 · PRICING & DISCOUNT
-- ─────────────────────────────────────────────────────────────────────────────

-- [P5] Discount depth vs units sold (elasticity scatter) · GRAIN: discount bucket
SELECT discount_percent,
       COUNT(*)                     AS listings,
       ROUND(AVG(units_sold), 0)    AS avg_units_sold,
       ROUND(AVG(final_price), 0)   AS avg_selling_price,
       ROUND(SUM(rating_x_reviews) / NULLIF(SUM(review_count),0), 2) AS wtd_avg_rating,
       ROUND(AVG(sell_through_rate), 4) AS avg_sell_through
FROM   flipkart_retail.gold.fct_product_listing
GROUP  BY discount_percent
ORDER  BY discount_percent;

-- [P5] Price-band mix · GRAIN: price_band
SELECT price_band,
       SUM(listings)   AS listings,
       SUM(units_sold) AS units_sold,
       ROUND(SUM(est_revenue), 0) AS est_revenue,
       ROUND(AVG(avg_discount_percent), 1) AS avg_discount_percent,
       ROUND(SUM(wtd_avg_rating * listings) / NULLIF(SUM(listings),0), 2) AS wtd_avg_rating
FROM   flipkart_retail.gold.agg_price_band_performance
GROUP  BY price_band
ORDER  BY price_band;

-- [P5] List price vs selling price vs rating (bubble) · GRAIN: listing (sampled)
SELECT c.category_name, f.price, f.final_price, f.discount_amount, f.rating, f.units_sold
FROM   flipkart_retail.gold.fct_product_listing f
JOIN   flipkart_retail.gold.dim_category c ON c.category_sk = f.category_sk
WHERE  f.product_sk % 20 = 0            -- 5% sample for scatter perf
  AND  (:param_category IS NULL OR c.category_name = :param_category);

-- [P5] Total discount given by category · GRAIN: category
SELECT c.category_name,
       ROUND(SUM(f.discount_amount * f.units_sold), 0) AS total_discount_given,
       ROUND(SUM(f.est_list_revenue), 0)               AS gross_list_revenue,
       ROUND(SUM(f.est_revenue), 0)                    AS net_revenue,
       ROUND(100.0 * SUM(f.discount_amount * f.units_sold)
             / NULLIF(SUM(f.est_list_revenue), 0), 1)  AS discount_pct_of_gross
FROM   flipkart_retail.gold.fct_product_listing f
JOIN   flipkart_retail.gold.dim_category c ON c.category_sk = f.category_sk
GROUP  BY c.category_name
ORDER  BY total_discount_given DESC;

-- ─────────────────────────────────────────────────────────────────────────────
-- PAGE 6 · INVENTORY, FULFILMENT & CATALOG QUALITY
-- ─────────────────────────────────────────────────────────────────────────────

-- [P6] Sell-through vs stock position by category · GRAIN: category
SELECT category_name, stock_on_hand, units_sold, sell_through_rate, avg_delivery_days
FROM   flipkart_retail.gold.agg_category_performance
ORDER  BY sell_through_rate DESC;

-- [P6] Stock-out & overstock risk buckets · GRAIN: stock bucket
SELECT CASE
         WHEN stock_available = 0                 THEN '0 · Stock-out'
         WHEN stock_available < 50                THEN '1 · Low (<50)'
         WHEN stock_available < 250               THEN '2 · Healthy (50–250)'
         WHEN stock_available < 600               THEN '3 · High (250–600)'
         ELSE '4 · Overstock (600+)'
       END                          AS stock_bucket,
       COUNT(*)                     AS listings,
       SUM(units_sold)              AS units_sold,
       ROUND(AVG(sell_through_rate), 4) AS avg_sell_through
FROM   flipkart_retail.gold.fct_product_listing
GROUP  BY 1 ORDER BY 1;

-- [P6] Payment-method reach & weighted revenue · GRAIN: payment method
SELECT * FROM flipkart_retail.gold.agg_payment_mode_performance ORDER BY revenue_share_weighted DESC;

-- [P6] Catalog quality KPIs · GRAIN: category
SELECT c.category_name,
       ROUND(100.0 * AVG(CASE WHEN f.is_returnable THEN 1 ELSE 0 END), 1) AS pct_returnable,
       ROUND(100.0 * AVG(CASE WHEN f.warranty_months > 0 THEN 1 ELSE 0 END), 1) AS pct_with_warranty,
       ROUND(AVG(f.return_policy_days), 1)  AS avg_return_window_days,
       ROUND(AVG(f.product_score), 1)       AS avg_product_score,
       ROUND(100.0 * AVG(CASE WHEN f.review_count = 0 THEN 1 ELSE 0 END), 2) AS pct_no_reviews
FROM   flipkart_retail.gold.fct_product_listing f
JOIN   flipkart_retail.gold.dim_category c ON c.category_sk = f.category_sk
GROUP  BY c.category_name
ORDER  BY avg_product_score DESC;

-- [P6] Data-quality gate status · GRAIN: check
SELECT check_name, layer, blocking, passed, detail, run_at
FROM   flipkart_retail.gold.dq_check_results
ORDER  BY passed, layer, check_name;

-- ─────────────────────────────────────────────────────────────────────────────
-- SHARED · detail drill-through (bind from any chart click) · GRAIN: listing
-- ─────────────────────────────────────────────────────────────────────────────
SELECT p.product_id, p.product_name, c.category_name, b.brand_name, s.seller_name,
       l.city, l.region, f.price, f.final_price, f.discount_percent, f.rating,
       f.review_count, f.units_sold, f.stock_available, f.sell_through_rate,
       f.delivery_days, f.product_score, p.is_returnable, p.warranty_months,
       p.listing_date
FROM   flipkart_retail.gold.fct_product_listing f
JOIN   flipkart_retail.gold.dim_product  p ON p.product_sk  = f.product_sk
JOIN   flipkart_retail.gold.dim_category c ON c.category_sk = f.category_sk
JOIN   flipkart_retail.gold.dim_brand    b ON b.brand_sk    = f.brand_sk
JOIN   flipkart_retail.gold.dim_seller   s ON s.seller_sk   = f.seller_sk
JOIN   flipkart_retail.gold.dim_location l ON l.location_sk = f.location_sk
WHERE  (:param_category IS NULL OR c.category_name = :param_category)
  AND  (:param_brand    IS NULL OR b.brand_name    = :param_brand)
  AND  (:param_city     IS NULL OR l.city          = :param_city)
ORDER  BY f.est_revenue DESC
LIMIT  1000;
