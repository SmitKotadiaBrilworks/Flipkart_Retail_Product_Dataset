# Dashboard Specification — Flipkart Retail POC

Complete spec for the Lakeview dashboard
(`databricks/dashboards/flipkart_retail_dashboard.lvdash.json`). Every widget lists its
**grain**, chart type, the aggregate/fact it reads, and the query (see
[`sql/dashboard_queries.sql`](../sql/dashboard_queries.sql) for runnable SQL).

The JSON ships **pages 1–3 built**. Pages 4–6 below are fully specified — add them in the
Lakeview editor using the same datasets, or extend the JSON.

---

## Design principles

1. **Serve from `agg_*` tables, not the fact**, except deliberate listing-level drill /
   scatter widgets (which sample with `product_sk % N = 0` for render performance).
2. **Never `SUM` a non-additive measure.** Weighted means use the fact helper columns
   (`rating_x_reviews`, `finalprice_x_units`). Ratios are recomputed at the widget's grain.
3. **Every widget states the grain of one row of its result set** — printed in the widget
   subtitle so consumers cannot misread a chart.
4. **Money is labelled "Est." (`est_revenue`)** — it is `final_price × units_sold` on
   synthetic data, a GMV *proxy*, not booked revenue.
5. **One filter bar per page**, bound to `dim_*` attributes, not fact columns:
   `Category`, `Brand`, `Region/City`, `Listing year`, `Price band`, `Brand tier`.
   All filters are optional (`:param IS NULL OR ...`).

## Global parameters / filters

| Parameter | Source column | Widget | Default |
|---|---|---|---|
| `param_category` | `dim_category.category_name` | single-select dropdown | All |
| `param_brand` | `dim_brand.brand_name` | multi-select | All |
| `param_region` | `dim_location.region` | dropdown | All |
| `param_city` | `dim_location.city` | dropdown (cascades from region) | All |
| `param_listing_year` | `dim_date.year` | dropdown | All |
| `param_price_band` | `dim_product.price_band` | dropdown | All |

---

## PAGE 1 · Executive Overview

**Purpose:** one screen — how big is the catalogue, is it growing, where does value sit.

| # | Widget | Type | Grain of one row | Reads | Key expression |
|---|---|---|---|---|---|
| 1.1 | Total Listings | Counter | whole catalogue | `agg_kpi_overview` | `total_listings` |
| 1.2 | Est. Revenue (₹) | Counter (compact) | whole catalogue | `agg_kpi_overview` | `total_est_revenue` |
| 1.3 | Units Sold | Counter (compact) | whole catalogue | `agg_kpi_overview` | `total_units_sold` |
| 1.4 | Wtd Avg Rating | Counter | whole catalogue | `agg_kpi_overview` | `wtd_avg_rating` (review-weighted) |
| 1.5 | Avg Discount % | Counter | whole catalogue | `agg_kpi_overview` | `avg_discount_percent` |
| 1.6 | Sell-through Rate | Counter | whole catalogue | `agg_kpi_overview` | `overall_sell_through_rate` |
| 1.7 | Catalogue growth by category | Stacked area | listing **month × category** | `agg_monthly_listing_trend` | X `year_month` · Y `SUM(listings_added)` · color `category_name` |
| 1.8 | Revenue mix by category | Pie / donut | category | `agg_category_performance` | angle `SUM(est_revenue)` · color `category_name` |
| 1.9 | Category scorecard | Table | category | `agg_category_performance` | listings, units_sold, est_revenue, % of revenue, wtd_avg_rating, avg_discount_percent, sell_through_rate |
| 1.10 | Revenue by region | Bar | region | `agg_seller_city_performance` rolled to `region` | X `region` · Y `SUM(est_revenue)` |

**Secondary metrics to expose in 1.9 tooltip:** `avg_selling_price`, `avg_product_score`,
`avg_delivery_days`, `pct_returnable`.

---

## PAGE 2 · Category Analytics

**Purpose:** within-category economics — price spread, discount depth, quality.

| # | Widget | Type | Grain | Reads | Notes |
|---|---|---|---|---|---|
| 2.1 | Category scorecard (full) | Table | category | `agg_category_performance` | all columns, conditional-format `sell_through_rate` |
| 2.2 | Selling-price distribution by category | Box plot | **listing** | `fct_product_listing` ⋈ `dim_category` | Y `final_price` grouped by `category_name`; respects `param_category` |
| 2.3 | Price band × category | Heat-map | price_band × category | `agg_price_band_performance` | X `category_name` · Y `price_band` · color `SUM(listings)` |
| 2.4 | Wtd rating vs avg discount | Scatter | category | `agg_category_performance` | X `avg_discount_percent` · Y `wtd_avg_rating` · size `est_revenue` · label `category_name` |
| 2.5 | Avg product score by category | Bar | category | `agg_category_performance` | sorted desc; reference line at overall avg (50.7) |
| 2.6 | Units sold vs stock on hand | Grouped bar | category | `agg_category_performance` | dual series `units_sold`, `stock_on_hand` |

**Analytical question 2.4 answers:** do deeper discounts correlate with better or worse
ratings across categories? (On synthetic data expect ~no correlation — a good "null result"
teaching point.)

---

## PAGE 3 · Brand Performance

**Purpose:** brand league table and where each brand wins.

| # | Widget | Type | Grain | Reads | Notes |
|---|---|---|---|---|---|
| 3.1 | Brand revenue leaderboard | Horizontal bar | brand | `agg_brand_category_performance` → `GROUP BY brand_name` | Y `brand_name` · X `SUM(est_revenue)` |
| 3.2 | Brand × category revenue matrix | Heat-map | brand × category | `agg_brand_category_performance` | X `category_name` · Y `brand_name` · color `est_revenue` |
| 3.3 | #1 brand per category | Table | category | `agg_brand_category_performance WHERE revenue_rank_in_category = 1` | top_brand, est_revenue, units_sold, wtd_avg_rating |
| 3.4 | Premium vs Mainstream | Grouped bar / KPI pair | brand_tier | `agg_brand_category_performance` → `GROUP BY brand_tier` | listings, est_revenue, avg_selling_price, wtd_avg_rating |
| 3.5 | Revenue per listing by brand | Bar | brand | `agg_brand_category_performance` | `SUM(est_revenue)/SUM(listings)` — normalises catalogue size |
| 3.6 | Brand segment mix | Stacked bar | brand_segment × category | `agg_brand_category_performance` | share of listings; caveat note re: synthetic independence |

---

## PAGE 4 · Seller & Geography  *(spec — build in editor)*

**Purpose:** marketplace-ops view — seller quality, city fulfilment.

| # | Widget | Type | Grain | Reads | Notes |
|---|---|---|---|---|---|
| 4.1 | Seller leaderboard | Table | seller | `agg_seller_city_performance` → `GROUP BY seller_name` | listings, units_sold, est_revenue, avg_seller_rating, avg_delivery_days, sell_through_rate |
| 4.2 | Seller × city revenue | Heat-map | seller × city | `agg_seller_city_performance` | X `city` · Y `seller_name` · color `est_revenue` |
| 4.3 | City scorecard | Table / filled map | city | `agg_seller_city_performance` → `GROUP BY city, region, city_tier` | est_revenue, units_sold, avg_delivery_days, avg_product_rating |
| 4.4 | Avg delivery days by region | Bar | region | `agg_seller_city_performance` → `GROUP BY region` | reference line at overall avg (6.0) |
| 4.5 | Delivery SLA distribution | Histogram | delivery_days bucket (1–11) | `fct_product_listing` | X `delivery_days` · Y `COUNT(*)`; cumulative % line |
| 4.6 | Seller rating vs sell-through | Scatter | seller × city | `agg_seller_city_performance` | X `avg_seller_rating` · Y `sell_through_rate` · size `listings` |

---

## PAGE 5 · Pricing & Discount  *(spec — build in editor)*

**Purpose:** pricing/promo economics.

| # | Widget | Type | Grain | Reads | Notes |
|---|---|---|---|---|---|
| 5.1 | Discount depth vs avg units sold | Line + bar combo | discount % (0–50, 8 points) | `fct_product_listing` → `GROUP BY discount_percent` | line `AVG(units_sold)`, bar `COUNT(*)` |
| 5.2 | Discount depth vs wtd rating | Line | discount % | `fct_product_listing` | `SUM(rating_x_reviews)/SUM(review_count)` per bucket |
| 5.3 | Revenue by price band | Bar | price_band | `agg_price_band_performance` → `GROUP BY price_band` | ordered by band |
| 5.4 | Price-band mix by category | 100 % stacked bar | price_band × category | `agg_price_band_performance` | share of listings |
| 5.5 | List vs selling price vs rating | Bubble scatter | **listing (5 % sample)** | `fct_product_listing` `WHERE product_sk % 20 = 0` | X `price` · Y `final_price` · size `units_sold` · color `rating_band` |
| 5.6 | Discount cost by category | Table | category | `fct_product_listing` ⋈ `dim_category` | `SUM(discount_amount*units_sold)`, `discount_pct_of_gross` |
| 5.7 | Avg selling price by brand tier & category | Matrix | brand_tier × category | `agg_brand_category_performance` | `AVG(avg_selling_price)` |

---

## PAGE 6 · Inventory, Fulfilment & Catalog Quality  *(spec — build in editor)*

**Purpose:** operational health + data-quality transparency.

| # | Widget | Type | Grain | Reads | Notes |
|---|---|---|---|---|---|
| 6.1 | Sell-through vs stock position | Scatter / bar | category | `agg_category_performance` | X `stock_on_hand` · Y `sell_through_rate` |
| 6.2 | Stock risk buckets | Bar | stock bucket (Stock-out / Low / Healthy / High / Overstock) | `fct_product_listing` | `COUNT(*)` + `AVG(sell_through_rate)` per bucket |
| 6.3 | Payment-method reach | Table + bar | payment method | `agg_payment_mode_performance` | `pct_catalog_coverage`, `revenue_share_weighted` (bridge-weighted) |
| 6.4 | Returnable & warranty coverage | Grouped bar | category | `fct_product_listing` ⋈ `dim_category` | `pct_returnable`, `pct_with_warranty` |
| 6.5 | Product score distribution | Histogram | listing (score buckets of 10) | `fct_product_listing` | X `product_score` bucket · Y `COUNT(*)` |
| 6.6 | Review coverage | Counter + bar | category | `fct_product_listing` | `pct_no_reviews` (`review_count = 0`) |
| 6.7 | Data-quality gate | Table (status) | one DQ check | `dq_check_results` | green/red on `passed`; surfaces `detail` |
| 6.8 | Rows by layer | Funnel / bar | pipeline layer | `dq_check_results` / direct counts | bronze → silver good → fact |

---

## Drill-through (all pages)

A hidden **detail table** widget bound to the shared drill query (bottom of
`sql/dashboard_queries.sql`), grain = **one listing**, filtered by `param_category`,
`param_brand`, `param_city`, `LIMIT 1000`, ordered by `est_revenue DESC`. Wire chart
click-events (Lakeview cross-filtering) to set the params.

## Performance notes

| Concern | Mitigation |
|---|---|
| Scatter widgets over 80k points | `product_sk % 20 = 0` sampling (5 %) in the query |
| Repeated full-fact scans | all headline widgets read `agg_*` (≤ 520 rows) |
| Warehouse size | 2X-Small SQL warehouse is sufficient; enable result cache |
| Refresh | dashboard scheduled refresh 06:00 IST, after the 02:00 job |
| Cold start | `OPTIMIZE gold.fct_product_listing` runs at end of `05_gold_aggregates.sql` |

## How to import

```bash
databricks lakeview create \
  --display-name "Flipkart Retail POC" \
  --serialized-dashboard "$(cat databricks/dashboards/flipkart_retail_dashboard.lvdash.json)" \
  --warehouse-id <your_sql_warehouse_id>
```
or **Workspace → Dashboards → ⋮ → Import dashboard from file** and pick the `.lvdash.json`,
then set the warehouse and **Publish**.
