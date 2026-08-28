# Data Model — Grain, Star Schema & Business Rules

Deep reference for the dimensional model. Companion to the diagram
[`flipkart_retail_model.drawio`](flipkart_retail_model.drawio) and the build notebooks
`03_gold_dimensions.sql` / `04_gold_fact.sql` / `05_gold_aggregates.sql`.

---

## 1. Grain — the single most important decision

> **Grain statement:** *One row in `fct_product_listing` represents one product listing
> (`product_id`) as observed in the source extract.*

### 1.1 How the grain was determined

| Evidence | Finding | Implication |
|---|---|---|
| `COUNT(*) = COUNT(DISTINCT product_id) = 80,000` | `product_id` is a true natural key | grain candidate = `product_id` |
| No `order_id`, `customer_id`, `transaction_date`, `quantity` per event | there is **no transactional event** in the data | cannot be a *transaction* fact |
| `units_sold`, `review_count` are **lifetime cumulative counters** on the listing | measures are "to-date" snapshots | fact is a **periodic / accumulating snapshot**, taken once |
| `listing_date` is the only date; it's an *attribute of the listing*, not of a measurement event | single, static point in time | `dim_date` role = *listing date*, not *snapshot date* |
| `seller_rating` has 201 distinct values for 8 sellers | it is captured *per listing*, not per seller | stays in the **fact** as a measure, not in `dim_seller` |
| `payment_modes` is a 1-to-many list | violates atomic grain if left in the fact | exploded into `bridge_listing_payment` |

### 1.2 What this grain supports and what it does not

| Supported | Not supported (and why) |
|---|---|
| Catalogue composition (mix by category / brand / seller / city / price band) | Order-level basket analysis — **no baskets exist** |
| Listing-level KPIs: rating, discount, delivery promise, sell-through | True time-series of sales — only one snapshot, `units_sold` is cumulative |
| Estimated GMV via `final_price × units_sold` (a *proxy*, labelled "est_") | Customer segmentation / RFM — no customer entity |
| Price / discount elasticity *across listings* | Causal elasticity *over time* for one product |
| Inventory position & stock-out risk at snapshot time | Inventory movement / turns — needs ≥ 2 snapshots |

> **If future extracts arrive** (e.g. daily), add a `snapshot_date_sk` to the fact and the
> grain becomes *one listing per snapshot day* — an accumulating snapshot. The current
> pipeline is written so only `04_gold_fact.sql` changes.

### 1.3 Grain of every table

| Table | Grain (one row = …) | Key | Row count |
|---|---|---|---|
| `bronze.product_listing_raw` | one source CSV record | — | 80,000 |
| `silver.product_listing` | one product listing | `product_id` | 80,000 |
| `silver.product_listing_rejects` | one rejected source row | `product_id` | 0 (clean source) |
| `gold.fct_product_listing` | one product listing | `product_sk` | 80,000 |
| `gold.dim_product` | one product listing | `product_sk` | 80,000 |
| `gold.bridge_listing_payment` | one (listing, payment method) pair | `product_sk`+`payment_mode_sk` | ~180,000 |
| `gold.dim_category` | one category | `category_sk` | 9 |
| `gold.dim_brand` | one brand | `brand_sk` | 16 |
| `gold.dim_seller` | one seller | `seller_sk` | 9 |
| `gold.dim_location` | one seller city | `location_sk` | 9 |
| `gold.dim_payment_mode` | one payment method | `payment_mode_sk` | 5 |
| `gold.dim_date` | one calendar day | `date_sk` | ~2,600 |
| `gold.agg_kpi_overview` | the entire catalogue | — | 1 |
| `gold.agg_category_performance` | one category | `category_name` | 8 |
| `gold.agg_brand_category_performance` | one (brand, category) | `brand_name`+`category_name` | ~120 |
| `gold.agg_seller_city_performance` | one (seller, city) | `seller_name`+`city` | 64 |
| `gold.agg_monthly_listing_trend` | one (listing month, category) | `year_month`+`category_name` | ~520 |
| `gold.agg_price_band_performance` | one (price band, category) | `price_band`+`category_name` | ~48 |
| `gold.agg_payment_mode_performance` | one payment method | `payment_mode` | 4 |
| `gold.dq_check_results` | one data-quality check run | `check_name` | 10 |

---

## 2. Fact table — `gold.fct_product_listing`

### 2.1 Keys

| Column | Role | Source |
|---|---|---|
| `product_sk` | PK / surrogate | `xxhash64(product_id)` — deterministic, so fact & dims rebuild independently |
| `product_id` | Degenerate dimension | carried for drill-through / joins to `dim_product` |
| `category_sk` | FK → `dim_category` | lookup on `category` name |
| `brand_sk` | FK → `dim_brand` | lookup on `brand` name |
| `seller_sk` | FK → `dim_seller` | lookup on `seller` name |
| `location_sk` | FK → `dim_location` | lookup on `seller_city` |
| `listing_date_sk` | FK → `dim_date` (role: *listing date*) | `yyyyMMdd(listing_date)` |

All FK lookups `COALESCE(..., -1)` to the Unknown member. FK constraints are declared
`NOT ENFORCED RELY` so Photon / BI tools can use them for join elimination.

### 2.2 Measures & additivity

| Measure | Unit | Additivity | Correct aggregation |
|---|---|---|---|
| `units_sold` | count | **fully additive** | `SUM` |
| `review_count` | count | fully additive | `SUM` |
| `stock_available` | count | fully additive | `SUM` |
| `total_inventory_position` | count | fully additive | `SUM` (= sold + on-hand) |
| `listing_count` (=1) | count | fully additive | `SUM` → row count without `COUNT` |
| `est_revenue` | ₹ | fully additive | `SUM` |
| `est_list_revenue` | ₹ | fully additive | `SUM` |
| `discount_amount` | ₹/unit | additive **only when multiplied by `units_sold`** | `SUM(discount_amount * units_sold)` |
| `price`, `final_price` | ₹/unit | non-additive | `AVG`, `MIN`, `MAX`, percentiles |
| `discount_percent` | % | non-additive | `AVG` (simple) or weight by `price` |
| `rating` | 1–5 | non-additive, **weighted** | `SUM(rating_x_reviews)/SUM(review_count)` |
| `seller_rating` | 3–5 | non-additive | `AVG` |
| `product_score` | 1–100 | non-additive | `AVG`, percentiles |
| `delivery_days` | days | non-additive | `AVG`, `MAX` (SLA) |
| `weight_g`, `shipping_weight_g` | g | non-additive | `AVG`, `SUM` only for total shipping mass |
| `warranty_months`, `return_policy_days` | months/days | non-additive | `AVG` |
| `sell_through_rate` | ratio 0–1 | **non-additive** | recompute: `SUM(units_sold)/SUM(units_sold+stock_available)` |

### 2.3 Pre-computed helper columns (materialised in the fact)

| Helper | = | Enables |
|---|---|---|
| `rating_x_reviews` | `rating * review_count` | review-weighted mean rating at any grain |
| `finalprice_x_units` | `final_price * units_sold` | unit-weighted mean selling price (= `est_revenue`) |
| `seller_rating_x_1` | `seller_rating` | symmetry / future weighting |

Materialising these avoids `AVG(AVG(...))` errors in the dashboard layer — the single most
common BI bug on this kind of model.

### 2.4 Degenerate & low-cardinality attributes kept on the fact

`is_returnable`, `size_is_applicable`, `final_price_matches_calc`, `price_band`,
`rating_band`, `discount_bucket`. These also live in `dim_product`; duplicating the
low-cardinality ones on the fact lets the dashboard filter without a dimension join
(cheap, and they never change for a given listing).

---

## 3. Bridge — `gold.bridge_listing_payment`

- **Why:** `payment_modes` = `"COD,UPI,CARD"` — a listing accepts 2–3 methods. Keeping the
  string breaks the "one payment method per row" atomicity needed to slice by method.
- **Grain:** one row per `(product_sk, payment_mode_sk)`.
- **`payment_weight` = `1 / (number of methods on that listing)`.** When a listing measure
  (e.g. `est_revenue`) is sliced by payment method, multiply by `payment_weight` so the
  listing's revenue is *split*, not *duplicated*, across its methods. Without a payment
  filter, ignore the bridge entirely and query the fact directly.

```sql
-- revenue attributable to each payment method, no double counting
SELECT pm.payment_mode,
       SUM(f.est_revenue * b.payment_weight) AS revenue_weighted
FROM gold.bridge_listing_payment b
JOIN gold.fct_product_listing f  ON f.product_sk = b.product_sk
JOIN gold.dim_payment_mode  pm   ON pm.payment_mode_sk = b.payment_mode_sk
GROUP BY pm.payment_mode;
```

---

## 4. Dimensions

### 4.1 SCD strategy

All dimensions are **SCD Type 1 (overwrite)** for this POC. Justification: the source is a
single static extract with no effective-dating and no history. `CREATE OR REPLACE` on each
run is idempotent. If periodic extracts begin, `dim_product` is the realistic Type-2
candidate (price, rating, stock change); `dim_category/brand/seller/location` stay Type 1.

### 4.2 Dimension detail

#### `dim_date` — role-playing: *listing date*
Static calendar from 2018-01-01 to `current_date()`. Attributes: `year, quarter, month,
month_name, year_month, week_of_year, day_of_month, day_of_week, day_name, is_weekend,
is_festive_season` (Oct–Nov = Flipkart Big Billion Days window). `date_sk` is the integer
`yyyyMMdd`. Row `-1` = Unknown.

#### `dim_category` (8 + Unknown)
| Attr | Values / rule |
|---|---|
| `category_name` | Electronics, Mobiles, Fashion, Beauty, Home & Kitchen, Appliances, Sports, Toys |
| `category_group` | Technology (Mobiles, Electronics) · Home (Appliances, Home & Kitchen) · Lifestyle (Fashion, Beauty) · Leisure (Sports, Toys) |
| `is_high_value_category` | true for Mobiles, Electronics, Appliances |

#### `dim_brand` (15 + Unknown)
| Attr | Rule |
|---|---|
| `brand_segment` | Sportswear (Nike, Adidas, Puma, Reebok) · Consumer Electronics (Apple, Samsung, Redmi, Sony, Boat) · Computing (Dell, HP) · Appliances (LG, Whirlpool, Philips, Prestige) |
| `brand_tier` | Premium (Apple, Sony, Samsung) · Mainstream (rest) |

> Note: because the data is synthetic, **brand is statistically independent of category**
> (every brand appears in every category in ~equal proportion). `brand_segment` is therefore
> a *labelling convenience*, not a data-derived fact. Documented so analysts don't over-read
> "Nike in Appliances".

#### `dim_seller` (8 + Unknown)
`seller_name` only. Seller-level rating is **not** an attribute here — see §2.2
(`seller_rating` is per-listing).

#### `dim_location` (8 + Unknown) — seller dispatch city
| Attr | Rule |
|---|---|
| `region` | North (Delhi) · West (Mumbai, Pune, Ahmedabad) · South (Bengaluru, Chennai, Hyderabad) · East (Kolkata) |
| `city_tier` | Metro (Delhi, Mumbai, Bengaluru) · Tier-1 (rest) |

Every seller ships from all 8 cities in the data (independent), so this is a genuine
conformed dimension shared via the fact, not a sub-dimension of seller.

#### `dim_payment_mode` (4 + Unknown)
`payment_mode` ∈ {COD, UPI, CARD, Wallet}; `payment_mode_group`
(Cash / Instant Transfer / Card / Wallet); `is_prepaid` (false only for COD).

#### `dim_product` (80,000) — 1:1 with the fact
Descriptive attributes of the listing that are not measures and not their own dimension:
`product_name, color, size, size_is_applicable, weight_g, shipping_weight_g,
warranty_months, has_warranty, return_policy_days, is_returnable, price_band, rating_band,
payment_modes_raw, listing_date, listing_year, listing_month`. Modelled as a separate table
(rather than a "fat fact") so the fact stays narrow for scan performance and the
descriptive columns can go Type-2 later without touching the fact.

### 4.3 Unknown member
Every non-`dim_product` dimension has a `-1` row (`'Unknown'` labels). Fact FK lookups
`COALESCE` to `-1`, so an unexpected new `category`/`brand`/etc. never drops a fact row and
is visible on the dashboard as "Unknown".

---

## 5. Physical design

| Choice | Where | Why |
|---|---|---|
| Delta Lake, managed tables | all | time travel, `MERGE`, constraints |
| `CLUSTER BY (category, brand)` (Liquid Clustering) | `silver.product_listing` | dominant BI filter columns; no partition skew on 80k rows |
| `CLUSTER BY (category_sk, brand_sk, listing_date_sk)` | `fct_product_listing` | matches dashboard slicers + trend |
| `OPTIMIZE` after gold load | `05_...` | compact small files from `CREATE OR REPLACE` |
| No partitioning | all | dataset is tiny (80k); partitioning would over-fragment |
| `PRIMARY KEY` / `FOREIGN KEY ... NOT ENFORCED RELY` | gold | BI join elimination + ERD auto-detect in Catalog Explorer |
| Deterministic hash surrogate keys | gold | re-runnable, no identity-column coordination between fact & dims |

---

## 6. Reconciliation rules (enforced by `06_data_quality.py`)

| Rule | Expectation |
|---|---|
| `bronze rows` = `silver good` + `silver rejects` | exact |
| `silver.product_id` | unique |
| NOT-NULL business columns | zero nulls |
| `discount_percent` ∈ [0,100], `rating` ∈ [1,5], `seller_rating` ∈ [3,5] | all rows |
| `final_price` ≤ `price` | all rows |
| `final_price` vs recomputed (±₹0.05) | 100 % within tolerance; ~2.7 % differ on *exact* equality by ±₹0.01 (half-up vs half-even rounding) — reported, non-blocking |
| `fct` rows = `COUNT(DISTINCT product_sk)` | exact (grain) |
| orphan FKs in fact | zero |
| `SUM(fct.est_revenue)` vs `SUM(silver.final_price*units_sold)` | equal within ₹1 |
| every fact row present in `bridge_listing_payment` | true |
