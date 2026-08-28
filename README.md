# Flipkart Retail Product Dataset — Databricks POC

An end-to-end Databricks proof-of-concept over an **80,000-row synthetic Flipkart product
catalogue**: medallion pipeline (Bronze → Silver → Gold), a Kimball **star schema**, a
**data-quality gate**, and a multi-page **Lakeview dashboard** — all runnable from this repo.

> All data is artificially generated for educational / research use. No real Flipkart data.

---

## 1. What's in this repo

```
Flipkart_Retail_Product_Dataset/
├── flipkard.csv                          ← raw source (80,000 product listings)
├── README.md                             ← you are here (source schema + model summary)
├── docs/
│   ├── DATA_MODEL.md                     ← deep grain analysis + star-schema DDL reference
│   ├── DASHBOARD.md                      ← full dashboard spec: pages, widgets, grain, SQL
│   ├── RUN_ON_DATABRICKS.md              ← step-by-step run guide (UI, CLI, Asset Bundle)
│   └── flipkart_retail_model.drawio      ← open at app.diagrams.net → dimensional model
├── databricks/
│   ├── notebooks/
│   │   ├── 00_setup.sql                  ← catalog + schemas + volume
│   │   ├── 01_bronze_ingest.py           ← CSV → bronze.product_listing_raw
│   │   ├── 02_silver_transform.py        ← clean / type / dedupe / derive → silver.product_listing
│   │   ├── 03_gold_dimensions.sql        ← 7 conformed dimensions
│   │   ├── 04_gold_fact.sql              ← fct_product_listing + bridge_listing_payment
│   │   ├── 05_gold_aggregates.sql        ← 7 BI-serving aggregate tables
│   │   └── 06_data_quality.py            ← 10 assertion checks, fails the job on breach
│   ├── jobs/flipkart_retail_poc_job.json ← Databricks Workflow definition (7 tasks)
│   └── dashboards/flipkart_retail_dashboard.lvdash.json  ← importable Lakeview dashboard
└── sql/dashboard_queries.sql             ← every dashboard query, annotated with page + grain
```

## 2. Architecture at a glance

```
flipkard.csv
    │  (Volume upload / Auto Loader)
    ▼
┌─────────────┐   raw, +ingest lineage        grain: 1 row per CSV record
│  BRONZE     │   bronze.product_listing_raw
└─────────────┘
    │  trim · cast · dedupe on product_id · N/A→NULL · derive · reject-split
    ▼
┌─────────────┐   clean & typed               grain: 1 row per product_id (product listing)
│  SILVER     │   silver.product_listing  (+ silver.product_listing_rejects)
└─────────────┘
    │  surrogate keys · conform · star-schema build
    ▼
┌─────────────┐   dims + fact + bridge        fact grain: 1 row per product listing
│  GOLD       │   dim_* × 7 · fct_product_listing · bridge_listing_payment
│             │   agg_* × 7  (dashboard-serving, each with an explicit grain)
│             │   dq_check_results
└─────────────┘
    │
    ▼  Lakeview dashboard (3 built pages, 6-page spec in docs/DASHBOARD.md)
```

Full rationale for every grain decision is in **[docs/DATA_MODEL.md](docs/DATA_MODEL.md)**.

## 3. Source data — `flipkard.csv`

| Property | Value |
|---|---|
| Rows | 80,000 (+ 1 header) |
| Columns | 25 |
| Format | UTF-8 CSV, `,` delimiter, `"`-quoted, header row |
| File size | ~14 MB |
| Null values | **none** in any column |
| Natural key | `product_id` (100 % unique) |
| **Grain** | **one row = one product listing** (a catalogue snapshot; *not* order/transaction level) |
| Time span | `listing_date` 2018-01-01 → 2023-06-24 |
| Currency | Indian Rupee (₹), assumed |

### 3.1 Column dictionary (raw layer)

| # | Column | Type (raw) | Silver type | Description | Domain / observed range | Notes |
|---|---|---|---|---|---|---|
| 1 | `product_id` | string | string | Listing business key | `FKP0000001` … `FKP0080000` | Unique; PK of every layer |
| 2 | `product_name` | string | string | Display name | 48,801 distinct | `"<brand> <line> <number>"` pattern; not unique |
| 3 | `category` | string | string | Merch category | 8 values | Electronics, Mobiles, Fashion, Beauty, Home & Kitchen, Appliances, Sports, Toys |
| 4 | `brand` | string | string | Brand | 15 values | Apple, Samsung, Redmi, Sony, Boat, Dell, HP, LG, Whirlpool, Philips, Prestige, Nike, Adidas, Puma, Reebok |
| 5 | `seller` | string | string | Marketplace seller | 8 values | ValueKart, SuperMart, UrbanRetails, MegaStore, QuickShop, BestBuy, RetailHub, SmartDeals |
| 6 | `seller_city` | string | string | Dispatch city | 8 values | Delhi, Mumbai, Pune, Ahmedabad, Bengaluru, Chennai, Hyderabad, Kolkata |
| 7 | `price` | double | decimal(12,2) | List (MRP) price ₹ | 200.14 – 59,995.80 | mean ≈ 30,137 |
| 8 | `discount_percent` | int | int | Advertised discount % | {0, 5, 10, 15, 20, 30, 40, 50} | discrete; mean ≈ 21.3 |
| 9 | `final_price` | double | decimal(12,2) | Selling price ₹ | 101.08 – 59,995.80 | **= `round(price * (1 - discount_percent/100), 2)`**; ~97.3 % exact, 2.7 % differ by ±₹0.01 (half-up vs half-even rounding) → non-blocking DQ rule, ±₹0.05 tolerance |
| 10 | `rating` | double | decimal(3,1) | Avg customer rating | 1.0 – 5.0 step 0.1 | mean ≈ 3.0 |
| 11 | `review_count` | int | int | # reviews | 0 – 49,999 | additive; use as weight for `rating` |
| 12 | `stock_available` | int | int | On-hand units | 0 – 999 | additive |
| 13 | `units_sold` | int | int | Lifetime units sold | 0 – 4,999 | additive; revenue driver |
| 14 | `listing_date` | date | date | Date listed | 2018-01-01 – 2023-06-24 | → `dim_date` |
| 15 | `delivery_days` | int | int | Promised delivery days | 1 – 11 | non-additive (avg) |
| 16 | `weight_g` | double | decimal(10,2) | Product weight (g) | 50.02 – 4,999.92 | non-additive |
| 17 | `warranty_months` | int | int | Warranty length | {0, 6, 12, 24, 36} | 0 = no warranty |
| 18 | `color` | string | string | Colour | 8 values | Black, White, Silver, Grey, Blue, Green, Red, Gold |
| 19 | `size` | string | string / NULL | Size label | S, M, L, XL, One Size, **N/A** | `N/A` (16.9 %) → `NULL` + `size_is_applicable=false` |
| 20 | `return_policy_days` | int | int | Return window | {0, 7, 10, 15, 30} | 0 = no returns |
| 21 | `is_returnable` | string | boolean | Returnable flag | `True` (80.0 %) / `False` | cast to boolean in silver |
| 22 | `payment_modes` | string | string + array | CSV list of methods | `CARD` always; `UPI`~50 %, `COD`~50 %, `Wallet`~25 % | 4 combos → exploded to `bridge_listing_payment` |
| 23 | `shipping_weight_g` | double | decimal(12,4) | Billable ship weight (g) | 53.16 – 6,234.76 | ≥ `weight_g`; non-additive |
| 24 | `product_score` | double | decimal(5,2) | Internal quality score | 1.00 – 100.00 | mean ≈ 50.7; non-additive |
| 25 | `seller_rating` | double | decimal(3,2) | Seller rating at list time | 3.00 – 5.00 | **varies per listing**, not per seller → kept as a fact measure |

### 3.2 Derived columns added in Silver

| Column | Formula | Purpose |
|---|---|---|
| `final_price_calc` | `round(price*(1-discount_percent/100),2)` | source-integrity check |
| `final_price_matches_calc` | `abs(final_price - final_price_calc) <= 0.05` | DQ flag (tolerance absorbs rounding-mode noise) |
| `discount_amount` | `price - final_price` | ₹ saved per unit |
| `est_revenue` | `final_price * units_sold` | **primary money measure** (synthetic GMV proxy) |
| `est_list_revenue` | `price * units_sold` | gross-of-discount revenue |
| `sell_through_rate` | `units_sold / (units_sold + stock_available)` | inventory efficiency |
| `price_band` | 6 buckets `<₹500 … ₹30K+` on `final_price` | pricing analysis |
| `rating_band` | 5 buckets `Poor … Excellent` | quality analysis |
| `payment_modes_arr` | `split(payment_modes, ',')` | feeds payment bridge |
| `listing_year`, `listing_month`, `days_since_listing` | from `listing_date` | trend analysis |

## 4. Dimensional model (Gold)

**Star schema.** One central fact at product-listing grain, seven conformed dimensions,
one bridge for the many-to-many payment relationship. Diagram: **[docs/flipkart_retail_model.drawio](docs/flipkart_retail_model.drawio)**.

| Table | Type | Grain | Rows (≈) |
|---|---|---|---|
| `gold.fct_product_listing` | Fact (periodic snapshot) | **one product listing** (`product_id`) | 80,000 |
| `gold.bridge_listing_payment` | Bridge | `product_sk` × `payment_mode_sk` | ~180,000 |
| `gold.dim_product` | Dimension (SCD1) | one product listing (1:1 with fact) | 80,000 |
| `gold.dim_category` | Dimension (SCD1) | one category | 8 (+1) |
| `gold.dim_brand` | Dimension (SCD1) | one brand | 15 (+1) |
| `gold.dim_seller` | Dimension (SCD1) | one seller | 8 (+1) |
| `gold.dim_location` | Dimension (SCD1) | one seller city | 8 (+1) |
| `gold.dim_payment_mode` | Dimension (SCD1) | one payment method | 4 (+1) |
| `gold.dim_date` | Dimension (static) | one calendar day | ~2,600 (+1) |

`(+1)` = the `-1` "Unknown" member for safe outer joins.

### 4.1 Measure additivity (read before writing any dashboard SQL)

| Class | Measures | Aggregation rule |
|---|---|---|
| **Additive** | `units_sold`, `review_count`, `stock_available`, `est_revenue`, `est_list_revenue`, `discount_amount`, `listing_count` | `SUM` across **any** dimension |
| **Non-additive (averages)** | `price`, `final_price`, `discount_percent`, `delivery_days`, `weight_g`, `warranty_months`, `return_policy_days`, `product_score` | `AVG` / `MIN` / `MAX` only — never `SUM` |
| **Weighted** | `rating` (weight `review_count`), `final_price` (weight `units_sold`) | `SUM(rating_x_reviews)/SUM(review_count)` using the fact helper columns |
| **Ratios** | `sell_through_rate`, `pct_returnable` | recompute from summed numerator / denominator at the target grain |

Full column-level detail, SCD strategy, and every business rule: **[docs/DATA_MODEL.md](docs/DATA_MODEL.md)**.

## 5. Dashboard

An importable Lakeview dashboard (`databricks/dashboards/flipkart_retail_dashboard.lvdash.json`)
with 3 built pages; the complete **6-page specification** — every widget, its grain, chart type,
and backing SQL — is in **[docs/DASHBOARD.md](docs/DASHBOARD.md)**.

| Page | Focus | Lowest grain shown |
|---|---|---|
| 1 · Executive Overview | KPIs, catalogue growth, category & region mix | category / month |
| 2 · Category Analytics | price distribution, price-band heat-map, quality vs discount | listing (drill) |
| 3 · Brand Performance | brand leaderboard, brand × category matrix, premium vs mainstream | brand × category |
| 4 · Seller & Geography | seller & city scorecards, delivery SLA | seller × city |
| 5 · Pricing & Discount | discount elasticity, price-band mix, discount cost | discount bucket / listing |
| 6 · Inventory, Fulfilment & Catalog Quality | sell-through, stock risk, payment reach, DQ gate | stock bucket / check |

## 6. Run it

See **[docs/RUN_ON_DATABRICKS.md](docs/RUN_ON_DATABRICKS.md)** for the full guide. Shortest path:

1. Import this repo into **Databricks → Repos** (or `git clone` via Repos).
2. Run `databricks/notebooks/00_setup.sql`, then upload `flipkard.csv` to
   `/Volumes/flipkart_retail/bronze/raw_files/`.
3. Create a Workflow from `databricks/jobs/flipkart_retail_poc_job.json` and **Run now**
   (or run notebooks `01` → `06` in order on any serverless / small cluster).
4. Import `databricks/dashboards/flipkart_retail_dashboard.lvdash.json` into **Dashboards**,
   point it at your SQL warehouse, **Publish**.

Runtime: **DBR 14.3 LTS+ / 15.4 LTS** (Unity Catalog). A non-UC fallback (`hive_metastore`,
`/FileStore`) is documented in the run guide.
