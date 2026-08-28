# Running the POC on Databricks

Three ways to run it, from quickest to most production-like:

- **A. Notebooks by hand** (fastest — ~10 min, any workspace)
- **B. Databricks Workflow / Job** (`databricks/jobs/flipkart_retail_poc_job.json`)
- **C. Databricks Asset Bundle** (IaC — reproducible, CI-friendly)

Plus the **Community Edition / no-Unity-Catalog fallback** at the end.

---

## 0. Prerequisites

| Need | Detail |
|---|---|
| Databricks workspace | Any cloud (AWS/Azure/GCP). Free **Community Edition** works with the fallback in §6. |
| Runtime | **DBR 14.3 LTS** or **15.4 LTS** (Photon on). Serverless compute also fine. |
| Unity Catalog | Recommended. Need `CREATE CATALOG` (or an existing catalog + `CREATE SCHEMA`). |
| SQL Warehouse | Any size; **2X-Small** is enough for the dashboard. |
| Permissions | `CREATE CATALOG`, `CREATE SCHEMA`, `CREATE VOLUME`, `CREATE TABLE`, `MODIFY`. |
| Local (for B/C) | `databricks` CLI ≥ 0.220 (`pip install databricks-cli` / `brew install databricks`) + `databricks configure` (host + PAT). |
| Source file | `flipkard.csv` from this repo (~14 MB). |

> **Don't have `CREATE CATALOG`?** Ask an admin to create `flipkart_retail` and grant you
> `ALL PRIVILEGES` on it, then delete the `CREATE CATALOG` line from `00_setup.sql`.

---

## A. Run the notebooks by hand

### A.1 Get the code into the workspace
- **Workspace → Repos → Add Repo → Clone this Git repo** (or **Add Repo → create empty →
  drag notebooks in**). Notebooks land at
  `/Workspace/Repos/<you>/Flipkart_Retail_Product_Dataset/databricks/notebooks/`.
- The `.py` / `.sql` files carry `# Databricks notebook source` / `-- Databricks notebook
  source` headers, so they import as real notebooks with cells.

### A.2 Create the catalog, schemas and volume
Open **`00_setup.sql`**, attach to a cluster/warehouse, **Run all**. It creates:

```
flipkart_retail                       (catalog)
  ├─ bronze   ├─ silver   └─ gold      (schemas)
flipkart_retail.bronze.raw_files       (managed volume)
```

### A.3 Upload the CSV
**Catalog Explorer → `flipkart_retail` → `bronze` → `raw_files` → Upload to this volume**
→ pick `flipkard.csv`. Final path must be:

```
/Volumes/flipkart_retail/bronze/raw_files/flipkard.csv
```

CLI alternative:
```bash
databricks fs cp ./flipkard.csv \
  dbfs:/Volumes/flipkart_retail/bronze/raw_files/flipkard.csv
```

Re-run the last cell of `00_setup.sql` (`LIST '/Volumes/...'`) to confirm.

### A.4 Run the pipeline in order

| Order | Notebook | Builds | ~time |
|---|---|---|---|
| 1 | `01_bronze_ingest.py` | `bronze.product_listing_raw` (80,000) | 20 s |
| 2 | `02_silver_transform.py` | `silver.product_listing` + `_rejects` | 25 s |
| 3 | `03_gold_dimensions.sql` | `dim_date, dim_category, dim_brand, dim_seller, dim_location, dim_payment_mode, dim_product` | 20 s |
| 4 | `04_gold_fact.sql` | `fct_product_listing` (80,000) + `bridge_listing_payment` (~180k) + PK/FK constraints | 25 s |
| 5 | `05_gold_aggregates.sql` | `agg_kpi_overview` + 6 more `agg_*` + `OPTIMIZE` | 30 s |
| 6 | `06_data_quality.py` | `dq_check_results` (10 checks); **raises if any blocking check fails** | 20 s |

All notebooks are **idempotent** — safe to re-run top to bottom.

Minimum cluster: single-node, `Standard_DS3_v2` / `m5.xlarge` equivalent, 1 worker, or
**Serverless**. 80k rows needs nothing bigger.

### A.5 Sanity query
```sql
SELECT * FROM flipkart_retail.gold.agg_kpi_overview;
SELECT * FROM flipkart_retail.gold.dq_check_results ORDER BY passed;
```

---

## B. Run as a Databricks Workflow (Job)

`databricks/jobs/flipkart_retail_poc_job.json` defines a 7-task DAG
(`00_setup → 01 → 02 → 03 → 04 → 05 → 06`) on a shared job cluster, paused daily schedule
02:00 IST, failure email to the repo owner.

### B.1 Fix the notebook paths
The JSON uses `/Repos/flipkart-retail-poc/databricks/notebooks/<nb>`. Edit those to your
actual Repos path, e.g. `/Workspace/Repos/soham.p@brilworks.com/Flipkart_Retail_Product_Dataset/databricks/notebooks/00_setup`.

### B.2 Create + run
```bash
databricks jobs create --json @databricks/jobs/flipkart_retail_poc_job.json
# note the returned job_id
databricks jobs run-now <job_id>
databricks jobs get-run <run_id>          # poll to completion
```
Or **Workflows → Create Job → (⋮) Edit as JSON** → paste the file → **Run now**.

### B.3 Still upload the CSV first
Task `00_setup` creates the volume but cannot fetch the file. Do §A.3 once before the first
run (or add a first task that `dbutils.fs.cp`s it from a cloud location you control).

---

## C. Databricks Asset Bundle (recommended for repeatable deploys)

Create `databricks.yml` at the repo root:

```yaml
bundle:
  name: flipkart-retail-poc

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://<your-workspace-host>

resources:
  jobs:
    flipkart_retail_poc_pipeline:
      name: flipkart_retail_poc_pipeline
      job_clusters:
        - job_cluster_key: poc_cluster
          new_cluster:
            spark_version: 15.4.x-scala2.12
            node_type_id: Standard_DS3_v2      # or your cloud's equivalent
            num_workers: 1
            data_security_mode: SINGLE_USER
      tasks:
        - task_key: 00_setup
          notebook_task: { notebook_path: ./databricks/notebooks/00_setup.sql }
          job_cluster_key: poc_cluster
        - task_key: 01_bronze_ingest
          depends_on: [{ task_key: 00_setup }]
          notebook_task: { notebook_path: ./databricks/notebooks/01_bronze_ingest.py }
          job_cluster_key: poc_cluster
        - task_key: 02_silver_transform
          depends_on: [{ task_key: 01_bronze_ingest }]
          notebook_task: { notebook_path: ./databricks/notebooks/02_silver_transform.py }
          job_cluster_key: poc_cluster
        - task_key: 03_gold_dimensions
          depends_on: [{ task_key: 02_silver_transform }]
          notebook_task: { notebook_path: ./databricks/notebooks/03_gold_dimensions.sql }
          job_cluster_key: poc_cluster
        - task_key: 04_gold_fact
          depends_on: [{ task_key: 03_gold_dimensions }]
          notebook_task: { notebook_path: ./databricks/notebooks/04_gold_fact.sql }
          job_cluster_key: poc_cluster
        - task_key: 05_gold_aggregates
          depends_on: [{ task_key: 04_gold_fact }]
          notebook_task: { notebook_path: ./databricks/notebooks/05_gold_aggregates.sql }
          job_cluster_key: poc_cluster
        - task_key: 06_data_quality
          depends_on: [{ task_key: 05_gold_aggregates }]
          notebook_task: { notebook_path: ./databricks/notebooks/06_data_quality.py }
          job_cluster_key: poc_cluster

  dashboards:
    flipkart_retail_dashboard:
      display_name: Flipkart Retail POC
      file_path: ./databricks/dashboards/flipkart_retail_dashboard.lvdash.json
      warehouse_id: <your_sql_warehouse_id>
```

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run flipkart_retail_poc_pipeline -t dev
```

Upload the CSV once (§A.3) before the first `bundle run`.

---

## D. Publish the dashboard

1. **Workspace → Dashboards → ⋮ (top right) → Import dashboard from file**.
2. Select `databricks/dashboards/flipkart_retail_dashboard.lvdash.json`.
3. Open it → **⚙ / "Select warehouse"** → choose your SQL Warehouse.
4. Each dataset points at `flipkart_retail.gold.*` — if you used a different catalog/schema,
   edit the dataset SQL (Data tab) or find-and-replace in the JSON before importing.
5. **Publish** (top right) → optionally **Schedule** refresh for ~06:00 IST.
6. Pages 4–6 from [`DASHBOARD.md`](DASHBOARD.md) can be added in the editor with the same
   datasets.

CLI:
```bash
databricks lakeview create \
  --display-name "Flipkart Retail POC" \
  --serialized-dashboard "$(cat databricks/dashboards/flipkart_retail_dashboard.lvdash.json)" \
  --warehouse-id <your_sql_warehouse_id>
```

---

## E. Optional — Delta Live Tables version

The medallion flow maps cleanly to DLT. Skeleton (`databricks/dlt/flipkart_pipeline.py`,
not shipped — create if you want it):

```python
import dlt
from pyspark.sql import functions as F

@dlt.table(name="bronze_product_listing", comment="Raw. Grain: 1 CSV record.")
def bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv").option("header", "true")
            .load("/Volumes/flipkart_retail/bronze/raw_files/"))

@dlt.table(name="silver_product_listing", comment="Clean. Grain: 1 product listing.")
@dlt.expect_or_drop("valid_price", "price > 0 AND final_price > 0")
@dlt.expect_or_drop("valid_rating", "rating BETWEEN 1 AND 5")
@dlt.expect("final_price_integrity", "abs(final_price - round(price*(1-discount_percent/100),2)) <= 0.01")
def silver():
    return dlt.read_stream("bronze_product_listing").transform(clean_and_derive)  # port 02_silver logic
```

Then build `gold` dims/fact with `@dlt.table` reading `dlt.read("silver_product_listing")`.
Expectations replace `06_data_quality.py`.

---

## 6. Community Edition / no Unity Catalog

| UC object | Replace with |
|---|---|
| `CREATE CATALOG flipkart_retail` | *(delete this line)* |
| `flipkart_retail.bronze.<t>` | `hive_metastore.flipkart_bronze.<t>` (schemas: `flipkart_bronze/silver/gold`) |
| `CREATE VOLUME ...` | *(skip)* |
| `/Volumes/flipkart_retail/bronze/raw_files/flipkard.csv` | `/FileStore/flipkart/flipkard.csv` |

Steps:
```sql
CREATE SCHEMA IF NOT EXISTS hive_metastore.flipkart_bronze;
CREATE SCHEMA IF NOT EXISTS hive_metastore.flipkart_silver;
CREATE SCHEMA IF NOT EXISTS hive_metastore.flipkart_gold;
```
Upload via **Data → Create Table → Upload File** to `/FileStore/flipkart/flipkard.csv`,
then in `01_bronze_ingest.py` set `RAW_PATH = "dbfs:/FileStore/flipkart/flipkard.csv"` and
`CATALOG = "hive_metastore"` with `bronze`→`flipkart_bronze` etc. `PRIMARY KEY`/`FOREIGN KEY`
constraints in `04_gold_fact.sql` are UC-only — comment them out on `hive_metastore`.
Community Edition has no Lakeview scheduling; view the dashboard interactively.

---

## 7. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `PERMISSION_DENIED: CREATE CATALOG` | Use an existing catalog; drop the `CREATE CATALOG` line, set `CATALOG` var accordingly. |
| `Path does not exist: /Volumes/.../flipkard.csv` | CSV not uploaded — do §A.3; check exact filename (`flipkard.csv`, not `flipkart.csv`). |
| `06_data_quality` raises `DATA QUALITY GATE FAILED` | Read `flipkart_retail.gold.dq_check_results` — `detail` column names the breach. Re-run `02`→`05`. |
| Dashboard widgets empty | Wrong warehouse, or datasets point at a catalog you didn't create — edit dataset SQL. |
| `CONSTRAINT ... not supported` | You're on `hive_metastore` — comment out the `ALTER TABLE ... ADD CONSTRAINT` block. |
| `xxhash64` collisions concern | Negligible at 80k rows; swap for `sha2(product_id, 256)` cast if you prefer. |
| Slow scatter widgets | Increase the sample modulus (`product_sk % 50 = 0`) in `sql/dashboard_queries.sql`. |

## 8. Cost & cleanup

- End-to-end job on a single-node cluster: a few DBUs (< ₹100-scale on most plans).
- Dashboard: 2X-Small warehouse with auto-stop 10 min.

```sql
-- tear everything down
DROP CATALOG IF EXISTS flipkart_retail CASCADE;
-- or on hive_metastore:
-- DROP SCHEMA IF EXISTS hive_metastore.flipkart_bronze CASCADE;
-- DROP SCHEMA IF EXISTS hive_metastore.flipkart_silver CASCADE;
-- DROP SCHEMA IF EXISTS hive_metastore.flipkart_gold   CASCADE;
```
