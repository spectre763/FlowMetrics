# FlowMetrics — Supply Chain & Business Intelligence

**Portfolio project for technology consulting and data engineering.** No web deployment. The primary processing engine is PySpark / Apache Spark, with Spark SQL business queries, a Databricks Delta Lake notebook and an offline executive report. A Python/SQLite fixture reference is supplied for verification and preview only; it is not the main engine.

## Start here

The ZIP includes `data/demo_supply_chain.csv` (41,543 deterministic synthetic order lines; 25 source fields), precomputed reference-preview reports, local Spark code, an importable Databricks notebook, optional MLlib model and tests. **The preview is synthetic, not the public DataCo dataset.** Local Spark, Databricks and MLlib execution were not possible in the creation environment (PySpark missing, package network unavailable). Python syntax and eight reference tests passed; the Spark integration test is included but skipped unless enabled. The included synthetic dataset has since been successfully processed in Databricks.

### Option A — Databricks (recommended for EY)

1. Open your existing Databricks workspace. In **Catalog**, select a catalog where you can create objects (for example `workspace`). Create a dedicated schema named `flowmetrics`. Create a managed volume named `input` in this schema. If permissions or catalog names differ, use your own permitted namespace. The equivalent SQL, run in a SQL notebook/warehouse, is:

   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.flowmetrics;
   CREATE VOLUME IF NOT EXISTS workspace.flowmetrics.input;
   ```

2. Upload exactly one CSV, `data/demo_supply_chain.csv`, to that volume using the Catalog UI. Or download DataCo from the original publisher, extract its main CSV and upload only `DataCoSupplyChainDataset.csv` instead. No additional file is required. Avoid putting personal data in a public repo.
3. Go to **Workspace → Import**, select `databricks/01_FlowMetrics.py` (Databricks source notebook), import as a notebook and attach serverless compute. It is self-contained; no sibling imports or pip installs are required. The notebook needs Spark 3.5+ with `try_to_timestamp` and Unity Catalog table creation/write permissions.
4. Set widgets `catalog`, `schema`, `source`, `source_label` and `encoding` as needed. Default path: `/Volumes/workspace/flowmetrics/input/demo_supply_chain.csv`. For public DataCo change the path and set the label to `DataCo SMART Supply Chain (Mendeley v5)`. The source encoding defaults to ISO-8859-1; change to UTF-8 if appropriate. The notebook overwrites its own named tables, so use the dedicated schema. Do not use a production schema.
5. Click **Run all**. Check `gold_audit` and the displayed metrics. If an error occurs, read the failing cell; do not assume a successful run. On the demo fixture, expected counts are 41,543 received, 41,393 accepted, 30 rejected and 120 repeated-ID rows quarantined. The `gold_audit` flags must be true. A Spark parity test compares these reference metrics on a smaller fixture.
6. In a SQL notebook or SQL editor, run statements in `sql/analytics.sql` (edit `USE CATALOG`/`USE SCHEMA`). `sql/dashboard.sql` provides datasets for KPI cards and charts. `sql/interview_queries.sql` covers explain plan, Delta history and control checks.
7. For a Databricks dashboard, create a dashboard in the workspace and add SQL datasets from `sql/dashboard.sql`. Suggested tiles: `gold_kpi` KPI cards, `gold_fulfillment` late rate card, `gold_monthly` line chart (month, net sales/profit), `gold_shipping` bar chart (shipping_mode, late_pct), `gold_market` profitability table, `gold_lanes` risk table, `gold_category` margin chart and `gold_audit` control status. The completed native dashboard is included in the dashboard directory.
8. To export the offline report, set `report_dir` to `/Volumes/workspace/flowmetrics/input/report` and rerun the last cell after pipeline completion (if editing widgets, rerun the widget-read cell as needed). Download `executive_dashboard.html` from the volume. No internet or web server needed for the resulting HTML.

### Option B — Local Spark on macOS

Use Python 3.11 and Java 17 or 21 (Spark 4.0.1). Install Java if not already available, e.g. `brew install openjdk@17` and follow Homebrew's instructions for `JAVA_HOME`; `java -version` must succeed. Install Python 3.11 if needed. In Terminal:

```bash
cd ~/Downloads/FlowMetrics
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
python spark_pipeline.py
open outputs/spark/executive_dashboard.html
```

For the official dataset, save the CSV in `data/` and run:

```bash
python spark_pipeline.py --input data/DataCoSupplyChainDataset.csv --source-label 'DataCo SMART Supply Chain (Mendeley v5)' --output outputs/dataco_spark
open outputs/dataco_spark/executive_dashboard.html
```

The local Spark pipeline persists Bronze, Silver and Gold in **Parquet**; the Databricks notebook persists them in **Delta**. Local Spark does not use Unity Catalog. A Jupyter version is included: `jupyter lab`, open `FlowMetrics.ipynb`, run in order. Optional logistic regression: `python ml_local.py` after the default local Spark run. It saves `outputs/spark/ml_metrics.json` and does not alter the core report. On a different output path pass `--parquet PATH/gold_order_fact --output PATH/ml_metrics.json`. MLlib is a separate optional local script to avoid serverless-specific dependency assumptions.

### Option C — immediate offline preview (no Spark installation)

Open `outputs/demo_preview/executive_dashboard.html` directly. To regenerate it with the Python standard library:

```bash
python3 generate_data.py
python3 demo_preview.py
open outputs/demo_preview/executive_dashboard.html
python3 -m unittest discover -s tests -v
```

The demo preview runs Python and SQLite (same analytical SQL) and is labelled accordingly. It is a fixture reference, not a substitute for running PySpark. To run Spark integration tests after installing dependencies:

```bash
RUN_SPARK_TESTS=1 SPARK_LOCAL_IP=127.0.0.1 python -m unittest discover -s tests -v
```

## Data provenance

Public source: Constante, Fabian; Silva, Fernando; Pereira, António (2019), “DataCo SMART SUPPLY CHAIN FOR BIG DATA ANALYSIS”, Mendeley Data v5, DOI 10.17632/8gx2fvg2k6.5. [Original dataset](https://data.mendeley.com/datasets/8gx2fvg2k6/5) or [Kaggle mirror](https://www.kaggle.com/datasets/shashwatwork/dataco-smart-supply-chain-for-big-data-analysis). Approximately 180,519 order lines and 53 fields are commonly reported for the public dataset; not independently downloaded or processed here. Check actual counts and source description after download. The public CSV contains direct personal fields; this project does not persist names, email, password, street, or coordinates. Pseudonymous customer and order IDs remain; keep source and detailed tables private.

The demo CSV is generated by `generate_data.py` with seed 42 and 24,000 synthetic orders (2024). It intentionally inserts 60 repeated valid IDs (two copies each) and 30 invalid lines. No real people, orders or company performance is represented. DataCo uses different dates, values, categories and business distributions. Never present demo results as DataCo findings. The synthetic generator is configurable with `--orders`, but tests are designed for 600 orders or the default fixture, not tiny edge cases.

## Business questions and data model

- Which markets contribute most recorded net sales and profit? Which categories have low margins?
- Which shipping modes and market/region/mode combinations have the highest late-shipment rate?
- How does monthly commercial performance change? Which products rank highest within category?
- Which customer segments have high average order value? How do discount bands relate to margin?
- Can we reconcile source and target records/amounts, isolate exceptions, and score late-shipment risk without future-label leakage?

### Grain and definitions

| Metric | Definition |
|---|---|
| Order lines | Accepted unique valid Order Item Id values; duplicate copies quarantined, not guessed |
| Commercial lines | Accepted rows excluding order status CANCELED/CANCELLED/SUSPECTED_FRAUD or delivery status Shipping canceled |
| Recorded net sales | Sum of Order Item Total on commercial lines; currency units as provided; not recognized revenue or cash |
| Recorded profit | Sum of Order Profit Per Order (treated as source line-level value; validate semantic definition with data owner) |
| Margin | Total recorded profit / total recorded net sales × 100; weighted, not average of item margins |
| AOV | Net sales / distinct commercial Order Id |
| Eligible orders | One row per accepted order; excludes partial/quarantined orders with remaining accepted rows, inconsistent order attributes, missing or negative shipping days, canceled/suspected-fraud orders |
| Late shipment | Actual shipping days > scheduled shipping days; source shipping-day proxy, not proof of customer delivery |
| Risk lane | Market + order region + shipping mode, min 30 eligible orders; no actual route or carrier identifier |
| Forecast/model | Historical classification probability, not inventory or demand forecast |

The data does not provide warehouse stock, carrier costs, promised arrival timestamps or confirmed fraud loss. Do not claim inventory optimization, carrier benchmarking, actual delivery SLA, causal discount impact or audited revenue. Count distinct orders at order grain; orders can contain multiple product lines. Product dimension composite key `(product_id, product, category)` prevents join multiplication if source labels vary. Customer IDs are descriptive only, not risk-model inputs.

### Bronze / Silver / Gold

Bronze reads raw source columns as strings with an explicit required-column contract, projects 25 approved fields and persists them. It is a privacy-minimized copy, not byte-for-byte raw archival. Silver uses typed casts, normalized strings, timestamps and validation. Rejected rows are isolated with a first failure reason; repeated otherwise-valid line IDs are all quarantined. A duplicate of a rejected row is not used to select a winner. Amount mismatches are flagged rather than deleted: compare gross - discount to net and quantity × unit price to gross within 0.02 currency units after cent rounding. Commercial totals include these flagged rows pending review. Shipping inconsistencies are excluded at order grain without removing valid commercial line records. Monetary measures are Decimal in Spark, preview uses SQLite for aggregate display and Decimal for exact reconciliation. Gold persists order fact, product dimension, commercial line facts and 11 SQL aggregate tables, historical risk evaluation and audit (20 tables total: 1 Bronze + 3 Silver + 3 Gold detail + 11 Gold SQL + risk + audit). All are overwrite snapshots, not incremental CDC.

Audit: `received = accepted + rejected + duplicate_review`; sum of accepted line net = sum of order net; commercial line net = sum of market aggregate net. These are internal control checks, not reconciliation with a bank ledger. The report exposes mismatch counts separately. If a fully quarantined order has no accepted rows it is absent from order-fact denominator; source line audit still counts it. No synthetic imputation of missing shipping days.

### Analytical SQL and predictive analytics

`queries.py` is the shared SQL source: `COUNT(DISTINCT)`, `CASE WHEN`, `SUM`, `AVG`, `NULLIF`, `GROUP BY`, `HAVING`, joins, CTEs, `DENSE_RANK`, `LAG` and cumulative windows. `sql/interview_queries.sql` includes `EXPLAIN FORMATTED`. Spark uses DataFrame projection, filters, joins, group aggregations and window functions; only bounded aggregate result tables are collected by the driver (for unusually high-cardinality input, add result limits or distributed export). CSV multiline parsing prioritizes correctness; single-file ingestion can reduce parallelism. Prefer Parquet/Delta downstream; no unverified performance claim. No caching is required for serverless. GitHub Actions configuration runs syntax checks, preview tests and opt-in Spark integration parity on push; not executed in this environment.

Historical late-risk baseline uses first 75% of distinct chronological months for training and later months for testing, market + mode rates, fallback mode/global if fewer than 30 training orders. Brier score and accuracy on holdout are compared with global Brier. No post-shipment features enter the model; the eligible cohort is hindsight-selected, so this is a demonstration rather than operationally validated prospective risk. Optional local Spark MLlib logistic regression uses market, mode, segment and scheduled days, train-only encoders, time split and AUROC/Brier/accuracy. No automatic business decisions.

## File map

- `spark_pipeline.py`: primary PySpark ETL and Spark SQL pipeline.
- `databricks/01_FlowMetrics.py`: self-contained Databricks notebook.
- `FlowMetrics.ipynb`: local PySpark notebook.
- `queries.py` and `sql/`: analytical queries, dashboard datasets, optimization/audit practice.
- `ml_local.py`: optional MLlib classification.
- `generate_data.py`, `data/demo_supply_chain.csv`: reproducible synthetic input.
- `demo_preview.py`: independent fixture reference; no Spark claims.
- `report.py`: offline report generator; CSV, JSON, management brief.
- `outputs/demo_preview/`: actual synthetic preview results.
- `tests/`, `outputs/test_results.txt`: reference test evidence and optional Spark parity.
- `.github/workflows/ci.yml`: proposed CI.
- `INTERVIEW.md`: business and architecture walkthrough.

## Verified Databricks Execution

- Source records: 41,543
- Accepted records: 41,393
- Rejected records: 30
- Duplicate review records: 120
- Delta Lake tables: 20
- Record and financial reconciliation: Passed
- Dataset: Synthetic supply chain demonstration data
- Compute: Databricks Serverless
- Processing engine: Apache Spark / PySpark
- Dashboard: Databricks AI/BI

## Business Results

| KPI | Result |
|---|---:|
| Net Sales | 7,454,779.70 |
| Profit | 1,417,788.20 |
| Profit Margin | 19.02% |
| Commercial Orders | 22,945 |
| Customers | 6,294 |
| Late Shipment Rate | 26.30% |

Financial values are expressed in source currency units.

## Databricks AI/BI Dashboard

### Executive Overview
![Executive Overview](dashboard/executive_overview.png)

### Financial Analytics
![Financial Analytics](dashboard/financial_analytics.png)

### Product and Financial Details
![Financial Details](dashboard/financial_details.png)

### Supply Chain Analytics
![Supply Chain Analytics](dashboard/supply_chain_analytics.png)

### Data Quality and Risk
![Data Quality and Risk](dashboard/data_quality_risk.png)

## Dashboard and Execution Evidence

- Importable dashboard: dashboard/FlowMetrics.lvdash.json
- Executed notebook: databricks/01_FlowMetrics.ipynb
- Reproducible notebook: databricks/01_FlowMetrics.py

No public website deployment is required.

