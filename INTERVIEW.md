# FlowMetrics | EY interview notes

## 60-second explanation (use after running the Spark notebook)
FlowMetrics is a supply-chain business intelligence project. I built a notebook-first architecture using PySpark and Spark SQL, with Bronze raw projected records, Silver validated lines and exception quarantine, and Gold facts and analytical tables. I distinguish line-level revenue from order-level shipping metrics to avoid double counting. I analyze net sales, profit margins, monthly growth, market and product rankings, customer segments and shipping risk. I also test source-to-target reconciliation and compare a chronological historical risk baseline against the global rate. On Databricks, the tables are stored in Delta and governed through Unity Catalog. The local version writes Parquet. A static executive report converts findings into business recommendations; no web deployment is required.

**Before executing Spark, say “implemented a PySpark pipeline; validated the synthetic reference preview” rather than “executed Spark successfully.”** Use actual source and numbers from your run. Never claim these demo data are real company results.

## Questions to prepare
| Question | Answer focus |
|---|---|
| Why PySpark? | Distributed DataFrames, lazy transformations, scalable aggregation; Spark can process much larger partitions than the demo. |
| Where does Spark execute? | Databricks compute or local Spark; SQL and DataFrames share the optimized execution engine. |
| Why medallion? | Separate ingestion, validation, consumption; audit data at layer boundaries. |
| Why order-level shipping? | Repeated order attributes across line items would overweight multi-line orders. Group by order ID and exclude conflicting or incomplete orders. |
| Why no automatic duplicate deletion? | Can't establish authoritative copy; quarantine and review all otherwise-valid repeated keys. |
| How did you reconcile? | Exact counts across accepted/rejected/repeated rows and net amounts across detail/order/market; arithmetic tolerance checks per line. |
| What is Delta? | Parquet data files plus transaction log, ACID and schema enforcement; managed tables in Databricks. Local Parquet is not Delta. |
| What is Unity Catalog? | Catalog/schema/volume/table namespace; governance and permission boundaries. Not all features configured by this project. |
| How did you optimize SQL? | Project needed fields, aggregate early, join unique dimension keys, inspect plan; no claim of measured optimization without benchmark. |
| Why use DENSE_RANK? | Ranking within category/market with ties; no arbitrary dropping of tied ranks. |
| Why chronological split? | Prevent training on later outcomes; train-only probabilities or encoders. |
| Why Brier score? | Measures squared error of probability predictions; lower is better. Compare with baseline. |
| Why not deploy? | The deliverable is a business analytics data product and notebook, not a public app. Databricks dashboard or local HTML suffices. |

## Example synthetic findings (reference preview, not Spark execution)
- 7,454,779.70 recorded net sales and 1,417,788.20 recorded profit, weighted margin 19.02% (commercial accepted lines).
- First Class has 40.97% late shipping proxy versus Standard Class at 20.60%; compare promised-day and market mix before interventions.
- Outdoor has 10.24% margin; inspect product mix, discounts and costs. This is not causal evidence.
- 6,030 late out of 22,930 eligible orders; 1,038 accepted orders excluded from shipment denominator.
- 41,543 source lines = 41,393 accepted + 30 rejected + 120 repeat-review rows; 0 accepted line arithmetic mismatches.
- Historical baseline Brier ~0.1861 vs global ~0.1945 on 5,719 Oct–Dec orders; useful modest improvement on synthetic data only.

## Resume phrasing before Spark execution
Developed FlowMetrics, a notebook-first supply chain analytics project with a PySpark/Spark SQL Medallion pipeline, validation and reconciliation, profitability and shipping-risk analytics, and an executive report. Validated a 41K-line synthetic fixture with eight passing reference tests; prepared Databricks/Delta Lake execution and Spark integration testing.

After successfully running Databricks, update the resume with actual run counts, tables, audit flags and model results. No need to claim live deployment.
