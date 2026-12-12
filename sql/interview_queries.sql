-- 1. Explain the query plan, projection and filters
USE CATALOG workspace;
USE SCHEMA flowmetrics;
EXPLAIN FORMATTED SELECT market, SUM(net_sales) FROM gold_commercial_lines WHERE order_month='2024-10' GROUP BY market;
-- 2. Compare product labels for one product ID; grain of dimension is composite
SELECT product_id,COUNT(*) AS label_variants FROM gold_product_dim GROUP BY product_id HAVING COUNT(*)>1;
-- 3. Validate order fact grain
SELECT order_id,COUNT(*) AS duplicates FROM gold_order_fact GROUP BY order_id HAVING COUNT(*)>1;
-- 4. Review the quarantine reason breakdown
SELECT reject_reason,COUNT(*) AS records FROM silver_rejected GROUP BY reject_reason ORDER BY records DESC;
-- 5. Audit the source and target counts
SELECT received,accepted,rejected,duplicate_review,received-accepted-rejected-duplicate_review AS difference FROM gold_audit;
-- 6. Compare commercial line net sales and aggregate market totals
SELECT (SELECT SUM(net_sales) FROM gold_commercial_lines) AS source_net,(SELECT SUM(net_sales) FROM gold_market) AS target_net;
-- 7. Optional Delta history / governance checks
DESCRIBE HISTORY bronze_lines;
DESCRIBE DETAIL silver_lines;
