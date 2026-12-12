-- FlowMetrics | Databricks SQL. Edit namespace to match notebook widgets.
USE CATALOG workspace;
USE SCHEMA flowmetrics;

-- kpi
SELECT * FROM gold_kpi;

-- fulfillment
SELECT * FROM gold_fulfillment;

-- monthly
SELECT * FROM gold_monthly;

-- market
SELECT * FROM gold_market;

-- shipping
SELECT * FROM gold_shipping;

-- lanes
SELECT * FROM gold_lanes;

-- category
SELECT * FROM gold_category;

-- products
SELECT * FROM gold_products;

-- segment
SELECT * FROM gold_segment;

-- discount
SELECT * FROM gold_discount;

-- exceptions
SELECT * FROM gold_exceptions;

-- risk
SELECT * FROM gold_risk;

-- audit
SELECT * FROM gold_audit;
