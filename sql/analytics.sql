-- FlowMetrics | Databricks SQL. Edit namespace to match notebook widgets.
USE CATALOG workspace;
USE SCHEMA flowmetrics;

-- kpi
SELECT COUNT(*) AS order_lines, COUNT(DISTINCT order_id) AS commercial_orders, COUNT(DISTINCT customer_id) AS customers, SUM(quantity) AS units, ROUND(SUM(gross_sales),2) AS gross_sales, ROUND(SUM(discount),2) AS discount, ROUND(SUM(net_sales),2) AS net_sales, ROUND(SUM(profit),2) AS profit, ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct, ROUND(SUM(net_sales)/NULLIF(COUNT(DISTINCT order_id),0),2) AS avg_order_value FROM gold_commercial_lines;

-- fulfillment
SELECT COUNT(*) AS accepted_orders, SUM(CASE WHEN eligible=1 THEN 1 ELSE 0 END) AS eligible_orders, SUM(CASE WHEN eligible=1 THEN late ELSE 0 END) AS late_orders, ROUND(100.0*SUM(CASE WHEN eligible=1 THEN late ELSE 0 END)/NULLIF(SUM(eligible),0),2) AS late_pct, SUM(CASE WHEN eligible=0 THEN 1 ELSE 0 END) AS excluded_orders, ROUND(AVG(CASE WHEN eligible=1 THEN actual_days END),2) AS avg_ship_days FROM gold_order_fact;

-- monthly
WITH m AS (SELECT order_month, SUM(net_sales) AS net_sales, SUM(profit) AS profit, COUNT(DISTINCT order_id) AS orders FROM gold_commercial_lines GROUP BY order_month), t AS (SELECT *, LAG(net_sales) OVER (ORDER BY order_month) AS prior_sales, SUM(net_sales) OVER (ORDER BY order_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_sales FROM m) SELECT order_month, orders, ROUND(net_sales,2) AS net_sales, ROUND(profit,2) AS profit, ROUND(100.0*profit/NULLIF(net_sales,0),2) AS margin_pct, ROUND(100.0*(net_sales-prior_sales)/NULLIF(prior_sales,0),2) AS mom_pct, ROUND(cumulative_sales,2) AS cumulative_sales FROM t ORDER BY order_month;

-- market
SELECT market, COUNT(DISTINCT order_id) AS orders, ROUND(SUM(net_sales),2) AS net_sales, ROUND(SUM(profit),2) AS profit, ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct FROM gold_commercial_lines GROUP BY market ORDER BY net_sales DESC,market;

-- shipping
SELECT shipping_mode, COUNT(*) AS orders, SUM(late) AS late_orders, ROUND(100.0*SUM(late)/COUNT(*),2) AS late_pct, ROUND(AVG(actual_days),2) AS avg_days, ROUND(AVG(CASE WHEN late=1 THEN actual_days-scheduled_days END),2) AS avg_days_late FROM gold_order_fact WHERE eligible=1 GROUP BY shipping_mode ORDER BY late_pct DESC,shipping_mode;

-- lanes
WITH g AS (SELECT market,region,shipping_mode,COUNT(*) AS orders,SUM(late) AS late_orders,100.0*SUM(late)/COUNT(*) AS rate FROM gold_order_fact WHERE eligible=1 GROUP BY market,region,shipping_mode HAVING COUNT(*)>=30), r AS (SELECT *,DENSE_RANK() OVER(PARTITION BY market ORDER BY rate DESC) AS risk_rank FROM g) SELECT market,region,shipping_mode,orders,late_orders,ROUND(rate,2) AS late_pct,risk_rank FROM r WHERE risk_rank<=3 ORDER BY market,risk_rank,region,shipping_mode;

-- category
SELECT category, COUNT(*) AS lines,SUM(quantity) AS units,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct,ROUND(100.0*SUM(discount)/NULLIF(SUM(gross_sales),0),2) AS discount_pct FROM gold_commercial_lines GROUP BY category ORDER BY profit ASC,category;

-- products
WITH p AS (SELECT l.product_id,l.product,l.category,SUM(l.quantity) AS units,SUM(l.net_sales) AS net_sales,SUM(l.profit) AS profit FROM gold_commercial_lines l INNER JOIN gold_product_dim d ON l.product_id=d.product_id AND l.product=d.product AND l.category=d.category GROUP BY l.product_id,l.product,l.category), r AS (SELECT *,DENSE_RANK() OVER(PARTITION BY category ORDER BY net_sales DESC) AS revenue_rank FROM p) SELECT product_id,product,category,units,ROUND(net_sales,2) AS net_sales,ROUND(profit,2) AS profit,revenue_rank FROM r WHERE revenue_rank<=5 ORDER BY category,revenue_rank,product_id;

-- segment
SELECT segment,COUNT(DISTINCT customer_id) AS customers,COUNT(DISTINCT order_id) AS orders,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(SUM(net_sales)/NULLIF(COUNT(DISTINCT order_id),0),2) AS avg_order_value FROM gold_commercial_lines GROUP BY segment ORDER BY net_sales DESC,segment;

-- discount
WITH b AS (SELECT CASE WHEN gross_sales=0 THEN 'Unknown' WHEN discount=0 THEN '0%' WHEN discount/gross_sales<=0.1 THEN '0-10%' WHEN discount/gross_sales<=0.2 THEN '10-20%' ELSE '>20%' END AS discount_band,net_sales,profit FROM gold_commercial_lines) SELECT discount_band,COUNT(*) AS lines,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct FROM b GROUP BY discount_band ORDER BY discount_band;

-- exceptions
SELECT 'Negative margin' AS exception_type,COUNT(*) AS lines,ROUND(SUM(net_sales),2) AS recorded_net,ROUND(SUM(profit),2) AS recorded_profit FROM gold_commercial_lines WHERE profit<0 UNION ALL SELECT 'Sales reconciliation mismatch',COUNT(*),ROUND(SUM(net_sales),2),ROUND(SUM(profit),2) FROM silver_lines WHERE amount_mismatch=1 UNION ALL SELECT 'Canceled or suspected fraud',COUNT(*),ROUND(SUM(net_sales),2),ROUND(SUM(profit),2) FROM silver_lines WHERE commercial=0;
