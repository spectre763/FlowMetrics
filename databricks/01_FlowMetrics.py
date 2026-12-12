# Databricks notebook source
# MAGIC %md
# MAGIC # FlowMetrics | Supply chain business intelligence
# MAGIC Run this notebook on Databricks Serverless. Upload only one CSV to a Unity Catalog volume first. Default input is the bundled synthetic demo. Use a dedicated schema; this notebook overwrites its FlowMetrics tables on each run. No public deployment. The final cell shows business tables and optional offline report export.

# COMMAND ----------

dbutils.widgets.text('catalog','workspace')
dbutils.widgets.text('schema','flowmetrics')
dbutils.widgets.text('source','/Volumes/workspace/flowmetrics/input/demo_supply_chain.csv')
dbutils.widgets.text('source_label','Synthetic demonstration dataset')
dbutils.widgets.text('encoding','ISO-8859-1')
dbutils.widgets.text('report_dir','')
catalog=dbutils.widgets.get('catalog')
schema=dbutils.widgets.get('schema')
source=dbutils.widgets.get('source')
source_label=dbutils.widgets.get('source_label')
encoding=dbutils.widgets.get('encoding')
report_dir=dbutils.widgets.get('report_dir')

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 | Business contract and analytical SQL
# MAGIC Only approved fields are retained. Direct PII such as names, email, passwords and street addresses is never persisted by the pipeline. Order-line grain for money; order grain for shipment SLA. See README for denominator definitions.

# COMMAND ----------
FIELDS = {'Order Item Id': 'line_id', 'Order Id': 'order_id', 'Order Customer Id': 'customer_id', 'Order Item Cardprod Id': 'product_id', 'Product Name': 'product', 'Category Name': 'category', 'Department Name': 'department', 'Market': 'market', 'Order Region': 'region', 'Order Country': 'country', 'Customer Segment': 'segment', 'Type': 'payment_type', 'order date (DateOrders)': 'order_ts', 'shipping date (DateOrders)': 'ship_ts', 'Shipping Mode': 'shipping_mode', 'Delivery Status': 'delivery_status', 'Order Status': 'order_status', 'Days for shipping (real)': 'actual_days', 'Days for shipment (scheduled)': 'scheduled_days', 'Order Item Quantity': 'quantity', 'Order Item Product Price': 'unit_price', 'Sales': 'gross_sales', 'Order Item Discount': 'discount', 'Order Item Total': 'net_sales', 'Order Profit Per Order': 'profit'}
QUERIES = {'kpi': 'SELECT COUNT(*) AS order_lines, COUNT(DISTINCT order_id) AS commercial_orders, COUNT(DISTINCT customer_id) AS customers, SUM(quantity) AS units, ROUND(SUM(gross_sales),2) AS gross_sales, ROUND(SUM(discount),2) AS discount, ROUND(SUM(net_sales),2) AS net_sales, ROUND(SUM(profit),2) AS profit, ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct, ROUND(SUM(net_sales)/NULLIF(COUNT(DISTINCT order_id),0),2) AS avg_order_value FROM commercial_lines', 'fulfillment': 'SELECT COUNT(*) AS accepted_orders, SUM(CASE WHEN eligible=1 THEN 1 ELSE 0 END) AS eligible_orders, SUM(CASE WHEN eligible=1 THEN late ELSE 0 END) AS late_orders, ROUND(100.0*SUM(CASE WHEN eligible=1 THEN late ELSE 0 END)/NULLIF(SUM(eligible),0),2) AS late_pct, SUM(CASE WHEN eligible=0 THEN 1 ELSE 0 END) AS excluded_orders, ROUND(AVG(CASE WHEN eligible=1 THEN actual_days END),2) AS avg_ship_days FROM order_fact', 'monthly': 'WITH m AS (SELECT order_month, SUM(net_sales) AS net_sales, SUM(profit) AS profit, COUNT(DISTINCT order_id) AS orders FROM commercial_lines GROUP BY order_month), t AS (SELECT *, LAG(net_sales) OVER (ORDER BY order_month) AS prior_sales, SUM(net_sales) OVER (ORDER BY order_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_sales FROM m) SELECT order_month, orders, ROUND(net_sales,2) AS net_sales, ROUND(profit,2) AS profit, ROUND(100.0*profit/NULLIF(net_sales,0),2) AS margin_pct, ROUND(100.0*(net_sales-prior_sales)/NULLIF(prior_sales,0),2) AS mom_pct, ROUND(cumulative_sales,2) AS cumulative_sales FROM t ORDER BY order_month', 'market': 'SELECT market, COUNT(DISTINCT order_id) AS orders, ROUND(SUM(net_sales),2) AS net_sales, ROUND(SUM(profit),2) AS profit, ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct FROM commercial_lines GROUP BY market ORDER BY net_sales DESC,market', 'shipping': 'SELECT shipping_mode, COUNT(*) AS orders, SUM(late) AS late_orders, ROUND(100.0*SUM(late)/COUNT(*),2) AS late_pct, ROUND(AVG(actual_days),2) AS avg_days, ROUND(AVG(CASE WHEN late=1 THEN actual_days-scheduled_days END),2) AS avg_days_late FROM order_fact WHERE eligible=1 GROUP BY shipping_mode ORDER BY late_pct DESC,shipping_mode', 'lanes': 'WITH g AS (SELECT market,region,shipping_mode,COUNT(*) AS orders,SUM(late) AS late_orders,100.0*SUM(late)/COUNT(*) AS rate FROM order_fact WHERE eligible=1 GROUP BY market,region,shipping_mode HAVING COUNT(*)>=30), r AS (SELECT *,DENSE_RANK() OVER(PARTITION BY market ORDER BY rate DESC) AS risk_rank FROM g) SELECT market,region,shipping_mode,orders,late_orders,ROUND(rate,2) AS late_pct,risk_rank FROM r WHERE risk_rank<=3 ORDER BY market,risk_rank,region,shipping_mode', 'category': 'SELECT category, COUNT(*) AS lines,SUM(quantity) AS units,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct,ROUND(100.0*SUM(discount)/NULLIF(SUM(gross_sales),0),2) AS discount_pct FROM commercial_lines GROUP BY category ORDER BY profit ASC,category', 'products': 'WITH p AS (SELECT l.product_id,l.product,l.category,SUM(l.quantity) AS units,SUM(l.net_sales) AS net_sales,SUM(l.profit) AS profit FROM commercial_lines l INNER JOIN product_dim d ON l.product_id=d.product_id AND l.product=d.product AND l.category=d.category GROUP BY l.product_id,l.product,l.category), r AS (SELECT *,DENSE_RANK() OVER(PARTITION BY category ORDER BY net_sales DESC) AS revenue_rank FROM p) SELECT product_id,product,category,units,ROUND(net_sales,2) AS net_sales,ROUND(profit,2) AS profit,revenue_rank FROM r WHERE revenue_rank<=5 ORDER BY category,revenue_rank,product_id', 'segment': 'SELECT segment,COUNT(DISTINCT customer_id) AS customers,COUNT(DISTINCT order_id) AS orders,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(SUM(net_sales)/NULLIF(COUNT(DISTINCT order_id),0),2) AS avg_order_value FROM commercial_lines GROUP BY segment ORDER BY net_sales DESC,segment', 'discount': "WITH b AS (SELECT CASE WHEN gross_sales=0 THEN 'Unknown' WHEN discount=0 THEN '0%' WHEN discount/gross_sales<=0.1 THEN '0-10%' WHEN discount/gross_sales<=0.2 THEN '10-20%' ELSE '>20%' END AS discount_band,net_sales,profit FROM commercial_lines) SELECT discount_band,COUNT(*) AS lines,ROUND(SUM(net_sales),2) AS net_sales,ROUND(SUM(profit),2) AS profit,ROUND(100.0*SUM(profit)/NULLIF(SUM(net_sales),0),2) AS margin_pct FROM b GROUP BY discount_band ORDER BY discount_band", 'exceptions': "SELECT 'Negative margin' AS exception_type,COUNT(*) AS lines,ROUND(SUM(net_sales),2) AS recorded_net,ROUND(SUM(profit),2) AS recorded_profit FROM commercial_lines WHERE profit<0 UNION ALL SELECT 'Sales reconciliation mismatch',COUNT(*),ROUND(SUM(net_sales),2),ROUND(SUM(profit),2) FROM silver_lines WHERE amount_mismatch=1 UNION ALL SELECT 'Canceled or suspected fraud',COUNT(*),ROUND(SUM(net_sales),2),ROUND(SUM(profit),2) FROM silver_lines WHERE commercial=0"}

# COMMAND ----------
"""FlowMetrics primary engine: Spark DataFrame ETL, Spark SQL and persistent layers."""
from pathlib import Path
import argparse,json,re,os
from pyspark.sql import functions as F, Window
from pyspark.sql import SparkSession

IDS=['line_id','order_id','customer_id','product_id']
INTS=['actual_days','scheduled_days','quantity']
MONEY=['unit_price','gross_sales','discount','net_sales','profit']
TEXT=[v for v in FIELDS.values() if v not in IDS+INTS+MONEY+['order_ts','ship_ts']]
ORDER_FIELDS=['order_ts','market','region','country','shipping_mode','actual_days','scheduled_days','delivery_status','order_status','customer_id','segment','commercial']

def run(spark,source,store,source_label='User-supplied DataCo-compatible data',encoding='ISO-8859-1'):
    raw=(spark.read.option('header',True).option('inferSchema',False).option('multiLine',True).option('mode','FAILFAST').option('encoding',encoding).csv(source))
    missing=set(FIELDS)-set(raw.columns)
    if missing: raise ValueError('Missing required columns: '+', '.join(sorted(missing)))
    bronze=store('bronze_lines',raw.select(*[F.col('`'+k+'`').alias(v) for k,v in FIELDS.items()]))
    d=bronze
    for c in IDS: d=d.withColumn(c,F.expr(f'try_cast({c} as bigint)'))
    for c in INTS: d=d.withColumn(c,F.expr(f'try_cast({c} as int)'))
    for c in MONEY: d=d.withColumn(c,F.expr(f'try_cast({c} as decimal(18,2))'))
    for c in TEXT: d=d.withColumn(c,F.trim(F.col(c)))
    for c in ['order_ts','ship_ts']:
        d=d.withColumn(c,F.coalesce(F.try_to_timestamp(F.col(c),F.lit('M/d/yyyy H:mm')),F.try_to_timestamp(F.col(c),F.lit('yyyy-MM-dd HH:mm:ss'))))
    reason=F.when(F.col('line_id').isNull() | (F.col('line_id')<=0),'invalid_line_id')
    for c in IDS[1:]: reason=reason.when(F.col(c).isNull() | (F.col(c)<=0),'invalid_'+c)
    reason=reason.when(F.col('order_ts').isNull(),'invalid_order_date').when(F.col('quantity').isNull() | (F.col('quantity')<=0),'invalid_quantity')
    for c in MONEY: reason=reason.when(F.col(c).isNull() | ((F.col(c)<0) if c!='profit' else F.lit(False)),'invalid_'+c)
    for c in ['product','category','market','region','segment','shipping_mode','order_status','delivery_status']: reason=reason.when(F.col(c).isNull() | (F.col(c)==''),'missing_'+c)
    d=d.withColumn('reject_reason',reason.otherwise(F.lit(None).cast('string')))
    rejected=store('silver_rejected',d.filter(F.col('reject_reason').isNotNull()))
    valid=d.filter(F.col('reject_reason').isNull()).drop('reject_reason').withColumn('key_count',F.count('*').over(Window.partitionBy('line_id')))
    dup=store('silver_duplicate_review',valid.filter('key_count > 1'))
    bad_orders=rejected.select('order_id').union(dup.select('order_id')).filter('order_id IS NOT NULL').distinct().withColumn('partial_order',F.lit(1))
    canceled=(F.upper('order_status').isin('CANCELED','CANCELLED','SUSPECTED_FRAUD') | (F.lower('delivery_status')=='shipping canceled'))
    clean=(valid.filter('key_count = 1').drop('key_count').withColumn('commercial',F.when(canceled,0).otherwise(1))
           .withColumn('order_month',F.date_format('order_ts','yyyy-MM')).withColumn('amount_mismatch',F.when((F.abs(F.col('gross_sales')-F.col('discount')-F.col('net_sales'))>F.lit(.02)) | (F.abs(F.col('unit_price')*F.col('quantity')-F.col('gross_sales'))>F.lit(.02)),1).otherwise(0)))
    silver=store('silver_lines',clean)
    # One row/order; conflicting shipping dimensions or any quarantined line exclude the order from shipping denominators.
    grouped=silver.groupBy('order_id').agg(F.count('*').alias('line_count'),F.sum('net_sales').alias('order_net'),*[F.min(c).alias(c) for c in ORDER_FIELDS],F.countDistinct(F.struct(*[F.col(c) for c in ORDER_FIELDS])).alias('order_variants'),F.sum(F.when(F.col('actual_days').isNull() | (F.col('actual_days')<0) | F.col('scheduled_days').isNull() | (F.col('scheduled_days')<0),1).otherwise(0)).alias('missing_shipping'))
    orders=(grouped.join(bad_orders,'order_id','left').fillna(0,subset=['partial_order']).withColumn('eligible',F.when((F.col('order_variants')==1)&(F.col('partial_order')==0)&(F.col('missing_shipping')==0)&(F.col('commercial')==1),1).otherwise(0)).withColumn('late',F.when(F.col('eligible')==1,F.when(F.col('actual_days')>F.col('scheduled_days'),1).otherwise(0))).withColumn('order_month',F.date_format('order_ts','yyyy-MM')))
    orders=store('gold_order_fact',orders)
    # Dimension uses composite descriptor key to avoid many-to-many joins if a source product ID has inconsistent labels.
    products=store('gold_product_dim',silver.select('product_id','product','category').distinct())
    commercial=store('gold_commercial_lines',silver.filter('commercial = 1'))
    for name,df in [('silver_lines',silver),('order_fact',orders),('product_dim',products),('commercial_lines',commercial)]: df.createOrReplaceTempView(name)
    result={}; frames={}
    for name,query in QUERIES.items():
        frame=store('gold_'+name,spark.sql(query)); frames[name]=frame; result[name]=[r.asDict(recursive=True) for r in frame.collect()]
    # Chronological historical risk, fitted solely on earlier order dates. No outcome/post-shipment features.
    eligible=orders.filter('eligible=1'); months=[r[0] for r in eligible.select('order_month').distinct().orderBy('order_month').collect()]
    if len(months)>=2:
        split=months[max(1,int(len(months)*.75))]; train=eligible.filter(F.col('order_month')<split); test=eligible.filter(F.col('order_month')>=split)
        prior=train.agg(F.avg('late').alias('p'),F.count('*').alias('n')).first(); global_p=float(prior['p']); n=int(prior['n'])
        risk=train.groupBy('market','shipping_mode').agg(F.count('*').alias('n'),F.avg('late').alias('p')); modes=train.groupBy('shipping_mode').agg(F.count('*').alias('mode_n'),F.avg('late').alias('mode_p'))
        pred=test.join(risk,['market','shipping_mode'],'left').join(modes,'shipping_mode','left').withColumn('probability',F.when(F.col('n')>=30,F.col('p')).when(F.col('mode_n')>=30,F.col('mode_p')).otherwise(F.lit(global_p)))
        risk_eval=pred.agg(F.count('*').alias('test_orders'),F.avg(F.pow(F.col('probability')-F.col('late'),2)).alias('brier'),F.avg(F.pow(F.lit(global_p)-F.col('late'),2)).alias('global_brier'),F.avg(F.when((F.col('probability')>=.5)==(F.col('late')==1),1.0).otherwise(0.0)).alias('accuracy')).withColumn('training_orders',F.lit(n)).withColumn('test_start',F.lit(split)).withColumn('global_delay_probability',F.lit(global_p))
        frames['risk']=store('gold_risk',risk_eval); result['risk']=[r.asDict() for r in frames['risk'].collect()]
    else:
        frames['risk']=store('gold_risk',spark.createDataFrame([], 'test_orders long, brier double, global_brier double, accuracy double, training_orders long, test_start string, global_delay_probability double')); result['risk']=[]
    received=bronze.count(); accepted=silver.count(); rejects=rejected.count(); duplicates=dup.count(); order_count=orders.count()
    sums=silver.agg(F.sum('net_sales').alias('net'),F.sum('amount_mismatch').alias('mismatches')).first(); order_sum=orders.agg(F.sum('order_net')).first()[0]
    commercial_sum=commercial.agg(F.sum('net_sales')).first()[0]; market_sum=frames['market'].agg(F.sum('net_sales')).first()[0]
    audit={'source':source_label,'engine':'Apache Spark / PySpark','received':received,'accepted':accepted,'rejected':rejects,'duplicate_review':duplicates,'accepted_orders':order_count,'amount_mismatches':int(sums['mismatches'] or 0),'record_reconciled':received==accepted+rejects+duplicates,'order_amount_reconciled':sums['net']==order_sum,'market_amount_reconciled':commercial_sum==market_sum,'partial_orders':orders.filter('partial_order=1').count(),'conflicting_orders':orders.filter('order_variants>1').count(),'missing_shipping_orders':orders.filter('missing_shipping>0').count()}
    auditdf=spark.createDataFrame([audit]); store('gold_audit',auditdf); result['audit']=[audit]
    if not all(audit[k] for k in ['record_reconciled','order_amount_reconciled','market_amount_reconciled']): raise AssertionError(f'Reconciliation failed: {audit}')
    return result,frames

def local_store(spark,root):
    root=Path(root).resolve(); root.mkdir(parents=True,exist_ok=True)
    def save(name,df):
        path=str(root/name); df.write.mode('overwrite').parquet(path); return spark.read.parquet(path)
    return save

def delta_store(spark,catalog,schema):
    if not all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',x) for x in [catalog,schema]): raise ValueError('Invalid namespace')
    prefix=f'`{catalog}`.`{schema}`'; spark.sql(f'CREATE SCHEMA IF NOT EXISTS {prefix}')
    def save(name,df):
        full=f'{prefix}.`{name}`'; df.write.format('delta').mode('overwrite').option('overwriteSchema','true').saveAsTable(full); return spark.table(full)
    return save

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 | Execute Bronze, Silver, Gold and reconciliation

# COMMAND ----------
result, frames=run(spark,source,delta_store(spark,catalog,schema),source_label,encoding)
display(spark.table(f'`{catalog}`.`{schema}`.`gold_audit`'))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 | Business dashboards and delivery risk
# MAGIC Select chart visualizations in Databricks for monthly net sales and shipping mode late percentage; dashboard query examples are in sql/dashboard.sql.

# COMMAND ----------
display(frames['kpi'])
display(frames['fulfillment'])

# COMMAND ----------
display(frames['monthly'])
display(frames['market'])

# COMMAND ----------
display(frames['shipping'])
display(frames['lanes'])

# COMMAND ----------
display(frames['category'])
display(frames['products'])
display(frames['segment'])
display(frames['discount'])
display(frames['exceptions'])
display(frames['risk'])

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 | Optional offline report
# MAGIC Set report_dir to a writable Unity Catalog volume subfolder, for example /Volumes/workspace/flowmetrics/input/report. Leave blank to skip. Export contains aggregate metrics only.

# COMMAND ----------
"""Self-contained static executive report from aggregate results; no web server needed."""
from pathlib import Path
from decimal import Decimal
import json,csv,html

def clean(x):
    if isinstance(x,Decimal): return float(x)
    if hasattr(x,'isoformat'): return x.isoformat()
    raise TypeError(type(x))
def write_report(result,out):
    out=Path(out); out.mkdir(parents=True,exist_ok=True)
    data=json.loads(json.dumps(result,default=clean)); (out/'metrics.json').write_text(json.dumps(data,indent=2),encoding='utf8')
    for k,rows in data.items():
        if rows:
            with (out/(k+'.csv')).open('w',newline='',encoding='utf8') as f:
                w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
    k=data['kpi'][0]; f=data['fulfillment'][0]; a=data['audit'][0]; fmt=lambda v:('PASS' if v else 'FAIL') if isinstance(v,bool) else f'{v:,.2f}' if isinstance(v,float) else f'{v:,}' if isinstance(v,int) else str(v if v is not None else '—'); esc=lambda v:html.escape(fmt(v))
    def table(rows):
        if not rows:return '<p>No results for this scope.</p>'
        return '<div class="scroll"><table><thead><tr>'+''.join('<th>'+html.escape(x.replace('_',' ').title())+'</th>' for x in rows[0])+'</tr></thead><tbody>'+''.join('<tr>'+''.join('<td>'+esc(v)+'</td>' for v in r.values())+'</tr>' for r in rows)+'</tbody></table></div>'
    def bars(rows,label,value,suffix=''):
        if not rows:return ''
        mx=max(abs(r[value] or 0) for r in rows) or 1
        return ''.join(f'<div class="barrow"><span>{esc(r[label])}</span><div class="track"><i style="width:{abs(r[value] or 0)/mx*100:.2f}%"></i></div><strong>{esc(r[value])}{suffix}</strong></div>' for r in rows)
    cards=[('Recorded net sales',k['net_sales'],'currency units'),('Recorded profit',k['profit'],'currency units'),('Margin',k['margin_pct'],'%'),('Commercial orders',k['commercial_orders'],'distinct IDs'),('Late shipment rate',f['late_pct'],'% eligible orders'),('Eligible shipments',f['eligible_orders'],'distinct orders')]
    worst=max(data['shipping'],key=lambda r:r['late_pct']) if data['shipping'] else None; low=min(data['category'],key=lambda r:r['margin_pct'] if r['margin_pct'] is not None else float('inf')) if data['category'] else None
    findings=[]
    if worst: findings.append(f"Review {worst['shipping_mode']} service commitments: {worst['late_pct']}% of {worst['orders']:,} eligible orders exceeded scheduled shipping days. Compare lane mix before changing carriers.")
    if low: findings.append(f"Review pricing, discount policy and product mix for {low['category']}: recorded margin {low['margin_pct']}%. Test causes before attributing the gap.")
    findings.append(f"Quarantine {a['rejected']:,} invalid lines and {a['duplicate_review']:,} repeated-ID lines; investigate {a['amount_mismatches']:,} accepted-line amount mismatches before finance sign-off.")
    risk=data.get('risk',[])
    if risk: findings.append(f"Historical risk baseline: Brier {risk[0]['brier']:.4f} versus global {risk[0]['global_brier']:.4f} on later orders. Lower is better; use as triage, not automatic decisions.")
    (out/'management_brief.md').write_text('# FlowMetrics | Management brief\n\nSource: '+str(a['source'])+'\n\nEngine: '+str(a['engine'])+'\n\n'+'\n'.join('- '+x for x in findings)+'\n\nRecorded amounts are not audited revenue or cash. Shipping days are a proxy, not confirmed delivery. Synthetic results are illustrative only.\n',encoding='utf8')
    css='''*{box-sizing:border-box}body{margin:0;background:#edf2f5;color:#173040;font:14px system-ui,sans-serif}header{background:#102b3d;color:white;padding:36px max(5vw,24px)}header p{color:#b8d1db}main{max-width:1350px;margin:auto;padding:24px}h1{font-size:38px;margin:6px 0}h2{font-size:20px;margin:0 0 15px}h3{font-size:15px}nav{display:flex;gap:16px;flex-wrap:wrap;margin:18px 0}nav a{color:#1b6f74}section,.tile{background:white;border:1px solid #d9e3e8;border-radius:10px;padding:20px;margin-bottom:18px}.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px}.tile small{color:#526976}.tile strong{display:block;font-size:26px;margin:8px 0;color:#135c65}.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(330px,1fr));gap:18px}.barrow{display:grid;grid-template-columns:100px 1fr 75px;gap:10px;align-items:center;margin:12px 0;font-size:12px}.track{height:11px;background:#e9eff2;border-radius:4px}.track i{display:block;height:100%;background:#278a89;border-radius:4px}table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}th{text-align:left;background:#eff5f5;color:#25495a}td,th{padding:9px;border-bottom:1px solid #e5ebee}td{font-variant-numeric:tabular-nums}.scroll{overflow:auto;max-height:450px}.note{color:#526976;font-size:12px;line-height:1.5}li{margin:9px 0;line-height:1.5}@media print{body{background:white}section{break-inside:avoid}.scroll{max-height:none;overflow:visible}nav{display:none}}'''
    parts=['<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>FlowMetrics | Executive dashboard</title><style>'+css+'</style><header><small>FLOWMETRICS / SUPPLY CHAIN INTELLIGENCE</small><h1>Executive performance review</h1><p>'+esc(a['source'])+' · '+esc(a['engine'])+'</p></header><main><nav><a href="#performance">Performance</a><a href="#shipping">Shipping</a><a href="#quality">Data controls</a><a href="#risk">Risk model</a></nav><div class="tiles">']
    parts.extend(f'<div class="tile"><small>{esc(n)}</small><strong>{esc(v)}</strong><small>{esc(u)}</small></div>' for n,v,u in cards); parts.append('</div><section><h2>Management actions</h2><ul>'+''.join('<li>'+html.escape(s)+'</li>' for s in findings)+'</ul><p class="note">Recorded amounts are not audited revenue or cash. Shipping days are a proxy, not confirmed delivery. Synthetic results are illustrative only.</p></section>')
    parts.append('<div class="two" id="performance"><section><h2>Monthly net sales</h2>'+bars(data['monthly'],'order_month','net_sales')+'</section><section id="shipping"><h2>Late shipment by mode</h2>'+bars(data['shipping'],'shipping_mode','late_pct','%')+'</section></div>')
    for name,title in [('monthly','Monthly sales & growth'),('market','Market profitability'),('shipping','Shipping scorecard'),('lanes','Priority shipping lanes'),('category','Category margins'),('products','Product rankings'),('segment','Customer segments'),('discount','Discount effectiveness'),('exceptions','Control exceptions'),('risk','Chronological risk evaluation'),('audit','Data-quality reconciliation')]:
        anchor=' id="quality"' if name=='audit' else ' id="risk"' if name=='risk' else ''; parts.append('<section'+anchor+'><h2>'+title+'</h2>'+table(data.get(name,[]))+'</section>')
    parts.append('</main></html>'); (out/'executive_dashboard.html').write_text(''.join(parts),encoding='utf8')

if report_dir:
    if not report_dir.startswith('/Volumes/'): raise ValueError('Use a Unity Catalog volume path')
    write_report(result,report_dir)
    print('Report exported:',report_dir)
