"""FlowMetrics primary engine: Spark DataFrame ETL, Spark SQL and persistent layers."""
from pathlib import Path
import argparse,json,re,os
from pyspark.sql import functions as F, Window
from pyspark.sql import SparkSession
from generate_data import FIELDS
from queries import QUERIES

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

def main():
    from report import write_report
    p=argparse.ArgumentParser(); p.add_argument('--input',default='data/demo_supply_chain.csv'); p.add_argument('--output',default='outputs/spark'); p.add_argument('--source-label',default='Synthetic demonstration dataset'); p.add_argument('--encoding',default='ISO-8859-1'); a=p.parse_args()
    spark=SparkSession.builder.master('local[2]').appName('FlowMetrics').config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate()
    try:
        result,_=run(spark,str(Path(a.input).resolve()),local_store(spark,Path(a.output)/'parquet'),a.source_label,a.encoding); write_report(result,a.output)
    finally: spark.stop()
if __name__=='__main__': main()
