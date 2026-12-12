"""Optional local Spark MLlib logistic regression; run after the primary Spark pipeline.
Uses only order-time fields and chronological split. Separate from the serverless notebook.
"""
import argparse,json
from pathlib import Path
from pyspark.sql import SparkSession,functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer,OneHotEncoder,VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

def main():
    p=argparse.ArgumentParser();p.add_argument('--parquet',default='outputs/spark/parquet/gold_order_fact');p.add_argument('--output',default='outputs/spark/ml_metrics.json');a=p.parse_args()
    spark=SparkSession.builder.master('local[2]').appName('FlowMetrics ML').config('spark.sql.shuffle.partitions','8').getOrCreate()
    try:
        orders=spark.read.parquet(str(Path(a.parquet).resolve())).filter('eligible=1').withColumn('label',F.col('late').cast('double'))
        months=[r[0] for r in orders.select('order_month').distinct().orderBy('order_month').collect()]
        if len(months)<2:raise ValueError('At least two months of eligible orders are required')
        split=months[max(1,int(len(months)*.75))];train=orders.filter(F.col('order_month')<split);test=orders.filter(F.col('order_month')>=split)
        if train.select('label').distinct().count()!=2 or test.select('label').distinct().count()!=2:raise ValueError('Both label classes are required in each split for this evaluation')
        cats=['market','shipping_mode','segment']; idx=[c+'_idx' for c in cats]; vec=[c+'_vec' for c in cats]
        stages=[StringIndexer(inputCol=c,outputCol=i,handleInvalid='keep') for c,i in zip(cats,idx)]+[OneHotEncoder(inputCols=idx,outputCols=vec,handleInvalid='keep'),VectorAssembler(inputCols=vec+['scheduled_days'],outputCol='features'),LogisticRegression(maxIter=30,regParam=.05)]
        model=Pipeline(stages=stages).fit(train);pred=model.transform(test).withColumn('p',vector_to_array('probability')[1]);base=train.agg(F.avg('label')).first()[0]
        metrics=pred.agg(F.count('*').alias('test_orders'),F.avg(F.pow(F.col('p')-F.col('label'),2)).alias('brier'),F.avg(F.pow(F.lit(base)-F.col('label'),2)).alias('global_brier'),F.avg(F.when(F.col('prediction')==F.col('label'),1.0).otherwise(0.0)).alias('accuracy')).first().asDict();metrics['auroc']=BinaryClassificationEvaluator(metricName='areaUnderROC').evaluate(pred);metrics['test_start']=split;metrics['training_orders']=train.count();metrics['features']=cats+['scheduled_days'];dest=Path(a.output);dest.parent.mkdir(parents=True,exist_ok=True);dest.write_text(json.dumps(metrics,indent=2));print(json.dumps(metrics,indent=2))
    finally:spark.stop()
if __name__=='__main__':main()
