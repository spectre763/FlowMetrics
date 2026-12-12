"""Integration parity test. RUN_SPARK_TESTS=1 enables actual Spark execution."""
import unittest,tempfile,os
from pathlib import Path
@unittest.skipUnless(os.getenv('RUN_SPARK_TESTS')=='1','Requires installed PySpark + Java; opt in with RUN_SPARK_TESTS=1')
class SparkTests(unittest.TestCase):
    def test_reference_parity(self):
        from pyspark.sql import SparkSession
        from generate_data import generate
        from demo_preview import preview
        from spark_pipeline import run,local_store
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);generate(p/'fixture.csv',600);expected=preview(p/'fixture.csv',p/'ref');spark=SparkSession.builder.master('local[2]').appName('FlowMetrics test').config('spark.sql.shuffle.partitions','4').config('spark.sql.session.timeZone','UTC').getOrCreate()
            try:
                result,_=run(spark,str(p/'fixture.csv'),local_store(spark,p/'parquet'),'Synthetic fixture')
                for k in ['received','accepted','rejected','duplicate_review','accepted_orders','amount_mismatches','record_reconciled','order_amount_reconciled','market_amount_reconciled']:
                    self.assertEqual(result['audit'][0][k],expected['audit'][0][k],k)
                for table,fields in [('kpi',['net_sales','profit','commercial_orders','margin_pct']),('fulfillment',['eligible_orders','late_orders','late_pct']),('risk',['brier','global_brier','training_orders','test_orders'])]:
                    for k in fields:self.assertAlmostEqual(float(result[table][0][k]),float(expected[table][0][k]),places=6,msg=table+'.'+k)
            finally:spark.stop()
