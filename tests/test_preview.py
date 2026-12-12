import unittest,tempfile,csv,json
from pathlib import Path
from generate_data import generate,FIELDS
from demo_preview import preview
class PreviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.root=Path(cls.tmp.name);cls.path=cls.root/'demo.csv';generate(cls.path,orders=600);cls.r=preview(cls.path,cls.root/'out')
    @classmethod
    def tearDownClass(cls):cls.tmp.cleanup()
    def test_header(self):
        with self.path.open() as f:self.assertEqual(next(csv.reader(f)),list(FIELDS))
    def test_repeatable(self):
        other=self.root/'copy.csv';generate(other,orders=600);self.assertEqual(other.read_bytes(),self.path.read_bytes())
    def test_count_reconciliation(self):
        a=self.r['audit'][0];self.assertTrue(a['record_reconciled']);self.assertEqual(a['received'],a['accepted']+a['rejected']+a['duplicate_review'])
    def test_quarantine(self):
        a=self.r['audit'][0];self.assertEqual(a['rejected'],30);self.assertEqual(a['duplicate_review'],120)
    def test_financial(self):
        a=self.r['audit'][0];self.assertTrue(a['order_amount_reconciled']);self.assertTrue(a['market_amount_reconciled']);self.assertEqual(a['amount_mismatches'],0)
    def test_eligible_denominator(self):
        f=self.r['fulfillment'][0];self.assertEqual(f['eligible_orders']+f['excluded_orders'],f['accepted_orders']);self.assertLessEqual(f['late_orders'],f['eligible_orders']);self.assertEqual(sum(x['orders'] for x in self.r['shipping']),f['eligible_orders'])
    def test_risk_temporal(self):
        r=self.r['risk'][0];self.assertEqual(r['test_start'],'2024-10');self.assertEqual(r['training_orders']+r['test_orders'],self.r['fulfillment'][0]['eligible_orders']);self.assertTrue(0<=r['brier']<=1)
    def test_artifacts(self):
        p=self.root/'out';self.assertTrue((p/'executive_dashboard.html').exists());self.assertIn('Spark execution not verified',(p/'executive_dashboard.html').read_text());self.assertEqual(json.loads((p/'metrics.json').read_text())['audit'][0]['rejected'],30)
if __name__=='__main__':unittest.main()
