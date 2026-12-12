"""Independent reference implementation for the bundled synthetic fixture ONLY.
Not the production pipeline; produces an offline preview when Spark is unavailable.
Uses the same business SQL in SQLite, and provides expected fixture outputs for Spark testing.
"""
import csv,sqlite3,collections,math
from datetime import datetime
from decimal import Decimal,InvalidOperation
from pathlib import Path
from generate_data import FIELDS
from queries import QUERIES
from report import write_report

def preview(path='data/demo_supply_chain.csv',out='outputs/demo_preview'):
    with open(path,encoding='ascii',newline='') as f:
        raw=[{v:r[k] for k,v in FIELDS.items()} for r in csv.DictReader(f)]
    accepted=[]; rejected=[]; groups=collections.defaultdict(list)
    ids=['line_id','order_id','customer_id','product_id']; nums=['actual_days','scheduled_days','quantity']; money=['unit_price','gross_sales','discount','net_sales','profit']
    orderfields=['order_ts','market','region','country','shipping_mode','actual_days','scheduled_days','delivery_status','order_status','customer_id','segment','commercial']
    for r in raw:
        try:
            for c in ids+nums: r[c]=int(r[c])
            for c in money: r[c]=Decimal(r[c]).quantize(Decimal('.01'))
            for c in ['order_ts','ship_ts']:r[c]=datetime.strptime(r[c],'%m/%d/%Y %H:%M').isoformat(sep=' ')
            if any(r[c]<=0 for c in ids+['quantity']) or any(r[c]<0 for c in money if c!='profit'):raise ValueError('invalid numbers')
            if any(not r[c] for c in ['product','category','market','region','segment','shipping_mode','order_status','delivery_status']):raise ValueError('missing text')
        except (ValueError,InvalidOperation):rejected.append(r);continue
        groups[r['line_id']].append(r)
    duplicate=[r for g in groups.values() if len(g)>1 for r in g]
    bad={r['order_id'] for r in rejected+duplicate}
    for g in groups.values():
        if len(g)!=1:continue
        r=g[0];r['commercial']=int(r['order_status'].upper() not in ['CANCELED','CANCELLED','SUSPECTED_FRAUD'] and r['delivery_status'].lower()!='shipping canceled');r['order_month']=r['order_ts'][:7];r['amount_mismatch']=int(abs(r['gross_sales']-r['discount']-r['net_sales'])>Decimal('.02') or abs(r['unit_price']*r['quantity']-r['gross_sales'])>Decimal('.02'));accepted.append(r)
    by_order=collections.defaultdict(list)
    for r in accepted:by_order[r['order_id']].append(r)
    orders=[]
    for oid,g in by_order.items():
        variants={tuple(r[c] for c in orderfields) for r in g};a=g[0];missing=sum(r['actual_days']<0 or r['scheduled_days']<0 for r in g);partial=int(oid in bad);eligible=int(len(variants)==1 and not missing and not partial and a['commercial']==1)
        orders.append(dict(order_id=oid,line_count=len(g),order_net=sum(r['net_sales'] for r in g),**{c:min(r[c] for r in g) for c in orderfields},order_variants=len(variants),missing_shipping=missing,partial_order=partial,eligible=eligible,late=int(a['actual_days']>a['scheduled_days']) if eligible else None,order_month=min(r['order_month'] for r in g)))
    con=sqlite3.connect(':memory:');con.row_factory=sqlite3.Row
    def write(name,rows):
        keys=list(rows[0]); sqltypes=['INTEGER' if isinstance(rows[0][k],int) else 'REAL' if isinstance(rows[0][k],Decimal) else 'TEXT' for k in keys];con.execute('CREATE TABLE '+name+' ('+','.join(k+' '+t for k,t in zip(keys,sqltypes))+')');con.executemany('INSERT INTO '+name+' VALUES ('+','.join('?' for _ in keys)+')',([float(r[k]) if isinstance(r[k],Decimal) else r[k] for k in keys] for r in rows))
    write('silver_lines',accepted);write('order_fact',orders);con.execute('CREATE VIEW commercial_lines AS SELECT * FROM silver_lines WHERE commercial=1');con.execute('CREATE VIEW product_dim AS SELECT DISTINCT product_id,product,category FROM silver_lines')
    result={k:[dict(r) for r in con.execute(q)] for k,q in QUERIES.items()};con.close()
    eligible=[r for r in orders if r['eligible']];months=sorted({r['order_month'] for r in eligible});result['risk']=[]
    if len(months)>=2:
        split=months[max(1,int(len(months)*.75))];train=[r for r in eligible if r['order_month']<split];test=[r for r in eligible if r['order_month']>=split];global_p=sum(r['late'] for r in train)/len(train);risk=collections.defaultdict(list);modes=collections.defaultdict(list)
        for r in train:risk[(r['market'],r['shipping_mode'])].append(r['late']);modes[r['shipping_mode']].append(r['late'])
        pred=[]
        for r in test:
            g=risk[(r['market'],r['shipping_mode'])];m=modes[r['shipping_mode']];p=sum(g)/len(g) if len(g)>=30 else sum(m)/len(m) if len(m)>=30 else global_p;pred.append((p,r['late']))
        result['risk']=[dict(test_orders=len(test),brier=sum((p-y)**2 for p,y in pred)/len(pred),global_brier=sum((global_p-y)**2 for p,y in pred)/len(pred),accuracy=sum((p>=.5)==bool(y) for p,y in pred)/len(pred),training_orders=len(train),test_start=split,global_delay_probability=global_p)]
    a=dict(source='Synthetic demonstration dataset (not DataCo)',engine='Python / SQLite reference preview — Spark execution not verified',received=len(raw),accepted=len(accepted),rejected=len(rejected),duplicate_review=len(duplicate),accepted_orders=len(orders),amount_mismatches=sum(r['amount_mismatch'] for r in accepted),record_reconciled=len(raw)==len(accepted)+len(rejected)+len(duplicate),order_amount_reconciled=sum(r['net_sales'] for r in accepted)==sum(r['order_net'] for r in orders),market_amount_reconciled=sum(r['net_sales'] for r in accepted if r['commercial'])==sum(Decimal(str(r['net_sales'])) for r in result['market']),partial_orders=sum(r['partial_order'] for r in orders),conflicting_orders=sum(r['order_variants']>1 for r in orders),missing_shipping_orders=sum(r['missing_shipping']>0 for r in orders));result['audit']=[a]
    assert all(a[k] for k in ['record_reconciled','order_amount_reconciled','market_amount_reconciled']);write_report(result,out);return result
if __name__=='__main__':preview()
