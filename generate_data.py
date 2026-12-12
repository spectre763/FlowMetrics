"""Generate one deterministic, privacy-safe CSV in DataCo-compatible format."""
import argparse,csv,random
from datetime import datetime,timedelta
from pathlib import Path
from decimal import Decimal as D
FIELDS={'Order Item Id':'line_id','Order Id':'order_id','Order Customer Id':'customer_id','Order Item Cardprod Id':'product_id','Product Name':'product','Category Name':'category','Department Name':'department','Market':'market','Order Region':'region','Order Country':'country','Customer Segment':'segment','Type':'payment_type','order date (DateOrders)':'order_ts','shipping date (DateOrders)':'ship_ts','Shipping Mode':'shipping_mode','Delivery Status':'delivery_status','Order Status':'order_status','Days for shipping (real)':'actual_days','Days for shipment (scheduled)':'scheduled_days','Order Item Quantity':'quantity','Order Item Product Price':'unit_price','Sales':'gross_sales','Order Item Discount':'discount','Order Item Total':'net_sales','Order Profit Per Order':'profit'}

def generate(path,orders=24000,seed=42):
    rng=random.Random(seed); path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    products=[('Electronics','Technology','Wireless headphones',99),('Electronics','Technology','Portable charger',35),('Fitness','Sports','Yoga mat',29),('Fitness','Sports','Dumbbell set',79),('Apparel','Clothing','Running jacket',65),('Apparel','Clothing','Training shoes',89),('Outdoor','Sports','Camping tent',149),('Outdoor','Sports','Daypack',49)]
    markets=[('Europe','Western Europe','Germany'),('USCA','US East','United States'),('LATAM','South America','Brazil'),('Pacific Asia','South Asia','India'),('Africa','North Africa','Morocco')]
    modes=[('Standard Class',4,.18),('Second Class',2,.29),('First Class',1,.40),('Same Day',0,.25)]
    rows=[]; line=1
    for oid in range(1,orders+1):
        dt=datetime(2024,1,1)+timedelta(days=rng.randrange(366),minutes=rng.randrange(1440)); market,region,country=rng.choice(markets); mode,scheduled,p=rng.choices(modes,[.58,.2,.16,.06])[0]; p+=.12 if market=='LATAM' else 0
        late=rng.random()<p; actual=scheduled+rng.randint(1,4) if late else max(0,scheduled-rng.randint(0,2)); cancelled=rng.random()<.035; fraud=not cancelled and rng.random()<.008
        status='CANCELED' if cancelled else 'SUSPECTED_FRAUD' if fraud else 'COMPLETE'; delivery='Shipping canceled' if cancelled else 'Late delivery' if late else 'Advance shipping' if actual<scheduled else 'Shipping on time'; ship=dt+timedelta(days=actual)
        cust=rng.randint(1,6500); seg=rng.choices(['Consumer','Corporate','Home Office'],[.52,.32,.16])[0]; payment=rng.choice(['DEBIT','TRANSFER','PAYMENT','CASH'])
        for _ in range(rng.choices([1,2,3],[.42,.43,.15])[0]):
            idx=rng.randrange(len(products)); cat,dept,prod,price=products[idx]; qty=rng.randint(1,5); gross=D(price*qty); disc=(gross*D(str(rng.choice([0,.05,.1,.15,.25,.35])))).quantize(D('.01')); net=gross-disc; profit=(net-gross*D(str(.80 if idx==6 else .65))+D(rng.randint(-8,8))).quantize(D('.01'))
            rows.append([line,oid,cust,idx+1,prod,cat,dept,market,region,country,seg,payment,dt.strftime('%m/%d/%Y %H:%M'),ship.strftime('%m/%d/%Y %H:%M'),mode,delivery,status,actual,scheduled,qty,f'{price:.2f}',str(gross),str(disc),str(net),str(profit)]); line+=1
    # 60 exact repeated IDs and 30 distinct invalid lines; quarantine all copies of repeated valid IDs.
    for row in rows[:min(60,len(rows))]: rows.append(row.copy())
    for row in rows[100:130]:
        bad=row.copy(); bad[0]=line; line+=1; bad[19]=-1; rows.append(bad)
    rng.shuffle(rows)
    with path.open('w',newline='',encoding='ascii') as f:
        w=csv.writer(f); w.writerow(FIELDS); w.writerows(rows)
    return len(rows)
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--output',default='data/demo_supply_chain.csv'); p.add_argument('--orders',type=int,default=24000); a=p.parse_args(); print(f'Generated {generate(a.output,a.orders):,} synthetic order lines: {a.output}')
