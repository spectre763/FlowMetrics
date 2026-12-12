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
