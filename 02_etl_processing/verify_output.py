"""Reconcile a local Atlas ETL run. Supply its directory or use the latest run."""
from pathlib import Path
from datetime import date, timedelta
from decimal import Decimal
from collections import defaultdict
import csv, json, sys
if not __debug__:
    sys.exit("Run without -O to enable validation.")
if len(sys.argv)>1:
    base=Path(sys.argv[1])
else:
    root=Path(__file__).resolve().parent/'mongo_results'
    runs=sorted(p for p in root.glob('*') if p.is_dir())
    if not runs:
        sys.exit('Run mongo_etl.py first or pass the path to its output folder.')
    base=runs[-1]
print('Checking',base)
stats=json.loads((base/'quality_summary.json').read_text(encoding='utf8'))
next_day=date.fromisoformat(stats['first_day'])
daily=defaultdict(lambda:[0,Decimal(0),set(),set()])
n=known=0
with (base/'cleaned_transactions.csv').open(encoding='utf-8',newline='') as f:
    for r in csv.DictReader(f):
        n+=1
        assert r['Invoice'] and r['StockCode'] and r['Country'] and r['Description']
        assert r['Date']==r['InvoiceDate'][:10] and r['Invoice'].isdigit()
        qty,price=int(r['Quantity']),Decimal(r['Price'])
        assert qty>0 and price>0 and qty*price==Decimal(r['TotalPrice'])
        assert bool(r['CustomerID'])==(r['HasCustomerID']=='true')
        known+=bool(r['CustomerID'])
        a=daily[r['Date']]
        a[0]+=qty
        a[1]+=qty*price
        a[2].add(r['Invoice'])
        a[3].add(r['StockCode'])
missing=0
with (base/'daily_sales.csv').open(encoding='utf-8',newline='') as f:
    for r in csv.DictReader(f):
        assert date.fromisoformat(r["Date"])==next_day
        next_day+=timedelta(days=1)
        if r['HasSalesRecords']=='false':
            assert r['Date'] not in daily and not any(r[c] for c in ['UnitsSold','GrossSales','Orders','DistinctProducts'])
            missing+=1
        else:
            q,s,inv,products=daily.pop(r['Date'])
            assert (int(r['UnitsSold']),Decimal(r['GrossSales']),int(r['Orders']),int(r['DistinctProducts']))==(q,s,len(inv),len(products))
assert not daily
assert next_day==date.fromisoformat(stats["last_day"])+timedelta(days=1)
assert n==stats["rows_written"] and known==stats["known_customer_rows"]
print(f'PASS | {n:,} lines, {known:,} with customer ID, {missing} unobserved dates')
print('PASS | All line amounts and daily totals, invoice counts and product counts match')
