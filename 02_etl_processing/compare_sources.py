"""CCS4406: read-only reconciliation of the local Drive CSV and Atlas raw transactions."""
import csv, hashlib, json, math, sys, warnings
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from getpass import getpass, GetPassWarning
from pathlib import Path
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from bson.decimal128 import Decimal128

COLUMNS = ('Invoice','StockCode','Description','Quantity','InvoiceDate','Price','Customer ID','Country')
SOURCE = Path(__file__).resolve().parent / 'online_retail_II.csv'
ORIGINAL = 'c161f3e453e8f6d6ea864258742f472c21cb53400c0bac8da2d09985ab56f98e'
HOST = 'ccs4406cluster.p3nmyyz.mongodb.net'

def normalized(col, value):
    if value is None or value == '' or (isinstance(value,float) and math.isnan(value)):
        return ''
    if isinstance(value, Decimal128):
        value = value.to_decimal()
    if col in ('Quantity','Price','Customer ID'):
        number = Decimal(str(value))
        if not number.is_finite():
            raise ValueError('Non-finite number in '+col)
        s = format(number,'f')
        if number == 0:
            return '0'
        return s.rstrip('0').rstrip('.') if '.' in s else s
    if col == 'InvoiceDate':
        dt = value if isinstance(value,datetime) else datetime.fromisoformat(str(value))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt.isoformat(' ')
    # Never fold case or strip product codes or descriptions.
    return str(value)

def key(row):
    if len(row)!=8 or any(c not in row for c in COLUMNS):
        raise ValueError('Unexpected fields')
    fields = [normalized(c,row[c]) for c in COLUMNS]
    return json.dumps(fields,ensure_ascii=False,separators=(',',':')).encode('utf8')

def parse(row, source, index):
    try:
        return key(row)
    except (ValueError,InvalidOperation,OverflowError,TypeError) as e:
        raise ValueError(f'{source} row {index}: check fields or formats ({type(e).__name__}).') from None

def compare(path, documents):
    remaining = Counter()
    n = 0
    with path.open(encoding='utf-8-sig',newline='') as f:
        reader = csv.DictReader(f,strict=True)
        if sorted(reader.fieldnames or [])!=sorted(COLUMNS):
            raise ValueError('Expected the raw online_retail_II.csv with 8 original columns.')
        for n,row in enumerate(reader,1):
            if None in row or None in row.values():
                raise ValueError(f'CSV row {n}: incomplete or extra cells.')
            remaining[parse(row,'CSV',n)] += 1
    print(f'Drive rows: {n:,} | Repeated rows beyond first: {n-len(remaining):,}',flush=True)
    m = unmatched = 0
    for m,doc in enumerate(documents,1):
        row = dict(doc)
        row.pop('_id',None)
        k = parse(row,'MongoDB',m)
        if remaining[k]:
            remaining[k] -= 1
            if not remaining[k]:
                del remaining[k]
        else:
            unmatched += 1
        if m%100000==0:
            print(f'Checked {m:,} MongoDB rows...',flush=True)
    missing = sum(remaining.values())
    print('\nRAW SOURCE COMPARISON | 8 normalized fields | duplicate counts included')
    print(f'Drive rows: {n:,} | MongoDB rows: {m:,}')
    print(f'Only in Drive: {missing:,} | Only in MongoDB: {unmatched:,}')
    ok = n>0 and n==m and missing==unmatched==0
    print('RESULT: MATCH' if ok else 'RESULT: REVIEW REQUIRED')
    return ok

def main():
    if not SOURCE.is_file():
        print('Put online_retail_II.csv beside compare_sources.py. Use the raw Drive file.')
        return 1
    with SOURCE.open('rb') as f:
        baseline = hashlib.file_digest(f,'sha256').hexdigest()==ORIGINAL
    print('Drive CSV vs V2 input bytes:', 'IDENTICAL' if baseline else 'DIFFERENT - verify the source file')
    if not sys.stdin.isatty():
        print('Use VS Code Terminal with hidden password input.')
        return 1
    warnings.simplefilter('error',GetPassWarning)
    password = getpass('Atlas member2 password (hidden): ')
    if not password:
        return 1
    with MongoClient('mongodb+srv://'+HOST+'/', username='member2', password=password,
                     authSource='admin',tls=True,serverSelectionTimeoutMS=20000,
                     appname='CCS4406ReadOnlyComparison') as client:
        client.admin.command('ping')
        print('Connected. Reading local CSV, then Atlas. Keep the terminal open.',flush=True)
        col=client['ccs4406_bigdata']['raw_transactions']
        with col.find({}, {'_id':0}).batch_size(3000) as cursor:
            same = compare(SOURCE,cursor)
    print('V2 input bytes:', 'IDENTICAL' if baseline else 'DIFFERENT - review before reusing results')
    return 0 if same and baseline else 1

if __name__=='__main__':
    try:
        sys.exit(main())
    except PyMongoError as e:
        print('Incomplete MongoDB read:',type(e).__name__,'code:',getattr(e,'code',None))
    except (OSError,ValueError,csv.Error) as e:
        print('Incomplete check:',e)
    except (GetPassWarning,EOFError,KeyboardInterrupt):
        print('Stopped. Use a local terminal with hidden input.')
    sys.exit(1)
