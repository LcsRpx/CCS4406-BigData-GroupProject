"""Member 2: stream Atlas transactions to temporary storage, clean with Spark,
and verify local outputs against the two original V2 handoff files.
Run: python mongo_etl.py   |   Requires pyspark==3.5.5, pymongo, dnspython.
This script never writes to Atlas or Google Drive.
"""
import csv, hashlib, json, math, os, sys, tempfile, warnings
from datetime import datetime, timezone
from decimal import Decimal
from getpass import getpass, GetPassWarning
from pathlib import Path
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

HOST = 'ccs4406cluster.p3nmyyz.mongodb.net'
DB, COLLECTION = 'ccs4406_bigdata', 'raw_transactions'
BASE = Path(__file__).resolve().parent
V2_HASHES = {
    'cleaned_transactions.csv':'a9b33f6f17087749626fd83e1f7ab4bebcee10f798eb9d8a032efc1a355170f3',
    'daily_sales.csv':'03dcbd5f24ce38cd2a8b27aec5c9856a3c66464cb3b84fdcae2d5040493da850'
}
V2_STATS = {'source_rows': 1067371, 'missing_customer_raw': 243007, 'missing_description_raw': 4382, 'duplicate_rows': 34335, 'sales_rows': 1003277, 'nonpositive_price': 2626, 'cancelled_or_nonpositive_qty': 22497, 'non_merchandise_or_test': 4636, 'first_day': '2009-12-01', 'last_day': '2011-12-09', 'invoices': 39516, 'products': 4893, 'units': 11187981, 'gross_sales': '19642578.307', 'rows_written': 1003277, 'known_customer_rows': 776517}
SOURCE_COLS = ['Invoice','StockCode','Description','Quantity','InvoiceDate','Price','Customer ID','Country']
OTHER_CODES = ['ADJUST','ADJUST2','AMAZONFEE','B','BANK CHARGES','C2','D','DOT','M',
               'POST','S','TEST001','TEST002']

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


def stage(documents, path):
    n=0
    with path.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(SOURCE_COLS)
        for n,doc in enumerate(documents,1):
            if not all(c in doc for c in SOURCE_COLS):
                raise ValueError(f'Unexpected source schema at document {n}')
            writer.writerow([normalized(c,doc[c]) for c in SOURCE_COLS])
            if n%100000==0:
                print(f'Extracted {n:,} documents',flush=True)
    if not n:
        raise ValueError('Empty collection')
    print(f'EXTRACT | {DB}.{COLLECTION} | {n:,} rows | 8 fields',flush=True)
    return n

def extract(path):
    if not sys.stdin.isatty():
        raise RuntimeError('Start in the VS Code terminal for hidden password input')
    warnings.simplefilter('error',GetPassWarning)
    password=getpass('Atlas member2 password (hidden): ')
    if not password:
        raise ValueError('No password entered')
    with MongoClient('mongodb+srv://'+HOST+'/',username='member2',password=password,
                     authSource='admin',tls=True,serverSelectionTimeoutMS=20000,
                     appname='CCS4406-ETL') as client:
        client.admin.command('ping')
        print('Connected to MongoDB Atlas. Reading transactions...',flush=True)
        with client[DB][COLLECTION].find({}, {'_id':0}).batch_size(3000) as cursor:
            return stage(cursor,path)

def export(df,dest,sort):
    # Use Spark CSV encoding and stream partitions to a regular local file.
    # This avoids Hadoop's Windows output committer and keeps headers unique.
    options={'escape':'"', 'timestampFormat':'yyyy-MM-dd HH:mm:ss'}
    lines=df.orderBy(*sort).select(F.to_csv(F.struct(*df.columns),options))
    with dest.open('x',encoding='utf8',newline='') as stream:
        print(','.join(df.columns),file=stream)
        for i,(line,) in enumerate(lines.toLocalIterator(),1):
            stream.write(line+'\n')
            if i%250000==0:
                print(f'Exported {i:,} lines',flush=True)
    print('Wrote',dest.name,flush=True)

def process(spark, source, out):
    out.mkdir(exist_ok=True,parents=True)
    raw=(spark.read.option('header',True).option('escape','"').option('mode','FAILFAST')
         .option('multiLine',True).csv(source.resolve().as_uri()))
    if raw.columns!=SOURCE_COLS:
        raise ValueError('Unexpected column names: '+str(raw.columns))
    stats=raw.agg(F.count('*').alias('source_rows'),
                  F.sum(F.col('Customer ID').isNull().cast('long')).alias('missing_customer_raw'),
                  F.sum(F.col('Description').isNull().cast('long')).alias('missing_description_raw')).first().asDict()
    print('SOURCE',stats,flush=True)
    # Identical lines across all eight source fields are treated as repeats.
    # A repeated invoice number alone never establishes duplication.
    tr=F.trim
    typed=raw.repartition(8).dropDuplicates(SOURCE_COLS).select(
        tr('Invoice').alias('Invoice'),tr('StockCode').alias('StockCode'),
        tr('Description').alias('Description'),tr('Quantity').cast('long').alias('Quantity'),
        F.to_timestamp('InvoiceDate','yyyy-MM-dd HH:mm:ss').alias('InvoiceDate'),
        tr('Price').cast('decimal(16,3)').alias('Price'),
        F.regexp_replace(tr('Customer ID'),r'\.0+$','').alias('CustomerID'),tr('Country').alias('Country'))
    code=F.upper('StockCode')
    missing=F.lit(False)
    for name in ['Invoice','StockCode','InvoiceDate','Quantity','Price','Country']:
        missing=missing | F.col(name).isNull() | (F.col(name).cast('string')=='')
    reason=(F.when(missing,'invalid_required_field')
            .when(F.upper('Invoice').startswith('C') | (F.col('Quantity')<=0),'cancelled_or_nonpositive_qty')
            .when(F.col('Price')<=0,'nonpositive_price')
            .when(code.isin(OTHER_CODES) | code.startswith('GIFT_') |
                  F.upper('Description').isin('NEXT DAY CARRIAGE', 'DOTCOMGIFTSHOP GIFT VOUCHER £100.00') |
                  F.upper('Invoice').startswith('A'),'non_merchandise_or_test')
            .otherwise('sales_rows'))
    labelled=typed.withColumn('reason',reason).persist(StorageLevel.MEMORY_AND_DISK)
    counts={r.reason:r['count'] for r in labelled.groupBy('reason').count().collect()}
    stats['duplicate_rows']=stats['source_rows']-sum(counts.values())
    stats.update(counts)
    print('CLEANING',stats,flush=True)
    sales=(labelled.where("reason='sales_rows'").drop('reason')
           .fillna({'Description':'Unknown'})
           .withColumn('TotalPrice',(F.col('Quantity')*F.col('Price')).cast('decimal(24,3)'))
           .withColumn('Date',F.to_date('InvoiceDate'))
           .withColumn('Year',F.year('Date')).withColumn('Month',F.month('Date'))
           .withColumn('DayOfWeek',F.expr('weekday(Date) + 1'))
           .withColumn('Hour',F.hour('InvoiceDate'))
           .withColumn('HasCustomerID',F.col('CustomerID').isNotNull()))
    metrics=sales.agg(F.min('Date').alias('first_day'),F.max('Date').alias('last_day'),
                  F.countDistinct('Invoice').alias('invoices'),F.countDistinct('StockCode').alias('products'),
                  F.sum('Quantity').alias('units'),F.sum('TotalPrice').alias('gross_sales'),
                  F.count('*').alias('rows_written'),F.count('CustomerID').alias('known_customer_rows')).first().asDict()
    assert metrics['rows_written']==counts['sales_rows']
    stats.update(metrics)
    print('SALES',metrics,flush=True)
    daily=sales.groupBy('Date').agg(F.sum('Quantity').alias('UnitsSold'),
                F.sum('TotalPrice').alias('GrossSales'),F.countDistinct('Invoice').alias('Orders'),
                F.countDistinct('StockCode').alias('DistinctProducts'))
    # Blank days are unknown, not necessarily zero sales. Keep them flagged and unfilled.
    calendar=spark.sql("SELECT explode(sequence(date '%s', date '%s', interval 1 day)) Date" %
                       (metrics['first_day'],metrics['last_day']))
    daily=(calendar.join(daily,'Date','left').withColumn('HasSalesRecords',F.col('Orders').isNotNull())
           .withColumn('Year',F.year('Date')).withColumn('Month',F.month('Date'))
           .withColumn('DayOfWeek',F.expr('weekday(Date) + 1')))
    print("FEATURES | TotalPrice, Date, Year, Month, DayOfWeek, Hour, HasCustomerID")
    sales.select('Invoice','StockCode','Quantity','Price','TotalPrice','Date','DayOfWeek','Hour').orderBy('Date','Invoice','StockCode').show(5,False)
    export(daily,out/'daily_sales.csv',['Date'])
    export(sales,out/'cleaned_transactions.csv',['InvoiceDate','Invoice','StockCode','Description',
           'Quantity','Price','CustomerID','Country'])
    labelled.unpersist()
    with (out/'quality_summary.json').open('w',encoding='utf8') as f:
        json.dump(stats,f,default=str,indent=2)
    return stats


def validate(out):
    stats=json.loads((out/'quality_summary.json').read_text(encoding='utf8'))
    print('\nMONGODB ATLAS -> PYSPARK -> LOCAL CSV')
    for k in ['source_rows','duplicate_rows','cancelled_or_nonpositive_qty','nonpositive_price',
              'non_merchandise_or_test','sales_rows','invoices','products','units','gross_sales']:
        print(f'{k:30} {stats.get(k,0)}')
    ok=stats==V2_STATS
    print('V2 metrics:', 'MATCH' if ok else 'REVIEW')
    for name,expected in V2_HASHES.items():
        with (out/name).open('rb') as f:
            same=hashlib.file_digest(f,'sha256').hexdigest()==expected
        print(name,'MATCH' if same else 'REVIEW')
        ok=ok and same
    print('RESULT:', 'V2 MATCH' if ok else 'REVIEW REQUIRED')
    print('Local output:',out)
    return ok

def main():
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    with tempfile.TemporaryDirectory(prefix='ccs4406_') as folder:
        source=Path(folder)/'atlas.csv'
        n=extract(source)
        out=BASE/'mongo_results'/datetime.now().strftime('%Y%m%d_%H%M%S_%f')
        out.mkdir(parents=True,exist_ok=False)
        spark=(SparkSession.builder.master('local[2]').appName('CCS4406 Atlas ETL')
               .config('spark.sql.shuffle.partitions','16').config('spark.driver.memory','2g')
               .config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','false')
               .config('spark.ui.showConsoleProgress','false').getOrCreate())
        spark.sparkContext.setLogLevel('ERROR')
        try:
            stats=process(spark,source,out)
            if stats['source_rows']!=n:
                raise RuntimeError('Source row count changed during parsing')
        finally:
            spark.stop()
    return 0 if validate(out) else 1

if __name__=='__main__':
    try:
        sys.exit(main())
    except PyMongoError as e:
        print('Atlas read failed:',type(e).__name__,'code:',getattr(e,'code',None))
    except (KeyboardInterrupt, EOFError, GetPassWarning):
        print('Stopped. Use the VS Code terminal.')
    sys.exit(1)
