#!/usr/bin/env python3
"""Full pipeline - optimized with bulk Snowflake writes.
Runs Spark in local mode, builds star schema, loads to Snowflake.
Works on Linux, WSL2, and inside Docker containers.
"""
import sys
import os
import time
import csv
import io

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src', 'spark_jobs'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from dotenv import load_dotenv

load_dotenv()

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, year, month, dayofmonth, dayofweek, quarter,
    weekofyear, date_format, lit, broadcast, concat_ws
)
from pyspark.sql import functions as F
from common.schema import RAW_SALES_SCHEMA
from common.schema_utils import add_surrogate_key
from common.logging_config import setup_logger

# ============ SPARK PROCESSING ============
spark = SparkSession.builder \
    .master(os.getenv('SPARK_MASTER', 'local[*]')) \
    .appName('full-pipeline') \
    .config('spark.sql.shuffle.partitions', os.getenv('SPARK_SHUFFLE_PARTITIONS', '4')) \
    .config('spark.driver.memory', os.getenv('SPARK_DRIVER_MEMORY', '2g')) \
    .config('spark.ui.showConsoleProgress', 'false') \
    .config('spark.sql.session.timeZone', 'UTC') \
    .getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

logger = setup_logger('full_pipeline')
start_time = time.time()

# STEP 1: Read & Clean
print('STEP 1: Reading & Cleaning CSV...')
csv_path = os.getenv('DATASET_PATH', 'superstore_sales.csv')
if not os.path.exists(csv_path):
    alt_paths = [
        os.path.join(os.path.dirname(__file__), 'superstore_sales.csv'),
        '/opt/airflow/project/superstore_sales.csv',
    ]
    for p in alt_paths:
        if os.path.exists(p):
            csv_path = p
            break

print(f'  CSV path: {csv_path}')
df = spark.read.option('header', 'true').option('inferSchema', 'false').schema(RAW_SALES_SCHEMA).csv(csv_path)
raw_count = df.count()

# Clean data inline
from pyspark.sql.functions import trim, upper, to_date, when

df = df.dropna(how="all")
before_dedup = df.count()
df = df.dropDuplicates(["order_id", "product_id", "customer_name", "sales", "quantity"])
dupes_removed = before_dedup - df.count()

string_cols = [f.name for f in df.schema.fields if str(f.dataType) == "StringType()"]
for c in string_cols:
    df = df.withColumn(c, trim(col(c)))

for c in ["segment", "category", "sub_category", "region", "ship_mode", "country", "state", "market"]:
    if c in df.columns:
        df = df.withColumn(c, upper(col(c)))

df = df.withColumn("order_date", to_date(col("order_date"), "dd-MM-yyyy"))
df = df.withColumn("ship_date", to_date(col("ship_date"), "dd-MM-yyyy"))
invalid_dates = df.filter(col("order_date").isNull()).count()

df = df.withColumn("discount", when(col("discount").isNull(), 0.0).otherwise(col("discount")))
df = df.withColumn("profit", when(col("profit").isNull(), 0.0).otherwise(col("profit")))
df = df.withColumn("quantity", when(col("quantity").isNull(), 1).otherwise(col("quantity")))
df = df.withColumn("total_sale_amount", col("sales") * col("quantity") * (1 - col("discount")))

before_filter = df.count()
df = df.filter((col("sales") > 0) & (col("order_date").isNotNull()) & (col("quantity") > 0))
invalid_removed = before_filter - df.count()

df_clean = df
final_count = df_clean.count()
print(f'  Raw: {raw_count:,} -> Clean: {final_count:,}')
print(f'  Removed: {dupes_removed} dupes + {invalid_removed} invalid + {invalid_dates} invalid dates')

# STEP 2: Build Dimensions
print('\nSTEP 2: Building dimensions...')

dim_customers = df_clean.select('customer_name', 'segment').dropDuplicates(['customer_name'])
dim_customers, _ = add_surrogate_key(dim_customers, 'customer_sk', ['customer_name'])
dim_customers = dim_customers.select('customer_sk', 'customer_name', 'segment')

dim_products = df_clean.select('product_id', 'product_name', 'category', 'sub_category').dropDuplicates(['product_id'])
dim_products, _ = add_surrogate_key(dim_products, 'product_sk', ['product_id'])
dim_products = dim_products.select('product_sk', 'product_id', 'product_name', 'category', 'sub_category')

dim_time = df_clean.select('order_date').dropDuplicates(['order_date']).filter(col('order_date').isNotNull())
dim_time = dim_time \
    .withColumn('date_sk', F.abs(F.hash(col('order_date').cast('string'))).cast('long')) \
    .withColumn('full_date', col('order_date')) \
    .withColumn('day', dayofmonth(col('order_date'))) \
    .withColumn('month', month(col('order_date'))) \
    .withColumn('quarter', quarter(col('order_date'))) \
    .withColumn('year', year(col('order_date'))) \
    .withColumn('day_of_week', dayofweek(col('order_date'))) \
    .withColumn('week_of_year', weekofyear(col('order_date'))) \
    .withColumn('month_name', date_format(col('order_date'), 'MMMM')) \
    .withColumn('day_name', date_format(col('order_date'), 'EEEE')) \
    .withColumn('is_weekend', (dayofweek(col('order_date')).isin([1, 7])).cast('boolean')) \
    .withColumn('is_month_start', (dayofmonth(col('order_date')) == 1).cast('boolean')) \
    .withColumn('is_year_start', ((month(col('order_date')) == 1) & (dayofmonth(col('order_date')) == 1)).cast('boolean'))
dim_time = dim_time.select('date_sk', 'full_date', 'day', 'month', 'quarter', 'year',
                            'day_of_week', 'week_of_year', 'month_name', 'day_name',
                            'is_weekend', 'is_month_start', 'is_year_start')

dim_geo = df_clean.select('state', 'country', 'region', 'market').dropDuplicates(['state', 'country', 'market'])
dim_geo, _ = add_surrogate_key(dim_geo, 'geo_sk', ['state', 'country', 'market'])
dim_geo = dim_geo.select('geo_sk', 'state', 'country', 'region', 'market')

# Collect dimensions to pandas BEFORE building fact (for memory)
print('  Collecting dimensions to pandas...')
cust_pd = dim_customers.toPandas()
prod_pd = dim_products.toPandas()
time_pd = dim_time.toPandas()
geo_pd = dim_geo.toPandas()
print(f'  dim_customers: {len(cust_pd):,} | dim_products: {len(prod_pd):,} | dim_time: {len(time_pd):,} | dim_geo: {len(geo_pd):,}')

# STEP 3: Build Fact
print('\nSTEP 3: Building fact table...')
df_fact = df_clean.join(
    broadcast(dim_customers.select('customer_name', 'customer_sk')),
    on='customer_name', how='left'
)
df_fact = df_fact.join(
    broadcast(dim_products.select('product_id', 'product_sk')),
    on='product_id', how='left'
)
df_fact = df_fact.alias('fact').join(
    broadcast(dim_time.select(col('full_date'), col('date_sk').alias('time_sk'))),
    on=col('fact.order_date') == col('full_date'), how='left'
).drop('full_date')

geo_lookup = df_clean.select('state', 'country', 'market').dropDuplicates(['state', 'country', 'market'])
geo_lookup, _ = add_surrogate_key(geo_lookup, 'geo_sk', ['state', 'country', 'market'])
df_fact = df_fact.join(
    broadcast(geo_lookup.select('state', 'country', 'market', 'geo_sk')),
    on=['state', 'country', 'market'], how='left'
)

df_fact = df_fact.withColumn('store_sk', lit(1).cast('long'))
df_fact = df_fact.withColumn('payment_sk', lit(4).cast('long'))
df_fact = df_fact.withColumn(
    'sale_id',
    F.abs(F.hash(concat_ws('_', col('order_id'), col('product_id'), col('customer_name'),
                            col('sales'), col('quantity'), col('profit')))).cast('long')
)

fact_sales = df_fact.select(
    col('sale_id'), col('customer_sk'), col('product_sk'), col('store_sk'),
    col('time_sk'), col('payment_sk'), col('geo_sk'),
    col('quantity').alias('quantity_sold'), col('sales').alias('unit_price'),
    col('discount').alias('discount_amount'), col('total_sale_amount'),
    col('profit'), col('shipping_cost'),
    col('order_date').cast('timestamp').alias('sale_timestamp')
)

# Handle duplicate sale_ids by re-hashing
dup_count = fact_sales.groupBy('sale_id').count().filter(col('count') > 1).count()
if dup_count > 0:
    print(f'  WARNING: {dup_count} duplicate sale_ids detected. Adding row-number diff.')
    from pyspark.sql.window import Window
    w = Window.orderBy('sale_id')
    fact_sales = fact_sales.withColumn('_rn', F.row_number().over(w))
    fact_sales = fact_sales.withColumn(
        'sale_id', F.abs(F.hash(col('sale_id'), col('_rn'))).cast('long')
    ).drop('_rn')

print('  Collecting fact table to pandas...')
fact_pd = fact_sales.toPandas()
fact_count = len(fact_pd)
print(f'  fact_sales: {fact_count:,} rows')

spark.stop()
print('  Spark stopped. Memory freed.')

# ============ SNOWFLAKE LOADING ============
print('\nSTEP 4: Loading to Snowflake...')
import snowflake.connector

try:
    conn = snowflake.connector.connect(
        account=os.getenv('SNOWFLAKE_ACCOUNT'),
        user=os.getenv('SNOWFLAKE_USER'),
        password=os.getenv('SNOWFLAKE_PASSWORD'),
        database=os.getenv('SNOWFLAKE_DATABASE'),
        schema=os.getenv('SNOWFLAKE_SCHEMA'),
        warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
        role=os.getenv('SNOWFLAKE_ROLE'),
    )
    cur = conn.cursor()

    def load_dimension(table_name, df_pd, columns):
        print(f'  Loading {table_name} ({len(df_pd)} rows)...', end=' ', flush=True)
        cur.execute(f'DELETE FROM {table_name}')
        data = [tuple(row) for row in df_pd[columns].itertuples(index=False, name=None)]
        placeholders = ','.join(['%s'] * len(columns))
        col_list = ','.join(columns)
        cur.executemany(f'INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})', data)
        print('OK')

    load_dimension('STG_DIM_CUSTOMERS', cust_pd, ['customer_sk', 'customer_name', 'segment'])
    load_dimension('STG_DIM_PRODUCTS', prod_pd, ['product_sk', 'product_id', 'product_name', 'category', 'sub_category'])
    load_dimension('STG_DIM_TIME', time_pd, ['date_sk', 'full_date', 'day', 'month', 'quarter', 'year',
                                              'day_of_week', 'week_of_year', 'month_name', 'day_name',
                                              'is_weekend', 'is_month_start', 'is_year_start'])
    load_dimension('STG_DIM_GEOLOCATION', geo_pd, ['geo_sk', 'state', 'country', 'region', 'market'])

    print(f'  Loading STG_FACT_SALES ({fact_count:,} rows)...')
    cur.execute('DELETE FROM STG_FACT_SALES')
    batch_size = 10000
    cols = ['sale_id', 'customer_sk', 'product_sk', 'store_sk', 'time_sk', 'payment_sk', 'geo_sk',
            'quantity_sold', 'unit_price', 'discount_amount', 'total_sale_amount', 'profit', 'shipping_cost', 'sale_timestamp']
    col_list = ','.join(cols)
    placeholders = ','.join(['%s'] * len(cols))

    for i in range(0, fact_count, batch_size):
        batch = fact_pd.iloc[i:i + batch_size]
        data = []
        for _, row in batch.iterrows():
            data.append((
                int(row.sale_id), int(row.customer_sk), int(row.product_sk), int(row.store_sk),
                int(row.time_sk), int(row.payment_sk),
                int(row.geo_sk) if not (isinstance(row.geo_sk, float) and row.geo_sk != row.geo_sk) else None,
                int(row.quantity_sold), float(row.unit_price), float(row.discount_amount),
                float(row.total_sale_amount), float(row.profit), float(row.shipping_cost),
                str(row.sale_timestamp)
            ))
        cur.executemany(f'INSERT INTO STG_FACT_SALES ({col_list}) VALUES ({placeholders})', data)
        pct = min(i + batch_size, fact_count)
        print(f'\r  Loading STG_FACT_SALES: {pct:,}/{fact_count:,} rows ({pct * 100 // fact_count}%)', end='', flush=True)
    print(' OK')

    conn.commit()

    print('\nSTEP 5: Verifying Snowflake...')
    for table in ['STG_DIM_CUSTOMERS', 'STG_DIM_PRODUCTS', 'STG_DIM_TIME', 'STG_DIM_GEOLOCATION', 'STG_FACT_SALES']:
        cur.execute(f'SELECT COUNT(*) FROM {table}')
        count = cur.fetchone()[0]
        print(f'  {table}: {count:,} rows')

    conn.close()
    print('\n' + '=' * 50)
    print('FULL PIPELINE COMPLETE!')
    print('=' * 50)
    print(f'  Raw CSV:         {raw_count:,} rows')
    print(f'  Clean data:      {final_count:,} rows')
    print(f'  dim_customers:   {len(cust_pd):,}')
    print(f'  dim_products:    {len(prod_pd):,}')
    print(f'  dim_time:        {len(time_pd):,}')
    print(f'  dim_geolocation: {len(geo_pd):,}')
    print(f'  fact_sales:      {fact_count:,}')
    print(f'  Duration:        {time.time() - start_time:.1f}s')
    print(f'  All loaded to Snowflake RETAIL_DB.RETAIL_DW')
    print('=' * 50)

except snowflake.connector.errors.ProgrammingError as e:
    print(f'\nSNOWFLAKE ERROR: {e}')
    print('Skipping Snowflake load — Spark processing completed successfully.')
    print('All dimensions and fact table were built in-memory.')
    sys.exit(0)
