import sys
import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# 1. Handle arguments from Lambda/Trigger
raw_args = sys.argv
if '--s3_input_path' in raw_args:
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 's3_input_path'])
    # Fix URL encoding for Hive-style partitions
    input_path = args['s3_input_path'].replace('%3D', '=')
else:
    args = getResolvedOptions(sys.argv, ['JOB_NAME'])
    # Default path for manual runs
    input_path = 's3://soybean-mh-raw-vishal/raw/crop=SOYABEAN/state=MAHARASHTRA/historical_data/'

sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args['JOB_NAME'], args)

# ── 2. PREVENT RERUN / INPUT VALIDATION ──
print(f"INFO: Processing input path -> {input_path}")

try:
    df = spark.read.option('header', True).csv(input_path)
    
    # Check if file has data
    if df.count() == 0:
        print("INFO: Input file is empty. Skipping processing.")
        job.commit()
        sys.exit(0)
        
except Exception as e:
    print(f"ERROR: Failed to read path {input_path}. File may not exist or access is denied.")
    sys.exit(0)

# ── 3. CLEANING TRANSFORMATIONS ──

# Drop Unnecessary Columns
df = df.drop('Commodity_Code', 'Grade', 'Variety')

# Filter for Maharashtra and Soyabean (Handles variants)
df = df.filter(
    (F.upper(F.trim(F.col('Commodity'))).isin('SOYABEAN', 'SOYBEAN')) &
    (F.upper(F.trim(F.col('State'))) == 'MAHARASHTRA')
)

# Rename Columns to standard schema
df = df.withColumnRenamed('State', 'state') \
       .withColumnRenamed('District', 'district') \
       .withColumnRenamed('Market', 'market') \
       .withColumnRenamed('Commodity', 'commodity') \
       .withColumnRenamed('Arrival_Date', 'date') \
       .withColumnRenamed('Min_Price', 'min_price') \
       .withColumnRenamed('Max_Price', 'max_price') \
       .withColumnRenamed('Modal_Price', 'modal_price')

# Parse Date and Cast numeric types
df = df.withColumn('date', F.to_date(F.col('date'), 'dd/MM/yyyy'))
df = df.withColumn('min_price', F.col('min_price').cast('double')) \
       .withColumn('max_price', F.col('max_price').cast('double')) \
       .withColumn('modal_price', F.col('modal_price').cast('double'))

# Drop invalid rows and apply price sanity filter
df = df.dropna(subset=['date', 'market', 'district', 'modal_price'])
df = df.filter((F.col('modal_price') >= 2000) & (F.col('modal_price') <= 10000))

# Standardize String Values
df = df.withColumn('district', F.upper(F.trim(F.col('district')))) \
       .withColumn('market', F.upper(F.trim(F.col('market')))) \
       .withColumn('state', F.lit('MAHARASHTRA')) \
       .withColumn('commodity', F.lit('SOYABEAN'))

# Add partitioning logic
df = df.withColumn('year', F.year('date'))

# ── 4. SILVER LAYER WRITE (PARQUET) ──
output_path = 's3://soybean-mh-clean-vishal/clean/crop=SOYABEAN/state=MAHARASHTRA/'

df.write.mode('append') \
    .partitionBy('district', 'year') \
    .parquet(output_path)

print(f"SUCCESS: Job completed. Records processed: {df.count()}")

job.commit()