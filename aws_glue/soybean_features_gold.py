import sys
import math
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
import pyspark.sql.functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args['JOB_NAME'], args)

# ── READ SILVER PARQUET ──
df = spark.read.parquet(
    's3://soybean-mh-clean-vishal/clean/crop=SOYABEAN/state=MAHARASHTRA/'
)
df = df.withColumn('date', F.col('date').cast('date'))
df = df.orderBy('market', 'date')

# ── WINDOW SPECS ──
w    = Window.partitionBy('market').orderBy('date')
w3   = Window.partitionBy('market').orderBy('date').rowsBetween(-3,  -1)
w7   = Window.partitionBy('market').orderBy('date').rowsBetween(-7,  -1)
w14  = Window.partitionBy('market').orderBy('date').rowsBetween(-14, -1)
w30  = Window.partitionBy('market').orderBy('date').rowsBetween(-30, -1)
w90  = Window.partitionBy('market').orderBy('date').rowsBetween(-90, -1)
w365 = Window.partitionBy('market').orderBy('date').rowsBetween(-365,-1)

# ── DATE FEATURES ──
df = df.withColumn('year',    F.year('date'))
df = df.withColumn('month',   F.month('date'))
df = df.withColumn('week',    F.weekofyear('date'))
df = df.withColumn('dow',     F.dayofweek('date'))
df = df.withColumn('quarter', F.quarter('date'))

# ── CYCLICAL DATE FEATURES ──
df = df.withColumn('month_sin', F.sin(2 * math.pi * F.col('month') / 12))
df = df.withColumn('month_cos', F.cos(2 * math.pi * F.col('month') / 12))
df = df.withColumn('week_sin',  F.sin(2 * math.pi * F.col('week')  / 52))
df = df.withColumn('week_cos',  F.cos(2 * math.pi * F.col('week')  / 52))
df = df.withColumn('dow_sin',   F.sin(2 * math.pi * F.col('dow')   / 7))
df = df.withColumn('dow_cos',   F.cos(2 * math.pi * F.col('dow')   / 7))

# ── SEASON FLAGS ──
df = df.withColumn('is_harvest', F.when(F.col('month').isin([10,11,12]), 1).otherwise(0))
df = df.withColumn('is_sowing',  F.when(F.col('month').isin([6, 7]),     1).otherwise(0))
df = df.withColumn('is_rabi',    F.when(F.col('month').isin([1, 2, 3]),  1).otherwise(0))

# ── MSP ──
df = df.withColumn('msp',
    F.when(F.col('year') == 2025, F.lit(5100.0))
     .when(F.col('year') == 2024, F.lit(4892.0))
     .when(F.col('year') == 2023, F.lit(4600.0))
     .when(F.col('year') == 2022, F.lit(4300.0))
     .when(F.col('year') == 2021, F.lit(3950.0))
     .when(F.col('year') == 2020, F.lit(3880.0))
     .when(F.col('year') == 2019, F.lit(3710.0))
     .when(F.col('year') == 2018, F.lit(3399.0))
     .when(F.col('year') == 2017, F.lit(3050.0))
     .when(F.col('year') == 2016, F.lit(2775.0))
     .when(F.col('year') == 2015, F.lit(2600.0))
     .otherwise(F.lit(1440.0)))

df = df.withColumn('price_to_msp', F.col('modal_price') / F.col('msp'))
df = df.withColumn('above_msp',
    F.when(F.col('modal_price') > F.col('msp'), 1).otherwise(0))

# ── PRICE SPREAD ──
df = df.withColumn('price_spread', F.col('max_price') - F.col('min_price'))
df = df.withColumn('spread_ratio', F.col('price_spread') / (F.col('modal_price') + 1e-6))
df = df.withColumn('spread_lag1',  F.lag('price_spread', 1).over(w))

# ── LAG FEATURES ──
for lag in [1, 2, 3, 5, 7, 14, 21]:
    df = df.withColumn(f'lag_{lag}', F.lag('modal_price', lag).over(w))

# ── YoY LAGS ──
df = df.withColumn('lag_365', F.lag('modal_price', 365).over(w))
df = df.withColumn('lag_730', F.lag('modal_price', 730).over(w))
df = df.withColumn('yoy_change',
    F.col('modal_price') - F.col('lag_365'))
df = df.withColumn('yoy_pct_change',
    F.col('yoy_change') / (F.col('lag_365') + 1e-6))

# ── ROLLING MEANS ──
df = df.withColumn('roll_mean_3',  F.avg('modal_price').over(w3))
df = df.withColumn('roll_mean_7',  F.avg('modal_price').over(w7))
df = df.withColumn('roll_mean_14', F.avg('modal_price').over(w14))
df = df.withColumn('roll_mean_30', F.avg('modal_price').over(w30))

# ── ROLLING STD ──
df = df.withColumn('roll_std_7',  F.stddev('modal_price').over(w7))
df = df.withColumn('roll_std_14', F.stddev('modal_price').over(w14))
df = df.withColumn('roll_std_30', F.stddev('modal_price').over(w30))

# ── EMA APPROXIMATION ──
df = df.withColumn('ema_7',  F.avg('modal_price').over(w7))
df = df.withColumn('ema_14', F.avg('modal_price').over(w14))
df = df.withColumn('ema_30', F.avg('modal_price').over(w30))

# ── MOMENTUM / CHANGES ──
df = df.withColumn('chg_1d',  F.col('modal_price') - F.col('lag_1'))
df = df.withColumn('chg_7d',  F.col('modal_price') - F.col('lag_7'))
df = df.withColumn('chg_30d', F.col('modal_price') - F.lag('modal_price', 30).over(w))

# ── TREND FEATURES ──
df = df.withColumn('trend_3d',
    (F.col('chg_1d') +
     (F.col('modal_price') - F.lag('modal_price', 2).over(w)) +
     (F.col('modal_price') - F.lag('modal_price', 3).over(w))) / 3)
df = df.withColumn('trend_sign_3d', F.signum('trend_3d'))

# ── PRICE VS EMA FLAGS ──
df = df.withColumn('price_above_ema7',
    F.when(F.col('modal_price') > F.col('ema_7'), 1).otherwise(0))
df = df.withColumn('price_above_roll7',
    F.when(F.col('modal_price') > F.col('roll_mean_7'), 1).otherwise(0))

# ── VOLATILITY REGIME ──
df = df.withColumn('vol_ratio',
    F.col('roll_std_14') / (F.col('roll_mean_14') + 1e-6))
vol_threshold = df.groupBy('market').agg(
    F.expr('percentile_approx(roll_std_14 / (roll_mean_14 + 0.000001), 0.70)')
    .alias('vol_70pct'))
df = df.join(vol_threshold, 'market', 'left')
df = df.withColumn('high_vol_flag',
    F.when(F.col('vol_ratio') > F.col('vol_70pct'), 1).otherwise(0))
df = df.drop('vol_70pct')

# ── 52-WEEK PRICE RANK (FIXED) ──
df = df.withColumn('price_min_52w',
    F.min('modal_price').over(
        Window.partitionBy('market').orderBy('date').rowsBetween(-365, -1)))
df = df.withColumn('price_max_52w',
    F.max('modal_price').over(
        Window.partitionBy('market').orderBy('date').rowsBetween(-365, -1)))
df = df.withColumn('price_rank_52w',
    (F.col('modal_price') - F.col('price_min_52w')) /
    (F.col('price_max_52w') - F.col('price_min_52w') + F.lit(1e-6)))
df = df.drop('price_min_52w', 'price_max_52w')

# ── PRICE VS ROLLING ──
df = df.withColumn('price_vs_roll7',
    F.col('modal_price') / (F.col('roll_mean_7') + 1e-6))
df = df.withColumn('price_vs_roll30',
    F.col('modal_price') / (F.col('roll_mean_30') + 1e-6))

# ── DISTRICT MEDIAN (weekly) ──
df = df.withColumn('district_med_7d',
    F.avg('modal_price').over(
        Window.partitionBy('district', 'year', 'week')
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)))
df = df.withColumn('price_vs_district',
    F.col('modal_price') / (F.col('district_med_7d') + 1e-6))

# ── CATEGORICAL ENCODINGS ──
from pyspark.ml.feature import StringIndexer
from pyspark.ml import Pipeline

cat_cols = ['state', 'district', 'market']
indexers = [
    StringIndexer(inputCol=c, outputCol=c.capitalize()+'_Enc', handleInvalid='keep')
    for c in cat_cols
]
pipeline = Pipeline(stages=indexers)
df = pipeline.fit(df).transform(df)

# ── DROP NULL ROWS ──
df = df.dropna(subset=['lag_1', 'lag_7', 'lag_14', 'roll_mean_7'])

# ── WRITE GOLD PARQUET ──
df.write.mode('overwrite') \
    .partitionBy('district') \
    .parquet('s3://soybean-mh-features-vishal/features/crop=SOYABEAN/state=MAHARASHTRA/')

print(f'Feature engineering done. Total rows: {df.count()}')
job.commit()