from pathlib import Path
import yaml
from pyspark.sql import SparkSession, functions as F, Window

ROOT = Path(__file__).resolve().parents[1]
with (ROOT / 'configs/ecommerce_prod.yml').open() as file:
    cfg = yaml.safe_load(file)

def path(p):
    return str(ROOT / p)

def spark_session(name):
    return (SparkSession.builder.appName(name)
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.ansi.enabled', 'false')
            .config('spark.sql.legacy.timeParserPolicy', 'CORRECTED')
            .config('spark.sql.shuffle.partitions', '4').getOrCreate())

SOURCES = {'orders_initial': cfg['orders']['initial_input'],
           'orders_updates': cfg['orders']['updates_input'],
           'inventory_initial': cfg['inventory']['initial_input'],
           'inventory_movements': cfg['inventory']['movements_input']}

def csv_report(df, name):
    # Spark writes a directory containing one CSV part and a success marker.
    df.coalesce(1).write.mode('overwrite').option('header', True).csv(
        path(cfg['analytics']['output_path'] + '/' + name))
    print(name)
    df.show(30, truncate=False)

def latest(df, key):
    fingerprint = F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)])), 256)
    w = Window.partitionBy(key).orderBy(F.desc('event_sequence'), F.desc('updated_at'), fingerprint.desc())
    return df.withColumn('_rank', F.row_number().over(w)).filter('_rank = 1').drop('_rank')
