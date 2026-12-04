from common import *
from data_quality import SCHEMAS

def run(spark):
    for name, source in SOURCES.items():
        raw = spark.read.option('header', True).option('mode', 'FAILFAST').csv(path(source))
        kind = 'orders' if name.startswith('orders') else ('movements' if name.endswith('movements') else 'inventory')
        if set(raw.columns) != set(SCHEMAS[kind]):
            raise ValueError(f'Unexpected schema: {name}: {raw.columns}')
        print(f'{name}: rows={raw.count()}, exact duplicates={raw.count()-raw.distinct().count()}')
        raw.select(*[F.sum(F.when(F.col(c).isNull() | (F.trim(c)=='') ,1).otherwise(0)).alias(c) for c in raw.columns]).show(truncate=False)
        raw.write.mode('overwrite').parquet(path(cfg['bronze']+'/'+name))

if __name__ == '__main__':
    spark = spark_session('Bronze ingestion')
    run(spark)
    spark.stop()
