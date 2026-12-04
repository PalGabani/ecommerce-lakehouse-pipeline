from common import *

SCHEMAS = {
 'orders': dict(order_id='string', customer_id='string', product_id='string', quantity='int', unit_price='double', order_status='string', payment_status='string', order_date='timestamp', updated_at='timestamp', event_sequence='int'),
 'inventory': dict(product_id='string', product_name='string', category='string', available_quantity='int', warehouse_id='string', updated_at='timestamp', event_sequence='int'),
 'movements': dict(movement_id='string', product_id='string', movement_type='string', quantity='int', movement_date='timestamp', updated_at='timestamp', event_sequence='int')}
KEYS = {'orders':'order_id','inventory':'product_id','movements':'movement_id'}

def quarantine(df, name):
    df.write.mode('overwrite').parquet(path(cfg['quarantine']['output_path']+'/'+name))

def clean(spark, name, kind):
    raw = spark.read.parquet(path(cfg['bronze']+'/'+name))
    df = raw.withColumn('_original', F.struct(*raw.columns))
    for c,t in SCHEMAS[kind].items():
        v = F.trim(F.col(c))
        if t == 'timestamp':
            v = F.to_timestamp(v, 'yyyy-MM-dd HH:mm:ss')
        elif t == 'int':
            v = F.when(v.rlike(r'^[+-]?\d+$'), v.cast(t))
        elif t == 'string':
            v = F.when(v != '', v)
            if c.endswith('_id') or c.endswith('_status') or c in ('category','movement_type'):
                v = F.upper(v)
        else:
            v = v.cast(t)
        df = df.withColumn(c, v)
    rules = []
    def check(condition, reason):
        rules.append(F.when(~F.coalesce(condition, F.lit(False)), F.lit(reason)))
    for c in set([KEYS[kind], 'product_id']):
        check(F.col(c).isNotNull(), c+'_missing')
    for c,t in SCHEMAS[kind].items():
        if t == 'timestamp': check(F.col(c).isNotNull(), c+'_invalid')
    check(F.col('event_sequence') > 0, 'event_sequence_invalid')
    if kind == 'orders':
        check(F.col('quantity') > 0, 'quantity_nonpositive')
        check((F.col('unit_price') >= 0) & ~F.isnan('unit_price') & (F.col('unit_price') != float('inf')), 'unit_price_invalid')
        check(F.col('order_status').isin('PLACED','CONFIRMED','SHIPPED','DELIVERED','CANCELLED'), 'order_status_invalid')
        check(F.col('payment_status').isin('PENDING','PAID','FAILED','REFUNDED'), 'payment_status_invalid')
    elif kind == 'inventory':
        check(F.col('available_quantity') >= 0, 'available_quantity_negative')
        check(F.col('category').isin(cfg['inventory']['categories']), 'category_invalid')
    else:
        check(F.col('quantity') > 0, 'quantity_nonpositive')
        check(F.col('movement_type').isin('PURCHASE','RETURN','RESTOCK','DAMAGE'), 'movement_type_invalid')
    df = df.withColumn('dq_failure_reason', F.concat_ws('; ', *rules)).cache()
    rejected = df.filter(F.col('dq_failure_reason') != '').select('_original.*','dq_failure_reason')
    quarantine(rejected, name)
    valid = df.filter(F.col('dq_failure_reason') == '').drop('_original','dq_failure_reason')
    unique = latest(valid, KEYS[kind]).cache()
    print(f'DQ {name}: input={df.count()}, rejected={rejected.count()}, accepted_before_dedup={valid.count()}, deduplicated={valid.count()-unique.count()}, retained={unique.count()}')
    df.unpersist()
    return unique
