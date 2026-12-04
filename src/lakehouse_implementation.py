from common import *
from data_quality import clean, quarantine
import json
import shutil

def ordering(df):
    # Sequence dominates timestamp; fixed-width values give lexical ordering.
    return df.withColumn('event_order', F.concat(F.lpad(F.col('event_sequence').cast('string'), 10, '0'), F.date_format('updated_at','yyyyMMddHHmmss')))

def write_hudi(df, table, key, output, initial=False):
    options = {'hoodie.table.name':table,
       'hoodie.datasource.write.table.type':'COPY_ON_WRITE',
       'hoodie.datasource.write.recordkey.field':key,
       'hoodie.datasource.write.precombine.field':'event_order',
       'hoodie.datasource.write.keygenerator.class':'org.apache.hudi.keygen.NonpartitionedKeyGenerator',
       'hoodie.datasource.write.partitionpath.field':'',
       'hoodie.datasource.write.payload.class':'org.apache.hudi.common.model.DefaultHoodieRecordPayload',
       'hoodie.datasource.write.operation':'insert' if initial else 'upsert',
       'hoodie.clean.automatic':'false',
       'hoodie.metadata.enable':'false',
       'hoodie.insert.shuffle.parallelism':'4', 'hoodie.upsert.shuffle.parallelism':'4'}
    ordering(df).write.format('hudi').options(**options).mode('overwrite' if initial else 'append').save(path(output))
    print(f'Hudi {table}: {options["hoodie.datasource.write.operation"]} complete')

def snapshot(spark, output):
    return spark.read.format('hudi').load(path(output))

def run(spark):
    op = cfg['orders']['output_path']; ip = cfg['inventory']['output_path']; mp = cfg['inventory']['movements_output']
    # Rebuild from immutable inputs on each full demonstration run.
    for p in (op,ip,mp):
        if Path(path(p)).exists(): shutil.rmtree(path(p))
    initial = clean(spark,'orders_initial','orders')
    updates = clean(spark,'orders_updates','orders')
    inv = clean(spark,'inventory_initial','inventory')
    movements = clean(spark,'inventory_movements','movements')
    write_hudi(initial,'orders','order_id',op,True)
    base = snapshot(spark,op)
    first = base.agg(F.max('_hoodie_commit_time')).first()[0]
    old = base.select('order_id',F.col('event_order').alias('old_order'))
    candidates = ordering(updates).join(old,'order_id','left')
    accepted = candidates.filter(F.col('old_order').isNull() | (F.col('event_order') > F.col('old_order'))).cache()
    print('Order updates:', 'inserted=',accepted.filter('old_order IS NULL').count(),'updated=',accepted.filter('old_order IS NOT NULL').count(),'stale_or_equal=',candidates.count()-accepted.count())
    write_hudi(accepted.drop('old_order','event_order'),'orders','order_id',op)
    final = snapshot(spark,op)
    second = final.agg(F.max('_hoodie_commit_time')).first()[0]
    assert first != second, 'Expected two different order commits'
    write_hudi(inv,'inventory','product_id',ip,True)
    # Apply each distinct movement once in occurrence order. Reject unknown products
    # and movements that would make stock negative; later valid movements still apply.
    # Group by product and apply ordered movement events on Spark workers.
    def apply_product(item):
        product, (stocks, events) = item
        stock_rows = list(stocks)
        state = stock_rows[0].asDict() if stock_rows else None
        changed = False
        for r in sorted(events, key=lambda x: (x.movement_date,x.updated_at,x.event_sequence,x.movement_id)):
            delta = r.quantity if r.movement_type in ('RETURN','RESTOCK') else -r.quantity
            reason = 'unknown_inventory_product' if state is None else ('negative_stock' if state['available_quantity']+delta<0 else None)
            if reason:
                yield ('rejected', (r.movement_id, reason))
                continue
            state['available_quantity'] += delta
            state['event_sequence'] += 1
            state['updated_at'] = max(state['updated_at'], r.updated_at)
            changed = True
            yield ('accepted', (r.movement_id,))
        if changed:
            yield ('stock', state)
    results = inv.rdd.keyBy(lambda r:r.product_id).cogroup(movements.rdd.keyBy(lambda r:r.product_id)).flatMap(apply_product).cache()
    ids = spark.createDataFrame(results.filter(lambda x:x[0]=='accepted').map(lambda x:x[1]), 'movement_id string')
    reject_reasons = spark.createDataFrame(results.filter(lambda x:x[0]=='rejected').map(lambda x:x[1]), 'movement_id string, dq_failure_reason string')
    inv_updates = spark.createDataFrame(results.filter(lambda x:x[0]=='stock').map(lambda x:x[1]), inv.schema)
    accepted_mov = movements.join(ids,'movement_id','inner')
    raw_mov = spark.read.parquet(path(cfg['bronze']+'/inventory_movements'))
    quarantine(raw_mov.join(reject_reasons,'movement_id','inner'),'movement_business_rules')
    write_hudi(accepted_mov,'movements','movement_id',mp,True)
    changed_count = inv_updates.count()
    if changed_count:
        write_hudi(inv_updates,'inventory','product_id',ip)
    print(f'Movements applied={ids.count()}, rejected_by_stock_rules={reject_reasons.count()}, inventory_products_updated={changed_count}')
    results.unpersist()
    with open(path('processed/silver/order_commits.json'),'w') as f: json.dump({'initial':first,'updated':second},f,indent=2)
    print('Order commit versions:',first,second)
    assert snapshot(spark,ip).filter('available_quantity < 0').count()==0

if __name__=='__main__':
    spark=spark_session('Hudi lakehouse'); run(spark); spark.stop()
