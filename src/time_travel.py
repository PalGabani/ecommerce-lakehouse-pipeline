from common import *
import json

def run(spark):
    with open(path('processed/silver/order_commits.json')) as f: commits=json.load(f)
    p=path(cfg['orders']['output_path'])
    before=spark.read.format('hudi').option('as.of.instant',commits['initial']).load(p)
    after=spark.read.format('hudi').option('as.of.instant',commits['updated']).load(p)
    print('Historical commit:',commits['initial'],'rows:',before.count())
    print('Updated commit:',commits['updated'],'rows:',after.count())
    old=before.select('order_id',F.col('order_status').alias('previous_order_status'),F.col('payment_status').alias('previous_payment_status'),F.col('event_sequence').alias('previous_sequence'))
    new=after.select('order_id','order_status','payment_status','event_sequence')
    comparison=old.join(new,'order_id').filter((F.col('previous_order_status')!=F.col('order_status')) | (F.col('previous_payment_status')!=F.col('payment_status'))).orderBy('order_id')
    assert comparison.count()>=2, 'Expected at least two changed orders'
    assert old.join(new,'order_id').filter('event_sequence < previous_sequence').count()==0
    csv_report(comparison,'historical_order_changes')
    comparison.show(2,False)

if __name__=='__main__':
    spark=spark_session('Hudi historical analysis'); run(spark); spark.stop()
