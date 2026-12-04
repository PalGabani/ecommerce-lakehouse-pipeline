from common import *
from lakehouse_implementation import snapshot

def run(spark):
    orders=snapshot(spark,cfg['orders']['output_path']); inventory=snapshot(spark,cfg['inventory']['output_path']); movements=snapshot(spark,cfg['inventory']['movements_output'])
    orders.createOrReplaceTempView('orders'); inventory.createOrReplaceTempView('inventory'); movements.createOrReplaceTempView('movements')
    queries={
      'order_status_summary': 'SELECT order_status, COUNT(*) AS total_orders FROM orders GROUP BY order_status ORDER BY order_status',
      'paid_revenue': "SELECT COUNT(*) AS paid_orders, ROUND(SUM(quantity * CAST(unit_price AS DECIMAL(18,2))),2) AS paid_revenue FROM orders WHERE payment_status='PAID'",
      'top_products': f"SELECT product_id, SUM(quantity) AS total_quantity FROM orders WHERE order_status <> 'CANCELLED' GROUP BY product_id ORDER BY total_quantity DESC, product_id LIMIT {int(cfg['analytics']['top_n'])}",
      'low_stock_products': f"SELECT product_id, product_name, warehouse_id, available_quantity FROM inventory WHERE available_quantity < {int(cfg['analytics']['low_stock_threshold'])} ORDER BY available_quantity, product_id",
      'paid_unshipped_orders': "SELECT order_id, product_id, order_status, payment_status, quantity, unit_price FROM orders WHERE payment_status='PAID' AND order_status IN ('PLACED','CONFIRMED') ORDER BY order_id",
      'inventory_movement_summary': "SELECT movement_type, COUNT(*) AS movement_count, SUM(quantity) AS total_quantity, SUM(CASE WHEN movement_type IN ('RETURN','RESTOCK') THEN quantity ELSE -quantity END) AS net_stock_change FROM movements GROUP BY movement_type ORDER BY movement_type",
      'cancelled_paid_orders': "SELECT order_id, order_status, payment_status FROM orders WHERE order_status='CANCELLED' AND payment_status='PAID' ORDER BY order_id"}
    for name,query in queries.items(): csv_report(spark.sql(query),name)

if __name__=='__main__':
    spark=spark_session('Lakehouse analytics'); run(spark); spark.stop()
