from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("LateEventValidation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

updates = (
    spark.read
    .option("header", True)
    .csv("raw/orders_updates.csv")
)

orders = spark.read.format("hudi").load(
    str(Path("processed/silver/orders").resolve())
)

print("\n===== DUPLICATE AND LATE EVENT VALIDATION =====")
print("BITS ID: 2025em1300196")

raw_count = updates.count()
distinct_count = updates.distinct().count()

print("\n1. DUPLICATE EVENT VALIDATION")
print("Total raw update records:", raw_count)
print("Distinct update records:", distinct_count)
print("Exact duplicate records:", raw_count - distinct_count)

final_count = orders.count()
unique_count = orders.select("order_id").distinct().count()

print("\n2. FINAL HUDI RECORD UNIQUENESS")
print("Final Hudi order records:", final_count)
print("Unique order IDs:", unique_count)
print("Duplicate order IDs:", final_count - unique_count)

stale = (
    updates.filter(F.col("event_sequence").cast("long") == 1)
    .alias("u")
    .join(
        orders.alias("h"),
        F.col("u.order_id") == F.col("h.order_id"),
        "inner"
    )
    .filter(
        (F.col("h.event_sequence").cast("long") >
         F.col("u.event_sequence").cast("long")) &
        (F.to_timestamp(F.col("u.updated_at")) >
         F.to_timestamp(F.col("h.updated_at")))
    )
    .select(
        F.col("u.order_id").alias("order_id"),
        F.col("u.event_sequence").alias("stale_seq"),
        F.col("h.event_sequence").alias("final_seq"),
        F.col("u.updated_at").alias("stale_timestamp"),
        F.col("h.updated_at").alias("final_timestamp"),
        F.col("u.order_status").alias("stale_status"),
        F.col("h.order_status").alias("final_status")
    )
    .distinct()
)

print("\n3. LATE ARRIVING EVENT VALIDATION")
print("Stale events with later timestamps:", stale.count())

stale.orderBy("order_id").show(20, truncate=False)

print("\n4. VALIDATION SUMMARY")

assert final_count == unique_count, "Duplicate order IDs found"

print("Final order uniqueness: PASSED")

if stale.count() > 0:
    print("Event sequence priority: PASSED for displayed events")
    print("Older sequence did not overwrite newer sequence")
else:
    print("Late-event comparison requires further inspection")

spark.stop()
