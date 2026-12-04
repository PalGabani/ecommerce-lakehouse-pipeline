#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
submit() {
  spark-submit --master 'local[2]' --driver-memory 3g \
    --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 \
    --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
    --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
    "$@"
}
