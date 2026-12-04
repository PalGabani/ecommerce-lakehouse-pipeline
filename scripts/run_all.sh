#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p processed/logs
for stage in ingestion lakehouse analytics; do
  bash "scripts/${stage}_spark_submit.sh" 2>&1 | tee "processed/logs/${stage}.log"
done
