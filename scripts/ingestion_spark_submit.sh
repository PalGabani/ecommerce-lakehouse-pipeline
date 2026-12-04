#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common_submit.sh"
submit src/data_ingestion.py
