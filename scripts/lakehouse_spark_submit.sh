#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common_submit.sh"
submit src/lakehouse_implementation.py
submit src/time_travel.py
