#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common_submit.sh"
submit src/consumption_analytics.py
