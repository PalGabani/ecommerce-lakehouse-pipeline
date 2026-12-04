#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common_submit.sh"
submit src/validate_late_events.py
