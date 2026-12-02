#!/usr/bin/env bash
set -euo pipefail
awk -v stage="$1" 'toupper($3) == "AS" && $4 == stage { sub(/^[^:]*:/, "", $2); print $2; found = 1 } END { exit !found }' \
  "$(dirname "$0")/../tool-versions/Dockerfile"
