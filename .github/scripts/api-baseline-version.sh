#!/usr/bin/env bash
set -euo pipefail

baseline_tag=$(gh release view --repo "$REPO" --json tagName --jq .tagName)
printf '%s\n' "${baseline_tag#v}"
