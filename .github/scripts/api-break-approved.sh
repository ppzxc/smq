#!/usr/bin/env bash
set -euo pipefail

label="api-break-approved"

if [ -z "${GH_TOKEN:-}" ] || [ -z "${REPO:-}" ]; then
  echo "api-break-approved: GH_TOKEN and REPO are required; running apiCompatibility" >&2
  exit 1
fi

if [ "${EVENT_NAME:-}" = "pull_request" ] && [ -n "${PR_NUMBER:-}" ]; then
  if ! labels=$(gh api "repos/$REPO/pulls/$PR_NUMBER" --jq '.labels[].name' 2>/dev/null); then
    echo "api-break-approved: could not read pull request $PR_NUMBER labels; running apiCompatibility" >&2
    exit 1
  fi
else
  if [ -z "${SHA:-}" ]; then
    echo "api-break-approved: SHA is required; running apiCompatibility" >&2
    exit 1
  fi
  if ! labels=$(gh api "repos/$REPO/commits/$SHA/pulls" --jq '.[].labels[].name' 2>/dev/null); then
    echo "api-break-approved: could not read commit $SHA pull requests; running apiCompatibility" >&2
    exit 1
  fi
fi

if printf '%s\n' "$labels" | grep -Fxq "$label"; then
  echo "api-break-approved: label $label found; skipping apiCompatibility"
  exit 0
fi

echo "api-break-approved: label $label not found; running apiCompatibility"
exit 1
