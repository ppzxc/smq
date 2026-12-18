#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

soak_seconds=${SOAK_SECONDS:-60}
benchmark_seconds=${BENCHMARK_SECONDS:-3}
benchmark_rounds=${BENCHMARK_ROUNDS:-3}
crash_rounds=${CRASH_ROUNDS:-1}
report_dir=${REPORT_DIR:-build/reports/verification}
mkdir -p "$report_dir"

./gradlew check --no-daemon --console=plain

for ((round = 1; round <= crash_rounds; round++)); do
  ./gradlew cleanTest test --tests 'io.github.ppzxc.smq.SqliteSigkillTest' --no-daemon --console=plain
done

./gradlew soak \
  "-PsoakSeconds=$soak_seconds" \
  "-PsoakReport=$report_dir/soak.json" \
  --no-daemon --console=plain

for ((round = 1; round <= benchmark_rounds; round++)); do
  ./gradlew benchmark \
    "-PbenchmarkSeconds=$benchmark_seconds" \
    "-PbenchmarkReport=$report_dir/benchmark-$round.json" \
    --no-daemon --console=plain
done

docs/verification/check-published-artifact.sh

echo "Verification evidence: $report_dir"
