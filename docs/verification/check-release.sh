#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

soak_seconds=${SOAK_SECONDS:-60}
benchmark_seconds=${BENCHMARK_SECONDS:-3}
benchmark_rounds=${BENCHMARK_ROUNDS:-3}
crash_rounds=${CRASH_ROUNDS:-1}
report_base=${REPORT_DIR:-build/reports/verification}
report_dir="$report_base/$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p "$report_dir"
{
  echo "commit=$(git rev-parse HEAD)"
  echo "soakSeconds=$soak_seconds"
  echo "benchmarkSeconds=$benchmark_seconds"
  echo "benchmarkRounds=$benchmark_rounds"
  echo "crashRounds=$crash_rounds"
} > "$report_dir/run.txt"

./gradlew check --no-daemon --console=plain

for ((round = 1; round <= crash_rounds; round++)); do
  ./gradlew cleanTest test --no-build-cache --tests 'io.github.ppzxc.smq.SqliteSigkillTest' --no-daemon --console=plain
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

SMQ_ARTIFACT_REPORT="$report_dir/published-artifact.txt" docs/verification/check-published-artifact.sh

echo "Verification evidence: $report_dir"
