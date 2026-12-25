#!/usr/bin/env bash
# 변경 직전 main(HEAD의 첫 부모)의 JAR을 빌드하고 경로를 출력한다.
set -euo pipefail

base_dir=$(mktemp -d)/base
git worktree add --quiet --detach "$base_dir" HEAD^1
"$base_dir/gradlew" -p "$base_dir" jar --no-daemon --quiet >&2
baseline_jar=("$base_dir"/build/libs/smq-*.jar)
[ -f "${baseline_jar[0]}" ]
printf '%s\n' "${baseline_jar[0]}"
