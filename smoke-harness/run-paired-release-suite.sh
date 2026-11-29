#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT_DIR"

REFERENCE_REVISION=${1:?usage: run-paired-release-suite.sh <reference-revision> <candidate-revision> <screen|confirmation> <report-dir> [screen-analysis.json]}
CANDIDATE_REVISION=${2:?usage: run-paired-release-suite.sh <reference-revision> <candidate-revision> <screen|confirmation> <report-dir> [screen-analysis.json]}
STAGE=${3:?usage: run-paired-release-suite.sh <reference-revision> <candidate-revision> <screen|confirmation> <report-dir> [screen-analysis.json]}
REPORT_DIR=${4:?usage: run-paired-release-suite.sh <reference-revision> <candidate-revision> <screen|confirmation> <report-dir> [screen-analysis.json]}
SCREEN_ANALYSIS=${5:-}
REFERENCE_KIND=${SMQ_REFERENCE_KIND:-unspecified}
REFERENCE_REF=${SMQ_REFERENCE_REF:-$REFERENCE_REVISION}

if [[ "$STAGE" != "screen" && "$STAGE" != "confirmation" ]]; then
    echo "stage must be screen or confirmation" >&2
    exit 1
fi
if [[ "$STAGE" == "confirmation" && -z "$SCREEN_ANALYSIS" ]]; then
    echo "confirmation requires the screening analysis JSON" >&2
    exit 1
fi
if [[ -n "$(git status --porcelain)" ]]; then
    echo "paired benchmark requires a clean checkout" >&2
    exit 1
fi

REFERENCE_REVISION=$(git rev-parse --verify "$REFERENCE_REVISION^{commit}")
CANDIDATE_REVISION=$(git rev-parse --verify "$CANDIDATE_REVISION^{commit}")
CURRENT_REVISION=$(git rev-parse HEAD)
if [[ "$CANDIDATE_REVISION" != "$CURRENT_REVISION" ]]; then
    echo "candidate revision must be the current checkout: $CURRENT_REVISION" >&2
    exit 1
fi

HOST=$(hostname -f)
if [[ "$HOST" != "ns0270.nanoit.kr" ]]; then
    echo "paired benchmark must run on ns0270.nanoit.kr; current host is $HOST" >&2
    exit 1
fi
export SMQ_BENCHMARK_HOST="$HOST"

if [[ "$REPORT_DIR" != /* ]]; then
    REPORT_DIR="$ROOT_DIR/$REPORT_DIR"
fi
if [[ "$REPORT_DIR" =~ [[:space:]] ]]; then
    echo "report directory path must not contain whitespace" >&2
    exit 1
fi
mkdir -p "$REPORT_DIR/reference/samples" "$REPORT_DIR/candidate/samples" "$REPORT_DIR/worktrees"
FILESYSTEM=$(stat -f -c '%T' "$REPORT_DIR")
if [[ "$FILESYSTEM" != "xfs" ]]; then
    echo "paired report directory must use xfs; current filesystem is $FILESYSTEM" >&2
    exit 1
fi

REFERENCE_TREE="$REPORT_DIR/worktrees/reference"
CANDIDATE_TREE="$REPORT_DIR/worktrees/candidate"
REFERENCE_TREE_CREATED=0
CANDIDATE_TREE_CREATED=0
for tree in "$REFERENCE_TREE" "$CANDIDATE_TREE"; do
    if [[ -e "$tree" || -L "$tree" ]]; then
        echo "refusing to reuse existing worktree path: $tree" >&2
        exit 1
    fi
done
cleanup_worktrees() {
    if (( REFERENCE_TREE_CREATED )); then
        git worktree remove --force "$REFERENCE_TREE" >/dev/null 2>&1 || true
    fi
    if (( CANDIDATE_TREE_CREATED )); then
        git worktree remove --force "$CANDIDATE_TREE" >/dev/null 2>&1 || true
    fi
}
trap cleanup_worktrees EXIT

git worktree add --detach "$REFERENCE_TREE" "$REFERENCE_REVISION"
REFERENCE_TREE_CREATED=1
git worktree add --detach "$CANDIDATE_TREE" "$CANDIDATE_REVISION"
CANDIDATE_TREE_CREATED=1
(cd "$REFERENCE_TREE" && ./gradlew jar)
(cd "$CANDIDATE_TREE" && ./gradlew jar)

find_product_jar() {
    local project_dir=$1
    find "$project_dir/build/libs" -maxdepth 1 -type f -name 'smq-*.jar' ! -name '*-sources.jar' -print -quit
}
REFERENCE_JAR=$(find_product_jar "$REFERENCE_TREE")
CANDIDATE_JAR=$(find_product_jar "$CANDIDATE_TREE")
if [[ -z "$REFERENCE_JAR" || -z "$CANDIDATE_JAR" ]]; then
    echo "could not find both built smq jars" >&2
    exit 1
fi

REPEATS=3
CONDITIONS=()
if [[ "$STAGE" == "confirmation" ]]; then
    REPEATS=10
    mapfile -t CONDITIONS < <(python3 - "$SCREEN_ANALYSIS" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    analysis = json.load(source)
conditions = analysis.get("requiredConfirmationConditions", [])
if not conditions:
    raise SystemExit("screening report contains no conditions requiring confirmation")
for condition in conditions:
    print(condition)
PY
)
else
    for durability in PROCESS_CRASH POWER_LOSS; do
        for queue_kind in DEFAULT MAX_DELIVERIES SINGLE_ACTIVE_CONSUMER LEASED_HEAD; do
            for depth in EMPTY BACKLOG; do
                CONDITIONS+=("$durability/$queue_kind/$depth")
            done
        done
    done
fi

run_sample() {
    local side=$1
    local revision=$2
    local jar=$3
    local repeat=$4
    local durability=$5
    local queue_kind=$6
    local depth=$7
    local sample_dir="$REPORT_DIR/$side/samples"
    local output="$sample_dir/round-$repeat-$durability-$queue_kind-$depth.json"
    local work="$REPORT_DIR/work/$side/round-$repeat-$durability-$queue_kind-$depth"
    mkdir -p "$work"
    echo "paired $STAGE sample $repeat $side $durability $queue_kind $depth"
    ./gradlew -p "$ROOT_DIR/smoke-harness" run \
        -PsmqJar="$jar" \
        -PsmokeRevision="$revision" \
        --args="backlog --durability $durability --queue-kind $queue_kind --depth $depth --backlog-count 1000000 --duration-ms 10000 --warmup-ms 3000 --repeat 1 --payload-bytes 256 --batch-size 100 --chunk-size 100 --publishers 1 --consumers 1 --output $output --work-dir $work"
}

for ((repeat = 1; repeat <= REPEATS; repeat++)); do
    for condition in "${CONDITIONS[@]}"; do
        IFS=/ read -r durability queue_kind depth <<< "$condition"
        if (( repeat % 2 == 1 )); then
            run_sample reference "$REFERENCE_REVISION" "$REFERENCE_JAR" "$repeat" "$durability" "$queue_kind" "$depth"
            run_sample candidate "$CANDIDATE_REVISION" "$CANDIDATE_JAR" "$repeat" "$durability" "$queue_kind" "$depth"
        else
            run_sample candidate "$CANDIDATE_REVISION" "$CANDIDATE_JAR" "$repeat" "$durability" "$queue_kind" "$depth"
            run_sample reference "$REFERENCE_REVISION" "$REFERENCE_JAR" "$repeat" "$durability" "$queue_kind" "$depth"
        fi
    done
done

CONDITIONS_FILE="$REPORT_DIR/conditions.json"
python3 - "$CONDITIONS_FILE" "$STAGE" "${CONDITIONS[@]}" <<'PY'
import json
import sys

path, stage, *conditions = sys.argv[1:]
if stage == "screen":
    conditions = [f"{durability}/{queue}/{depth}"
                  for durability in ("PROCESS_CRASH", "POWER_LOSS")
                  for queue in ("DEFAULT", "MAX_DELIVERIES", "SINGLE_ACTIVE_CONSUMER", "LEASED_HEAD")
                  for depth in ("EMPTY", "BACKLOG")]
with open(path, "w", encoding="utf-8") as destination:
    json.dump({"conditions": conditions}, destination, indent=2)
    destination.write("\n")
PY

python3 - "$REPORT_DIR/measurement-manifest.json" "$STAGE" "$REFERENCE_REVISION" \
    "$CANDIDATE_REVISION" "$HOST" "$FILESYSTEM" "$REFERENCE_KIND" "$REFERENCE_REF" \
    "${CONDITIONS[@]}" <<'PY'
import json
import sys

path, stage, reference, candidate, host, filesystem, reference_kind, reference_ref, *conditions = sys.argv[1:]
with open(path, "w", encoding="utf-8") as destination:
    json.dump({
        "schemaVersion": 1,
        "stage": stage,
        "referenceKind": reference_kind,
        "referenceRef": reference_ref,
        "referenceRevision": reference,
        "candidateRevision": candidate,
        "host": host,
        "filesystem": filesystem,
        "repeatsPerCondition": 3 if stage == "screen" else 10,
        "conditionKeys": conditions,
        "pairingOrder": "reference-first on odd pairs; candidate-first on even pairs",
        "compatibilityShim": "The current public-API harness is used for both product JARs; its optional snapshot reflection is outside BacklogRunner.",
    }, destination, indent=2)
    destination.write("\n")
PY

AGGREGATE_REPEATS=3
if [[ "$STAGE" == "confirmation" ]]; then
    AGGREGATE_REPEATS=10
fi
for side in reference candidate; do
    python3 "$ROOT_DIR/smoke-harness/release_gate.py" aggregate \
        --report-dir "$REPORT_DIR/$side/samples" \
        --repeats "$AGGREGATE_REPEATS" \
        --conditions-file "$CONDITIONS_FILE" \
        --allow-external-revision \
        --output "$REPORT_DIR/$side/backlog-report.json"
done

if [[ "$STAGE" == "screen" ]]; then
    python3 "$ROOT_DIR/smoke-harness/release_gate.py" analyze \
        --reference-report "$REPORT_DIR/reference/backlog-report.json" \
        --candidate-report "$REPORT_DIR/candidate/backlog-report.json" \
        --stage screen \
        --manifest "$REPORT_DIR/measurement-manifest.json" \
        --output "$REPORT_DIR/screen-analysis.json"
else
    python3 "$ROOT_DIR/smoke-harness/release_gate.py" analyze \
        --reference-report "$REPORT_DIR/reference/backlog-report.json" \
        --candidate-report "$REPORT_DIR/candidate/backlog-report.json" \
        --stage confirmation \
        --conditions-file "$CONDITIONS_FILE" \
        --manifest "$REPORT_DIR/measurement-manifest.json" \
        --output "$REPORT_DIR/confirmation-analysis.json"
fi
