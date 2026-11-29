#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT_DIR"
REVISION=$(git rev-parse HEAD)
if [ -n "$(git status --porcelain)" ]; then
    echo "release benchmark requires a clean checkout at $REVISION" >&2
    exit 1
fi

REPORT_DIR=${SMQ_RELEASE_REPORT_DIR:-"build/release-benchmark/$REVISION"}
if [[ "$REPORT_DIR" != /* ]]; then
    REPORT_DIR="$ROOT_DIR/$REPORT_DIR"
fi
BASELINE=${SMQ_RELEASE_BASELINE:-"$ROOT_DIR/smoke-harness/release-baseline.json"}

REFERENCE_DATA=$(python3 - "$BASELINE" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as source:
    baseline = json.load(source)
kind = baseline.get("referenceKind")
if kind not in {"approved-release", "green-main"}:
    raise SystemExit("baseline must identify an approved release or green main revision")
revision = baseline.get("sourceRevision")
if not isinstance(revision, str) or len(revision) != 40:
    raise SystemExit("baseline must record a full reference source revision")
reference = baseline.get("referenceRef")
if not isinstance(reference, str) or not reference:
    raise SystemExit("baseline must record its release tag or green-main reference")
print(revision)
print(kind)
print(reference)
PY
)
mapfile -t REFERENCE_META <<< "$REFERENCE_DATA"
REFERENCE_REVISION=${REFERENCE_META[0]}
export SMQ_REFERENCE_KIND=${REFERENCE_META[1]}
export SMQ_REFERENCE_REF=${REFERENCE_META[2]}
PAIR_DIR="$REPORT_DIR/paired"
"$ROOT_DIR/smoke-harness/run-paired-release-suite.sh" \
    "$REFERENCE_REVISION" "$REVISION" screen "$PAIR_DIR"

SCREEN_ANALYSIS="$PAIR_DIR/screen-analysis.json"
CONFIRMATION_ANALYSIS="$PAIR_DIR/confirmation-analysis.json"
NEEDS_CONFIRMATION=$(python3 - "$SCREEN_ANALYSIS" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as source:
    analysis = json.load(source)
print("yes" if analysis.get("requiredConfirmationConditions") else "no")
PY
)
if [[ "$NEEDS_CONFIRMATION" == "yes" ]]; then
    "$ROOT_DIR/smoke-harness/run-paired-release-suite.sh" \
        "$REFERENCE_REVISION" "$REVISION" confirmation "$REPORT_DIR/confirmation" "$SCREEN_ANALYSIS"
    python3 "$ROOT_DIR/smoke-harness/release_gate.py" finalize \
        --screen-analysis "$SCREEN_ANALYSIS" \
        --confirmation-analysis "$REPORT_DIR/confirmation/confirmation-analysis.json" \
        --output "$REPORT_DIR/statistical-analysis.json"
else
    python3 "$ROOT_DIR/smoke-harness/release_gate.py" finalize \
        --screen-analysis "$SCREEN_ANALYSIS" \
        --output "$REPORT_DIR/statistical-analysis.json"
fi

cp "$PAIR_DIR/candidate/backlog-report.json" "$REPORT_DIR/backlog-report.json"
python3 - "$REPORT_DIR/backlog-report.json" "$REPORT_DIR/statistical-analysis.json" "$BASELINE" <<'PY'
import json
import sys
from pathlib import Path

report_path, analysis_path, baseline_path = map(Path, sys.argv[1:])
report = json.loads(report_path.read_text(encoding="utf-8"))
analysis = json.loads(analysis_path.read_text(encoding="utf-8"))
baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
report["statisticalAnalysis"] = analysis
report["baselineReference"] = {
    "kind": baseline["referenceKind"],
    "reference": baseline.get("referenceRef"),
    "revision": baseline["sourceRevision"],
}
report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY

python3 "$ROOT_DIR/smoke-harness/release_gate.py" check \
    --report "$REPORT_DIR/backlog-report.json" \
    --baseline "$BASELINE" \
    --expected-revision "$REVISION"
echo "release report: $REPORT_DIR/backlog-report.json"
echo "paired analysis: $REPORT_DIR/statistical-analysis.json"

python3 - "$PAIR_DIR/work" "$REPORT_DIR/confirmation/work" <<'PY'
import shutil
import sys
from pathlib import Path
for value in sys.argv[1:]:
    work = Path(value)
    if work.exists():
        shutil.rmtree(work)
PY
