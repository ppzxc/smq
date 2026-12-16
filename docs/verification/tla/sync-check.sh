#!/bin/sh
# Report covered Java files that changed since the verify skill's
# "Last confirmed in sync at commit" marker.
#
# Usage: docs/verification/tla/sync-check.sh [--check]
#
# The default mode is informational and exits 0 even when the marker is stale.
# --check exits 1 when a covered file changed, for future CI enforcement.
set -eu

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(git -C "$DIR" rev-parse --show-toplevel)

mode=info
case "${1:-}" in
    "") ;;
    --check) mode=check ;;
    *) echo "usage: $0 [--check]" >&2; exit 2 ;;
esac

SKILL="$ROOT/.agents/skills/verify-sqlite-lease/SKILL.md"
if [ ! -f "$SKILL" ]; then
    SKILL=
fi

if [ -z "$SKILL" ]; then
    echo "sync-check: verify skill not found; skipping" >&2
    [ "$mode" = check ] && exit 2
    exit 0
fi

sync_commit=$(sed -n 's/^Last confirmed in sync at commit \*\*\([0-9a-fA-F]\{7,40\}\)\*\*\..*/\1/p' "$SKILL")
if [ -z "$sync_commit" ]; then
    echo "sync-check: no 'Last confirmed in sync at commit' marker in $SKILL" >&2
    [ "$mode" = check ] && exit 2
    exit 0
fi

if ! git -C "$ROOT" cat-file -e "$sync_commit^{commit}" 2>/dev/null; then
    echo "sync-check: commit $sync_commit is not in this clone; cannot compare" >&2
    [ "$mode" = check ] && exit 2
    exit 0
fi

changed=$(git -C "$ROOT" diff --name-only "$sync_commit" -- \
    src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteStorage.java \
    src/main/java/io/github/ppzxc/smq/storage/sqlite/SqlitePull.java \
    src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteQueues.java \
    src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteSettle.java \
    src/main/java/io/github/ppzxc/smq/storage/sqlite/QueueCounters.java \
    src/main/java/io/github/ppzxc/smq/storage/DeadLetters.java \
    src/main/java/io/github/ppzxc/smq/storage/Disposition.java \
    src/main/java/io/github/ppzxc/smq/OutgoingMessage.java)

echo "sync-check: marker $sync_commit (${SKILL#"$ROOT"/})"
if [ -z "$changed" ]; then
    echo "sync-check: no covered Java file changed since $sync_commit"
else
    echo "sync-check: covered Java files changed since $sync_commit:"
    printf '%s\n' "$changed" | sed 's/^/  /'
    echo "sync-check: compare the diff with the skill's coverage table; move the marker only after review"
    if [ "$mode" = check ]; then
        exit 1
    fi
fi
exit 0