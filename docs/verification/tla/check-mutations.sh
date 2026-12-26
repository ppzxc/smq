#!/bin/sh
# Mutation-check the SQLite lease model. Each mutation in the verify skill
# (.agents/skills/verify-sqlite-lease/SKILL.md) is applied to a temporary copy
# of SqliteLease.tla. The relevant config(s) must report the expected invariant
# violation; a mutation that survives, or fails for another reason, fails this
# script.
#
# Usage: docs/verification/tla/check-mutations.sh
set -eu

VERSION=1.7.4
SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/smq-tla"
JAR="$CACHE/tla2tools-$VERSION.jar"
DIR=$(cd "$(dirname "$0")" && pwd)
MODEL=SqliteLease.tla

if [ ! -f "$JAR" ]; then
    mkdir -p "$CACHE"
    curl -sSL -o "$JAR.part" "https://github.com/tlaplus/tlaplus/releases/download/v$VERSION/tla2tools.jar"
    mv "$JAR.part" "$JAR"
fi
echo "$SHA256  $JAR" | sha256sum -c --quiet -

WORK=
cleanup() {
    if [ -n "${WORK:-}" ]; then
        rm -rf "$WORK"
        WORK=
    fi
}
trap cleanup 0
trap 'exit 1' 1 2 3 15

replace() {
    file=$1
    expression=$2
    tmp="$file.tmp"
    sed "$expression" "$file" >"$tmp"
    mv "$tmp" "$file"
}

mutate() {
    name=$1
    file=$2
    case "$name" in
        extend-sac)
            # Extend without the single active consumer clause.
            replace "$file" 's|Gt(row\[i\]\.deadline, now) \\/ ~Serial(row\[i\]\.q)|TRUE|' ;;
        pullable-dc)
            # Drop delivery_count < ? from PULLABLE_FROM_WHERE.
            replace "$file" 's|rs\[i\]\.dc < Limit(q)|TRUE|' ;;
        move-leased)
            # Swap the e.leased() branch in moveExhausted.
            replace "$file" 's|PromotedDelays(q) - (Cardinality(mv) - mvL)|PromotedDelays(q) - mvL|; s|0 - mvL, 0 - PromotedDelays|0 - (Cardinality(mv) - mvL), 0 - PromotedDelays|' ;;
        barrier-inf)
            # delayBarrier always returns Long.MAX_VALUE.
            replace "$file" 's|Min(D) - 1|INF|' ;;
        holds-token)
            # Ack/NACK/reject/redrive/extend use lease_token IS NOT NULL instead of = ?.
            replace "$file" 's|row\[i\]\.token = t|row[i].token # NULL|' ;;
        token-reuse)
            # nextLeaseToken reuses the previous value.
            replace "$file" 's|tok == leaseSeq + 1|tok == IF leaseSeq = 0 THEN 1 ELSE leaseSeq|' ;;
        reject-origin)
            # Reject inserts a dead letter row that does not reference its source.
            replace "$file" 's|!\.q = "dlq", !\.origin = row\[i\]\.origin|!.q = "dlq", !.origin = 0|' ;;
        redrive-origin)
            # Redrive inserts a row that does not carry the dead letter's message.
            replace "$file" 's|!\.q = "src", !\.origin = row\[i\]\.origin|!.q = "src", !.origin = 0|' ;;
        *)
            echo "unknown mutation: $name" >&2
            return 2 ;;
    esac
}

check_mutation() {
    name=$1
    expected=$2
    shift 2
    for cfg in "$@"; do
        WORK=$(mktemp -d)
        cp "$DIR/$MODEL" "$DIR/$cfg.cfg" "$WORK/"
        cp "$WORK/$MODEL" "$WORK/$MODEL.orig"
        mutate "$name" "$WORK/$MODEL"
        if cmp -s "$WORK/$MODEL.orig" "$WORK/$MODEL"; then
            echo "FAIL: $name did not change $MODEL" >&2
            cleanup
            return 1
        fi
        status=0
        (cd "$WORK" && java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers auto -deadlock \
            -config "$cfg.cfg" "$MODEL") >"$WORK/tlc.out" 2>&1 || status=$?
        if grep -Eq "Invariant $expected is violated" "$WORK/tlc.out"; then
            echo "ok: $name ($cfg) -> $expected"
        else
            echo "FAIL: $name ($cfg): expected $expected violation (TLC exit $status)" >&2
            grep -E 'Invariant .* is violated|Error:|Model checking completed' \
                "$WORK/tlc.out" | sed 's/^/  /' >&2 || true
            cleanup
            return 1
        fi
        cleanup
    done
    return 0
}

failed=0
check_mutation extend-sac SingleActiveLease SqliteLeaseSac || failed=1
check_mutation pullable-dc DeliveryBound SqliteLeaseSac SqliteLeaseShared || failed=1
check_mutation move-leased CountersMatchStored SqliteLeaseSac SqliteLeaseShared || failed=1
check_mutation barrier-inf SingleActiveFifo SqliteLeaseSac || failed=1
check_mutation holds-token StaleLeaseRejected SqliteLeaseSac SqliteLeaseShared || failed=1
check_mutation token-reuse StaleLeaseRejected SqliteLeaseSac SqliteLeaseShared || failed=1
check_mutation reject-origin NoMessageLost SqliteLeaseSac SqliteLeaseShared || failed=1
check_mutation redrive-origin NoMessageLost SqliteLeaseSacRedrive SqliteLeaseShared || failed=1

if [ "$failed" -ne 0 ]; then
    echo "FAIL: a mutation survived or failed for the wrong reason" >&2
    exit 1
fi
echo "All 8 mutations were killed by their expected invariants."