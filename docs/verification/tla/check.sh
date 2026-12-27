#!/bin/sh
# Model-check the SQLite lease protocol (SqliteLease.tla) with TLC.
# Usage: docs/verification/tla/check.sh [sac|redrive|shared|all]   (default: all)
# Exit status is non-zero when any invariant is violated or TLC does not
# report "Model checking completed. No error has been found.".
set -eu

VERSION=1.7.4
SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/smq-tla"
JAR="$CACHE/tla2tools-$VERSION.jar"
DIR=$(cd "$(dirname "$0")" && pwd)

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

run() {
    name=$1
    echo "== $name"
    WORK=$(mktemp -d)
    # TLC writes its states/ folder into the working directory; keep it out of the repo.
    cp "$DIR/SqliteLease.tla" "$DIR/$name.cfg" "$WORK/"
    status=0
    (cd "$WORK" && java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers auto -deadlock \
        -config "$name.cfg" SqliteLease.tla) >"$WORK/tlc.out" 2>&1 || status=$?
    cat "$WORK/tlc.out"

    violated=0
    if grep -Eq 'Invariant .* is violated' "$WORK/tlc.out"; then
        violated=1
    fi
    completed=0
    if grep -Fq 'Model checking completed. No error has been found.' "$WORK/tlc.out"; then
        completed=1
    fi

    if [ "$violated" -ne 0 ]; then
        echo "FAIL: $name: TLC reported an invariant violation" >&2
    fi
    if [ "$status" -ne 0 ]; then
        echo "FAIL: $name: TLC exited with status $status" >&2
        cleanup
        return "$status"
    fi
    if [ "$violated" -ne 0 ]; then
        cleanup
        return 1
    fi
    if [ "$completed" -eq 0 ]; then
        echo "FAIL: $name: TLC did not report successful completion" >&2
        cleanup
        return 1
    fi
    cleanup
    return 0
}

case "${1:-all}" in
    sac) run SqliteLeaseSac ;;
    redrive) run SqliteLeaseSacRedrive ;;
    shared) run SqliteLeaseShared ;;
    all) run SqliteLeaseSac && run SqliteLeaseSacRedrive && run SqliteLeaseShared ;;
    *) echo "usage: $0 [sac|redrive|shared|all]" >&2; exit 2 ;;
esac
