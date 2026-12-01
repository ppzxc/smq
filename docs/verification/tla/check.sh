#!/bin/sh
# Model-check the SQLite lease protocol (SqliteLease.tla) with TLC.
# Usage: docs/verification/tla/check.sh [sac|shared|all]   (default: all)
# Exit status is non-zero when any invariant is violated.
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

run() {
    echo "== $1"
    # TLC writes its states/ folder into the working directory; keep it out of the repo.
    work=$(mktemp -d)
    cp "$DIR/SqliteLease.tla" "$DIR/$1.cfg" "$work/"
    (cd "$work" && java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers auto -deadlock \
        -config "$1.cfg" SqliteLease.tla) || status=$?
    rm -rf "$work"
    return "${status:-0}"
}

case "${1:-all}" in
    sac) run SqliteLeaseSac ;;
    shared) run SqliteLeaseShared ;;
    all) run SqliteLeaseSac && run SqliteLeaseShared ;;
    *) echo "usage: $0 [sac|shared|all]" >&2; exit 2 ;;
esac
