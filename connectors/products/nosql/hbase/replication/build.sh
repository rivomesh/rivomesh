#!/bin/sh
set -eu
: "${HBASE_HOME:?Set HBASE_HOME to the matching HBase distribution}"
dir=$(cd "$(dirname "$0")" && pwd)
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT
javac --release 8 -proc:none -cp "$HBASE_HOME/lib/*" -d "$classes" \
    "$dir/OrderedWalEndpoint.java" "$dir/SeedFeed.java" "$dir/NativeCells.java" "$dir/NativeCellWriter.java"
jar cf "${1:-rivomesh-hbase-wal.jar}" -C "$classes" .
