#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
jar=${1:?pass packaged jar followed by optional live product names}
shift
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
javac -encoding UTF-8 -cp "$jar" -d "$out" "$here"/*.java
java -ea -cp "$out:$jar" BusinessViews
for phase in journal commit resume verify; do
    java -ea -cp "$out:$jar" PublishedSlice "$out/store" "$phase"
done
if (( $# )); then
    python3 "$here/live.py" "$out:$jar" "$@"
fi
