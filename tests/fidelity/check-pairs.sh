#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/../.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
csv=connectors/products/lakehouse/csv/src/main
cp="$out:$csv/resources:${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}"
shift || true
extra=()
if [[ ${FD_CUTS:-1} == 1 ]]; then
  sed -e 's/SinkAdapter.SnapshotCheckpoint cp=/io.github.rivomesh.PairCuts.interrupt("journal");SinkAdapter.SnapshotCheckpoint cp=/' \
      -e 's/sink.finishSnapshot(lease.epoch,table,snapshot);/&io.github.rivomesh.PairCuts.interrupt("commit");/' \
      runtime/src/main/java/io/github/rivomesh/cdc/SnapshotDispatcher.java > "$out/SnapshotDispatcher.java"
  extra+=("$out/SnapshotDispatcher.java")
  export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dfd.cuts=true"
fi
javac -proc:none -cp "$cp" -d "$out" "$csv"/java/io/github/rivomesh/example/csv/*.java tests/fidelity/*.java "${extra[@]}"
java -cp "$cp" io.github.rivomesh.cdc.PairGuards
if [[ $# == 0 ]]; then set -- file mongo redis QDRANT ELASTICSEARCH OPENSEARCH; fi
for product in "$@"; do
  case "$product" in
    file|mongo|redis) python3 "tests/fidelity/${product}_pair.py" "$cp";;
    *) python3 tests/fidelity/index_pair.py "$cp" "$product";;
  esac
done
