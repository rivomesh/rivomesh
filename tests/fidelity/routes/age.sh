#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/../../.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
cp="$out:${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}"
extra=()
if [[ ${FD_CUTS:-1} == 1 ]]; then
  sed -e 's/SinkAdapter.SnapshotCheckpoint cp=/io.github.rivomesh.PairCuts.interrupt("journal");SinkAdapter.SnapshotCheckpoint cp=/' \
      -e 's/sink.finishSnapshot(lease.epoch,table,snapshot);/&io.github.rivomesh.PairCuts.interrupt("commit");/' \
      runtime/src/main/java/io/github/rivomesh/cdc/SnapshotDispatcher.java > "$out/SnapshotDispatcher.java"
  extra+=("$out/SnapshotDispatcher.java")
  export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dfd.cuts=true"
fi
javac -proc:none -cp "$cp" -d "$out" tests/fidelity/PairCuts.java tests/fidelity/routes/AgePair.java "${extra[@]}"
python3 tests/fidelity/routes/age.py "$cp"
