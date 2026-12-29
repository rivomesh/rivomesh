#!/bin/sh
# Run with a packaged runtime and JDK 21. Load the optional CSV connector for this test only.
set -eu
cd "$(dirname "$0")/../../.."
jar=${1:?provide a packaged application jar}
scratch=$(mktemp -d)
trap 'python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1])" "$scratch"' EXIT
export RIVOMESH_CSV_ROOT="$scratch/csv" RIVOMESH_PARQUET_ROOT="$scratch/parquet"
mkdir "$RIVOMESH_CSV_ROOT" "$RIVOMESH_PARQUET_ROOT"
csv=connectors/products/lakehouse/csv/src/main
javac --release 21 -proc:none -cp "$jar" -d "$scratch" \
  "$csv"/java/io/github/rivomesh/example/csv/*.java tests/fixtures/workspace/MountedFileProbe.java tests/fixtures/workspace/InterruptedPublication.java
java -cp "$scratch:$csv/resources:$jar" io.github.rivomesh.platform.MountedFileProbe
java -cp "$scratch:$csv/resources:$jar" io.github.rivomesh.example.csv.InterruptedPublication
