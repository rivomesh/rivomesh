#!/usr/bin/env bash
# Execute only isolated Docker fixtures. Never reads a saved connection or a tenant.
set -euo pipefail
cd "$(dirname "$0")/../../.."
jar=${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
base=${2:?supply the previous application JAR for the MySQL upgrade check}
out=${3:-target/fidelity-routes}
mkdir -p "$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
shasum -a 256 "$jar" "$base" >"$out/artifacts.sha256"
python3 tests/mysql-native-type-pairing.py --artifact "$jar" --baseline-artifact "$base" \
    --extended --output "$out/mysql.json" 2>&1 | tee "$out/mysql.log"
bash tests/fidelity/routes/age.sh "$jar" 2>&1 | tee "$out/age.log"
bash tests/fidelity/routes/nebula.sh "$jar" 2>&1 | tee "$out/nebula.log"
javac -proc:none -cp "$jar" -d "$work" tests/fidelity/broker/OriginalUpgrade.java tests/fidelity/routes/BrokerRoutes.java
FD_PREVIOUS_JAR="$(realpath "$base")" python3 tests/fidelity/routes/brokers.py "$work:$jar" 2>&1 | tee "$out/brokers.log"
python3 tests/fidelity/routes/cells.py 2>&1 | tee "$out/cells.log"
