#!/usr/bin/env bash
set -euo pipefail
jar=${1:?candidate JAR}
product=${2:?product}
case "$product" in
    POSTGRESQL) python3 tests/postgres-native-type-pairing.py --artifact "$jar" --snapshot-cuts ;;
    MYSQL)
        out=$(mktemp -d)
        trap 'rm -rf "$out"' EXIT
        python3 tests/mysql-native-type-pairing.py --artifact "$jar" --snapshot-cuts --output "$out/report.json" ;;
    MARIADB|PERCONA_SERVER) FD_SNAPSHOT_CUTS=1 python3 tests/fidelity/sql/variant_worker.py "$jar" "$product" ;;
    *) exit 2 ;;
esac
