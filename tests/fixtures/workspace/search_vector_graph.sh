#!/usr/bin/env bash
# WS-44. Run from the repository root against one packaged application.
set -euo pipefail
jar=${1:?supply a packaged application jar}
test -f "$jar"
fixtures=tests/fixtures/workspace
python3 -E "$fixtures/search.py" "$jar"
python3 -E "$fixtures/vector.py" "$jar"
python3 -E "$fixtures/age_graph.py" "$jar" --cluster
bash "$fixtures/pg-origin.sh" "$jar"
node --test tests/ui/console.test.mjs
