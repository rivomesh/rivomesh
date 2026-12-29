#!/usr/bin/env bash
# Run from the repository root. Fixtures use disposable local services.
set -euo pipefail
jar=$(realpath "${1:?candidate JAR}")
mode=${2:?ui, data or messages}
chrome=${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}
unzip -p "$jar" console/app.js | cmp - runtime/src/main/resources/console/app.js
node tests/ui/browser-fidelity.mjs "$chrome"
if [[ $mode == ui || $mode == messages ]]; then
    node --test --test-name-pattern='previews actual column|projection|mapping preview|message source workspaces|Redis CLI|stream publication previews|workspace loads indexes|YAML import|Ratis YAML|tenant.*import|edits.*task|cop(y|ies).*task' tests/ui/console.test.mjs
fi
case "$mode" in
    ui) node tests/replication-console.cjs ;;
    data)
        node --test tests/ui/workspace-writes.test.mjs
        node tests/ui/browser-key-value.mjs "$chrome"
        cd tests/fixtures/workspace
        python3 pg_grid_matrix.py "$jar" POSTGRESQL
        python3 nosql.py "$jar"
        python3 mongo_changes.py "$jar" "$chrome"
        python3 elastic.py "$jar"
        ;;
    messages)
        cd tests/fixtures/workspace
        for name in streams stream_publish jetstream kafka pulsar rabbit_queue emqx_directory; do
            python3 "$name.py" "$jar"
        done
        for protocol in classic artemis rocket; do
            python3 broker_directory.py "$jar" "$protocol"
        done
        python3 ibm_directory_check.py "$jar" "$HOME/.m2/repository/com/ibm/mq/com.ibm.mq.allclient/9.4.4.0/com.ibm.mq.allclient-9.4.4.0.jar"
        ;;
    *) exit 2 ;;
esac
