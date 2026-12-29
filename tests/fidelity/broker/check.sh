#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
jar=${1:?pass packaged jar and optional product names}
[[ "$jar" == /* ]] || jar="$PWD/$jar"
shift
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
javac -encoding UTF-8 -cp "$jar" -d "$out" "$here"/*.java
if (( !$# )); then
    set -- REDIS_STREAMS NATS_JETSTREAM RABBITMQ_QUEUE RABBITMQ_STREAM EMQX ACTIVEMQ_CLASSIC ACTIVEMQ_ARTEMIS ROCKETMQ
fi
for product in "$@"; do
    case "$product" in
        IBM_MQ)
            sdk=${IBM_MQ_SDK_CLASSPATH:?provide IBM MQ allclient and JMS dependencies}
            javac -encoding UTF-8 -cp "$out:$jar:$sdk" -d "$out" "$here"/ibm/*.java
            python3 "$here/ibm/live.py" "$out:$jar:$sdk"
            ;;
        ROCKETMQ) python3 "$here/rocket.py" "$out:$jar" ;;
        *) python3 "$here/live.py" "$out:$jar" "$product" ;;
    esac
done
