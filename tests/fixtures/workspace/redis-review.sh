#!/usr/bin/env bash
set -euo pipefail
jar=${1:?application jar}
out=$(mktemp -d)
cid=
trap 'if [[ -n "$cid" ]]; then docker rm -fv "$cid" >/dev/null; fi; rm -rf "$out"' EXIT
javac -proc:none --release 21 -cp "$jar" -d "$out" "$(dirname "$0")/RedisReviewProbe.java"
cid=$(docker run -d --rm --pull=never -p 127.0.0.1::6379 redis:7.4.2-alpine)
port=$(docker port "$cid" 6379/tcp | cut -d: -f2)
java -cp "$out:$jar" io.github.rivomesh.platform.RedisReviewProbe "$port" "$out/home"
