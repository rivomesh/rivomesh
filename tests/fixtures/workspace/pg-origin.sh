#!/usr/bin/env bash
set -euo pipefail
jar=${1:?Provide a built RivoMesh application jar}
out=$(mktemp -d)
export PGTEST_PASSWORD=$(openssl rand -hex 24)
cid=$(docker run --rm -d --pull=never -e POSTGRES_USER=admin -e POSTGRES_PASSWORD="$PGTEST_PASSWORD" -p 127.0.0.1::5432 postgres:17.12)
trap 'docker stop "$cid" >/dev/null; rm -rf "$out"' EXIT
port=$(docker port "$cid" 5432/tcp | cut -d: -f2)
for attempt in {1..40}; do
    docker exec "$cid" pg_isready -h 127.0.0.1 -U admin -d postgres >/dev/null && break
    sleep 1
done
javac --release 21 -proc:none -cp "$jar" -d "$out" "$(dirname "$0")/ResultOriginProbe.java"
java -cp "$out:$jar" ResultOriginProbe "$port"
