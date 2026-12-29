#!/usr/bin/env bash
# Isolated PostgreSQL approval, direct execution and lost acknowledgement regression.
set -euo pipefail
cd "$(dirname "$0")/../../.."
work=$(mktemp -d "${TMPDIR:-/tmp}/rivomesh-query-tls.XXXXXXXX")
work=$(cd "$work" && pwd -P)
pg=
cleanup() {
    if [[ -n "$pg" ]]; then docker stop -t 2 "$pg" >/dev/null || true; fi
    python3 -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$work"
}
trap cleanup EXIT
(
    cd "$work"
    umask 077
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -keyout ca.key -out ca.crt \
        -subj '/CN=CW10-local-test-CA' -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign
    openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj '/CN=localhost'
    # Intentionally omit 127.0.0.1 for the host mismatch case.
    printf 'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > ext
    openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 1 -extfile ext
)
pg=$(docker run --pull=never --rm -d -p 127.0.0.1::5432 --tmpfs /certs \
    -e POSTGRES_PASSWORD=cw10-local-fixture -e POSTGRES_USER=admin -e POSTGRES_DB=postgres \
    postgres:17.12 sh -ec '
        until test -f /certs/go; do sleep .1; done
        chmod 755 /certs
        chown postgres:postgres /certs/server.*
        exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/certs/server.crt -c ssl_key_file=/certs/server.key')
for part in key crt; do
    docker exec -i "$pg" sh -c "umask 077; cat > /certs/server.$part" < "$work/server.$part"
done
docker exec "$pg" touch /certs/go
for i in {1..60}; do
    if docker exec "$pg" pg_isready -h 127.0.0.1 -U admin -d postgres >/dev/null; then break; fi
    if [[ $i == 60 ]]; then docker logs "$pg"; exit 1; fi
    sleep .5
done
port=$(docker port "$pg" 5432/tcp | cut -d: -f2)
export RM_GRID_SECRET RM_LEGACY_PASSWORD
RM_LEGACY_PASSWORD=$(openssl rand -hex 24)
RM_GRID_SECRET=$(openssl rand -hex 24)
sql() {
    docker exec -i "$pg" psql -X -Atq -v ON_ERROR_STOP=1 -U admin -d "$1"
}
sql postgres <<SQL
CREATE DATABASE grid_other;
CREATE ROLE legacy_writer LOGIN PASSWORD '$RM_LEGACY_PASSWORD';
CREATE ROLE grid_writer LOGIN PASSWORD '$RM_GRID_SECRET';
SQL
for db in postgres grid_other; do
    sql "$db" <<SQL
REVOKE CREATE,TEMP ON DATABASE $db FROM PUBLIC;
CREATE SCHEMA business;
CREATE TABLE business.grid_test(id bigint PRIMARY KEY, note text);
GRANT USAGE ON SCHEMA business TO grid_writer;
GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_test TO grid_writer;
SQL
done
sql postgres <<<"GRANT USAGE ON SCHEMA business TO legacy_writer; GRANT SELECT,INSERT,UPDATE ON business.grid_test TO legacy_writer;"
sql postgres <<<"INSERT INTO business.grid_test VALUES (1,'before'), (2,'before');"
sql grid_other <<<"INSERT INTO business.grid_test VALUES (1,'other');"
jar=${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
javac --release 21 -proc:none -cp "$jar" -d "$work" tests/fixtures/workspace/{BatchLedgerProbe,CommitBoundaryProbe}.java
java -cp "$work:$jar" io.github.rivomesh.platform.BatchLedgerProbe "$work/grid" "$port" "$work/ca.crt"
[[ $(sql postgres <<<"SELECT id,note FROM business.grid_test ORDER BY id") == $'1|legacy\n4|direct' ]]
[[ $(sql grid_other <<<"SELECT id,note FROM business.grid_test") == '1|approved' ]]
java -cp "$work:$jar" io.github.rivomesh.CommitBoundaryProbe "$port" "$work/ca.crt"
[[ $(sql postgres <<<"SELECT id,note FROM business.grid_test WHERE id>=8 ORDER BY id") == $'8|once\n9|second' ]]
echo 'PASS PostgreSQL grid approvals, rebind, cross-database grants and commit boundary'
