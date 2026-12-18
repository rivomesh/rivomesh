#!/usr/bin/env bash
# Use only the synthetic logins expected by ConnectionQueryTest and ConnectionQueryProfilesTest.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d "${TMPDIR:-/tmp}/rivomesh-query-tls.XXXXXXXX")
work=$(cd "$work" && pwd -P)
pg=
cleanup() {
    if [[ -n "$pg" ]]; then docker stop -t 2 "$pg" >/dev/null || true; fi
    rm -rf "$work"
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
    -e POSTGRES_PASSWORD=cw10-local-fixture -e POSTGRES_USER=cw10_admin -e POSTGRES_DB=report_db \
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
    if docker exec "$pg" pg_isready -h 127.0.0.1 -U cw10_admin -d report_db >/dev/null; then break; fi
    if [[ $i == 60 ]]; then docker logs "$pg"; exit 1; fi
    sleep .5
done
docker exec -i "$pg" psql -X -q -v ON_ERROR_STOP=1 -U cw10_admin -d report_db <<'SQL'
SELECT version();
CREATE USER cw10_reader PASSWORD 'cw10-local-fixture';
CREATE USER cw10_member PASSWORD 'cw10-local-fixture';
GRANT cw10_reader TO cw10_member;
REVOKE TEMPORARY ON DATABASE report_db FROM PUBLIC;
CREATE SCHEMA reports;
CREATE TABLE reports.rows(id integer,message text,private_note text);
INSERT INTO reports.rows VALUES (1,repeat('🧭',160),'hidden'), (2,'O''Connor','hidden');
CREATE VIEW reports.view_rows AS SELECT * FROM reports.rows;
CREATE TABLE reports.indexed_rows (LIKE reports.rows);
CREATE INDEX idx_cw10 ON reports.indexed_rows (id);
CREATE TABLE reports.rls_rows (LIKE reports.rows);
ALTER TABLE reports.rls_rows ENABLE ROW LEVEL SECURITY;
CREATE TABLE reports.wrong_type (id bigint,message text,private_note text);
CREATE TABLE reports.other_rows (LIKE reports.rows);
INSERT INTO reports.other_rows SELECT * FROM reports.rows;
CREATE TABLE reports.write_rows (LIKE reports.rows);
GRANT USAGE ON SCHEMA reports TO cw10_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA reports TO cw10_reader;
GRANT INSERT ON reports.write_rows TO cw10_reader;
CREATE DATABASE reporting;
\connect reporting
REVOKE TEMPORARY ON DATABASE reporting FROM PUBLIC;
CREATE USER cw10_query_reader PASSWORD 'fixture-query-password';
CREATE SCHEMA reports;
CREATE SCHEMA sync_meta;
CREATE TABLE sync_meta.checkpoint(id integer);
INSERT INTO sync_meta.checkpoint VALUES (42);
CREATE TABLE reports.sales(id integer,secret text);
INSERT INTO reports.sales VALUES (42,'redact me');
GRANT USAGE ON SCHEMA reports TO cw10_query_reader;
GRANT SELECT ON reports.sales TO cw10_query_reader;
SQL
RIVOMESH_CW10_NATIVE_PORT=$(docker port "$pg" 5432/tcp | cut -d: -f2)
[[ "$RIVOMESH_CW10_NATIVE_PORT" =~ ^[0-9]+$ ]]
export RIVOMESH_CW10_NATIVE_PORT RIVOMESH_CW10_NATIVE_ROOT_CERT="$work/ca.crt"
export RIVOMESH_CW10_PROFILES_NATIVE_PORT="$RIVOMESH_CW10_NATIVE_PORT" RIVOMESH_CW10_PROFILES_NATIVE_ROOT_CERT="$work/ca.crt"
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dsurefire.failIfNoSpecifiedTests=false \
    -Dtest=ConnectionQueryTest,ConnectionQueryProfilesTest,PlatformAuditTest test
