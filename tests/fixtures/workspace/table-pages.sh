#!/usr/bin/env bash
# Run from the repository root with the project JDK and a local PostgreSQL image.
set -euo pipefail
cid=$(docker run --rm -d --pull=never -e POSTGRES_PASSWORD=$(openssl rand -hex 24) -p 127.0.0.1::5432 postgres:17.12)
trap 'docker stop "$cid" >/dev/null' EXIT
RIVOMESH_TEST_MULTI_DATABASE_PORT=$(docker port "$cid" 5432/tcp|cut -d: -f2)
export RIVOMESH_TEST_MULTI_DATABASE_PORT
for t in {1..40}; do docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres >/dev/null && break; sleep 1; done
docker exec -i "$cid" psql -U postgres -X -v ON_ERROR_STOP=1 -d postgres <<'SQL'
CREATE ROLE report_reader LOGIN PASSWORD 'Fixture_Reader@741';
CREATE DATABASE second_db;
CREATE DATABASE private_db;
REVOKE CONNECT ON DATABASE private_db FROM PUBLIC;
CREATE TABLE public.report(id int PRIMARY KEY);
INSERT INTO public.report VALUES (1);
GRANT SELECT ON public.report TO report_reader;
\connect second_db
CREATE TABLE public.report(id int PRIMARY KEY);
INSERT INTO public.report SELECT generate_series(2,104);
GRANT SELECT ON public.report TO report_reader;
SQL
export WS_PAGE_TEST=1
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am \
  -Dtest=WorkspaceTablePagesTest,WorkspaceReaderRolesTest -Dsurefire.failIfNoSpecifiedTests=false test
