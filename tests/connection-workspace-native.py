#!/usr/bin/env python3
"""Exercise connection roles, browsing, probe history and permission scope with a disposable PostgreSQL."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import select
import shlex
import socket
import subprocess
import tempfile
import time
from uuid import uuid4
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler


def reserve_port():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


def wait_for(read, condition, label):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            observed = read()
            if condition(observed):
                return observed
        except (OSError, URLError):
            pass
        time.sleep(0.2)
    raise AssertionError(label)


def trusted_tls(fixture):
    root, key = fixture / "root.crt", fixture / "server.key"
    request, certificate = fixture / "server.csr", fixture / "server.crt"
    issuer_key, extensions = fixture / "root.key", fixture / "server.ext"
    extensions.write_text("subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n")

    def openssl(*arguments):
        subprocess.run(["openssl", *arguments], check=True, capture_output=True, timeout=30)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=RivoMesh fixture CA",
            "-keyout", issuer_key, "-out", root)
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost", "-keyout", key, "-out", request)
    openssl("x509", "-req", "-days", "1", "-in", request, "-CA", root, "-CAkey", issuer_key, "-CAcreateserial",
            "-extfile", extensions, "-out", certificate)
    key.chmod(0o600)
    return root, key, certificate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path, help="Use a separate psql executable if it is absent from --pg-bin")
    query_modes = parser.add_mutually_exclusive_group()
    query_modes.add_argument("--verify-query", action="store_true", help="Also exercise a dedicated query role over verified TLS")
    query_modes.add_argument("--verify-query-without-tls", action="store_true", help="Exercise the same role with PostgreSQL TLS disabled")
    parser.add_argument("--java", default="java")
    parser.add_argument("--workspace-chrome", type=Path, help="Run the native SQL workspace through Chrome")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    query_enabled = args.verify_query or args.verify_query_without_tls
    artifact, binaries = args.artifact.resolve(), args.pg_bin.resolve()
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    report = {
        "status": "FAIL",
        "artifactSha256": hashlib.file_digest(artifact.open("rb"), "sha256").hexdigest(),
        "runtimeVersion": subprocess.run([args.java, "-version"], capture_output=True, text=True, check=True).stderr.splitlines()[0],
        "databaseVersion": subprocess.run([binaries / "postgres", "--version"], capture_output=True, text=True, check=True).stdout.strip(),
        "checks": [],
    }

    def accepted(label):
        print("PASS " + label, flush=True)
        report["checks"].append(label)

    try:
        with tempfile.TemporaryDirectory(prefix="connection-fixture-") as temporary:
            fixture = Path(temporary)
            postgres, control = reserve_port(), reserve_port()
            while control == postgres:
                control = reserve_port()
            auth = secrets.token_hex(32)
            viewer = secrets.token_hex(32)
            secret = secrets.token_hex(24)
            capture_secret = secrets.token_hex(24)
            query_secret = secrets.token_hex(24)
            database = fixture / "postgres"
            socket_dir = fixture / "sockets"
            socket_dir.mkdir(mode=0o700)

            def pg(command, *options, sql=None):
                executable = args.psql.resolve() if command == "psql" and args.psql else binaries / command
                return subprocess.run([executable, *options], input=sql, text=True,
                                      capture_output=True, check=True, timeout=30)

            pg("initdb", "-D", str(database), "--username=admin", "--auth-local=trust",
               "--auth-host=scram-sha-256", "--encoding=UTF8", "--no-locale")
            query_fixture = f"""
CREATE ROLE reporting_reader LOGIN PASSWORD '{query_secret}';
REVOKE CREATE,TEMP ON DATABASE postgres FROM PUBLIC;
CREATE SCHEMA reporting;
CREATE TABLE reporting.report_rows (id integer, sensitive_text text);
INSERT INTO reporting.report_rows VALUES (1,'never returned');
GRANT USAGE ON SCHEMA reporting TO reporting_reader;
GRANT SELECT ON reporting.report_rows TO reporting_reader;
""" if query_enabled else ""
            seed = pg("postgres", "--single", "-D", str(database), "postgres", sql=f"""
CREATE ROLE reader LOGIN PASSWORD '{secret}';
CREATE ROLE capture LOGIN REPLICATION PASSWORD '{capture_secret}';
CREATE SCHEMA commerce;
CREATE TABLE commerce."Orders & mail"(id integer, note text);
INSERT INTO commerce."Orders & mail" VALUES (1,'fixture <markup> & ''quoted''');
CREATE UNIQUE INDEX report_note_unique ON commerce."Orders & mail"(note);
CREATE TABLE commerce.private_items(id integer);
GRANT USAGE ON SCHEMA commerce TO reader, capture;
GRANT SELECT ON commerce."Orders & mail" TO reader;
GRANT SELECT ON commerce."Orders & mail" TO capture;
ALTER TABLE commerce."Orders & mail" REPLICA IDENTITY FULL;
CREATE PUBLICATION fixture_publication FOR TABLE commerce."Orders & mail";
CREATE SCHEMA permission_target;
CREATE TABLE permission_target."Orders & mail"(id integer, note text);
GRANT USAGE ON SCHEMA permission_target TO reader, capture;
{query_fixture}
""")
            assert "ERROR:" not in seed.stdout + seed.stderr, "PostgreSQL seed failed"
            authority = None
            ssl = ""
            if args.verify_query:
                authority, server_key, server_certificate = trusted_tls(fixture)
                ssl = " -c ssl=on -c ssl_key_file=" + shlex.quote(str(server_key)) + " -c ssl_cert_file=" + shlex.quote(str(server_certificate))
            jdbc = f"jdbc:postgresql://{'localhost' if args.verify_query else '127.0.0.1'}:{postgres}/postgres"
            postgres_options = ("-p " + str(postgres) + " -h 127.0.0.1 -c wal_level=logical -c unix_socket_directories="
                                + shlex.quote(str(socket_dir)) + ssl)
            pg("pg_ctl", "start", "-D", str(database), "-w", "-l", str(fixture / "postgres.log"), "-o", postgres_options)
            process = None
            try:
                app = fixture / "platform.json"
                platform = {"port": control, "bind": "127.0.0.1", "authToken": "${RM_CONNECTION_NATIVE_TOKEN}",
                            "autoStart": False, "tasksDirectory": str(fixture / "tasks"),
                            "dataDirectory": str(fixture / "state"),
                            "users": [{"id": "query-viewer", "role": "VIEWER", "token": "${RM_CONNECTION_NATIVE_VIEWER}"}]}
                other_admin = secrets.token_hex(24)
                platform["users"].append({"id": "other-admin", "role": "ADMIN", "token": other_admin})
                if args.workspace_chrome:
                    platform["sessions"] = {"secureCookie": False}
                retired_data = []
                for retired in ("metadata-collections", "data-exchange"):
                    marker = fixture / "state" / retired / "upgrade-fixture"
                    marker.parent.mkdir(parents=True)
                    marker.write_text("pre-upgrade record")
                    retired_data.append(marker)
                if authority:
                    platform["postgresQueryCaFile"] = str(authority)
                app.write_text(json.dumps(platform))
                url = f"http://127.0.0.1:{control}"
                http = build_opener(ProxyHandler({}))

                def request(path, method="GET", fields=None, actor=auth):
                    payload = json.dumps(fields).encode() if fields is not None else None
                    query = Request(url + path, method=method, data=payload, headers={
                        "Authorization": "Bearer " + actor, "Content-Type": "application/json",
                        "X-Request-ID": "native_" + secrets.token_hex(12),
                    })
                    try:
                        with http.open(query, timeout=12) as result:
                            return result.status, json.load(result)
                    except HTTPError as failure:
                        return failure.code, json.load(failure)

                with (fixture / "rivomesh.log").open("w") as log:
                    process = subprocess.Popen([args.java, "-Xmx256m", "-jar", artifact, "serve", app],
                                               env=dict(os.environ, RM_CONNECTION_NATIVE_TOKEN=auth, RM_CONNECTION_NATIVE_VIEWER=viewer),
                                               stdout=log, stderr=subprocess.STDOUT)
                    wait_for(lambda: request("/readyz"), lambda result: result[0] == 200, "controller initialization")
                    status, products = request("/api/connection-products")
                    profiles = {product["id"]: product for product in products}
                    assert status == 200 and len(profiles) == len(products)
                    assert {role["role"] for role in profiles["POSTGRESQL"]["roles"]} == {"SOURCE", "SINK"}
                    assert "OPENGAUSS" in profiles and "GAUSSDB" in profiles and "GAUSS_POSTGRESQL" not in profiles
                    accepted("One PostgreSQL product exposes both roles and the two Gauss profiles have separate product IDs")

                    base = "/api/connections/disposable-postgres"
                    status, saved = request("/api/connections", "POST", {
                        "id": "disposable-postgres", "name": "Disposable PostgreSQL", "product": "POSTGRESQL",
                        "endpoint": jdbc, "username": "capture",
                        "credential": capture_secret,
                        "roles": {
                            "SOURCE": {"database": "postgres"},
                            "SINK": {"businessSchema": "commerce", "managementSchema": "unprovisioned"},
                        },
                    })
                    assert status == 201 and all(value not in json.dumps(saved) for value in (secret, capture_secret))
                    assert saved["credentialConfigured"] and saved["username"] == "capture"
                    revision = saved["revision"]

                    def preflight(role):
                        status, result = request(base + "/preflight", "POST", {"expectedRevision": revision, "role": role})
                        assert status == 200 and result["role"] == role and result["revision"] == revision, result
                        return {check["id"]: check["status"] for check in result["checks"]}

                    source, sink = preflight("SOURCE"), preflight("SINK")
                    assert source["POSTGRESQL_REPLICATION_ROLE"] == "VERIFIED", source
                    assert source["POSTGRESQL_LOGICAL_WAL"] == "VERIFIED" and source["SOURCE_CDC"] == "NOT_CHECKED", source
                    assert "POSTGRESQL_REPLICATION_ROLE" not in sink and sink["DESTINATION_BUSINESS_SCHEMA"] == "VERIFIED", sink
                    assert sink["DESTINATION_MANAGED_SCHEMA"] != "VERIFIED" and sink["DESTINATION_WRITE"] == "NOT_CHECKED", sink
                    status, failure = request(base + "/preflight", "POST", {"expectedRevision": "stale", "role": "SOURCE"})
                    assert status == 409 and failure["code"] == "CONNECTION_REVISION_CHANGED"
                    accepted("Readiness uses one account with separate role scopes and distinguishes observations from untested writes")

                    status, tested = request(base + "/test", "POST", {"expectedRevision": revision})
                    assert status == 200 and tested["status"] == "REACHABLE", tested.get("lastTest")
                    assert tested["lastTest"]["nodeId"] == "local" and tested["lastTest"]["revision"] == revision
                    accepted("A saved credential authenticates from the local controller and records node and revision")
                    _, catalogs = request(base + "/browse?" + urlencode({"revision": revision}))
                    assert catalogs["kind"] == "CATALOG" and [catalog["name"] for catalog in catalogs["items"]] == ["postgres"]

                    def browse(**scope):
                        status, body = request(base + "/browse?" + urlencode({"revision": revision, **scope}))
                        assert status == 200, body
                        return body

                    schemas = browse(catalog="postgres")
                    assert "commerce" in [schema["name"] for schema in schemas["items"]]
                    tables = browse(catalog="postgres", schema="commerce")
                    assert [table["name"] for table in tables["items"]] == ["Orders & mail"]
                    columns = browse(catalog="postgres", schema="commerce", table="Orders & mail")
                    assert [field["name"] for field in columns["items"]] == ["id", "note"]
                    status, data = request(base + "/preview?" + urlencode({
                        "revision": revision, "catalog": "postgres", "schema": "commerce", "table": "Orders & mail",
                    }))
                    assert status == 200 and data["rows"] == [["1", "fixture <markup> & 'quoted'"]]
                    accepted("PostgreSQL catalog scope, privilege filtering, quoted identifiers and bounded real rows passed")
                    pg("psql", "-qX", "-v", "ON_ERROR_STOP=1", "-h", str(socket_dir), "-p", str(postgres),
                       "-U", "admin", "-d", "postgres", sql="""
COMMENT ON TABLE commerce."Orders & mail" IS 'Orders catalog';
COMMENT ON COLUMN commerce."Orders & mail".note IS 'Display <literal>';
ALTER TABLE commerce."Orders & mail" ALTER COLUMN id SET DEFAULT 42;
ALTER TABLE commerce."Orders & mail" ADD CONSTRAINT orders_id_positive CHECK (id > 0);
CREATE VIEW commerce."Visible view" AS SELECT id FROM commerce."Orders & mail";
GRANT SELECT ON commerce."Visible view" TO reader, capture;
CREATE TABLE commerce."Visible columns" (
    id INTEGER,
    doubled INTEGER GENERATED ALWAYS AS (id * 2) STORED,
    private_note TEXT
);
GRANT SELECT (id, doubled) ON commerce."Visible columns" TO reader, capture;
""")
                    versioned = "/api/v1/connections/disposable-postgres"
                    pinned = {"revision": revision, "role": "SINK", "catalog": "postgres", "schema": "commerce"}
                    status, detail = request(versioned)
                    assert status == 200 and detail["revision"] == revision and secret not in json.dumps(detail)
                    status, page = request(versioned + "/catalog?" + urlencode(pinned | {"limit": 1}))
                    assert status == 200 and page["next"] and page["revision"] == revision
                    relation = versioned + "/relation?"
                    parameters = pinned | {"table": "Orders & mail"}
                    status, result = request(relation + urlencode(parameters | {"format": "POSTGRESQL"}))
                    assert status == 200, result
                    detail = result["relation"]
                    assert detail["comment"] == "Orders catalog" and detail["nativeSchema"] == detail["schema"] == "commerce"
                    assert detail["columns"][0]["defaultExpression"] == "42"
                    assert detail["columns"][1]["comment"] == "Display <literal>"
                    assert detail["columns"][0]["projection"]["type"] == "integer"
                    assert any(item["name"] == "report_note_unique" for item in detail["constraintsAndIndexes"]["indexes"])
                    status, view = request(relation + urlencode(pinned | {"table": "Visible view"}))
                    assert status == 200 and "SELECT" in view["relation"]["viewDefinition"].upper(), view
                    status, scoped = request(relation + urlencode(pinned | {"table": "Visible columns"}))
                    assert status == 200, scoped
                    fields = scoped["relation"]["columns"]
                    assert [field["name"] for field in fields] == ["id", "doubled"], scoped
                    assert fields[1]["attributes"] == "GENERATED" and fields[1]["generatedExpression"] == "(id * 2)", scoped
                    accepted("Saved relation detail retains defaults, generated expressions, constraints and column visibility")
                    writer_secret = secrets.token_hex(24)
                    pg("psql", "-qX", "-v", "ON_ERROR_STOP=1", "-h", str(socket_dir), "-p", str(postgres),
                       "-U", "admin", "-d", "postgres", sql=f"""
CREATE ROLE workspace_writer LOGIN PASSWORD '{writer_secret}';
CREATE DATABASE "workspace peer" OWNER workspace_writer;
CREATE DATABASE "workspace private" OWNER workspace_writer;
REVOKE CONNECT ON DATABASE "workspace private" FROM PUBLIC;
""")
                    status, read_connection = request("/api/connections", "POST", {
                        "id": "workspace-native-reader", "name": "Native workspace reader", "product": "POSTGRESQL",
                        "endpoint": jdbc, "username": "reader", "credential": secret,
                        "roles": {"SOURCE": {}},
                    })
                    assert status == 201 and secret not in json.dumps(read_connection), read_connection
                    status, direct = request("/api/connections", "POST", {
                        "id": "workspace-native", "name": "Native workspace", "product": "POSTGRESQL",
                        "endpoint": jdbc, "username": "workspace_writer", "credential": writer_secret,
                        "roles": {"SINK": {}},
                    })
                    assert status == 201 and writer_secret not in json.dumps(direct), direct
                    workspace = "/api/v1/connections/workspace-native"
                    read_workspace = workspace + "-reader"
                    read_pin = {"revision": read_connection["revision"], "role": "SOURCE"}
                    write_pin = {"revision": direct["revision"], "role": "SINK", "database": "workspace peer"}
                    status, directory = request(read_workspace + "/sql-databases?" + urlencode(read_pin))
                    assert status == 200 and {"postgres", "workspace peer"} <= set(directory["databases"]), directory
                    assert directory["currentDatabase"] == "postgres", directory
                    assert not {"template0", "template1", "workspace private"}.intersection(directory["databases"]), directory
                    status, writer_directory = request(workspace + "/sql-databases?" + urlencode({"revision": direct["revision"], "role": "SINK"}))
                    assert status == 200 and "workspace private" in writer_directory["databases"], writer_directory
                    assert writer_directory["currentDatabase"] == "postgres", writer_directory

                    def native_sql(pin, sql, limit=2, actor=auth):
                        return request((read_workspace if pin["role"] == "SOURCE" else workspace) + "/sql", "POST", pin | {"sql": sql, "limit": limit}, actor=actor)

                    status, selected_rows = native_sql(read_pin, 'SELECT id FROM commerce."Orders & mail"')
                    assert status == 200 and selected_rows["results"][0]["rows"] == [["1"]], selected_rows
                    execution_id = uuid4().hex
                    with ThreadPoolExecutor(max_workers=1) as execution:
                        pending = execution.submit(native_sql, read_pin | {"executionId": execution_id}, "SELECT pg_sleep(8)")
                        cancel_path = read_workspace + "/sql/cancel"
                        def running():
                            check = pg("psql", "-AtX", "-h", str(socket_dir), "-p", str(postgres), "-U", "admin",
                                       "-d", "postgres", sql="SELECT count(*) FROM pg_stat_activity WHERE usename='reader' "
                                       "AND state='active' AND query LIKE '%pg_sleep(8)%';")
                            return check.stdout.strip()
                        wait_for(running, lambda count: count == "1", "native SQL reached PostgreSQL")
                        assert request(cancel_path, "POST", {"executionId": execution_id}, actor=viewer)[0] == 403
                        cancelled = request(cancel_path, "POST", {"executionId": execution_id})
                        assert cancelled == (200, {"requested": True}), cancelled
                        status, interrupted = pending.result(timeout=5)
                        assert status == 422 and interrupted["code"] == "SQL_WORKSPACE_CANCELLED", interrupted
                        assert request(cancel_path, "POST", {"executionId": execution_id}) == (200, {"requested": False})
                    accepted("Native JDBC cancellation targets only the authenticated request and stops the PostgreSQL statement")
                    status, refused = native_sql(read_pin, 'INSERT INTO commerce."Orders & mail" VALUES (2, NULL)')
                    assert status == 422 and "permission denied" in refused["detail"], refused
                    assert native_sql(write_pin, "SELECT 1", actor=viewer)[0] == 403
                    assert native_sql(write_pin | {"revision": "stale"}, "SELECT 1")[0] == 409
                    status, created = native_sql(write_pin, "CREATE TABLE public.items (id integer PRIMARY KEY, note text)")
                    assert status == 200 and created["results"][0]["affectedRows"] == 0, created
                    status, inserted = native_sql(write_pin, "INSERT INTO public.items SELECT n, NULL FROM generate_series(1,5) n")
                    assert status == 200 and inserted["results"][0]["affectedRows"] == 5, inserted
                    status, listed = native_sql(write_pin, "SELECT id, note FROM public.items ORDER BY id")
                    assert status == 200 and listed["results"][0]["rows"] == [["1", None], ["2", None]], listed
                    assert listed["results"][0]["truncated"], listed
                    assert listed["automaticLimit"] == 100
                    status, capped = native_sql(read_pin, "SELECT n FROM generate_series(1,150) n ORDER BY n -- default", limit=200)
                    assert status == 200 and capped["automaticLimit"] == 100
                    assert len(capped["results"][0]["rows"]) == 100 and not capped["results"][0]["truncated"]
                    status, explicit = native_sql(read_pin, "SELECT n FROM generate_series(1,150) n LIMIT 140", limit=200)
                    assert status == 200 and explicit.get("automaticLimit") is None and len(explicit["results"][0]["rows"]) == 140
                    status, rich = native_sql(read_pin, """
                        SELECT '{"id":9007199254740993}'::jsonb AS payload, repeat('文', 16000) AS note,
                               repeat('a', 17000) AS clipped, NULL::text AS absent
                    """)
                    assert status == 200
                    result = rich["results"][0]
                    assert result["detailColumns"] == [0, 1, 2, 3]
                    assert "9007199254740993" in result["rows"][0][0]
                    assert result["rows"][0][1] == "文" * 16000 and result["rows"][0][3] is None
                    assert result["rows"][0][2] == "a" * 16384 + "…" and result["truncatedCells"] == [{"row": 0, "column": 2}]
                    accepted("Native SELECT uses a default 100-row limit, keeps explicit limits and preserves bounded JSON and text values")

                    status, updated = native_sql(write_pin, "UPDATE public.items SET note='updated' WHERE id=2")
                    assert status == 200 and updated["results"][0]["affectedRows"] == 1, updated
                    status, removed = native_sql(write_pin, "DELETE FROM public.items WHERE id=5")
                    assert status == 200 and removed["results"][0]["affectedRows"] == 1, removed
                    target_scope = {"revision": direct["revision"], "role": "SINK", "catalog": "workspace peer"}
                    status, schemas = request(workspace + "/sql-catalog?" + urlencode(target_scope))
                    assert status == 200, schemas
                    visible_schemas = {item["name"] for item in schemas["items"]}
                    assert "public" in visible_schemas, schemas
                    assert not {"pg_catalog", "information_schema", "pg_toast"}.intersection(visible_schemas), schemas
                    status, hidden = request(workspace + "/sql-catalog?" + urlencode(target_scope | {"schema": "pg_catalog"}))
                    assert status == 409 and hidden["code"] == "CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE", hidden
                    status, system_query = native_sql(write_pin, "SELECT count(*) FROM pg_catalog.pg_namespace")
                    assert status == 200 and int(system_query["results"][0]["rows"][0][0]) > 0, system_query
                    status, structure = request(workspace + "/sql-relation?" + urlencode(
                        target_scope | {"schema": "public", "table": "items"}))
                    assert status == 200 and structure["relation"]["columns"][0]["name"] == "id", (status, structure)
                    assert structure["relation"]["constraintsAndIndexes"]["indexes"], structure
                    status, structure = request(read_workspace + "/sql-relation?" + urlencode(
                        read_pin | {"catalog": "postgres", "schema": "commerce", "table": "Visible view"}))
                    assert status == 200 and structure["relation"]["type"] == "VIEW", (status, structure)
                    assert "SELECT" in structure["relation"]["viewDefinition"].upper(), structure
                    accepted("Database discovery uses each saved connection, selects the live default and opens the chosen database")
                    status, audit = request("/api/audit")
                    assert status == 200 and any(event.get("action") == "EXECUTE_NATIVE_SQL"
                                                 and event.get("subjectId") == "workspace-native"
                                                 for event in audit["events"]), audit
                    sql_events = [event["sql"] for event in audit["events"] if event.get("action") == "EXECUTE_NATIVE_SQL"
                                  and event.get("sql")]
                    assert any(event.get("affectedRows") == 5 and event["statement"].startswith("INSERT INTO ?")
                               for event in sql_events), sql_events
                    assert any(event.get("outcome") == "CANCELLED" and event.get("sqlState") == "57014"
                               for event in sql_events), sql_events
                    assert "INSERT INTO public.items" not in json.dumps(audit)
                    sample_sql = "SELECT n, '审计原文' AS marker FROM generate_series(1,12) n ORDER BY n"
                    status, sample = native_sql(read_pin, sample_sql, limit=20)
                    assert status == 200 and len(sample["results"][0]["rows"]) == 12
                    status, events = request("/api/audit?type=SQL_EXECUTION&order=desc&limit=40")
                    assert status == 200 and sample_sql not in json.dumps(events, ensure_ascii=False)
                    sampled = next(event for event in events["events"] if event["sql"].get("returnedRows") == 12)
                    detail_path = "/api/audit/sql-details/" + sampled["id"]
                    status, sample_detail = request(detail_path)
                    assert status == 200 and sample_detail["statement"] == sample_sql
                    assert sample_detail["results"][0]["rows"] == [[str(i), "审计原文"] for i in range(1, 11)]
                    assert sample_detail["previewLimited"] is True
                    assert request(detail_path, actor=viewer)[0] == 403
                    assert request(detail_path, actor=other_admin)[0] == 200
                    for verb, sql in (
                        ("UPDATE", "UPDATE public.items SET note='updated' WHERE id=2"),
                        ("DELETE", "DELETE FROM public.items WHERE id=5"),
                    ):
                        event = next(event for event in events["events"]
                                     if event["sql"]["statement"].startswith(verb) and event["sql"].get("affectedRows") == 1)
                        status, write_detail = request("/api/audit/sql-details/" + event["id"])
                        assert status == 200 and write_detail["statement"] == sql
                        assert write_detail["results"][0]["affectedRows"] == 1
                    status, access = request("/api/audit?order=desc&action=GET_AUDIT_SQL_DETAIL")
                    assert status == 200 and any(event["actorId"] == "other-admin" and event["subjectId"] == sampled["id"]
                                                 and event["httpStatus"] == 200 for event in access["events"])
                    status, exported = request("/api/audit/export?limit=1000")
                    assert status == 200 and "审计原文" not in json.dumps(exported, ensure_ascii=False)
                    accepted("Only administrators can view exact SQL, ten returned rows and DML results through an audited detail endpoint")
                    history_path = workspace + "/sql/history?"
                    status, saved = request(history_path + urlencode(write_pin))
                    assert status == 200 and any(entry.get("affectedRows") == 5 for entry in saved["entries"]), saved
                    assert "public.items" not in json.dumps(saved) and "updated" not in json.dumps(saved), saved
                    status, source_history = request(read_workspace + "/sql/history?" + urlencode(read_pin))
                    assert status == 200 and any(entry["outcome"] == "CANCELLED"
                                                for entry in source_history["entries"]), source_history
                    assert request(history_path + urlencode(write_pin), actor=other_admin) == (200, {"entries": []})
                    assert request(history_path + urlencode(write_pin | {"database": "workspace private"})) == (200, {"entries": []})
                    assert request(history_path + urlencode(write_pin | {"revision": "stale"}))[0] == 409
                    assert request(history_path + urlencode(write_pin), actor=viewer)[0] == 403
                    accepted("Workspace history keeps sanitized results and separates accounts, roles, databases, and connection revisions")
                    accepted("Native SQL uses the saved database role, permits committed DDL and DML, respects read-only grants, and browses another database")
                    if args.workspace_chrome:
                        subprocess.run(["node", Path(__file__).parent / "ui/browser-sql-workspace.mjs", args.workspace_chrome, url],
                                       env=dict(os.environ, RIVOMESH_NATIVE_BROWSER_TOKEN=auth), check=True, timeout=100)
                        accepted("Chrome opens the native workspace, browses columns, views and indexes, and writes through the saved database account")
                    assert request(relation + urlencode(pinned | {"table": "private_items"}))[0] == 400
                    assert request(relation + urlencode(parameters), actor=viewer)[0] == 403
                    assert request(relation + urlencode(parameters | {"revision": "stale"}))[0] == 409
                    assert request(relation + urlencode(parameters | {"format": "ARBITRARY"}))[0] == 400
                    accepted("V1 PostgreSQL details return comments, defaults, indexes and view definitions within connection revision and permission scope")
                    for retired in ("/api/v1/metadata-collections", "/api/v1/exchange"):
                        assert request(retired)[0] == 404
                    assert all(marker.read_text() == "pre-upgrade record" for marker in retired_data)
                    accepted("Retired routes are absent while old feature data and the live catalog remain available")
                    _, history = wait_for(lambda: request(base + "/metrics?days=1"),
                                          lambda result: result[0] == 200 and bool(result[1]["buckets"]), "probe history")
                    assert history["kind"] == "GAUGE" and sum(row["sampleCount"] for row in history["buckets"]) == 1
                    assert float(history["buckets"][-1]["latest"]) == tested["lastTest"]["elapsedMillis"]
                    accepted("The connection's exact observed latency is available in an hourly history bucket")
                    for role in ("SOURCE", "SINK"):
                        status, tested_role = request(base + "/test", "POST", {"expectedRevision": revision, "role": role})
                        assert status == 200 and tested_role["status"] == "REACHABLE", tested_role
                        observed = tested_role["lastTest"]
                        assert observed["role"] == role and observed["nodeId"] == "local"
                        assert observed["revision"] == revision and observed["observedAt"]
                    accepted("Source and destination login checks report their pinned roles, executor, revision and time")
                    status, node_page = request("/api/nodes")
                    assert status == 200 and len(node_page["nodes"]) == 1
                    local_node_id = node_page["localNodeId"]
                    _, heap = wait_for(lambda: request(f"/api/nodes/{local_node_id}/metrics?days=1&metric=heap_used_bytes"),
                                       lambda result: result[0] == 200 and bool(result[1]["buckets"]),
                                       "local workspace node telemetry")
                    assert heap["nodeId"] == local_node_id and heap["buckets"][-1]["latest"] >= 0
                    status, rejected = request(f"/api/nodes/{local_node_id}/metrics?metric=delivery_latency_ms")
                    assert status == 400 and rejected["code"] == "WORKSPACE_METRIC_INVALID"
                    accepted("The local node samples its management JVM and rejects metrics from a different scope")

                    status, mapped = request("/api/tasks/preview-mapping", "POST", {
                        "config": {
                            "formatVersion": 1, "pipelineId": "mapping-preview-only", "nodeId": "connection-fixture",
                            "databases": ["commerce"],
                            "source": {"type": "POSTGRESQL", "clusterId": "fixture", "database": "postgres",
                                       "postgresql": {"publication": "fixture_publication", "slotPrefix": "preview",
                                                      "captureSecondaryIndexes": True}},
                            "targets": [
                                {"id": "warehouse", "product": "POSTGRESQL", "username": "never-connected",
                                 "url": "jdbc:postgresql://127.0.0.1:1/warehouse", "mappings": {"commerce": "copy"}},
                                {"id": "events", "product": "KAFKA", "url": "kafka://127.0.0.1:1",
                                 "mappings": {"commerce": "fixture_events"}, "messaging": {"topic": "fixture.sales"}},
                                {"id": "gauss", "product": "OPENGAUSS", "username": "never-connected",
                                 "url": "jdbc:postgresql://127.0.0.1:1/unused", "mappings": {"commerce": "copy"},
                                 "explicitTablesOnly": True, "tableRoutes": [{"sourceDatabase": "commerce",
                                     "sourceTable": "Orders & mail", "targetNamespace": "archive", "targetTable": "orders"}]},
                            ],
                        },
                        "bindings": {"source": {"id": "disposable-postgres", "revision": revision, "role": "SOURCE"}},
                    })
                    assert status == 200 and mapped["nodeId"] == local_node_id, mapped
                    projection = mapped["projectionPreview"]
                    tables = {table["target"]: table for table in projection["tables"]}
                    assert tables["warehouse"]["sourceTable"] == "Orders & mail"
                    assert all(column["targetType"] for column in tables["warehouse"]["columns"])
                    assert tables["events"]["kind"] == "MESSAGE_IMAGES" and tables["events"]["channel"]
                    assert "value" in projection["messageEnvelope"]["cellFields"]
                    gauss = projection["gaussIndexReview"]
                    assert gauss["tableMappings"] == 1
                    assert any(item["targetTable"] == "orders" and item["targetSchema"] == "archive"
                               and item["sourceIndex"] == "report_note_unique" and item["action"] == "DOWNGRADE_UNIQUE"
                               for item in gauss["entries"]), gauss
                    reviewed = {(c["action"], c.get("object")): c for c in projection["permissionReview"]["checks"]}
                    assert reviewed[("CDC", None)]["state"] == "NOT_ATTEMPTED"
                    assert reviewed[("SOURCE_READ", "commerce.Orders & mail")]["state"] == "OBSERVED"
                    assert not any(key[0].startswith("TARGET_") for key in reviewed)
                    assert capture_secret not in json.dumps(mapped)
                    _, missing = request("/api/tasks/mapping-preview-only")
                    assert missing["code"] == "TASK_NOT_FOUND"
                    slots = pg("psql", "-h", str(socket_dir), "-p", str(postgres), "-U", "admin",
                               "-d", "postgres", "-At", sql="SELECT count(*) FROM pg_replication_slots;")
                    assert slots.stdout.strip() == "0"
                    accepted("Before creation, native PostgreSQL maps real columns and message fields without contacting targets, saving a task or creating a slot")

                    status, distributed = request("/api/tasks/preview-mapping", "POST", {
                        "config": {
                            "formatVersion": 1, "pipelineId": "distributed-preview-only", "nodeId": local_node_id,
                            "databases": ["commerce"],
                            "source": {"type": "POSTGRESQL", "clusterId": "fixture", "database": "postgres",
                                       "postgresql": {"publication": "fixture_publication", "slotPrefix": "preview"}},
                            "targets": [
                                {"id": "offline-coordinator", "product": "GAUSSDB", "username": "reader", "password": secret,
                                 "url": "jdbc:postgresql://127.0.0.1:1/unused", "mappings": {"commerce": "copy"}},
                            ],
                        },
                        "bindings": {"source": {"id": "disposable-postgres", "revision": revision, "role": "SOURCE"}},
                    })
                    assert status == 200 and distributed["nodeId"] == local_node_id and distributed["observedAt"], distributed
                    assert distributed["projectionPreview"]["gaussDistributionReview"] == [{
                        "targetId": "offline-coordinator", "state": "COORDINATOR_UNAVAILABLE",
                        "writeGate": "GAUSSDB_TARGET_WRITE_UNQUALIFIED", "recovery": "NATIVE_RECOVERY_UNQUALIFIED",
                        "review": None,
                    }], distributed
                    assert "SOURCE_READ" in json.dumps(distributed) and secret not in json.dumps(distributed)
                    assert request("/api/tasks/distributed-preview-only")[0] == 404
                    accepted("Distributed target draft reports an unreachable coordinator while keeping source and execution evidence and closed write admission")

                    permission_flow = "/api/tasks/permission-review-only"
                    status, created = request("/api/tasks", "POST", {"config": {
                        "formatVersion": 1, "pipelineId": "permission-review-only", "nodeId": "connection-fixture",
                        "databases": ["commerce"],
                        "source": {"type": "POSTGRESQL", "clusterId": "fixture", "database": "postgres",
                                   "username": "capture", "password": capture_secret,
                                   "postgresql": {"url": jdbc, "publication": "fixture_publication", "slotPrefix": "permissions"}},
                        "targets": [{"id": "permission-target", "product": "POSTGRESQL", "username": "reader",
                                     "password": secret, "url": jdbc, "metadataSchema": "permission_receipts",
                                     "mappings": {"commerce": "permission_target"}}],
                    }})
                    assert status == 201 and created["workerState"] == "STOPPED", created

                    _, current = request(permission_flow + "/configuration")
                    draft = current["config"]
                    assert isinstance(draft["source"]["password"], dict)
                    draft["targets"][0]["mappings"] = {"commerce": "draft_target"}
                    payload = {"config": draft, "expectedRevision": current["revision"]}
                    projection_route = permission_flow + "/configuration/preview-mapping"
                    status, edited = request(projection_route, "POST", payload)
                    assert status == 200 and edited["projectionPreview"]["tables"][0]["targetNamespace"] == "draft_target", edited
                    assert edited["nodeId"] and edited["observedAt"]
                    assert capture_secret not in json.dumps(edited)
                    assert request(projection_route, "POST", payload, actor=viewer)[0] == 403
                    assert request(projection_route, "POST", {**payload, "expectedRevision": "stale-revision"})[1]["code"] == "REVISION_CHANGED"
                    _, after_preview = request(permission_flow + "/configuration")
                    assert after_preview["revision"] == current["revision"]
                    assert after_preview["config"]["targets"][0]["mappings"] == {"commerce": "permission_target"}
                    accepted("Edited draft preview restores saved credentials, enforces scope and revision, and retains the stored configuration")

                    def check_permissions():
                        _, current = request(permission_flow)
                        status, _ = request(permission_flow + "/actions", "POST", {
                            "action": "CHECK", "expectedRevision": current["revision"], "errorCount": -1})
                        assert status == 202, status

                        def result():
                            return request(permission_flow)[1]["operations"][-1]

                        checked = wait_for(result, lambda row: row["status"] != "PENDING", "permission check")
                        assert checked["status"] == "SUCCEEDED", checked.get("code")
                        execution = checked["result"]["checkExecution"]
                        assert execution["nodeId"] and execution["observedAt"] == checked["finishedAt"], execution
                        return {(c["action"], c.get("object")): c for c in checked["result"]["permissionReview"]["checks"]}

                    grants = check_permissions()
                    assert grants[("SOURCE_READ", "commerce.Orders & mail")]["state"] == "OBSERVED", grants
                    assert grants[("TARGET_DDL", "permission_target")]["state"] == "BLOCKED", grants
                    assert grants[("TARGET_DML", "permission_target.Orders & mail")]["state"] == "BLOCKED", grants
                    pg("psql", "-h", str(socket_dir), "-p", str(postgres), "-U", "admin", "-d", "postgres", "-v", "ON_ERROR_STOP=1", sql='''
REVOKE SELECT ON commerce."Orders & mail" FROM capture;
GRANT SELECT(id) ON commerce."Orders & mail" TO capture;
GRANT SELECT,INSERT,UPDATE,DELETE ON permission_target."Orders & mail" TO reader;
ALTER TABLE permission_target."Orders & mail" ENABLE ROW LEVEL SECURITY;
''')
                    grants = check_permissions()
                    assert grants[("SOURCE_READ", "commerce.Orders & mail")]["state"] == "BLOCKED", grants
                    assert grants[("TARGET_DML", "permission_target.Orders & mail")]["evidence"] == "ROW_SECURITY_ENABLED", grants
                    unchanged = pg("psql", "-h", str(socket_dir), "-p", str(postgres), "-U", "admin", "-d", "postgres", "-At", sql='''
SELECT (SELECT count(*) FROM pg_replication_slots), to_regnamespace('permission_receipts') IS NULL,
       (SELECT count(*) FROM permission_target."Orders & mail");
''')
                    assert unchanged.stdout.strip() == "0|t|0"
                    accepted("PostgreSQL CHECK reports scoped source columns, target grants and RLS without creating relations, slots or business rows")

                    flow = "/api/tasks/disposable-connection-flow"
                    endpoint = jdbc
                    status, created = request("/api/tasks", "POST", {"config": {
                        "formatVersion": 1, "pipelineId": "disposable-connection-flow",
                        "nodeId": "connection-fixture", "databases": ["demo"],
                        "source": {"type": "MYSQL", "clusterId": "fixture", "username": "fixture", "serverId": 910099},
                        "targets": [{"id": "warehouse", "product": "POSTGRESQL", "url": endpoint,
                                     "username": "reader", "password": secret,
                                     "mappings": {"demo": "commerce"}, "metadataSchema": "sync_meta"}],
                    }})
                    assert status == 201 and created["workerState"] == "STOPPED", created
                    _, current = request(flow + "/configuration")
                    path = flow + "/configuration/connections"
                    change = {"expectedRevision": current["revision"], "bindings": {
                        "targets": {"warehouse": {"id": "disposable-postgres", "revision": revision, "role": "SINK"}}
                    }}
                    status, preview = request(path + "/validate", "POST", change)
                    assert status == 200 and preview["migrationRequired"] is False, preview
                    assert secret not in json.dumps(preview)
                    status, updated = request(path, "PUT", change)
                    assert status == 200 and updated["workerState"] == "STOPPED", updated
                    _, bound = request(flow + "/configuration")
                    assert bound["revision"] != current["revision"]
                    assert bound["config"]["connectionBindings"]["targets"]["warehouse"] == change["bindings"]["targets"]["warehouse"]
                    assert bound["config"]["targets"][0]["metadataSchema"] == "sync_meta"
                    assert bound["config"]["targets"][0]["mappings"] == {"demo": "commerce"}
                    assert secret not in json.dumps(bound)
                    status, stale = request(path, "PUT", change)
                    assert status == 409 and stale["code"] == "REVISION_CHANGED", stale
                    accepted("A stopped flow adopts a pinned destination connection without changing routing or its runtime identity")

                    changed_route = json.loads(json.dumps(bound["config"]))
                    changed_route["targets"][0]["tableRoutes"] = [{
                        "sourceDatabase": "demo", "sourceTable": "orders", "targetNamespace": "commerce",
                        "targetTable": "history_orders",
                    }]
                    status, preview = request(flow + "/configuration/validate", "POST", {
                        "expectedRevision": bound["revision"], "config": changed_route,
                    })
                    assert status == 200 and preview["migrationRequired"] and not preview.get("routeCutoverAvailable"), preview
                    assert preview["routeCutoverBlocker"] == "ROUTE_CUTOVER_PROFILE_UNSUPPORTED", preview
                    assert request(flow + "/configuration")[1]["revision"] == bound["revision"]
                    accepted("An unsupported in-place route change explains the profile blocker and keeps the original revision")

                    status, export = request(flow + "/configuration/export")
                    assert status == 200 and "formatVersion: 1" in export["yaml"]
                    template = export["yaml"]
                    assert "connectionBindings" not in template and secret not in template and capture_secret not in template
                    references = re.findall(r"\$\{RIVOMESH_TASK_[0-9A-F]{12}_SECRET_[0-9]+}", template)
                    assert len(references) == 1
                    imported = (template.replace(references[0], secret)
                                .replace('pipelineId: "disposable-connection-flow"', 'pipelineId: "portable-connection-flow"')
                                .replace("serverId: 910099", "serverId: 910098")
                                .replace('demo: "commerce"', 'demo: "commerce_copy"'))
                    status, copy = request("/api/tasks", "POST", {"yaml": imported})
                    assert status == 201 and copy["id"] == "portable-connection-flow" and copy["workerState"] == "STOPPED"
                    status, portable = request("/api/tasks/portable-connection-flow/configuration")
                    assert status == 200 and "connectionBindings" not in portable["config"]
                    assert portable["config"]["targets"][0]["mappings"] == {"demo": "commerce_copy"}
                    assert secret not in json.dumps(portable)
                    accepted("Bound task exports as V1 with credential placeholders and imports with receiver credentials")

                    if query_enabled:
                        assert profiles["POSTGRESQL"]["connectionQuery"] == "LOCAL_SQL"
                        visibility = "/api/connection-access/query-viewer"
                        status, access = request(visibility)
                        assert status == 200 and access == {"revision": None, "connections": []}, access
                        status, empty = request("/api/connection-status", actor=viewer)
                        assert status == 200 and empty == {"connections": [], "next": None}, empty
                        grant = {"expectedRevision": None, "connections": ["disposable-postgres"]}
                        status, denied = request(visibility, "PUT", grant, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN", denied
                        status, allowed = request(visibility, "PUT", grant)
                        assert status == 200 and allowed["connections"] == grant["connections"], allowed
                        status, listing = request("/api/connection-status?limit=1", actor=viewer)
                        assert status == 200 and len(listing["connections"]) == 1 and listing["next"] is None, listing
                        card = listing["connections"][0]
                        assert set(card) <= {"id", "name", "roles", "product", "status", "lastTest"}, card
                        assert card["id"] == "disposable-postgres" and set(card["roles"]) == {"SOURCE", "SINK"}, card
                        assert secret not in json.dumps(card) and capture_secret not in json.dumps(card)
                        status, denied = request(base, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN", denied
                        status, stale_grant = request(visibility, "PUT", grant)
                        assert status == 409 and stale_grant["code"] == "CONNECTION_STATUS_ACCESS_CHANGED", stale_grant
                        status, cleared = request(visibility, "PUT", {"expectedRevision": allowed["revision"], "connections": []})
                        assert status == 200 and not cleared["connections"], cleared
                        status, empty = request("/api/connection-status", actor=viewer)
                        assert status == 200 and not empty["connections"], empty
                        status, enrolled = request(base)
                        assert status == 200 and enrolled["revision"] == revision, enrolled
                        status, access_audit = request("/api/audit?limit=1000")
                        assert status == 200 and any(event.get("action") == "PUT_CONNECTION_STATUS_ACCESS"
                            and event.get("kind") == "HTTP_END" and event.get("subjectId") == "query-viewer"
                            and event.get("httpStatus") == 200 and event.get("operationHash")
                            for event in access_audit["events"])
                        assert any(event.get("action") == "POST_CONNECTION_TEST" and event.get("subjectId") == "disposable-postgres"
                            and event.get("httpStatus") == 200 for event in access_audit["events"])
                        accepted("Connection status access is scoped and revocable with auditable revision, no credential or endpoint exposure")

                        profile_route = base + "/query-profile"
                        status, empty = request(profile_route + "?revision=" + revision)
                        assert status == 200 and empty == {"profile": None}
                        status, provisioned = request(profile_route, "PUT", {
                            "expectedRevision": revision, "expectedProfileRevision": None,
                            "login": "reporting_reader", "credential": query_secret,
                            "tables": [{"schema": "reporting", "table": "report_rows", "columns": [
                                {"name": "id", "type": "INTEGER", "redacted": False},
                                {"name": "sensitive_text", "type": "TEXT", "redacted": True},
                            ]}],
                        })
                        assert status == 200 and provisioned["profile"]["state"] == "ACTIVE", provisioned
                        assert query_secret not in json.dumps(provisioned)
                        submission = {
                            "expectedRevision": revision, "queryId": str(uuid4()), "limit": 5,
                            "sql": "SELECT id, sensitive_text FROM reporting.report_rows WHERE id = ?", "parameters": [1],
                        }
                        status, denied = request(base + "/query", "POST", submission, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN"
                        status, empty = request("/api/query-connections", actor=viewer)
                        assert status == 200 and empty == {"connections": [], "next": None}, empty
                        status, queried = request(base + "/query", "POST", submission)
                        assert status == 200 and queried["rows"] == [["1", None]], queried
                        assert queried["columns"][1]["redacted"] and queried["executor"] == local_node_id
                        psql = args.psql.resolve() if args.psql else binaries / "psql"
                        locker = subprocess.Popen([psql, "-h", str(socket_dir), "-p", str(postgres), "-U", "admin",
                                                   "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-qAt"],
                                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                                  text=True)
                        try:
                            locker.stdin.write("BEGIN; LOCK TABLE reporting.report_rows IN ACCESS EXCLUSIVE MODE; SELECT 'locked';\n")
                            locker.stdin.flush()
                            assert select.select([locker.stdout], [], [], 5)[0] and locker.stdout.readline().strip() == "locked"
                            status, timed_out = request(base + "/query", "POST", {**submission, "queryId": str(uuid4())})
                            assert status == 504 and timed_out["code"] == "CONNECTION_QUERY_TIMEOUT", timed_out
                        finally:
                            if locker.poll() is None:
                                try:
                                    locker.communicate("ROLLBACK;\n", timeout=5)
                                except subprocess.TimeoutExpired:
                                    locker.kill()
                                    locker.communicate()
                        status, recovered = request(base + "/query", "POST", {**submission, "queryId": str(uuid4())})
                        assert status == 200 and recovered["rows"] == [["1", None]], recovered
                        accepted("A native PostgreSQL relation lock produces a bounded query timeout and later reads recover")
                        status, rejected = request(base + "/query", "POST", {
                            **submission, "queryId": str(uuid4()), "sql": "DELETE FROM reporting.report_rows", "parameters": [],
                        })
                        assert status == 403 and rejected["code"] == "CONNECTION_QUERY_READ_ONLY", rejected
                        status, audit = request("/api/audit?limit=1000")
                        assert status == 200 and submission["queryId"] in json.dumps(audit)
                        restricted_sql = [event["sql"] for event in audit["events"] if event.get("sql")
                                          and event.get("action") == "EXECUTE_CONNECTION_QUERY"]
                        assert any(event.get("outcome") == "READ" and event.get("returnedRows") == 1
                                   and event["statement"].startswith("SELECT ?") for event in restricted_sql), restricted_sql
                        assert "SELECT id, sensitive_text" not in json.dumps(audit) and query_secret not in json.dumps(audit)
                        saved_query = next(event for event in audit["events"] if event.get("correlation") == submission["queryId"]
                                           and (event.get("sql") or {}).get("outcome") == "READ")
                        status, restricted_detail = request("/api/audit/sql-details/" + saved_query["id"])
                        assert status == 200 and restricted_detail["statement"] == submission["sql"]
                        assert query_secret not in json.dumps(restricted_detail)
                        def restricted_history(profile, actor=auth):
                            return request(base + "/query/history?" + urlencode({
                                "revision": revision, "profileRevision": profile["profileRevision"],
                            }), actor=actor)

                        status, history = restricted_history(provisioned["profile"])
                        assert status == 200 and any(entry["outcome"] == "TIMEOUT" for entry in history["entries"]), history
                        assert restricted_history(provisioned["profile"], actor=viewer)[0] == 403
                        grant_route = profile_route + "/readers"
                        grant = {"expectedRevision": revision,
                                 "expectedProfileRevision": provisioned["profile"]["profileRevision"],
                                 "readers": ["query-viewer"]}
                        status, denied = request(grant_route, "PUT", grant, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN"
                        status, granted = request(grant_route, "PUT", grant)
                        assert status == 200 and granted["profile"]["readers"] == ["query-viewer"], granted
                        assert restricted_history(granted["profile"], actor=viewer) == (200, {"entries": []})
                        assert restricted_history(provisioned["profile"], actor=viewer)[0] == 409
                        query_catalog = base + "/query-catalog?"
                        status, approved = request(query_catalog + urlencode({"revision": revision}), actor=viewer)
                        assert status == 200 and approved["database"] == "postgres", (status, approved)
                        assert [(item["schema"], item["name"]) for item in approved["relations"]] == [("reporting", "report_rows")]
                        status, properties = request(query_catalog + urlencode({"revision": revision, "schema": "reporting",
                                                                                "table": "report_rows"}), actor=viewer)
                        assert status == 200 and properties["type"] == "TABLE", properties
                        assert {item["name"] for item in properties["columns"]} == {
                            item["name"] for item in approved["relations"][0]["columns"]}, properties
                        assert request(query_catalog + urlencode({"revision": revision, "schema": "commerce",
                                                                  "table": "private_items"}), actor=viewer)[0] == 403
                        status, scoped = request("/api/query-connections", actor=viewer)
                        assert status == 200 and [entry["id"] for entry in scoped["connections"]] == ["disposable-postgres"], scoped
                        status, denied = request(base, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN"
                        status, delegated = request(profile_route + "?revision=" + revision, actor=viewer)
                        assert status == 200 and delegated["profile"]["readers"] == [], delegated
                        status, audit = request("/api/audit?limit=1")
                        assert status == 200
                        audit_cursor = audit["lastSequence"]
                        delegated_id = str(uuid4())
                        status, queried = request(base + "/query", "POST", {**submission, "queryId": delegated_id}, actor=viewer)
                        assert status == 200 and queried["rows"] == [["1", None]], queried
                        status, history = restricted_history(granted["profile"], actor=viewer)
                        assert status == 200 and len(history["entries"]) == 1, history
                        observed = history["entries"][0]
                        assert observed["outcome"] == "READ" and observed["returnedRows"] == 1, observed
                        assert observed["statement"] == "SELECT ? , ? FROM ? . ? WHERE ? = ?", observed
                        assert restricted_history(granted["profile"]) == (200, {"entries": []})
                        status, audit = request(f"/api/audit?after={audit_cursor}&limit=50")
                        assert status == 200 and any(event.get("correlation") == delegated_id
                                                    and event.get("actorRole") == "VIEWER"
                                                    and event.get("actorId") == "query-viewer"
                                                    for event in audit["events"])
                        status, cleared = request(grant_route, "PUT", {**grant,
                            "expectedProfileRevision": granted["profile"]["profileRevision"], "readers": [],
                        })
                        assert status == 200 and cleared["profile"]["readers"] == [], cleared
                        assert restricted_history(granted["profile"], actor=viewer)[0] == 403
                        assert restricted_history(cleared["profile"], actor=viewer)[0] == 403
                        assert request(query_catalog + urlencode({"revision": revision}), actor=viewer)[0] == 403
                        accepted("The read-only connection loads live details for granted objects and revocation also closes the catalog")
                        status, denied = request(base + "/query", "POST", {**submission, "queryId": str(uuid4())}, actor=viewer)
                        assert status == 403 and denied["code"] == "FORBIDDEN"
                        status, regranted = request(grant_route, "PUT", {**grant,
                            "expectedProfileRevision": cleared["profile"]["profileRevision"],
                        })
                        assert status == 200 and restricted_history(regranted["profile"], actor=viewer) == (200, {"entries": []})
                        assert restricted_history(granted["profile"], actor=viewer)[0] == 409
                        accepted("Restricted history separates accounts and profile revisions and rejects revoked and superseded grants")
                        accepted("Delegated SQL access exposes only granted connections, audits the viewer role, and honors explicit revocation")
                        status, revoked = request(profile_route, "DELETE", {
                            "expectedRevision": revision, "expectedProfileRevision": regranted["profile"]["profileRevision"],
                        })
                        assert status == 200 and revoked == {"profile": None}
                        status, denied = request(base + "/query", "POST", {**submission, "queryId": str(uuid4())})
                        assert status == 409 and denied["code"] == "CONNECTION_QUERY_PROFILE_UNAVAILABLE"
                        transport = "verified TLS" if authority else "a database with TLS disabled and no query trust file"
                        accepted(f"A dedicated PostgreSQL profile uses {transport}, masks data, audits a limited SQL preview, and rejects writes and revoked profiles")
                report["status"] = "PASS"
            finally:
                if process is not None and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                pg("pg_ctl", "stop", "-D", str(database), "-w", "-m", "fast")
    finally:
        (output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
