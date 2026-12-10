#!/usr/bin/env python3
"""Verify two-account approval and one-row PostgreSQL 17 transactions over TLS."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import shlex
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


fixtures = runpy.run_path(str(Path(__file__).with_name("connection-workspace-native.py")))
reserve_port = fixtures["reserve_port"]
trusted_tls = fixtures["trusted_tls"]
wait_for = fixtures["wait_for"]


def direct_rollback(arguments, home, pg_port, root, writer_credential, sql, ddl_credential=None):
    probe = home / "WorkspaceWriteRollbackProbe.java"
    if ddl_credential:
        setup = """
        var table = new WorkspaceWrites.TableSpec(new BoundedSelect.Table("business", "schema_stock"), "id",
                BoundedSelect.Type.BIGINT, Map.of("note", BoundedSelect.Type.TEXT));
        var identity = writer.inspect(address, "schema_owner", credential, table, true);
        var column = new WorkspaceWrites.DdlColumn("rollback_only", BoundedSelect.Type.TEXT);
        var profile = new WorkspaceWrites.Profile("fixture", "revision", "profile", "schema_owner", credential, table, identity, column);
        var change = new WorkspaceWrites.Change(WorkspaceWrites.Operation.ADD_COLUMN, value.textNode(column.name()),
                Map.of(column.name(), value.textNode(column.type().name())), Map.of());
"""
    else:
        setup = """
        var table = new WorkspaceWrites.TableSpec(new BoundedSelect.Table("business", "stock"), "id",
                BoundedSelect.Type.BIGINT, Map.of("note", BoundedSelect.Type.TEXT, "available", BoundedSelect.Type.BOOLEAN));
        var identity = writer.inspect(address, "workspace_writer", credential, table, false);
        var profile = new WorkspaceWrites.Profile("fixture", "revision", "profile", "workspace_writer", credential, table, identity);
        var change = new WorkspaceWrites.Change(WorkspaceWrites.Operation.UPDATE, value.numberNode(1),
                Map.of("note", value.textNode("would-have-committed")), Map.of("note", value.textNode("approved")));
"""
    probe.write_text("""
package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import java.nio.file.Path;
import java.util.Map;

public final class WorkspaceWriteRollbackProbe {
    public static void main(String[] args) throws Exception {
        var address = new ConnectionQueryProfiles.Address("POSTGRESQL", "localhost", Integer.parseInt(args[0]),
                "postgres", "verify-full", false, false);
        var writer = new WorkspaceWriter(Path.of(args[1]));
        String credential = System.getenv("RM_WRITE_DATABASE");
        var value = Model.JSON.getNodeFactory();
""" + setup + """
        var checked = new java.util.concurrent.atomic.AtomicBoolean(false);
        var outcome = writer.execute(address, profile, change, () -> {
            checked.set(true);
            throw new SecurityException("simulated authority change before commit");
        });
        if (!checked.get() || outcome.state() != JdbcWorkspaceWriteProvider.State.ROLLED_BACK
                || !outcome.code().equals("WORKSPACE_WRITE_REAUTHORIZATION_FAILED")) throw new AssertionError(outcome);
    }
}
""")
    artifact = str(arguments.artifact.resolve())
    java = str(arguments.java_home / "bin/java")
    javac = str(arguments.java_home / "bin/javac")
    compiled = subprocess.run([javac, "--release", "21", "-cp", artifact, "-d", home, probe],
                              capture_output=True, text=True, timeout=30)
    assert compiled.returncode == 0, compiled.stderr
    launch = [java, "-cp", os.pathsep.join([str(home), artifact]), "io.github.rivomesh.platform.WorkspaceWriteRollbackProbe",
              str(pg_port), root]
    subprocess.run(launch, env=os.environ | {"RM_WRITE_DATABASE": ddl_credential or writer_credential},
                   check=True, timeout=15)
    if ddl_credential:
        assert sql("SELECT count(*) FROM information_schema.columns WHERE table_schema='business' "
                   "AND table_name='schema_stock' AND column_name='rollback_only';") == "0"
    else:
        assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"


def exercise(args, home, pg_port, root, sql, report, writer_credential, ddl_credential=None):
    control = reserve_port()
    proposer, reviewer, viewer, connection_credential = (secrets.token_hex(24) for _ in range(4))
    env = os.environ | {"RM_WRITE_PROPOSER": proposer, "RM_WRITE_REVIEWER": reviewer, "RM_WRITE_VIEWER": viewer}
    config = home / "platform.json"
    config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "authToken": "${RM_WRITE_PROPOSER}",
                                  "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks"),
                                  "postgresQueryCaFile": str(root),
                                  "users": [{"id": "reviewer", "role": "ADMIN", "token": "${RM_WRITE_REVIEWER}"},
                                            {"id": "viewer", "role": "VIEWER", "token": "${RM_WRITE_VIEWER}"}]}))
    opener = build_opener(ProxyHandler({}))

    def request(route, body=None, actor=proposer, method=None):
        headers = {"Authorization": "Bearer " + actor} if actor else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
            headers["X-Request-ID"] = "write_fixture_" + secrets.token_hex(8)
        query = Request(f"http://127.0.0.1:{control}" + route, data=None if body is None else json.dumps(body).encode(),
                        headers=headers, method=method)
        try:
            result = opener.open(query, timeout=15)
        except HTTPError as failure:
            result = failure
        with result:
            return result.status, json.load(result)

    def boot(log):
        return subprocess.Popen([args.java_home / "bin/java", "-Xmx192m", "-jar", args.artifact.resolve(), "serve", config],
                                env=env, stdout=log, stderr=log)

    def stop(server):
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()

    with (home / "application.log").open("w") as log:
        server = boot(log)
        try:
            wait_for(lambda: request("/readyz", actor=None), lambda item: item[0] == 200, "Controller startup timed out")
            connection_id = "postgres-write-fixture"
            status, saved = request("/api/connections", {
                "id": connection_id, "name": "fixture", "product": "POSTGRESQL",
                "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres", "username": "sync_login",
                "credential": connection_credential, "roles": {"SINK": {}}})
            assert status == 201, (status, saved)
            revision = saved["revision"]
            api = "/api/v1/connections/" + connection_id
            profiles = api + "/write-profile"
            intents = api + "/write-intents"
            profile_input = {"expectedRevision": revision, "expectedProfileRevision": None, "login": "workspace_writer",
                             "credential": writer_credential, "table": {"schema": "business", "table": "stock", "key": "id",
                             "keyType": "BIGINT", "fields": {"note": "TEXT", "available": "BOOLEAN"}}}
            assert request(profiles + "?" + urlencode({"revision": revision}), actor=viewer)[0] == 403
            status, rejected = request(profiles, profile_input | {"login": "sync_login"}, method="PUT")
            assert status == 400 and rejected.get("code") == "WORKSPACE_WRITE_CREDENTIALS_INVALID", (status, rejected)
            status, profile = request(profiles, profile_input, method="PUT")
            assert status == 200 and writer_credential not in json.dumps(profile), (status, profile)
            profile = profile.get("profile", profile)
            current = profile["profileRevision"]
            status, rejected = request("/api/connections/" + connection_id + "/query-profile", {
                "expectedRevision": revision, "expectedProfileRevision": None, "login": "workspace_writer",
                "credential": secrets.token_hex(24), "tables": [{"schema": "business", "table": "stock", "columns": [
                    {"name": "note", "type": "TEXT", "redacted": False}]}]}, method="PUT")
            assert status == 400 and rejected.get("code") == "CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID", (status, rejected)

            def plan(operation, key, values, expected):
                return {"expectedRevision": revision, "expectedProfileRevision": current, "key": key,
                        "operation": operation, "values": values, "expected": expected}

            def create(operation, key, values, expected):
                status, intent = request(intents, plan(operation, key, values, expected))
                assert status == 201 and intent["state"] == "PROPOSED", (status, intent)
                return intent

            def decide(intent, operation, actor=proposer):
                return request(intents + "/" + intent["id"], {"expectedVersion": intent["version"], "action": operation}, actor=actor)

            def review(intent):
                status, approved = decide(intent, "APPROVE", reviewer)
                assert status == 200 and approved["state"] == "APPROVED", (status, approved)
                return approved

            def commit(intent, state, code):
                status, finished = decide(intent, "EXECUTE")
                assert status == 200 and finished["state"] == state and finished["code"] == code, (status, finished)
                return finished

            change = create("UPDATE", 1, {"note": "approved"}, {"note": "original"})
            assert decide(change, "APPROVE")[0] != 200 and decide(change, "EXECUTE")[0] != 200
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "original"
            approved = review(change)
            assert decide(approved, "EXECUTE", reviewer)[0] != 200
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "original"
            report["checks"].append("independent account, two distinct administrators and no pre-approval mutation")

            stop(server)
            server = boot(log)
            wait_for(lambda: request("/readyz", actor=None), lambda item: item[0] == 200, "Controller restart timed out")
            commit(approved, "COMMITTED", "WORKSPACE_WRITE_COMMITTED")
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"
            assert decide(approved, "EXECUTE")[0] != 200
            inserted = review(create("INSERT", 9223372036854775807, {"note": "inserted", "available": True}, {}))
            assert inserted["change"]["key"] == "9223372036854775807"
            with ThreadPoolExecutor(max_workers=2) as pool:
                calls = [pool.submit(decide, inserted, "EXECUTE") for _ in range(2)]
                results = sorted((call.result(timeout=15) for call in calls), key=lambda result: result[0])
            assert [status for status, _ in results] == [200, 409] and results[0][1]["state"] == "COMMITTED", results
            assert sql("SELECT note FROM business.stock WHERE id=9223372036854775807;") == "inserted"
            status, page = request(intents + "?limit=20")
            assert status == 200 and {item["id"] for item in page["intents"]} == {inserted["id"], approved["id"]}, (status, page)
            report["checks"].append("durable approval across restart, bound bigint insert, concurrent execution fencing and intent listing")

            stale = review(create("UPDATE", 1, {"note": "forbidden-stale-overwrite"}, {"note": "original"}))
            commit(stale, "ROLLED_BACK", "WORKSPACE_WRITE_ROW_CHANGED")
            duplicate = review(create("INSERT", 1, {"note": "duplicate", "available": True}, {}))
            commit(duplicate, "ROLLED_BACK", "WORKSPACE_WRITE_CONSTRAINT_FAILED")
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"
            report["checks"].append("stale old value and duplicate-key constraint cannot commit")

            lost_privilege = review(create("UPDATE", 1, {"note": "ungranted"}, {"note": "approved"}))
            sql("REVOKE UPDATE ON TABLE business.stock FROM workspace_writer;")
            commit(lost_privilege, "ROLLED_BACK", "WORKSPACE_WRITE_PROFILE_REJECTED")
            sql("GRANT UPDATE ON TABLE business.stock TO workspace_writer;")
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"

            schema_changed = review(create("UPDATE", 1, {"note": "blocked-by-shape"}, {"note": "approved"}))
            sql("ALTER TABLE business.stock ADD COLUMN unexpected text;")
            commit(schema_changed, "ROLLED_BACK", "WORKSPACE_WRITE_PROFILE_REJECTED")
            sql("ALTER TABLE business.stock DROP COLUMN unexpected;")
            direct_rollback(args, home, pg_port, root, writer_credential, sql)
            report["checks"].append("SQL privilege and table drift blocked, in-flight simulated authority loss rolls back an applied update")

            if ddl_credential:
                ddl_scope = api + "/write-ddl-profile"
                ddl_intents = api + "/write-ddl-intents"
                ddl_input = profile_input | {"login": "schema_owner", "credential": ddl_credential,
                    "table": {"schema": "business", "table": "schema_stock", "key": "id",
                              "keyType": "BIGINT", "fields": {"note": "TEXT"}},
                    "column": {"name": "approved_note", "type": "TEXT"}}
                assert request(ddl_scope, ddl_input | {"login": "workspace_writer"}, method="PUT")[0] == 400
                assert request(ddl_scope, ddl_input | {"column": ddl_input["column"] | {"default": "should-fail"}}, method="PUT")[0] == 400
                sql("CREATE TABLE business.other_owner_scope(id integer); ALTER TABLE business.other_owner_scope OWNER TO schema_owner;")
                assert request(ddl_scope, ddl_input, method="PUT")[0] == 409
                sql("DROP TABLE business.other_owner_scope;")
                sql("""
CREATE FUNCTION business.noop_event() RETURNS event_trigger LANGUAGE plpgsql AS 'BEGIN RETURN; END;';
CREATE EVENT TRIGGER ddl_scope_test ON ddl_command_start EXECUTE FUNCTION business.noop_event();
""")
                assert request(ddl_scope, ddl_input, method="PUT")[0] == 409
                sql("DROP EVENT TRIGGER ddl_scope_test; DROP FUNCTION business.noop_event();")

                status, ddl_profile = request(ddl_scope, ddl_input, method="PUT")
                assert status == 200 and ddl_credential not in json.dumps(ddl_profile), (status, ddl_profile)
                ddl_profile = ddl_profile.get("profile") or ddl_profile
                ddl_plan = {"expectedRevision": revision, "expectedProfileRevision": ddl_profile["profileRevision"]}
                assert request(ddl_intents, ddl_plan | {"sql": "DROP TABLE business.schema_stock"})[0] == 400
                assert request(intents, plan("ADD_COLUMN", 1, {"note": "never"}, {}))[0] == 400

                def propose_schema():
                    status, result = request(ddl_intents, ddl_plan)
                    assert status == 201 and result["state"] == "PROPOSED", (status, result)
                    assert result["change"]["operation"] == "ADD_COLUMN" and result["change"]["key"] == "approved_note", result
                    return result

                direct_rollback(args, home, pg_port, root, writer_credential, sql, ddl_credential)
                ddl = propose_schema()
                assert decide(ddl, "APPROVE")[0] != 200 and decide(ddl, "EXECUTE")[0] != 200
                ddl = review(ddl)
                sql("ALTER TABLE business.schema_stock ALTER COLUMN note SET NOT NULL;")
                commit(ddl, "ROLLED_BACK", "WORKSPACE_WRITE_DESTINATION_CHANGED")
                sql("ALTER TABLE business.schema_stock ALTER COLUMN note DROP NOT NULL;")

                ddl = review(propose_schema())
                sql("ALTER TABLE business.schema_stock OWNER TO admin;")
                commit(ddl, "ROLLED_BACK", "WORKSPACE_WRITE_PROFILE_REJECTED")
                sql("ALTER TABLE business.schema_stock OWNER TO schema_owner;")
                assert sql("SELECT count(*) FROM information_schema.columns WHERE table_schema='business' "
                           "AND table_name='schema_stock' AND column_name='approved_note';") == "0"

                ddl = review(propose_schema())
                commit(ddl, "COMMITTED", "WORKSPACE_WRITE_COMMITTED")
                assert decide(ddl, "EXECUTE")[0] != 200
                assert sql("SELECT is_nullable,data_type,column_default IS NULL FROM information_schema.columns "
                           "WHERE table_schema='business' AND table_name='schema_stock' AND column_name='approved_note';") == "YES|text|t"
                assert sql("SELECT note,approved_note IS NULL FROM business.schema_stock WHERE id=1;") == "original|t"
                _, events = request("/api/audit?limit=1000")
                ddl_events = [event for event in events["events"] if event.get("correlation") == ddl["id"]]
                assert any(event["code"] == "WORKSPACE_WRITE_COMMITTED" and "DDL" in event["action"]
                           for event in ddl_events), ddl_events
                ddl_audit = next(event["sql"] for event in ddl_events if event.get("code") == "WORKSPACE_WRITE_COMMITTED")
                assert ddl_audit["statement"] == "ALTER TABLE ? ADD COLUMN ?", ddl_audit
                assert ddl_audit["outcome"] == "COMMITTED" and "affectedRows" not in ddl_audit, ddl_audit
                report["checks"].append("DDL restricted to independent owner and one fixed nullable built-in column")
                report["checks"].append("DDL fingerprint and ownership drift rejected, actual ALTER TABLE rolled back on authorization failure")
                report["checks"].append("native DDL commit preserved rows and emitted a distinct DDL audit event")

            revoked = review(create("UPDATE", 1, {"note": "revoked-approval"}, {"note": "approved"}))
            status, accounts = request("/api/accounts")
            assert status == 200, (status, accounts)
            status, activated = request("/api/accounts/activate", {"expectedRevision": accounts["revision"]})
            assert status == 200, (status, activated)
            status, changed = request("/api/accounts/reviewer", {"expectedRevision": activated["revision"],
                                      "role": "VIEWER", "enabled": True}, method="PUT")
            assert status == 200, (status, changed)
            assert decide(revoked, "EXECUTE")[0] in (403, 409)
            assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"
            report["checks"].append("authorization changes invalidate prior approvals")

            status, audit = request("/api/audit")
            assert status == 200, (status, audit)
            events = [event for event in audit["events"] if event.get("correlation") == approved["id"]]
            by_code = {event.get("code"): event.get("actorId") for event in events}
            assert by_code.get("WORKSPACE_WRITE_APPROVED") == "reviewer", events
            assert by_code.get("WORKSPACE_WRITE_COMMITTED") == "legacy-admin", events
            committed = next(event for event in events if event.get("code") == "WORKSPACE_WRITE_COMMITTED")
            overview = committed["sql"]
            assert overview["statement"] == "UPDATE ? SET ? = ? WHERE ? = ?", overview
            assert overview["affectedRows"] == 1 and overview["outcome"] == "COMMITTED", overview
            assert overview["elapsedMillis"] >= 0 and overview["executor"] == committed["nodeId"], committed
            status, filtered = request("/api/audit?" + urlencode({"connection": committed["subjectId"],
                "node": committed["nodeId"], "outcome": "COMMITTED", "request": approved["id"]}))
            assert status == 200 and [event["id"] for event in filtered["events"]] == [committed["id"]], filtered
            assert all(secret not in json.dumps(audit) for secret in (
                writer_credential, connection_credential, "forbidden-stale-overwrite", "would-have-committed"))
            report["checks"].append("approval and execution audit records retain actor and outcome without credentials or data values")
        finally:
            stop(server)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--verify-ddl", action="store_true", help="Also check the separately configured nullable-column profile")
    args = parser.parse_args()
    report = {"status": "FAIL", "checks": []}
    with args.artifact.open("rb") as stream:
        report["artifactSha256"] = hashlib.file_digest(stream, "sha256").hexdigest()

    try:
        with tempfile.TemporaryDirectory(prefix="rvm-write-") as directory:
            home = Path(directory)
            data = home / "postgres"
            socket_directory = home / "sockets"
            socket_directory.mkdir(mode=0o700)
            port = reserve_port()
            root, key, certificate = trusted_tls(home)

            def pg(program, *arguments, body=None):
                executable = args.psql if program == "psql" and args.psql else args.pg_bin / program
                process = subprocess.run([executable, *arguments], text=True, input=body,
                                         capture_output=True, check=True, timeout=30)
                return process.stdout.strip()

            report["databaseVersion"] = pg("postgres", "--version")
            pg("initdb", "-D", data, "--username=admin", "--auth-local=trust", "--auth-host=scram-sha-256",
               "--encoding=UTF8", "--no-locale")
            settings = ["-p", str(port), "-h", "127.0.0.1", "-c", "unix_socket_directories=" + str(socket_directory),
                        "-c", "ssl=on", "-c", "ssl_key_file=" + str(key), "-c", "ssl_cert_file=" + str(certificate)]
            try:
                pg("pg_ctl", "start", "-D", data, "-w", "-l", home / "postgres.log", "-o", shlex.join(settings))
            except subprocess.CalledProcessError as failure:
                raise AssertionError((home / "postgres.log").read_text()) from failure
            try:
                def sql(statement):
                    return pg("psql", "-h", socket_directory, "-p", str(port), "-U", "admin", "-d", "postgres",
                              "-v", "ON_ERROR_STOP=1", "-Atq", body=statement)

                password = secrets.token_hex(24)
                sql(f"""
REVOKE CREATE,TEMP ON DATABASE postgres FROM PUBLIC;
CREATE SCHEMA business;
CREATE TABLE business.stock(id bigint PRIMARY KEY, note text NOT NULL, available boolean);
INSERT INTO business.stock VALUES (1,'original',true);
CREATE ROLE workspace_writer LOGIN PASSWORD '{password}';
GRANT USAGE ON SCHEMA business TO workspace_writer;
GRANT SELECT,INSERT,UPDATE ON TABLE business.stock TO workspace_writer;
""")
                schema_credential = None
                if args.verify_ddl:
                    schema_credential = secrets.token_hex(24)
                    sql(f"""
CREATE ROLE schema_owner LOGIN PASSWORD '{schema_credential}';
GRANT USAGE ON SCHEMA business TO schema_owner;
CREATE TABLE business.schema_stock(id bigint PRIMARY KEY, note text);
INSERT INTO business.schema_stock VALUES(1,'original');
ALTER TABLE business.schema_stock OWNER TO schema_owner;
""")
                exercise(args, home, port, root, sql, report, password, schema_credential)
                report["status"] = "PASS"
            finally:
                pg("pg_ctl", "stop", "-D", data, "-m", "immediate", "-w")
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print("PASS PostgreSQL scoped workspace writes and approval transaction boundaries")


if __name__ == "__main__":
    main()
