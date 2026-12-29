#!/usr/bin/env python3
"""Verify two-account approval, PostgreSQL 17 workspace transactions and cluster access."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import re
from pathlib import Path
import runpy
import secrets
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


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
        var identity = writer.inspect(address, "schema_owner", credential, table, true, false);
        var column = new WorkspaceWrites.DdlColumn("rollback_only", BoundedSelect.Type.TEXT);
        var profile = new WorkspaceWrites.Profile("fixture", "revision", "profile", "schema_owner", credential, table, identity, column);
        var change = new WorkspaceWrites.Change(WorkspaceWrites.Operation.ADD_COLUMN, value.textNode(column.name()),
                Map.of(column.name(), value.textNode(column.type().name())), Map.of());
"""
    else:
        setup = """
        var table = new WorkspaceWrites.TableSpec(new BoundedSelect.Table("business", "stock"), "id",
                BoundedSelect.Type.BIGINT, Map.of("note", BoundedSelect.Type.TEXT, "available", BoundedSelect.Type.BOOLEAN));
        var identity = writer.inspect(address, "workspace_writer", credential, table, false, false);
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
        var outcome = writer.execute(address, profile, java.util.List.of(change), () -> {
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



def direct_workspace_writes(request, sql, connection, database, other_connection):
    connection_id, revision = connection["id"], connection["revision"]
    root = "/api/v1/connections/" + connection_id
    directories = "/api/accounts"

    def mutate(path, body, status=200, method="PUT"):
        current = request(directories)[1]
        received, result = request(directories + path, body | {"expectedRevision": current["revision"]}, method=method)
        assert received == status, (received, result)

    direct_user, reader = secrets.token_hex(24), secrets.token_hex(24)
    for role, token in (("direct-fixture", direct_user), ("read-fixture", reader)):
        mutate("", {"id": role, "role": "MEMBER", "enabled": True, "token": token}, 201, "POST")
    def grant(permission):
        return [{"permission": permission, "scope": "SELECTED", "resourceIds": [connection_id]}]
    mutate("/direct-fixture/grants", {"grants": grant("WORKSPACE_WRITE_DIRECT")})
    mutate("/read-fixture/grants", {"grants": grant("WORKSPACE_READ")})
    status, session = request("/api/session", actor=direct_user)
    assert status == 200 and "WORKSPACE_WRITE_DIRECT" in session["permissions"] and session["connectionQueryAvailable"]
    assert request(root + "/write-target?revision=" + revision, actor=direct_user)[1]["database"] == database
    payload = {"expectedRevision": revision, "database": database,
               "sql": "UPDATE business.direct_fixture SET counter = counter + 1"}
    assert request(root + "/write-direct", payload, actor=reader)[0] == 403
    assert request("/api/v1/connections/" + other_connection + "/write-direct", payload, actor=direct_user)[0] == 403
    assert request(root + "/write-intents", payload, actor=direct_user)[0] == 403
    assert request(root + "/write-direct", payload | {"role": "SOURCE"}, actor=direct_user)[0] == 403
    assert sql("SELECT sum(counter) FROM business.direct_fixture;") == "0"
    request_id = "direct_fixture_" + secrets.token_hex(12)
    status, committed = request(root + "/write-direct", payload, actor=direct_user, request_id=request_id)
    assert status == 200 and committed["state"] == "COMMITTED" and committed["direct"], (status, committed)
    assert committed["approver"] is None and committed["affectedRows"] == 2
    assert request(root + "/write-direct", payload, actor=direct_user, request_id=request_id) == (200, committed)
    assert sql("SELECT sum(counter) FROM business.direct_fixture;") == "2"
    assert request(root + "/write-direct", payload | {"sql": "DELETE FROM business.direct_fixture"},
                   actor=direct_user, request_id=request_id)[0] == 409
    status, rollback = request(root + "/write-direct", payload | {"sql": "UPDATE business.direct_fixture SET counter = NULL"},
                               actor=direct_user)
    assert status == 200 and rollback["state"] == "ROLLED_BACK", (status, rollback)
    assert rollback["failure"]["sqlState"] == "23502" and sql("SELECT sum(counter) FROM business.direct_fixture;") == "2"
    status, history = request(root + "/write-intents?limit=1&view=MINE", actor=direct_user)
    assert status == 200 and history["intents"] == [rollback] and history["next"] == rollback["id"]
    status, next_page = request(root + "/write-intents?limit=1&view=MINE&after=" + history["next"], actor=direct_user)
    assert status == 200 and next_page["intents"] == [committed] and next_page["next"] is None
    audit = request("/api/audit?order=desc&action=EXECUTE_DIRECT_WORKSPACE_WRITE&request=" + committed["id"])[1]["events"]
    event = next(item for item in audit if item.get("code") == "WORKSPACE_WRITE_COMMITTED")
    assert event["actorId"] == "direct-fixture" and event["sql"]["affectedRows"] == 2
    assert request("/api/audit/sql-details/" + event["id"])[1]["statement"] == payload["sql"]
    registry = "/api/connections/" + connection_id
    assert request(registry + "/archive", {"expectedRevision": revision})[0] == 200
    assert request(root + "/write-direct", payload, actor=direct_user)[0] == 409
    _, archived = request("/api/workspace-write-connections?archive=ARCHIVED", actor=direct_user)
    assert [entry["id"] for entry in archived["connections"]] == [connection_id]
    assert request(root + "/write-intents/" + committed["id"], actor=direct_user) == (200, committed)
    assert request(registry + "/restore", {"expectedRevision": revision})[0] == 200
    mutate("/direct-fixture/grants", {"grants": []})
    assert request(root + "/write-direct", payload, actor=direct_user)[0] == 403


def delegated_writes(request, sql, report, connection_id, revision, profile, profile_input, legacy_intent, ddl_intent):
    directory = "/api/accounts"

    def mutate(path, body, status=200, method="PUT"):
        current_status, current = request(directory)
        assert current_status == 200
        received, result = request(directory + path, body | {"expectedRevision": current["revision"]}, method=method)
        assert received == status, (received, result)

    def member(account_id, permissions):
        token = secrets.token_hex(24)
        mutate("", {"id": account_id, "role": "MEMBER", "enabled": True, "token": token}, 201, "POST")
        grants = [{"permission": permission, "scope": "SELECTED", "resourceIds": [connection_id]}
                  for permission in permissions]
        mutate("/" + account_id + "/grants", {"grants": grants})
        return token

    writer = member("scoped-writer", ["WORKSPACE_WRITE_SUBMIT"])
    legacy_execute_only = member("legacy-execute-only", ["WORKSPACE_WRITE_EXECUTE"])
    reviewer = member("scoped-review", ["WORKSPACE_WRITE_APPROVE"])
    reader = member("scoped-reader", ["WORKSPACE_READ"])
    submitter = member("scoped-submit-only", ["WORKSPACE_WRITE_SUBMIT"])
    root = "/api/v1/connections/" + connection_id
    requests = root + "/write-intents"
    source = root + "/write-profile?" + urlencode({"revision": revision})
    other_id = "postgres-inaccessible"
    assert request("/api/connections", {"id": other_id, "name": "Private PostgreSQL", "product": "POSTGRESQL",
                                        "endpoint": "jdbc:postgresql://localhost:5432/private",
                                        "username": "private_sync", "credential": secrets.token_hex(24),
                                        "roles": {"SINK": {}}})[0] == 201
    assert request("/api/session", actor=writer)[1].get("workspaceWritesAvailable") is True
    assert not request("/api/session", actor=reader)[1].get("workspaceWritesAvailable")
    code, visible = request("/api/workspace-write-connections?limit=1", actor=writer)
    assert code == 200 and visible["next"] is None
    assert visible["connections"] == [{"id": connection_id, "name": "fixture", "product": "POSTGRESQL",
                                       "revision": revision, "workspaceWrites": True,
                                       "actions": ["WORKSPACE_WRITE_SUBMIT"]}]
    assert request("/api/connections", actor=writer)[0] == 403
    assert request("/api/v1/connections/" + other_id + "/write-intents", actor=writer)[0] == 403
    assert request("/api/workspace-write-connections", actor=reader)[0] == 403
    assert request("/api/workspace-write-connections", actor=legacy_execute_only)[0] == 403
    code, projected = request(source, actor=writer)
    assert code == 200 and projected["profileRevision"] == profile
    assert "login" not in projected and "credential" not in projected
    assert request(root + "/write-profile", profile_input, actor=writer, method="PUT")[0] == 403
    assert request(root + "/write-ddl-profile?" + urlencode({"revision": revision}), actor=reviewer)[0] == 403
    assert request(root + "/write-ddl-intents", {}, actor=writer)[0] == 403
    assert request(requests + "/" + legacy_intent["id"], actor=writer)[0] == 404
    if ddl_intent:
        assert request(requests + "/" + ddl_intent["id"], actor=reviewer)[0] == 404

    def propose(token, current, replacement):
        status, result = request(requests, {"expectedRevision": revision, "expectedProfileRevision": profile,
                                 "operation": "UPDATE", "key": 1, "values": {"note": replacement},
                                 "expected": {"note": current}}, actor=token)
        assert status == 201, (status, result)
        return result

    def decide(intent, action, token):
        return request(requests + "/" + intent["id"], {"expectedVersion": intent["version"], "action": action}, actor=token)

    proposal = propose(writer, "approved", "delegated")
    code, own = request(requests + "?limit=1", actor=writer)
    assert code == 200 and own["intents"] == [proposal] and own["next"] is None
    assert decide(proposal, "APPROVE", writer)[0] == 403
    assert decide(proposal, "APPROVE", reader)[0] == 403
    assert decide(proposal, "EXECUTE", writer)[0] == 409
    assert sql("SELECT note FROM business.stock WHERE id=1;") == "approved"
    status, approved = decide(proposal, "APPROVE", reviewer)
    assert status == 200 and approved["state"] == "APPROVED"
    member("unrelated-credential", [])
    mutate("/unrelated-credential/token", {"token": secrets.token_hex(24)}, method="POST")
    assert decide(approved, "EXECUTE", reviewer)[0] == 403
    status, committed = decide(approved, "EXECUTE", writer)
    assert status == 200 and committed["state"] == "COMMITTED"
    assert sql("SELECT note FROM business.stock WHERE id=1;") == "delegated"
    status, audit = request("/api/audit?type=SQL_EXECUTION&request=" + proposal["id"])
    assert status == 200
    assert any(event["actorId"] == "scoped-writer" and event["actorRole"] == "MEMBER"
               and event["code"] == "WORKSPACE_WRITE_COMMITTED" for event in audit["events"])

    submitted = propose(submitter, "delegated", "combined-grant")
    status, approved = decide(submitted, "APPROVE", reviewer)
    assert status == 200 and approved["state"] == "APPROVED", (status, approved)
    assert decide(approved, "EXECUTE", legacy_execute_only)[0] == 403
    status, receipt = decide(approved, "EXECUTE", submitter)
    assert status == 200 and receipt["state"] == "COMMITTED", (status, receipt)
    assert sql("SELECT note FROM business.stock WHERE id=1;") == "combined-grant"

    for decision, actor, actor_id, result in [
        ("REJECT", reviewer, "scoped-review", "REJECTED"),
        ("CANCEL", writer, "scoped-writer", "CANCELLED")
    ]:
        submitted = propose(writer, "combined-grant", "audit-" + decision)
        status, finished = decide(submitted, decision, actor)
        assert status == 200 and finished["state"] == result
        status, timeline = request("/api/audit?" + urlencode({"type": "WORKSPACE_CHANGE", "order": "desc",
                                    "request": submitted["id"]}))
        assert status == 200
        assert [(event["action"], event["actorId"], event["subjectId"]) for event in timeline["events"]] == [
            (decision + "_WORKSPACE_WRITE", actor_id, connection_id),
            ("PROPOSE_WORKSPACE_WRITE", "scoped-writer", connection_id)
        ]
    status, approved = decide(propose(writer, "combined-grant", "permission-revoked"), "APPROVE", reviewer)
    assert status == 200
    mutate("/scoped-review/grants", {"grants": []})
    assert decide(approved, "EXECUTE", writer)[0] in (403, 409)
    assert sql("SELECT note FROM business.stock WHERE id=1;") == "combined-grant"

    report["checks"].append("Delegated PostgreSQL submit, approve and execute stay connection-scoped and separately audited")
    report["checks"].append("Delegate pages hide others' intents and DDL before pagination; revocation blocks changes")
    report["checks"].append("Security audit lists rejection and withdrawal with the original submission and actor")

def tenant_grid(args, home, pg_port, root, sql, report):
    """Start a fresh directory, migrate only this fixture and exercise tenant HTTP as three members."""
    home.mkdir(mode=0o700)
    data = home / "data"
    (data / "managed-files").mkdir(mode=0o700, parents=True)
    config = home / "platform.json"
    port = reserve_port()
    admin, reader_secret = secrets.token_hex(24), secrets.token_hex(24)
    config.write_text(json.dumps(dict(bind="127.0.0.1", port=port, authToken="${GRID_ADMIN}",
                                      postgresQueryCaFile=str(root), dataDirectory=str(data),
                                      tasksDirectory=str(home / "tasks"))))
    java, jar = args.java_home / "bin/java", args.artifact.resolve()
    opener = build_opener(ProxyHandler({}))
    revisions = {}

    def request(path, body=None, actor=admin, method=None, expected=200, key=None):
        headers = {"Authorization": "Bearer " + actor}
        if body is not None:
            headers.update({"Content-Type": "application/json", "X-Request-ID": key or str(uuid4())})
        if actor in revisions:
            headers["X-Authorization-Revision"] = revisions[actor]
        req = Request(f"http://127.0.0.1:{port}" + path, data=None if body is None else json.dumps(body).encode(),
                      headers=headers, method=method)
        try:
            response = opener.open(req, timeout=10)
        except HTTPError as failure:
            response = failure
        with response:
            result = json.load(response)
            assert response.status == expected, (path, response.status, result.get("code"))
            return result

    def run(check):
        with (home / "server.log").open("a") as log:
            process = subprocess.Popen([java, "-Xmx192m", "-jar", jar, "serve", config],
                                       env=os.environ | {"GRID_ADMIN": admin}, stdout=log, stderr=log)
            try:
                wait_for(lambda: request("/readyz"), lambda _: True, "Tenant startup timeout")
                return check()
            finally:
                process.terminate()
                process.wait(timeout=15)

    sql(f"""CREATE INDEX grid_note_idx ON business.grid_test(note);
        CREATE ROLE grid_browser LOGIN PASSWORD '{reader_secret}';
        GRANT USAGE ON SCHEMA business TO grid_browser;
        GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_test TO grid_browser;""")

    def setup():
        def change(path, body, method="POST", expected=200):
            revision = request("/api/accounts")["revision"]
            request("/api/accounts"+path, body | {"expectedRevision": revision}, method=method, expected=expected)
        revision = request("/api/connections", dict(id="grid", name="grid", product="POSTGRESQL",
                           endpoint=f"jdbc:postgresql://localhost:{pg_port}/postgres", username="grid_browser",
                           credential=reader_secret, roles={"SINK": {}}), expected=201)["revision"]
        change("/activate", {})
        users = []
        for name, permission in (("submitter", "WORKSPACE_WRITE_SUBMIT"), ("reviewer", "WORKSPACE_WRITE_APPROVE"),
                                 ("reader", "WORKSPACE_READ")):
            token = secrets.token_hex(24)
            change("", dict(id=name, role="MEMBER", enabled=True, token=token), expected=201)
            change("/"+name+"/grants", dict(grants=[dict(permission=permission,scope="SELECTED",resourceIds=["grid"])]),"PUT")
            users.append(token)
        return revision, users

    revision, users = run(setup)
    for tool, options in (("TenantMigration", ["legacy-admin", "TOKEN"]), ("TenantRoleMigration", [])):
        destination = home / tool
        out = subprocess.run([java, "-cp", jar, "io.github.rivomesh.platform."+tool, data, destination, *options],
                             capture_output=True, timeout=30)
        assert not out.returncode, (tool, out.stderr.decode().splitlines()[:1])
        if out.stdout.strip() != b"TENANT_ROLES_CURRENT":
            shutil.copyfile(destination / "controller.candidate", data / "controller.json")
        if tool == "TenantMigration":
            run(lambda: request("/api/accounts"))

    def verify():
        writer, reviewer, reader = users
        for user in users:
            revisions[user] = request("/api/session/tenants/default", actor=user)["revision"]
        base = "/api/tenants/default/"
        query = base + "connections/grid/query"
        native = base + "v1/connections/grid/"
        def select(actor):
            return request(query,dict(expectedRevision=revision,queryId=str(uuid4()),limit=10,parameters=[],
                                      sql="SELECT id,note FROM business.grid_test"),actor)
        assert "references" not in select(reader)
        request(native+"sql",{},writer,expected=403)
        page = select(writer)
        assert "references" in page, list(page)
        refs = page["references"]
        context = dict(revision=revision,database="postgres",role="QUERY")
        edit = context | dict(result=refs["result"],changes=[dict(action="UPDATE",
                  row=refs["rows"][page["rows"].index(["4","direct"])],fields=[dict(ordinal=1,value="tenant-http")])])
        request(query+"/preview",edit,reader,expected=403)
        plan = request(query+"/preview",edit,writer)
        assert plan["availableActions"] == ["SUBMIT"]
        path = query+"/submit?"+urlencode(context)
        body = dict(planId=plan["planId"],version=plan["version"],action="SUBMIT",reason="tenant isolated")
        receipt = request(path,body,writer,key="tenant_http_001")
        assert request(path,body,writer,key="tenant_http_001") == receipt
        decision = native+"write-intents/"+receipt["id"]
        approved = request(decision,dict(expectedVersion=receipt["version"],action="APPROVE"),reviewer)
        committed = request(decision,dict(expectedVersion=approved["version"],action="EXECUTE"),writer)
        assert committed["state"] == "COMMITTED"
        assert sql("SELECT note FROM business.grid_test WHERE id=4;") == "tenant-http"
        # A replacement table with identical names and values must not inherit a pending approval.
        page = select(writer)
        refs = page["references"]
        edit = context | dict(result=refs["result"],changes=[dict(action="DELETE",
                    row=refs["rows"][page["rows"].index(["4","tenant-http"])],fields=[])])
        plan = request(query+"/preview",edit,writer)
        receipt = request(path,body | dict(planId=plan["planId"],version=plan["version"]),writer,key="tenant_http_002")
        decision = native+"write-intents/"+receipt["id"]
        approved = request(decision,dict(expectedVersion=receipt["version"],action="APPROVE"),reviewer)
        sql("ALTER TABLE business.grid_test RENAME TO original_grid; "
            "CREATE TABLE business.grid_test(id bigint PRIMARY KEY,note text); "
            "INSERT INTO business.grid_test SELECT * FROM business.original_grid; "
            "GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_test TO grid_browser;")
        rejected = request(decision,dict(expectedVersion=approved["version"],action="EXECUTE"),writer)
        assert rejected["state"]=="ROLLED_BACK", rejected["state"]
        assert sql("SELECT note FROM business.grid_test WHERE id=4;")=="tenant-http"
        sql("DROP TABLE business.grid_test; ALTER TABLE business.original_grid RENAME TO grid_test")
        report["checks"].append("Saved-account grid rejects physical replacement after approval")
    run(verify)
    sql("REVOKE USAGE ON SCHEMA business FROM grid_browser; REVOKE ALL ON business.grid_test FROM grid_browser; DROP ROLE grid_browser;")
    report["checks"].append("Tenant bounded SELECT, reader denial, submission replay, independent approval and committed row")


def exercise(args, home, pg_port, root, sql, report, writer_credential, ddl_credential=None):
    control = reserve_port()
    proposer, reviewer, viewer, connection_credential = (secrets.token_hex(24) for _ in range(4))
    env = os.environ | {"RM_WRITE_PROPOSER": proposer, "RM_WRITE_REVIEWER": reviewer, "RM_WRITE_VIEWER": viewer}
    config = home / "platform.json"
    tls_options = {}
    jdbc_tls = ""
    if args.workspace_tls == "deployment-ca":
        tls_options["postgresQueryCaFile"] = str(root)
    elif args.workspace_tls == "connection-ca":
        tls_options["workspaceWriteCaDirectory"] = str(root.parent)
        jdbc_tls = f"?sslmode=verify-full&sslrootcert={root}"
    else:
        jdbc_tls = "?sslmode=disable"
    config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "authToken": "${RM_WRITE_PROPOSER}",
                                  "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks"),
                                  **tls_options,
                                  "users": [{"id": "reviewer", "role": "ADMIN", "token": "${RM_WRITE_REVIEWER}"},
                                            {"id": "viewer", "role": "VIEWER", "token": "${RM_WRITE_VIEWER}"}]}))
    opener = build_opener(ProxyHandler({}))

    def request(route, body=None, actor=proposer, method=None, request_id=None):
        headers = {"Authorization": "Bearer " + actor} if actor else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
            headers["X-Request-ID"] = request_id or "write_fixture_" + secrets.token_hex(8)
        query = Request(f"http://127.0.0.1:{control}" + route, data=None if body is None else json.dumps(body).encode(),
                        headers=headers, method=method)
        try:
            result = opener.open(query, timeout=15)
        except HTTPError as failure:
            result = failure
        with result:
            return result.status, json.load(result)

    def boot(log, artifact=None):
        return subprocess.Popen([args.java_home / "bin/java", "-Xmx192m", "-jar", (artifact or args.artifact).resolve(), "serve", config],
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
                "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres{jdbc_tls}", "username": "sync_login",
                "credential": connection_credential, "roles": {"SINK": {}}})
            assert status == 201, (status, saved)
            revision = saved["revision"]
            api = "/api/v1/connections/" + connection_id
            if args.verify_result_preview:
                sql(f"""
CREATE ROLE sync_login LOGIN PASSWORD '{connection_credential}';
CREATE TABLE business.grid_preview(id bigint PRIMARY KEY, note text);
INSERT INTO business.grid_preview VALUES (9223372036854775807, NULL);
GRANT USAGE ON SCHEMA business TO sync_login;
GRANT SELECT ON business.grid_preview TO sync_login;
""")
                context = {"revision": revision, "role": "SINK", "database": "postgres"}
                status, page = request(api + "/sql", context | {"sql": "SELECT * FROM business.grid_preview", "limit": 10})
                assert status == 200, (status, page.get("code"))
                estimate = context | {"sql":"SELECT id FROM business.grid_preview LIMIT 2","limit":10,"estimate":True}
                status, plan = request(api+"/sql",estimate)
                assert status==200 and plan["results"][0]["columns"]==["QUERY PLAN"], (status,plan.get("code"))
                assert "references" not in plan["results"][0] and "grid_preview" in str(plan["results"][0]["rows"])
                for invalid in ("EXPLAIN ANALYZE SELECT * FROM business.grid_preview","DELETE FROM business.grid_preview",
                                "SELECT id FROM business.grid_preview; SELECT 1","SELECT now() FROM business.grid_preview"):
                    assert request(api+"/sql",estimate | {"sql":invalid})[0]==400
                report["checks"].append("PostgreSQL estimate is a bounded non-ANALYZE plan with no editable rows")
                refs = page["results"][0]["references"]
                batch = context | {"result": refs["result"], "changes": [
                    {"row": refs["rows"][0], "action": "UPDATE", "fields": [{"ordinal": 1, "value": "private draft"}]},
                    {"temporaryId": "new-1", "action": "INSERT", "fields": [{"ordinal": 0, "value": "42"}]}]}
                status, plan = request(api + "/sql/preview", batch)
                assert status == 200, (status, plan.get("code"))
                assert [line["action"] for line in plan["lines"]] == ["UPDATE", "INSERT"]
                assert "private draft" not in plan["lines"][0]["statement"]["template"]
                assert request(api + "/sql/preview", batch, actor=reviewer)[0] in (400, 403, 409)
                assert request(api + "/sql/preview", batch | {"sql": "client supplied"})[0] == 400
                assert sql("SELECT count(*) FROM business.grid_preview WHERE note IS NULL;").strip() == "1"
                assert sql("SELECT count(*) FROM business.grid_preview;").strip() == "1"
                sql("DROP TABLE business.grid_preview; REVOKE USAGE ON SCHEMA business FROM sync_login; DROP ROLE sync_login;")
                report["checks"].append("Result preview is scoped to the requesting principal and does not execute SQL")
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
            status, sql_audit = request("/api/audit?order=desc&type=SQL_EXECUTION&limit=100")
            assert status == 200
            executed = {event["correlation"]: event for event in sql_audit["events"]
                        if event["kind"] == "WORKSPACE_WRITE_FINISHED"}
            def evidence(intent):
                event = executed[intent["id"]]
                return "/api/audit/sql-details/" + event["id"]

            status, update_detail = request(evidence(approved))
            assert status == 200
            assert update_detail["statement"] == (
                'UPDATE ONLY "business"."stock" AS q SET "note" = ?::pg_catalog.text '
                'WHERE q."id" OPERATOR(pg_catalog.=) ?::pg_catalog.int8 AND '
                'q."note" COLLATE pg_catalog."C" IS NOT DISTINCT FROM ?::pg_catalog.text'
            )
            assert update_detail["write"]["parameters"] == [
                {"type": "TEXT", "value": "approved"}, {"type": "BIGINT", "value": "1"},
                {"type": "TEXT", "value": "original"},
            ]
            assert update_detail["write"]["outcome"] == "COMMITTED"
            assert update_detail["write"]["statementAffectedRows"] == 1
            assert request(evidence(approved), actor=viewer)[0] == 403
            status, insert_detail = request(evidence(inserted), actor=reviewer)
            assert status == 200 and insert_detail["write"]["parameters"] == [
                {"type": "BIGINT", "value": "9223372036854775807"}, {"type": "BOOLEAN", "value": "true"},
                {"type": "TEXT", "value": "inserted"},
            ]
            status, stale_detail = request(evidence(stale))
            assert status == 200 and stale_detail["write"]["outcome"] == "ROLLED_BACK"
            assert stale_detail["write"]["statementAffectedRows"] == 0
            status, duplicate_detail = request(evidence(duplicate))
            assert status == 200 and duplicate_detail["write"]["outcome"] == "ROLLED_BACK"
            assert duplicate_detail["write"]["sqlState"] == "23505"
            assert "statementAffectedRows" not in duplicate_detail["write"]
            report["checks"].append("approved PostgreSQL DML audit includes the exact prepared statement, ordered typed binds and the database result")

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

            status, expanded = request(profiles, profile_input | {"expectedProfileRevision": current, "maxRows": 3}, method="PUT")
            assert status == 200 and expanded["maxRows"] == 3, (status, expanded)
            current = expanded["profileRevision"]

            def batch(operation, rows):
                body = {"expectedRevision": revision, "expectedProfileRevision": current, "operation": operation, "rows": rows}
                status, intent = request(intents, body)
                assert status == 201 and len(intent["rows"]) == len(rows), (status, intent)
                return intent

            inserted_batch = batch("INSERT", [
                {"key": 61, "values": {"note": "left", "available": True}, "expected": {}},
                {"key": 62, "values": {"note": "right", "available": True}, "expected": {}},
            ])
            commit(review(inserted_batch), "COMMITTED", "WORKSPACE_WRITE_COMMITTED")
            rejected_batch = batch("UPDATE", [
                {"key": 61, "values": {"note": "first attempt"}, "expected": {"note": "left"}},
                {"key": 62, "values": {"note": "second attempt"}, "expected": {"note": "stale"}},
            ])
            commit(review(rejected_batch), "ROLLED_BACK", "WORKSPACE_WRITE_ROW_CHANGED")
            assert sql("SELECT string_agg(note, ',' ORDER BY id) FROM business.stock WHERE id IN (61,62);") == "left,right"
            path = "/api/audit?" + urlencode({"type": "WORKSPACE_CHANGE", "request": inserted_batch["id"], "order": "desc"})
            status, trace = request(path)
            assert status == 200 and {event["action"] for event in trace["events"]} == {
                "PROPOSE_WORKSPACE_WRITE", "APPROVE_WORKSPACE_WRITE", "EXECUTE_WORKSPACE_WRITE"}, trace
            assert all(event["workspacePlannedRows"] == 2 and event["workspaceTable"] == "business.stock"
                       for event in trace["events"]), trace
            finished = next(event for event in trace["events"] if event["action"] == "EXECUTE_WORKSPACE_WRITE")
            assert finished["sql"]["affectedRows"] == 2
            status, batch_detail = request("/api/audit/sql-details/" + finished["id"])
            assert status == 200 and len(batch_detail["batchStatements"]) == 2
            report["checks"].append("one request approves multiple PostgreSQL rows, audits each stage, and rolls back all rows on stale input")

            revisions = {"expectedRevision": revision, "expectedProfileRevision": current}
            assert request(api + "/write-filter-preview", revisions | {
                "filters": {"id": 1}, "values": {"note": "retired path"}}) == (
                405, {"code": "METHOD_NOT_ALLOWED"})
            assert request(intents, revisions | {"previewToken": "v1.invalid"}) == (
                400, {"code": "WORKSPACE_WRITE_REQUEST_INVALID"})
            archive = "/api/connections/" + connection_id
            reviewed_sql = {"expectedRevision": revision, "sql": "UPDATE business.stock SET available = false WHERE id = 1"}
            assert request(archive + "/archive", {"expectedRevision": revision})[0] == 200
            status, denied = request(intents, reviewed_sql)
            assert status == 409 and denied["code"] == "CONNECTION_ARCHIVED"
            assert request(archive + "/restore", {"expectedRevision": revision})[0] == 200
            report["checks"].append("Retired filter previews and tokens are rejected, and archived connections cannot accept SQL proposals")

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
                ddl_event = next(event for event in ddl_events if event.get("code") == "WORKSPACE_WRITE_COMMITTED")
                status, ddl_detail = request("/api/audit/sql-details/" + ddl_event["id"])
                assert status == 200
                assert ddl_detail["statement"] == ('ALTER TABLE ONLY "business"."schema_stock" '
                                                    'ADD COLUMN "approved_note" pg_catalog.text NULL')
                assert ddl_detail["write"]["outcome"] == "COMMITTED" and ddl_detail["write"]["parameters"] == []
                assert "statementAffectedRows" not in ddl_detail["write"]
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
            delegated_writes(request, sql, report, connection_id, revision, current, profile_input, approved,
                             ddl if ddl_credential else None)
            sql("CREATE TABLE business.direct_fixture (slot integer PRIMARY KEY, counter integer NOT NULL); "
                "INSERT INTO business.direct_fixture VALUES (1, 0), (2, 0); "
                "GRANT SELECT, UPDATE, DELETE ON business.direct_fixture TO workspace_writer;")
            direct_status, direct_connection = request("/api/connections", {
                "id": "direct-postgres", "name": "Direct PostgreSQL", "product": "POSTGRESQL",
                "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres{jdbc_tls}",
                "username": "workspace_writer", "credential": writer_credential, "roles": {"SINK": {}}})
            assert direct_status == 201
            direct_workspace_writes(request, sql, direct_connection, "postgres", connection_id)
            report["checks"].append("Scoped direct SQL uses the saved login, persists replay and rollback receipts, and records its own audit action")
            status, profile_view = request(profiles + "?" + urlencode({"revision": revision}))
            assert status == 200
            structured = {"expectedRevision": revision, "expectedProfileRevision": profile_view["profileRevision"],
                          "operation": "DELETE", "rows": [{"key": 82, "values": {},
                          "expected": {"note": "historical-delete", "available": False}}]}
            assert request(api + "/write-editor-preview", structured | {"sql": "DELETE FROM business.stock"}) == (
                405, {"code": "METHOD_NOT_ALLOWED"})
            assert request(intents, {"expectedRevision": revision, "expectedProfileRevision": profile_view["profileRevision"],
                                     "editorPreviewToken": "v1.retired"}) == (400, {"code": "WORKSPACE_WRITE_REQUEST_INVALID"})
            assert request(intents, structured) == (409, {"code": "WORKSPACE_WRITE_DELETE_UNAVAILABLE"})

            direct_intents = "/api/v1/connections/direct-postgres/write-intents"
            original = "DELETE FROM business.direct_fixture WHERE slot=2 AND counter=1;"
            status, deletion = request(direct_intents, {"expectedRevision": direct_connection["revision"],
                                                        "database": "postgres", "sql": original})
            assert status == 201 and deletion["reviewedSql"]["sql"] == original, deletion
            assert sql("SELECT count(*) FROM business.direct_fixture WHERE slot=2;") == "1"
            status, event_page = request("/api/audit?" + urlencode({"request": deletion["id"],
                                                                    "type": "WORKSPACE_CHANGE", "order": "desc"}))
            assert status == 200
            submitted = next(event for event in event_page["events"] if event.get("code") == "WORKSPACE_WRITE_PROPOSED")
            overview = submitted["sql"]
            assert overview["role"] == "CONNECTION_ACCOUNT" and overview["elapsedMillis"] == 0, overview
            assert request("/api/audit/sql-details/" + submitted["id"])[1]["statement"] == original
            assert request("/api/audit/sql-details/" + submitted["id"], actor=viewer)[0] == 403
            approver_revision = request("/api/accounts")[1]["revision"]
            status, enabled = request("/api/accounts/reviewer", {"expectedRevision": approver_revision,
                "role": "ADMIN", "enabled": True}, method="PUT")
            assert status == 200, enabled
            delete_path = direct_intents + "/" + deletion["id"]
            status, approved_delete = request(delete_path, {"expectedVersion": deletion["version"], "action": "APPROVE"}, actor=reviewer)
            assert status == 200, approved_delete
            status, deleted = request(delete_path, {"expectedVersion": approved_delete["version"], "action": "EXECUTE"})
            assert status == 200 and deleted["state"] == "COMMITTED" and deleted["affectedRows"] == 1, deleted
            assert sql("SELECT count(*) FROM business.direct_fixture WHERE slot=2;") == "0"
            sql("DROP TABLE business.direct_fixture;")
            report["checks"].append("PostgreSQL reviews and executes the exact DELETE SQL with protected audit and rejects retired editor previews")

            if args.previous_editor_artifact:
                sql("INSERT INTO business.stock VALUES (82, 'historical-delete', false); "
                    "GRANT DELETE ON business.stock TO workspace_writer;")
                stop(server)
                server = boot(log, args.previous_editor_artifact)
                wait_for(lambda: request("/readyz", actor=None), lambda item: item[0] == 200, "Historical controller unavailable")
                status, delete_profile = request(profiles, profile_input | {"allowDelete": True,
                    "expectedProfileRevision": profile_view["profileRevision"]}, method="PUT")
                assert status == 200, delete_profile
                old_scope = {"expectedRevision": revision, "expectedProfileRevision": delete_profile["profileRevision"]}
                old_sql = "DELETE FROM business.stock WHERE id=82 AND note='historical-delete' AND available=FALSE;"
                status, preview = request(api + "/write-editor-preview", structured | old_scope | {"sql": old_sql})
                assert status == 200, preview
                status, old_intent = request(intents, old_scope | {"editorPreviewToken": preview["token"]})
                assert status == 201, old_intent
                status, old_approval = decide(old_intent, "APPROVE", reviewer)
                assert status == 200 and old_approval["state"] == "APPROVED", old_approval
                status, audit = request("/api/audit?" + urlencode({"request": old_intent["id"],
                                                                  "type": "WORKSPACE_CHANGE", "order": "desc"}))
                assert status == 200
                audit_id = next(event["id"] for event in audit["events"] if event.get("code") == "WORKSPACE_WRITE_PROPOSED")
                stop(server)
                server = boot(log)
                wait_for(lambda: request("/readyz", actor=None), lambda item: item[0] == 200, "Upgraded controller unavailable")
                assert request(intents + "/" + old_intent["id"]) == (200, old_approval)
                assert request("/api/audit/sql-details/" + audit_id)[1]["statement"] == old_sql
                status, receipt = decide(old_approval, "EXECUTE")
                assert status == 200 and receipt["state"] == "COMMITTED", receipt
                assert sql("SELECT count(*) FROM business.stock WHERE id=82;") == "0"
                report["checks"].append("Upgrades an already approved structured DELETE without losing original SQL audit or execution")
        finally:
            stop(server)



def routed_writes(args, home, pg_port=None, root=None, sql=None, report=None, writer_credential=None, *, scenario=None):
    if scenario is None:
        sql("UPDATE business.stock SET note='cluster-original' WHERE id=1;")
    controllers = {node: reserve_port() for node in ("a", "b", "c")}
    peers = {node: reserve_port() for node in controllers}
    secret = secrets.token_hex(24)
    bootstrap = secrets.token_urlsafe(32)
    recovery = secrets.token_urlsafe(32)
    command_key = base64.b64encode(secrets.token_bytes(32)).decode()
    origin = f"http://127.0.0.1:{controllers['a']}" if args.chrome else "http://console.example.test"
    opener = build_opener(ProxyHandler({}))
    processes = {}
    logs = {}
    admin = None

    def start(node, routing=True, artifact=None, mounted_csv_root=None):
        node_home = home / ("ratis-" + node)
        node_home.mkdir(exist_ok=True)
        config = node_home / "platform.json"
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": controllers[node], "accessMode": "MANAGED", "maxRunningTasks": 4,
            "dataDirectory": str(node_home / "data"), "tasksDirectory": str(node_home / "tasks"),
            **({"postgresQueryCaFile": str(root)} if root else {}), "sessions": {"secureCookie": False, "publicOrigin": origin},
            "cluster": {"id": "workspace-write-routing-fixture", "nodeId": node, "heartbeatMillis": 200,
                        **({"tenantNodes": {n: ["north", "default"] for n in controllers}} if getattr(args, "bootstrap_tenant", False) else {}),
                        **({"authorizationMigrationNodes": sorted(controllers)} if artifact is None else {}),
                        "leaseMillis": 5000, "ratis": {"peers": peers, "commandKey": command_key,
                            "managedAccess": True, "workspaceWriteRouting": routing,
                            **({"bootstrapTenant": True} if getattr(args, "bootstrap_tenant", False) else {}),
                            "bootstrapCodeSha256": hashlib.sha256(bootstrap.encode()).hexdigest(),
                            "recoveryCodeSha256": hashlib.sha256(recovery.encode()).hexdigest()}}
        }))
        logs[node] = (node_home / "application.log").open("a")
        launch = ["-jar", (artifact or args.artifact).resolve()]
        env = os.environ.copy()
        if args.csv_provider:
            csv_root = mounted_csv_root or node_home / "csv"
            csv_root.mkdir(exist_ok=True)
            env["RIVOMESH_CSV_ROOT"] = str(csv_root)
            if node != "c":
                launch = ["-cp", os.pathsep.join(map(str, (args.artifact.resolve(), args.csv_provider.resolve()))),
                          "io.github.rivomesh.Main"]
        processes[node] = subprocess.Popen([args.java_home / "bin/java", "-Xmx192m", "-XX:ActiveProcessorCount=2",
                                            *launch, "serve", config], env=env, stdout=logs[node], stderr=logs[node])

    def stop(node):
        process = processes.pop(node)
        process.terminate()
        try:
            process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        logs.pop(node).close()

    def request(node, path, body=None, method=None, actor=None, request_id=None, anonymous=False, extra_headers=None, interrupt_receipt=False):
        header = dict(extra_headers or {})
        if isinstance(actor, str):
            header["Authorization"] = "Bearer " + actor
        elif isinstance(actor, dict):
            header |= actor
        elif not anonymous and admin:
            header |= admin
        if body is not None:
            if not isinstance(actor, str):
                header["Origin"] = origin
            header["Content-Type"] = "application/json"
            header["X-Request-ID"] = request_id or "routed_" + secrets.token_hex(10)
        query = Request(f"http://127.0.0.1:{controllers[node]}" + path, headers=header, method=method,
                        data=None if body is None else json.dumps(body).encode())
        try:
            result = opener.open(query, timeout=28)
        except HTTPError as failure:
            result = failure
        with result:
            if interrupt_receipt:
                assert result.status==200 and result.read(1)==b"{", "Missing execution receipt"
                return None
            payload = json.load(result) if result.headers.get_content_type() == "application/json" else result.read()
            return result.status, payload, result.headers

    def check(node, path, body=None, method=None, actor=None, status=200, request_id=None, anonymous=False):
        value, payload, headers = request(node, path, body, method, actor, request_id, anonymous)
        code = payload.get("code") if isinstance(payload, dict) else None
        # A read can race the owner slot release after restart. Never retry a write here.
        if body is None and method in (None,"GET") and "/write-" in path:
            for delay in (0.25,0.5,1):
                if value != 409 or code != "WORKSPACE_WRITE_BUSY":
                    break
                time.sleep(delay)
                value,payload,headers = request(node,path,body,method,actor,request_id,anonymous)
                code = payload.get("code") if isinstance(payload,dict) else None
        # Only replay an explicitly idempotent proposal, with the exact same key and body.
        if request_id and path.endswith("/write-intents") and body is not None:
            for delay in (0.25, 0.5, 1):
                if value != 409 or code != "WORKSPACE_WRITE_BUSY":
                    break
                time.sleep(delay)
                value, payload, headers = request(node, path, body, method, actor, request_id, anonymous)
                code = payload.get("code") if isinstance(payload, dict) else None
        assert value == status, (node, path, status, value, code)
        return payload, headers

    def ready(node):
        wait_for(lambda: request(node, "/readyz", anonymous=True), lambda reply: reply[0] == 200,
                 "Ratis workspace writer controller unavailable")

    def refresh_admin():
        nonlocal admin
        # Only retry an explicit quorum-unavailable response on the disposable test login.
        for delay in (0, .3, 1, 2):
            if delay:
                time.sleep(delay)
            status, session, headers = request("c", "/api/session/password",
                                               {"id": "routed-admin", "password": secret}, anonymous=True)
            if status != 503 or session.get("code") != "CONTROL_STORE_UNAVAILABLE":
                break
        assert status == 200, (status, session.get("code"))
        admin = {"Cookie": headers.get("Set-Cookie").split(";", 1)[0], "X-CSRF-Token": session["csrfToken"]}

    def account_mutation(path, body, method="PUT", status=200, node="b"):
        _, accounts, _ = wait_for(lambda: request("a", "/api/accounts"), lambda reply: reply[0] == 200,
                                  "Account directory did not recover after a controller restart")
        revisioned = body | {"expectedRevision": accounts["revision"]}
        request_id = "routed_account_" + secrets.token_hex(10)
        actual, result, _ = wait_for(lambda: request(node, "/api/accounts" + path, revisioned, method,
                                                     request_id=request_id), lambda reply: reply[0] != 503,
                                     "Account mutation could not reach the control quorum")
        assert actual == status, (node, path, status, actual, result.get("code"))
        refresh_admin()
        return result

    def create_account(account_id, permissions, nodes=None):
        token = secrets.token_hex(24)
        fields = {"id": account_id, "role": "MEMBER", "enabled": True, "token": token}
        if nodes is not None:
            fields["nodeIds"] = nodes
        account_mutation("", fields, method="POST", status=201)
        account_mutation("/" + account_id + "/grants", {"grants": [
            {"permission": permission, "scope": "SELECTED", "resourceIds": ["orders-routed"]}
            for permission in permissions
        ]})
        return token

    def set_grant(account_id, permission, *resources):
        account_mutation("/" + account_id + "/grants", {"grants": [
            {"permission": permission, "scope": "SELECTED" if resources else "ALL", "resourceIds": list(resources)}
        ]}, node="b")

    try:
        for node in controllers:
            start(node, artifact=getattr(args,"fixture_base",None) or (args.session_baseline if node == "c" else None))
        for node in controllers:
            ready(node)
        check("a", "/api/setup", {"id": "routed-admin", "code": bootstrap, "password": secret},
              status=201, anonymous=True)
        refresh_admin()

        if scenario is not None:
            browser = {"origin": origin} if args.chrome else {}
            return scenario(check, request, create_account, stop, start, ready, wait_for, **browser)

        if args.session_baseline:
            rolling_reader = secrets.token_hex(24)
            accounts, _ = check("c", "/api/accounts")
            current, _ = check("c", "/api/accounts", {"expectedRevision": accounts["revision"], "id": "rolling-reader",
                "role": "MEMBER", "enabled": True, "token": rolling_reader}, status=201)
            original, headers = check("c", "/api/session", {}, actor=rolling_reader)
            original_cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
            refresh_headers = {"X-Rivomesh-Session-Refresh": "1"}
            status, mixed, headers = request("a", "/api/session", actor=original_cookie, extra_headers=refresh_headers)
            assert status == 200 and mixed["csrfToken"] == original["csrfToken"] and headers.get("Set-Cookie") is None
            refresh_admin()
            grant = {"expectedRevision": current["revision"],
                     "grants": [{"permission": "GUIDE_READ", "scope": "ALL", "resourceIds": []}]}
            blocked, _ = check("b", "/api/accounts/rolling-reader/grants", grant, "PUT", status=409)
            assert blocked["code"] == "ACCOUNT_PERMISSION_ROLLOUT_BLOCKED", blocked
            assert check("c", "/api/accounts")[0]["revision"] == current["revision"]
            stop("c")
            start("c")
            ready("c")
            status, renewed, headers = wait_for(
                lambda: request("b", "/api/session", actor=original_cookie, extra_headers=refresh_headers),
                lambda reply: reply[0] == 200 and reply[2].get("Set-Cookie"),
                "Ratis did not resume browser credential renewal after the controller upgrade")
            assert renewed["csrfToken"] != original["csrfToken"] and renewed["expiresAt"] == original["expiresAt"]
            renewed_cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
            check("c", "/api/session", actor=original_cookie, status=401)
            # Roll back the controller binary while the directory still uses the earlier format.
            stop("c")
            start("c", artifact=args.session_baseline)
            ready("c")
            assert check("c", "/api/session", actor=renewed_cookie)[0]["csrfToken"] == renewed["csrfToken"]
            stop("c")
            start("c")
            ready("c")
            refresh_admin()
            check("a", "/api/accounts/rolling-reader/grants", grant, "PUT")
            report["checks"].append("Ratis verifies real older sessions, blocks incompatible role edits during rollout and preserves browser credentials through a pre-write controller rollback")
            updated, _ = check("a", "/api/accounts")
            check("b", "/api/accounts/rolling-reader/token", {"expectedRevision": updated["revision"],
                  "token": secrets.token_hex(24)})
            check("c", "/api/session", actor=renewed_cookie, status=401)
            unchanged, _ = check("a", "/api/session")
            assert unchanged["id"] == "routed-admin"
            report["checks"].append("Ratis rotates only the selected account credential after a mixed-version rollout")

        if args.csv_provider:
            files = home / "ratis-b" / "csv" / "reports"
            files.mkdir()
            (files / "orders.csv").write_text("id,description\n1,mounted-only-on-b\n")
            csv, _ = check("a", "/api/connections", {"id": "routed-csv", "name": "Mounted reports",
                "product": "CSV", "endpoint": "csv://local/reports", "roles": {"SOURCE": {}}}, status=201)
            readers = {}
            for name, allowed in [("file-reader", ["b"]), ("file-diagnostics", ["a", "b", "c"])]:
                token = secrets.token_hex(24)
                account_mutation("", {"id": name, "role": "MEMBER", "enabled": True,
                    "token": token, "nodeIds": allowed}, method="POST", status=201)
                account_mutation("/" + name + "/grants", {"grants": [{"permission": "WORKSPACE_READ",
                    "scope": "SELECTED", "resourceIds": ["routed-csv"]}]})
                readers[name] = token
            reader = readers["file-reader"]
            diagnostic = readers["file-diagnostics"]
            directory, _ = check("a", "/api/query-connections", actor=reader)
            assert directory["filePreviewRouting"] and [(row["id"], row["filePreview"])
                for row in directory["connections"]] == [("routed-csv", True)], directory
            base = "/api/connections/routed-csv/file-preview"
            revision = csv["revision"]
            query = "?" + urlencode({"revision": revision})
            executors, _ = check("a", base + "/executors" + query, actor=reader)
            assert executors["executors"] == [{"id": "b"}], executors
            check("a", base + query, actor=reader, status=409)
            listed, _ = check("a", base + query + "&executor=b", actor=reader)
            assert listed["rows"] == [["orders"]], listed
            preview = {"revision": revision, "executor": "b", "sql": "SELECT * FROM orders LIMIT 1"}
            rows, _ = check("a", base, preview, actor=reader)
            assert rows["rows"] == [["1", "mounted-only-on-b"]], rows
            check("a", base, preview | {"executor": "a"}, actor=reader, status=403)
            check("a", base, preview | {"sql": "DELETE FROM orders"}, actor=reader, status=409)
            missing, _ = check("a", base + query + "&executor=a", actor=diagnostic, status=409)
            assert missing["code"] == "SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE", missing
            unavailable, _ = check("a", base + query + "&executor=c", actor=diagnostic, status=409)
            assert unavailable["code"] == "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED", unavailable
            stop("c")
            _, offline, _ = wait_for(lambda: request("a", base + query + "&executor=c", actor=diagnostic),
                lambda reply: reply[0] == 409 and reply[1].get("code") == "FILE_PREVIEW_EXECUTOR_UNAVAILABLE",
                "Offline file executor was not identified")
            assert offline["code"] == "FILE_PREVIEW_EXECUTOR_UNAVAILABLE"
            start("c")
            ready("c")
            stale, _ = check("a", base, preview | {"revision": "00000000-0000-0000-0000-000000000000"},
                             actor=reader, status=409)
            assert stale["code"] == "CONNECTION_REVISION_CHANGED", stale
            old, browser = check("b", "/api/session", {}, actor=reader)
            old_cookie = {"Cookie": browser["Set-Cookie"].split(";", 1)[0]}
            account_mutation("/file-reader/grants", {"grants": []})
            check("a", base + query + "&executor=b", actor=reader, status=403)
            check("a", base + query + "&executor=b", actor=old_cookie, status=409)
            def refresh_file_reader(node):
                return request(node, "/api/session", actor=old_cookie,
                               extra_headers={"X-Rivomesh-Session-Refresh": "1"})
            with ThreadPoolExecutor(max_workers=2) as pool:
                replies = list(pool.map(refresh_file_reader, ("a", "b")))
            winner, = [reply for reply in replies if reply[0] == 200]
            loser, = [reply for reply in replies if reply[0] != 200]
            assert loser[0] in (401, 409) and loser[2].get("Set-Cookie") is None
            renewed, headers = winner[1:]
            assert renewed["csrfToken"] != old["csrfToken"] and renewed["expiresAt"] == old["expiresAt"]
            cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
            check("b", base + query + "&executor=b", actor=cookie, status=403)
            check("a", "/api/session", actor=cookie)
            check("b", "/api/session", actor=old_cookie, status=401)
            report["checks"].append("Ratis CSV preview uses the selected node and distinguishes an offline executor, unavailable mount and missing plugin")
            report["checks"].append("Concurrent Ratis permission refresh replaces the browser credential once across two controllers and fences the revoked read scope")

            competing_mount = home / "ratis-a" / "csv" / "reports"
            competing_mount.mkdir()
            (competing_mount / "orders.csv").write_text("id,description\n1,different-dataset-on-a\n")
            competing, _ = check("a", base, preview | {"executor": "a"}, actor=diagnostic)
            original, _ = check("a", base, preview, actor=diagnostic)
            assert competing["rows"] == [["1", "different-dataset-on-a"]]
            assert original["rows"] == [["1", "mounted-only-on-b"]]
            missing_executor, _ = check("a", base + query, actor=diagnostic, status=409)
            assert missing_executor["code"] == "FILE_PREVIEW_EXECUTOR_REQUIRED", missing_executor
            report["checks"].append("Identically named CSV files on different mounts do not establish a shared dataset or trigger automatic selection")

            dataset_id = "22dc7f8a-668d-4aaa-9795-2cd12741304a"
            (files / ".rivomesh-dataset-id").write_text(dataset_id + "\n")
            shared_csv, _ = check("a", "/api/connections", {
                "id": "shared-csv", "name": "Shared reports", "product": "CSV",
                "endpoint": f"csv://local/reports?datasetId={dataset_id}&preferredNode=b",
                "roles": {"SOURCE": {}},
            }, status=201)
            for name in ["file-diagnostics", "file-reader"]:
                account_mutation("/" + name + "/grants", {"grants": [{
                    "permission": "WORKSPACE_READ", "scope": "SELECTED", "resourceIds": ["routed-csv", "shared-csv"],
                }]})
            shared_url = "/api/connections/shared-csv/file-preview"
            shared_query = "?" + urlencode({"revision": shared_csv["revision"]})
            shared_input = {"revision": shared_csv["revision"], "sql": preview["sql"]}
            options, _ = check("a", shared_url + "/executors" + shared_query, actor=diagnostic)
            assert options["automatic"]
            preferred, _ = check("a", shared_url, shared_input, actor=diagnostic)
            assert preferred["executorNodeId"] == "b" and preferred["rows"] == original["rows"]
            wrong_identity, _ = check("a", shared_url, shared_input | {"executor": "a"}, actor=diagnostic, status=409)
            assert wrong_identity["code"] == "SNAPSHOT_FILE_DATASET_ID_MISMATCH", wrong_identity
            stop("b")
            wait_for(lambda: request("a", shared_url + shared_query, actor=diagnostic),
                     lambda reply: reply[0] == 409 and reply[1].get("code") == "FILE_PREVIEW_SHARED_DATASET_UNAVAILABLE",
                     "The same-name directory without the identity marker was not fenced")
            unauthorized, _ = check("a", shared_url + shared_query, actor=reader, status=409)
            assert unauthorized["code"] == "FILE_PREVIEW_EXECUTOR_UNAVAILABLE"
            start("b")
            ready("b")

            stop("a")
            start("a", mounted_csv_root=files.parent)
            ready("a")
            wait_for(lambda: request("a", base + query + "&executor=a", actor=diagnostic),
                     lambda reply: reply[0] == 200, "The common file mount was not visible on the second executor")
            first, _ = check("a", base, preview | {"executor": "a"}, actor=diagnostic)
            _, second, _ = wait_for(lambda: request("a", base, preview, actor=diagnostic),
                                    lambda reply: reply[0] == 200, "The original executor was not visible after ingress restart")
            assert first == second and first["rows"] == [["1", "mounted-only-on-b"]]
            _, reachable_preferred, _ = wait_for(lambda: request("a", shared_url, shared_input, actor=diagnostic),
                                                 lambda reply: reply[0] == 200 and reply[1].get("executorNodeId") == "b",
                                                 "The preferred CSV executor was not selected while both mounts were online")
            assert reachable_preferred["rows"] == first["rows"]
            processes["b"].send_signal(signal.SIGSTOP)
            try:
                alternate, _ = check("a", shared_url, shared_input, actor=diagnostic)
                assert alternate["executorNodeId"] == "a" and alternate["rows"] == first["rows"], alternate
            finally:
                processes["b"].send_signal(signal.SIGCONT)
            report["checks"].append("An unresponsive preferred CSV executor falls back to another authorized mount")
            # Give the suspended process a chance to renew its lease before exercising the next request.
            _, reachable_preferred, _ = wait_for(lambda: request("a", shared_url, shared_input, actor=diagnostic),
                                                 lambda reply: reply[0] == 200 and reply[1].get("executorNodeId") == "b",
                                                 "The preferred executor did not return after resuming")
            assert reachable_preferred["rows"] == first["rows"]
            processes["b"].send_signal(signal.SIGSTOP)
            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    outstanding = pool.submit(request, "a", shared_url, shared_input, actor=diagnostic)
                    time.sleep(0.75)
                    assert not outstanding.done(), "The preview did not wait for the preferred node"
                    account_mutation("/file-diagnostics/grants", {"grants": []}, node="a")
                    status, denied, _ = outstanding.result(timeout=28)
                    assert (status, denied["code"]) in ((403, "FORBIDDEN"), (409, "AUTHORIZATION_CHANGED")), denied
                    assert "rows" not in denied
            finally:
                processes["b"].send_signal(signal.SIGCONT)
            account_mutation("/file-diagnostics/grants", {"grants": [
                {"permission": "WORKSPACE_READ", "scope": "SELECTED", "resourceIds": ["routed-csv", "shared-csv"]},
            ]}, node="a")
            report["checks"].append("Revoking a CSV grant while the preferred executor is unresponsive prevents the alternate mount from returning rows")
            stop("b")
            _, continued, _ = wait_for(lambda: request("a", base, preview | {"executor": "a"}, actor=diagnostic),
                                       lambda reply: reply[0] == 200, "The alternate executor did not resume after re-election")
            assert continued == second
            _, fallback, _ = wait_for(lambda: request("a", shared_url, shared_input, actor=diagnostic),
                                      lambda reply: reply[0] == 200 and reply[1].get("executorNodeId") == "a",
                                      "Automatic read-only failover did not select the matching shared mount")
            assert fallback["rows"] == preferred["rows"]
            report["checks"].append("An explicitly identified CSV dataset falls back to another authorized mount after the preferred node is offline")
            start("b")
            ready("b")
            report["checks"].append("Two independently started Ratis executors read the same mounted dataset and an explicit switch continues reading it after one stops")

        sync_password = secrets.token_hex(24)
        sql(f"CREATE ROLE routed_sync_login LOGIN PASSWORD '{sync_password}'; "
            "GRANT USAGE ON SCHEMA business TO routed_sync_login; GRANT SELECT ON business.stock TO routed_sync_login;")
        connection, _ = check("a", "/api/connections", {
            "id": "orders-routed", "name": "Orders routed", "product": "POSTGRESQL",
            "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres", "username": "routed_sync_login",
            "credential": sync_password, "roles": {"SOURCE": {}}}, status=201)
        sql("""CREATE TABLE business.reviewed_sql (slot int, note text NOT NULL, CONSTRAINT reviewed_sql_slot_key UNIQUE (slot));
            INSERT INTO business.reviewed_sql VALUES (1, 'old'), (2, 'old');
            GRANT SELECT, INSERT, UPDATE, DELETE ON business.reviewed_sql TO workspace_writer;""")
        saved, _ = check("a", "/api/connections", {"id": "profile-free", "name": "SQL approval fixture",
            "product": "POSTGRESQL", "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres?sslmode=disable",
            "username": "workspace_writer", "credential": writer_credential, "roles": {"SINK": {}}}, status=201)
        review_root = "/api/v1/connections/profile-free"
        review_intents = review_root + "/write-intents"
        sql_actor = secrets.token_hex(24)
        account_mutation("", {"id": "profile-free-member", "role": "MEMBER", "enabled": True, "token": sql_actor, "nodeIds": ["b"]},
                         "POST", 201)
        submit_grant = {"permission": "WORKSPACE_WRITE_SUBMIT", "scope": "SELECTED", "resourceIds": ["profile-free"]}
        account_mutation("/profile-free-member/grants", {"grants": [submit_grant]})
        assert check("c", review_root + "/write-owner")[0] is None
        assert check("b", review_intents, actor=sql_actor)[0]["intents"] == []
        assert any(entry["id"] == "profile-free" for entry in check(
            "a", "/api/workspace-write-connections", actor=sql_actor)[0]["connections"])
        draft = "UPDATE business.reviewed_sql SET note = 'human; review' WHERE slot IN (1, 2) RETURNING slot"
        payload = {"expectedRevision": saved["revision"], "sql": draft, "database": "postgres"}
        check("b", review_intents, payload | {"sql": draft + "; DELETE FROM business.reviewed_sql"},
              actor=sql_actor, status=400)
        check("b", review_intents, payload | {"database": "unrelated"}, actor=sql_actor, status=409)
        assert check("a", review_root + "/write-owner")[0] is None
        rid = "profile_free_sql_" + secrets.token_hex(10)
        submitted, _ = check("a", review_intents, payload, actor=sql_actor, status=201, request_id=rid)
        assert check("a", review_root + "/write-owner")[0]["nodeId"] == "b"
        assert submitted["reviewedSql"] == {"sql": draft, "operation": "UPDATE", "database": "postgres"}
        assert submitted.get("profileRevision") is None and submitted["canApprove"]
        assert check("b", review_intents, actor=sql_actor)[0]["intents"] == [submitted]
        assert check("c", review_intents, payload, actor=sql_actor, status=201, request_id=rid)[0] == submitted
        check("c", review_intents, payload | {"sql": draft + " "}, actor=sql_actor, status=409, request_id=rid)
        assert sql("SELECT count(*) FROM business.reviewed_sql WHERE note = 'old';") == "2"
        intent_path = review_intents + "/" + submitted["id"]
        decision = {"expectedVersion": submitted["version"], "action": "APPROVE"}
        check("a", intent_path, decision, actor=sql_actor, status=403)
        approved, _ = check("a", intent_path, decision)
        execute = {"expectedVersion": approved["version"], "action": "EXECUTE"}
        check("c", intent_path, execute, status=409)
        account_mutation("/profile-free-member/grants", {"grants": [{
            "permission": "WORKSPACE_WRITE_EXECUTE", "scope": "ALL", "resourceIds": []
        }]})
        check("c", intent_path, execute, actor=sql_actor, status=403)
        assert sql("SELECT count(*) FROM business.reviewed_sql WHERE note = 'old';") == "2"
        account_mutation("/profile-free-member/grants", {"grants": [submit_grant]})
        completed, _ = check("c", intent_path, execute, actor=sql_actor)
        assert completed["state"] == "COMMITTED" and completed["affectedRows"] == 2, completed
        assert sql("SELECT count(*) FROM business.reviewed_sql WHERE note = 'human; review';") == "2"
        audit_path = "/api/cluster/audit?" + urlencode({"type": "WORKSPACE_CHANGE", "request": submitted["id"]})
        codes = {"WORKSPACE_WRITE_PROPOSED", "WORKSPACE_WRITE_APPROVED", "WORKSPACE_WRITE_COMMITTED"}
        wait_for(lambda: {row.get("code") for row in check("a", audit_path)[0]["events"]},
                 lambda recorded: codes <= recorded, "The SQL approval audit did not reach the cluster log")
        failures = [
            ("INSERT INTO business.reviewed_sql VALUES (1, 'duplicate-candidate')", "23505",
             {"schema": "business", "table": "reviewed_sql", "constraint": "reviewed_sql_slot_key"}),
            ("INSERT INTO business.reviewed_sql VALUES (3, NULL)", "23502",
             {"schema": "business", "table": "reviewed_sql", "column": "note"}),
            ("UPDATE business.reviewed_sql SET note = WHERE slot = 1", "42601", {}),
        ]
        for failed_sql, sql_state, metadata in failures:
            submitted, _ = check("a", review_intents, payload | {"sql": failed_sql}, actor=sql_actor, status=201)
            intent_path = review_intents + "/" + submitted["id"]
            approved, _ = check("a", intent_path, {"expectedVersion": submitted["version"], "action": "APPROVE"})
            rolled_back, _ = check("c", intent_path, {"expectedVersion": approved["version"], "action": "EXECUTE"},
                                   actor=sql_actor)
            assert rolled_back["state"] == "ROLLED_BACK", (rolled_back["state"], rolled_back["code"])
            diagnostic = rolled_back["failure"]
            assert diagnostic["sqlState"] == sql_state, diagnostic
            assert all(diagnostic.get(key) == value for key, value in metadata.items()), diagnostic
            if sql_state == "42601":
                assert 1 <= diagnostic["position"] <= len(failed_sql), diagnostic
            assert set(diagnostic) <= {"sqlState", "table", "schema", "column", "constraint", "position"}, diagnostic
            assert check("a", intent_path, actor=sql_actor)[0]["failure"] == diagnostic
        assert sql("SELECT count(*) FROM business.reviewed_sql WHERE note = 'human; review';") == "2"
        report["checks"].append("Approved SQL failures report sanitized SQLSTATE, constraint, column and syntax position in the durable rollback receipt")
        direct_actor = secrets.token_hex(24)
        account_mutation("", {"id": "direct-member-routed", "role": "MEMBER", "enabled": True,
                             "token": direct_actor, "nodeIds": ["b"]}, "POST", 201)
        account_mutation("/direct-member-routed/grants", {"grants": [submit_grant | {"permission": "WORKSPACE_WRITE_DIRECT"}]})
        direct_payload = payload | {"sql": "UPDATE business.reviewed_sql SET note = note || ' direct'"}
        direct_request_id = "routed_direct_" + secrets.token_hex(12)
        direct_receipt, _ = check("a", review_root + "/write-direct", direct_payload, actor=direct_actor,
                                  request_id=direct_request_id)
        assert direct_receipt["executor"] == "b" and direct_receipt["direct"] and direct_receipt["affectedRows"] == 2
        assert check("c", review_root + "/write-direct", direct_payload, actor=direct_actor,
                     request_id=direct_request_id)[0] == direct_receipt
        assert check("c", review_intents + "/" + direct_receipt["id"], actor=direct_actor)[0] == direct_receipt
        assert sql("SELECT count(*) FROM business.reviewed_sql WHERE note = 'human; review direct';") == "2"
        report["checks"].append("Direct SQL routes to its pinned executor and replays the same receipt across two ingress nodes")
        sql("DROP TABLE business.reviewed_sql;")
        report["checks"].append("Ratis combines submission and execution on the same connection, enforces independent approval and revocation, and audits the two-row commit")

        base = "/api/v1/connections/orders-routed"
        owner_path = base + "/write-owner"
        revision = connection["revision"]
        _, unbound, _ = wait_for(lambda: request("c", owner_path), lambda reply: reply[0] == 200,
                                  "Ratis write ownership is not readable after membership recovery")
        assert unbound is None
        if args.verify_grid_ledger:
            sql("CREATE TABLE business.first_edit(id bigint PRIMARY KEY, note varchar(40)); "
                "GRANT SELECT ON business.first_edit TO routed_sync_login")
            empty, _ = check("b",base+"/sql",{"role":"SOURCE","revision":revision,"database":"postgres",
                                             "sql":"SELECT * FROM business.first_edit","limit":10})
            assert empty["results"][0]["references"]["rows"] == []
            assert check("a", owner_path)[0]["nodeId"] == "b"
            sql("DROP TABLE business.first_edit")
            report["checks"].append("First editable empty result automatically pins the Ratis owner")
        owner, _ = check("b", owner_path, {"expectedRevision": revision}, "PUT")
        assert owner["nodeId"] == "b"
        assert check("b", owner_path, {"expectedRevision": revision}, "PUT")[0] == owner
        assert check("a", owner_path, {"expectedRevision": revision}, "PUT", status=409)[0]["code"] == "WORKSPACE_WRITE_OWNER_ALREADY_BOUND"

        writer = create_account("routed-writer", ["WORKSPACE_READ", "WORKSPACE_WRITE_SUBMIT"], ["b"])
        reviewer = create_account("routed-reviewer", ["WORKSPACE_WRITE_APPROVE"], ["b"])
        wrong_node = create_account("wrong-executor", ["WORKSPACE_WRITE_APPROVE"], ["c"])
        selection = "?" + urlencode({"revision": revision})
        assert check("c", base + "/write-profile" + selection, actor=writer)[0] is None
        submit_update = {"expectedRevision": revision, "expectedProfileRevision": str(uuid4()), "key": 1,
                         "operation": "UPDATE", "values": {"note": "never applied"}, "expected": {"note": "cluster-original"}}
        inactive, _ = check("c", base + "/write-intents", submit_update, actor=writer, status=409)
        assert inactive["code"] == "WORKSPACE_WRITE_PROFILE_CHANGED"

        profile_body = {"expectedRevision": revision, "expectedProfileRevision": None, "login": "workspace_writer",
                        "credential": writer_credential, "table": {"schema": "business", "table": "stock", "key": "id",
                        "keyType": "BIGINT", "fields": {"note": "TEXT", "available": "BOOLEAN"}}}
        assert check("a", base + "/write-profile", profile_body, "PUT", status=409)[0]["code"] == "WORKSPACE_WRITE_PROFILE_LOCAL_REQUIRED"
        def browser_actor(token):
            session, headers = check("c", "/api/session", {}, actor=token)
            return {"Cookie": headers["Set-Cookie"].split(";", 1)[0], "X-CSRF-Token": session["csrfToken"]}

        approval_browser, writer_browser = browser_actor(reviewer), browser_actor(writer)

        def live(node, actor):
            query = Request(f"http://127.0.0.1:{controllers[node]}/api/realtime",
                            headers={**actor, "Origin": origin})
            with opener.open(query, timeout=30) as response:
                frame = json.loads(response.readline().decode().removeprefix("data: "))
                assert frame.get("ready"), list(frame)
                if frame.get("inboxUnavailable"):
                    # Stay on the original read-only stream for up to two 12s refresh intervals.
                    deadline = time.monotonic() + 28
                    while time.monotonic() < deadline:
                        line = response.readline()
                        assert line, "notification stream closed before recovery"
                        if not line.startswith(b"data: "):
                            continue
                        frame = json.loads(line[6:])
                        assert not frame.get("reauth")
                        if "inbox" in frame:
                            break
                assert "inbox" in frame, list(frame)
                for notice in frame["inbox"]:
                    assert set(notice) <= {"id", "connectionId", "state", "proposedAt", "expiresAt", "proposer"}
                return frame

        if args.verify_grid_ledger:
            sql("""CREATE TABLE business.routed_grid(id bigint PRIMARY KEY, note text);
                INSERT INTO business.routed_grid VALUES (1,'initial');
                GRANT SELECT,INSERT,UPDATE ON business.routed_grid TO routed_sync_login;""")
            context = {"role":"SOURCE","revision":revision,"database":"postgres"}
            def editable_page():
                return check("a",base+"/sql",context | {"sql":"SELECT * FROM business.routed_grid","limit":10})[0]
            page = wait_for(editable_page,lambda page:"references" in page["results"][0],
                            "No editable result while waiting for compatible voters")
            refs = page["results"][0]["references"]
            if args.previous_grid_artifact:
                # Exercise the actual old binary and wait for its live registration, not just readiness.
                stop("c")
                start("c",artifact=args.previous_grid_artifact)
                ready("c")
                with args.previous_grid_artifact.open("rb") as stream:
                    previous_hash = hashlib.file_digest(stream,"sha256").hexdigest()
                def registered(digest):
                    return wait_for(lambda: request("a","/api/nodes"),
                        lambda item: item[0]==200 and any(n["id"]=="c" and n.get("artifactSha256")==digest
                            and n.get("state")=="HEALTHY" for n in item[1]["nodes"]), "Voter artifact registration")
                registered(previous_hash)
                probe = context | {"result":refs["result"],"changes":[
                    {"action":"UPDATE","row":refs["rows"][0],"fields":[{"ordinal":1,"value":"blocked"}]}]}
                mixed = request("a",base+"/sql/preview",probe)
                assert mixed[0] in (409,503), mixed[0]
                old = request("c",base+"/sql/submit?"+urlencode(context),
                              dict(planId=str(uuid4()),version=1,action="DIRECT",reason="old voter"))
                assert old[0] in (400,403,404,405,409,503), old[0]
                assert sql("SELECT note FROM business.routed_grid;")=="initial"
                stop("c")
                start("c")
                ready("c")
                registered(report["artifactSha256"])
                report["checks"].append("Old voter rejects grid submit and current ingress refuses mixed-artifact preview")
            plan,_ = check("a",base+"/sql/preview",context | {"result":refs["result"],"changes":[
                {"action":"UPDATE","row":refs["rows"][0],"fields":[{"ordinal":1,"value":"grid-private-update"}]}]})
            assert "SUBMIT" in plan["availableActions"]
            path = base+"/sql/submit?"+urlencode(context)
            submission = {"planId":plan["planId"],"version":plan["version"],"action":"SUBMIT","reason":"cluster grid"}
            receipt,_ = check("a",path,submission,request_id="cluster_grid_001")
            assert receipt["executor"]=="b" and receipt["state"]=="PROPOSED"
            assert check("c",path,submission,request_id="cluster_grid_001")[0]==receipt
            decision = base+"/write-intents/"+receipt["id"]
            assert sum(n["id"]==receipt["id"] for n in live("c",approval_browser)["inbox"])==1
            approved,_ = check("b",decision,{"action":"APPROVE","expectedVersion":receipt["version"]},actor=reviewer)
            def elected(nodes):
                votes = set()
                for node in nodes:
                    data = (home / ("ratis-"+node) / "application.log").read_text(errors="replace")
                    entries = re.findall(r"change Leader from \S+ to (null|[abc]) at term (\d+)",data)
                    if not entries or entries[-1][0] not in nodes:
                        return None
                    votes.add((entries[-1][0],int(entries[-1][1])))
                return votes.pop() if len(votes)==1 else None

            leader, term = wait_for(lambda:elected(processes),bool,"No agreed grid leader")
            processes[leader].kill()
            stop(leader)
            wait_for(lambda:elected(processes),lambda vote: vote and vote[1]>term,"Grid election failed")
            start(leader)
            ready(leader)
            wait_for(lambda:elected(processes),bool,"Former leader did not rejoin")
            wait_for(lambda:request("a",decision),lambda response: response[0]==200 and response[1]==approved,
                     "Approval lost after election")
            report["checks"].append("Quorum elected a higher-term leader with the exact pending approval")
            stop("b")
            offline,_,_=request("a",decision,{"action":"EXECUTE","expectedVersion":approved["version"]})
            assert offline in (409,503)
            assert sql("SELECT note FROM business.routed_grid;")=="initial"
            report["checks"].append("Offline owner refuses execution without changing the database")
            start("b")
            ready("b")
            wait_for(lambda:request("a",decision),lambda response: response[0]==200 and response[1]==approved,
                     "Grid approval did not survive owner restart")
            request("c",decision,{"action":"EXECUTE","expectedVersion":approved["version"]},interrupt_receipt=True)
            committed,_ = check("a",decision)
            assert committed==check("b",decision)[0]
            report["checks"].append("Interrupted grid response recovered by reading the same receipt on two nodes")
            assert committed["state"]=="COMMITTED" and committed["affectedRows"]==1
            check("a",decision,{"action":"EXECUTE","expectedVersion":approved["version"]},status=409)
            assert sql("SELECT note FROM business.routed_grid;")=="grid-private-update"
            audit_path="/api/cluster/audit?"+urlencode({"type":"SQL_EXECUTION","request":receipt["id"]})
            grid_events=wait_for(lambda:check("a",audit_path)[0]["events"],bool,"Missing grid audit")
            assert grid_events[0]["originNodeId"]=="b" and "grid-private-update" not in json.dumps(grid_events)
            check("c",audit_path,actor=reviewer,status=403)
            sql("CREATE DATABASE routed_extra")
            sql("REVOKE CREATE,TEMP ON DATABASE routed_extra FROM PUBLIC")
            sql("""CREATE SCHEMA business;
                    CREATE TABLE business.routed_grid(id bigint PRIMARY KEY,note text);
                    INSERT INTO business.routed_grid VALUES(1,'other');
                    GRANT USAGE ON SCHEMA business TO routed_sync_login;
                    GRANT SELECT,INSERT,UPDATE ON business.routed_grid TO routed_sync_login""","routed_extra")
            db_context = context | {"database":"routed_extra"}
            def extra_preview():
                page,_ = check("a",base+"/sql",db_context | {"sql":"SELECT * FROM business.routed_grid","limit":10})
                ref = page["results"][0]["references"]
                return check("a",base+"/sql/preview",db_context | {"result":ref["result"],"changes":[
                    {"action":"UPDATE","row":ref["rows"][0],"fields":[{"ordinal":1,"value":"extra-approved"}]}]})[0]
            assert not extra_preview().get("availableActions")
            access_path = base+"/write-database"
            query_path = access_path+"?"+urlencode(dict(revision=revision,database="routed_extra"))
            current = check("b",query_path)[0]
            assert current["parent"]==revision and current.get("revision") is None
            grant_input = dict(expectedRevision=revision,
                               expectedGrantRevision=None,database="routed_extra")
            grant = grant_input | {"rights":{"submit":["routed-admin"],"approve":["routed-reviewer"],"direct":[]}}
            check("b",access_path,grant,"PUT",actor=writer,status=403)
            check("a",access_path,grant,"PUT",status=409)
            grant_revision=check("b",access_path,grant,"PUT")[0]["revision"]
            check("b",access_path,grant,"PUT",status=409)
            assert check("b",query_path)[0]["revision"]==grant_revision
            other=extra_preview()
            assert other.get("availableActions")==["SUBMIT"], other.get("availableActions")
            proposal,_=check("a",base+"/sql/submit?"+urlencode(db_context),
                dict(planId=other["planId"],version=other["version"],action="SUBMIT",reason="cross database"),
                request_id="cross_database_001")
            route=base+"/write-intents/"+proposal["id"]
            approval,_=check("b",route,dict(action="APPROVE",expectedVersion=proposal["version"]),actor=reviewer)
            result,_=check("c",route,dict(action="EXECUTE",expectedVersion=approval["version"]))
            assert result["state"]=="COMMITTED"
            assert sql("SELECT note FROM business.routed_grid","routed_extra")=="extra-approved"
            assert sql("SELECT note FROM business.routed_grid")=="grid-private-update"
            check("b",access_path,grant_input | {"expectedGrantRevision":grant_revision},"DELETE")
            assert not extra_preview().get("availableActions")
            report["checks"].append("Explicit database grants, owner, stale revision, approval, same-name isolation and revocation")
            sql("DROP DATABASE routed_extra")
            sql("DROP TABLE business.routed_grid;")
            report["checks"].append("Ratis grid snapshot, preview, idempotent proposal, approval and PostgreSQL commit")

        def stage_profile():
            status, present, _ = request("b", base + "/write-profile?" + urlencode({"revision": revision}))
            if status != 200 or present:
                return status, present, None
            return request("b", base + "/write-profile", profile_body, "PUT")
        _, profile, _ = wait_for(stage_profile, lambda reply: reply[0] == 200 and bool(reply[1]),
                                 "Ratis writer profile unavailable after controller recovery")
        assert profile["active"] and "credential" not in profile
        assert check("a", base + "/write-profile?" + urlencode({"revision": revision}))[0] == profile

        assert check("a", "/api/session", actor=writer)[0]["workspaceWritesRouted"]
        assert [entry["id"] for entry in check("a", "/api/workspace-write-connections", actor=writer)[0]["connections"]] == ["orders-routed"]
        assert check("b", "/api/workspace-write-connections", actor=wrong_node)[0]["connections"] == []

        intents = base + "/write-intents"

        def propose(before, after, node="a", request_id=None, status=201):
            return check(node, intents, {"expectedRevision": revision, "expectedProfileRevision": profile["profileRevision"],
                         "key": 1, "operation": "UPDATE", "values": {"note": after}, "expected": {"note": before}},
                         actor=writer, status=status, request_id=request_id)[0]

        def decide(intent, action, who, node, status=200):
            return check(node, intents + "/" + intent["id"], {"action": action, "expectedVersion": intent["version"]},
                         actor=who, status=status)[0]

        intent = propose("cluster-original", "cluster-written", request_id="cluster_proposal_first")
        check("c", intents, submit_update | {"expectedProfileRevision": profile["profileRevision"]},
              actor=reviewer, status=403)
        assert intent["executor"] == "b"

        key = intent["id"] + "@PROPOSED"
        pending = live("c", approval_browser)
        assert [n["id"] for n in pending["inbox"]].count(intent["id"]) == 1
        check("a", "/api/notifications/read", {"keys": [key]}, actor=approval_browser)
        assert key in live("c", approval_browser)["seen"] and key not in live("a", writer_browser)["seen"]
        assert propose("cluster-original", "cluster-written", "c", request_id="cluster_proposal_first")["id"] == intent["id"]
        assert propose("cluster-original", "mismatched-body", "c", request_id="cluster_proposal_first", status=409)["code"] == "REQUEST_ID_REUSED"
        assert [row["id"] for row in check("c", intents, actor=writer)[0]["intents"]] == [intent["id"]]
        check("c", intents + "/" + intent["id"], actor=wrong_node, status=403)
        decide(intent, "APPROVE", wrong_node, "c", status=403)
        decide(intent, "APPROVE", writer, "a", status=403)
        query = Request(f"http://127.0.0.1:{controllers['a']}/api/realtime",
                        headers={**writer_browser, "Origin": origin})
        with opener.open(query, timeout=30) as feed:
            assert json.loads(feed.readline().decode().removeprefix("data: "))["ready"]
            approved = decide(intent, "APPROVE", reviewer, "c")
            assert approved["state"] == "APPROVED"
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                line = feed.readline()
                assert line, "approval stream closed"
                if not line.startswith(b"data: "):
                    continue
                event = json.loads(line[6:])
                if any(n["id"] == intent["id"] and n["state"] == "APPROVED" for n in event.get("inbox", [])):
                    break
            else:
                raise AssertionError("remote approval did not reach open stream")
        assert not any(n["id"] == intent["id"] for n in live("c", approval_browser)["inbox"])
        # Wait for the read route after failover. Never replay an execution request.
        wait_for(lambda: request("c",intents+"/"+intent["id"],actor=reviewer),
                 lambda reply: reply[0]==200 and reply[1].get("state")=="APPROVED",
                 "Reviewer could not read approved intent")
        decide(approved, "EXECUTE", reviewer, "c", status=403)

        stop("b")
        failure, _, _ = request("a", intents + "/" + intent["id"], actor=writer)
        assert failure in (409, 503)
        assert sql("SELECT note FROM business.stock WHERE id=1;") == "cluster-original"
        start("b")
        ready("b")
        assert check("c", intents + "/" + intent["id"], actor=writer)[0] == approved
        assert [n["id"] for n in live("c", writer_browser)["inbox"]].count(intent["id"]) == 1
        committed = decide(approved, "EXECUTE", writer, "a")
        assert committed["state"] == "COMMITTED"
        decide(approved, "EXECUTE", writer, "c", status=409)
        assert sql("SELECT note FROM business.stock WHERE id=1;") == "cluster-written"

        audit_path = "/api/cluster/audit?" + urlencode({"type": "SQL_EXECUTION", "request": intent["id"]})
        events = wait_for(lambda: check("c", audit_path)[0]["events"], bool, "Routed write audit was not replicated")
        assert events[0]["actorId"] == "routed-writer" and events[0]["originNodeId"] == "b"
        approval_path = "/api/cluster/audit?" + urlencode({"request": intent["id"], "action": "APPROVE_WORKSPACE_WRITE"})
        approvals = wait_for(lambda: check("a", approval_path)[0]["events"], bool, "Routed approval audit was not replicated")
        assert approvals[0]["actorId"] == "routed-reviewer" and approvals[0]["originNodeId"] == "b"

        scope_account = "permission-matrix-member"
        scoped = create_account(scope_account, [])
        detail = "/api/cluster/audit/sql-details/" + str(events[0]["sequence"])
        check("a", audit_path, actor=scoped, status=403)
        set_grant(scope_account, "AUDIT_DETAIL_READ")
        check("c", detail, actor=scoped, status=403)
        set_grant(scope_account, "AUDIT_READ")
        summary, _ = check("a", audit_path, actor=scoped)
        assert summary["events"][0]["id"] == events[0]["id"] and "cluster-written" not in json.dumps(summary)
        check("c", detail, actor=scoped, status=403)
        account_mutation("/" + scope_account + "/grants", {"grants": [
            {"permission": permission, "scope": "ALL", "resourceIds": []}
            for permission in ("AUDIT_READ", "AUDIT_DETAIL_READ")
        ]})
        result, _ = check("c", detail, actor=scoped)
        assert "cluster-written" in json.dumps(result["write"]["parameters"])
        set_grant(scope_account, "AUDIT_READ")
        check("a", detail, actor=scoped, status=403)
        assert check("c", audit_path, actor=scoped)[0]["events"][0]["id"] == events[0]["id"]
        report["checks"].append("Independent audit summary and detail grants protect original values across ingress and after revocation")

        set_grant(scope_account, "WORKSPACE_READ", "orders-routed")
        query_root = "/api/connections/orders-routed"
        query = {"expectedRevision": revision, "queryId": str(uuid4()),
                 "sql": "SELECT note FROM business.reader_fixture WHERE id = ?", "parameters": [1], "limit": 10}
        assert [row["id"] for row in check("b", "/api/query-connections", actor=scoped)[0]["connections"]] == ["orders-routed"]
        before_profile = query | {"queryId": str(uuid4()), "sql": "SELECT note FROM business.stock WHERE id = ?"}
        assert check("b", query_root + "/query", before_profile, actor=scoped)[0]["rows"] == [["cluster-written"]]
        check("b", query_root + "/query", before_profile | {"queryId": str(uuid4()),
              "sql": "DELETE FROM business.stock WHERE id = ?"}, actor=scoped, status=403)
        query_credential = secrets.token_hex(24)
        sql(f"CREATE ROLE routed_query_reader LOGIN PASSWORD '{query_credential}'; "
            "CREATE TABLE business.reader_fixture AS SELECT id, note FROM business.stock; "
            "GRANT USAGE ON SCHEMA business TO routed_query_reader; GRANT SELECT ON business.reader_fixture TO routed_query_reader;")
        query_profile, _ = check("b", query_root + "/query-profile", {"expectedRevision": revision, "expectedProfileRevision": None,
              "login": "routed_query_reader", "credential": query_credential, "tables": [{"schema": "business",
                  "table": "reader_fixture", "columns": [{"name": "id", "type": "BIGINT", "redacted": False},
                                                {"name": "note", "type": "TEXT", "redacted": False}]}]}, "PUT")
        assert [row["id"] for row in check("b", "/api/query-connections", actor=scoped)[0]["connections"]] == ["orders-routed"]
        read, _ = check("b", query_root + "/query", query, actor=scoped)
        assert read["executor"] == "b" and read["rows"] == [["cluster-written"]]
        check("c", query_root + "/query", query, actor=scoped, status=403)
        check("b", base + "/write-intents", submit_update, actor=scoped, status=403)
        check("b", query_root + "/query", query | {"queryId": str(uuid4()), "sql": "DELETE FROM business.reader_fixture",
              "parameters": []}, actor=scoped, status=403)
        set_grant(scope_account, "NODE_READ", "b")
        check("b", query_root + "/query", query, actor=scoped, status=403)
        check("b", query_root + "/query-profile", {"expectedRevision": revision,
              "expectedProfileRevision": query_profile["profile"]["profileRevision"]}, "DELETE")
        sql("""
CREATE TABLE business.saved_destination(id bigint PRIMARY KEY, label varchar(60));
INSERT INTO business.saved_destination VALUES (1, 'existing destination row');
CREATE VIEW business.saved_destination_view AS SELECT id FROM business.saved_destination;
CREATE SCHEMA hidden_management;
CREATE TABLE hidden_management.state(id bigint PRIMARY KEY);
GRANT USAGE ON SCHEMA hidden_management TO routed_query_reader;
GRANT SELECT, UPDATE ON business.saved_destination TO routed_query_reader;
GRANT SELECT ON business.saved_destination_view, hidden_management.state TO routed_query_reader;
""")
        destination, _ = check("a", "/api/connections", {"id": "query-destination", "name": "Query destination",
            "product": "POSTGRESQL", "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres",
            "username": "routed_query_reader", "credential": query_credential,
            "roles": {"SINK": {"businessSchema": "business", "managementSchema": "hidden_management"}}}, status=201)
        destination_root = "/api/connections/query-destination"
        saved_selection = "?" + urlencode({"revision": destination["revision"], "schema": "business"})
        set_grant(scope_account, "WORKSPACE_WRITE_SUBMIT", "query-destination")
        folder, _ = check("c", destination_root + "/query-catalog" + saved_selection, actor=scoped)
        relations = {(row["schema"], row["name"]) for row in folder["relations"]}
        assert ("business", "saved_destination") in relations
        assert not {("business", "saved_destination_view"), ("hidden_management", "state")} & relations
        saved_query = query | {"expectedRevision": destination["revision"], "queryId": str(uuid4()),
                               "sql": "SELECT label FROM business.saved_destination WHERE id = ?"}
        result, _ = check("a", destination_root + "/query", saved_query, actor=scoped)
        assert result["rows"] == [["existing destination row"]]
        check("c", destination_root + "/query", saved_query | {"queryId": str(uuid4()),
              "sql": "UPDATE business.saved_destination SET label = 'blocked'", "parameters": []},
              actor=scoped, status=403)
        assert sql("SELECT label FROM business.saved_destination WHERE id=1;") == "existing destination row"
        set_grant(scope_account, "NODE_READ", "b")
        check("a", destination_root + "/query-catalog" + saved_selection, actor=scoped, status=403)
        report["checks"].append("A PostgreSQL destination exposes its scoped object tree and only bounded reads through the saved write-capable account")
        print("PASS PostgreSQL destination object tree and saved-account read-only queries", flush=True)

        sql("""
CREATE SCHEMA discovered_secondary;
CREATE TABLE discovered_secondary.example(id bigint PRIMARY KEY);
INSERT INTO discovered_secondary.example VALUES (17);
GRANT USAGE ON SCHEMA discovered_secondary TO routed_query_reader;
GRANT SELECT ON discovered_secondary.example TO routed_query_reader;
CREATE SCHEMA inaccessible_schema;
CREATE TABLE inaccessible_schema.fixture(id bigint PRIMARY KEY);
""")
        shared, _ = check("a", "/api/connections", {"id": "shared-destination", "name": "Shared destination",
            "product": "POSTGRESQL", "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres",
            "username": "routed_query_reader", "credential": query_credential,
            "roles": {"SINK": {"managementSchema": "hidden_management"}}}, status=201)
        shared_root = "/api/connections/shared-destination"
        catalog = shared_root + "/query-catalog?" + urlencode({"revision": shared["revision"]})
        set_grant(scope_account, "WORKSPACE_WRITE_SUBMIT", "shared-destination")
        assert [row["id"] for row in check("c", "/api/query-connections", actor=scoped)[0]["connections"]] == [
            "shared-destination"]
        discovered, _ = check("a", catalog, actor=scoped)
        assert discovered["schemas"] == ["business", "discovered_secondary", "hidden_management"]
        tables, _ = check("c", catalog + "&schema=discovered_secondary", actor=scoped)
        assert [row["name"] for row in tables["relations"]] == ["example"]
        assert [row["name"] for row in check("b", catalog + "&schema=hidden_management", actor=scoped)[0]["relations"]] == ["state"]
        shared_query = saved_query | {"expectedRevision": shared["revision"],
            "queryId": str(uuid4()), "sql": "SELECT id FROM discovered_secondary.example", "parameters": []}
        assert check("c", shared_root + "/query", shared_query, actor=scoped)[0]["rows"] == [["17"]]
        assert check("a", shared_root + "/query", shared_query | {"queryId": str(uuid4()),
            "sql": "SELECT id FROM hidden_management.state"}, actor=scoped)[0]["rows"] == []
        set_grant(scope_account, "WORKSPACE_READ", "shared-destination")
        assert check("a", catalog, actor=scoped)[0]["schemas"] == discovered["schemas"]
        set_grant(scope_account, "NODE_READ", "b")
        check("a", catalog, actor=scoped, status=403)
        report["checks"].append("PostgreSQL submit grants discover readable schemas across ingress and include readable management tables and exclude inaccessible schemas")
        print("PASS PostgreSQL shared destination schema discovery and revocation", flush=True)
        for entry in ("a", "c"):
            directory, _ = check(entry, "/api/nodes?limit=1", actor=scoped)
            assert [row["id"] for row in directory["nodes"]] == ["b"] and directory.get("next") is None
            assert not directory["nodes"][0].get("runtimeSettings")
            check(entry, "/api/nodes/b/settings", actor=scoped, status=403)
        check("a", "/api/capabilities", actor=scoped, status=403)
        set_grant(scope_account, "CONNECTORS_READ")
        capabilities, _ = check("c", "/api/capabilities", actor=scoped)
        assert any(row["id"] == "POSTGRESQL" for row in capabilities)
        check("a", "/api/nodes", actor=scoped, status=403)
        guide = "/operations/en/account-management"
        for route in (guide, "/api" + guide):
            check("c", route, actor=scoped, status=403)
        set_grant(scope_account, "GUIDE_READ")
        check("a", "/api/capabilities", actor=scoped, status=403)
        for entry, route in (("a", guide), ("c", "/api" + guide)):
            html, headers = check(entry, route, actor=scoped)
            assert headers.get_content_type() == "text/html" and b"Operations guide" in html
        report["checks"].append("Read-only workspace grants use the local active profile and reject writes, absent profiles and revoked access")
        report["checks"].append("Node, connector and guide read grants independently scope lists and direct routes across controllers")

        if args.chrome:
            browser_test = Path(__file__).resolve().parent / "ui" / "browser-workspace-writes.mjs"
            subprocess.run(["node", browser_test], input=json.dumps({
                "origin": origin, "token": writer, "chrome": str(args.chrome),
            }), text=True, check=True, timeout=75)
            report["checks"].append("Chrome loads the scoped connection and remote write receipt without profile controls")

        editor_original = "-- editor-routed\nUPDATE business.stock SET note='preview only' WHERE id=1 AND note='cluster-written';"
        editor_input = {"expectedRevision": revision, "database": "postgres", "sql": editor_original}
        edit, _ = check("a", intents, editor_input, actor=writer, status=201, request_id="fixture_editor_proposal")
        assert edit["executor"] == "b" and edit["reviewedSql"]["sql"] == editor_original
        stop("b")
        start("b")
        ready("b")
        wait_for(lambda: request("c", base + "/write-profile?" + urlencode({"revision": revision}), actor=writer),
                 lambda reply: reply[0] == 200, "Ratis write executor did not recover")
        assert check("c", intents, editor_input, actor=writer, status=201, request_id="fixture_editor_proposal")[0] == edit
        proposal_url = "/api/cluster/audit?" + urlencode({"type": "WORKSPACE_CHANGE", "request": edit["id"]})
        event = wait_for(lambda: next((row for row in check("c", proposal_url)[0]["events"]
                        if row.get("code") == "WORKSPACE_WRITE_PROPOSED"), None), bool, "Editor proposal audit was not replicated")
        assert "editor-routed" not in json.dumps(event)
        assert check("c", "/api/cluster/audit/sql-details/" + str(event["sequence"]))[0]["statement"] == editor_original
        assert decide(edit, "CANCEL", writer, "a")["state"] == "CANCELLED"
        report["checks"].append("Ratis replays approved SQL workflow submissions across executor restart and protects SQL audit details")

        revoked = decide(propose("cluster-written", "blocked-by-revoke"), "APPROVE", reviewer, "c")
        account_mutation("/routed-reviewer/grants", {"grants": []})
        status, _, _ = request("c", intents + "/" + revoked["id"], {"action": "EXECUTE",
                                "expectedVersion": revoked["version"]}, actor=writer)
        assert status in (403, 409)
        assert sql("SELECT note FROM business.stock WHERE id=1;") == "cluster-written"
        stop("c")
        start("c", routing=False)
        ready("c")
        disabled, _ = check("c", base + "/write-profile", profile_body, "PUT", status=409)
        assert disabled["code"] == "WORKSPACE_WRITE_ROUTING_DISABLED"
        _, existing, _ = wait_for(lambda: request("a", intents + "/" + intent["id"], actor=writer),
                                  lambda reply: reply[0] == 200, "Ratis write ledger not reachable after controller restart")
        assert existing["state"] == "COMMITTED"
        creator = secrets.token_hex(24)
        account_mutation("", {"id": "connection-creator", "role": "MEMBER", "enabled": True,
                              "token": creator, "nodeIds": ["a", "c"]}, method="POST", status=201)
        account_mutation("/connection-creator/grants", {"grants": [
            {"permission": "CONNECTION_CREATE", "scope": "ALL", "resourceIds": []}
        ]})
        creator_password = secrets.token_hex(24)
        sql(f"CREATE ROLE connection_creator_login LOGIN PASSWORD '{creator_password}';")
        creator_payload = {"id": "delegated-routed", "name": "Initially named", "product": "POSTGRESQL",
                           "endpoint": f"jdbc:postgresql://localhost:{pg_port}/postgres", "username": "connection_creator_login",
                           "credential": creator_password, "roles": {"SOURCE": {}}}
        assert check("c", "/api/session", actor=creator)[0]["connectionCreateAvailable"]
        check("a", "/api/connections", creator_payload, actor=scoped, status=403)
        check("b", "/api/connections", creator_payload, actor=creator, status=403)
        created, _ = check("a", "/api/connections", creator_payload, actor=creator, status=201,
                           request_id="delegated_connection_fixture")
        assert created["canRename"] and "endpoint" not in created and "credential" not in created
        assert check("c", "/api/connections", creator_payload, actor=creator, status=201,
                     request_id="delegated_connection_fixture")[0] == created
        change = creator_payload | {"name": "Different payload"}
        assert check("c", "/api/connections", change, actor=creator, status=409,
                     request_id="delegated_connection_fixture")[0]["code"] == "REQUEST_ID_REUSED"
        renamed, _ = check("c", "/api/connections/delegated-routed/metadata",
                           {"name": "Shared name", "expectedRevision": created["metadataRevision"]}, "PUT", actor=creator)
        assert renamed["name"] == "Shared name"
        own_page, _ = check("a", "/api/connection-status", actor=creator)
        assert [entry["id"] for entry in own_page["connections"]] == ["delegated-routed"]
        foreign = "/api/connections/orders-routed/metadata"
        check("a", foreign, {"name": "Rejected", "expectedRevision": created["metadataRevision"]},
              "PUT", actor=creator, status=404)
        account_mutation("/connection-creator/grants", {"grants": []})
        own_page, _ = check("a", "/api/connection-status", actor=creator)
        owned, = own_page["connections"]
        assert owned["canRename"] and {node["id"] for node in own_page["probeExecutors"]} == {"a", "c"}
        check("c", "/api/connections", creator_payload | {"id": "denied-new"}, actor=creator, status=403)
        owned_connection = "/api/connections/delegated-routed"
        role_settings = {"expectedRevision": owned["configurationRevision"], "role": "SOURCE", "settings": {"database": "postgres"}}
        configured, _ = check("c", owned_connection + "/role-settings", role_settings, "PUT", actor=creator)
        probe = {"expectedRevision": configured["configurationRevision"], "role": "SOURCE", "executorNodeId": "c"}
        check("a", owned_connection + "/test", probe | {"executorNodeId": "b"}, actor=creator, status=403)
        check("a", "/api/connections/orders-routed/test", probe, actor=creator, status=404)
        tested, _ = check("a", owned_connection + "/test", probe, actor=creator)
        assert tested["lastTest"]["status"] == "REACHABLE" and tested["lastTest"]["nodeId"] == "c"
        assert "endpoint" not in tested and "username" not in tested
        saved, _ = check("b", owned_connection)
        check("b", "/api/connections/delegated-routed/creator-access",
              {"expectedRevision": saved["revision"]}, "DELETE")
        check("a", "/api/connection-status", actor=creator, status=403)
        check("a", owned_connection + "/test", probe, actor=creator, status=403)
        check("c", owned_connection + "/role-settings", role_settings, "PUT", actor=creator, status=403)
        report["checks"].append("Connection creators retain scoped configuration and cross-node login after creation grants are removed")
        check("c", "/api/connections/delegated-routed/metadata",
              {"name": "Rejected", "expectedRevision": renamed["metadataRevision"]}, "PUT", actor=creator, status=403)
        set_grant(scope_account, "CONNECTION_READ", "delegated-routed")
        directory, _ = check("c", "/api/connection-status?limit=1", actor=scoped)
        visible, = directory["connections"]
        assert visible["id"] == "delegated-routed" and not visible.get("canRename")
        assert not {"username", "credential", "endpoint"} & visible.keys() and directory.get("next") is None
        metadata = {"name": "Scoped metadata only", "expectedRevision": renamed["metadataRevision"]}
        check("a", owned_connection + "/metadata", metadata, "PUT", actor=scoped, status=403)
        set_grant(scope_account, "CONNECTION_CONTROL", "delegated-routed")
        current = check("a", "/api/connection-status", actor=scoped)[0]["connections"][0]
        metadata["expectedRevision"] = current["metadataRevision"]
        check("a", foreign, metadata, "PUT", actor=scoped, status=404)
        check("c", owned_connection + "/metadata", metadata, "PUT", actor=scoped)
        assert check("a", "/api/connection-status", actor=scoped)[0]["connections"][0]["name"] == metadata["name"]
        set_grant(scope_account, "GUIDE_READ")
        check("c", "/api/connection-status", actor=scoped, status=403)
        check("b", owned_connection + "/metadata", metadata, "PUT", actor=scoped, status=403)
        report["checks"].append("Independent connection read and metadata control keep scoped lists, fields and writes separate")
        node_operator = secrets.token_hex(24)
        account_mutation("", {"id": "node-operator", "role": "MEMBER", "enabled": True, "token": node_operator},
                         method="POST", status=201)
        account_mutation("/node-operator/grants", {"grants": [
            {"permission": "NODE_RUNTIME_MANAGE", "scope": "SELECTED", "resourceIds": ["b"]}
        ]})
        node_view = check("a", "/api/nodes", actor=node_operator)[0]["nodes"]
        assert [row["id"] for row in node_view if row.get("runtimeSettings")] == ["b"]
        node_route = "/api/nodes/b/settings"
        settings = wait_for(lambda: check("a", node_route, actor=node_operator)[0],
                            lambda value: value["active"], "Node runtime settings not observed")
        assert "browserEntry" not in settings and "deployment" not in settings and "credentials" not in settings
        check("a", "/api/nodes/c/settings", actor=node_operator, status=403)
        check("a", "/api/accounts", actor=node_operator, status=403)
        check("a", "/api/audit", actor=node_operator, status=403)
        check("a", "/api/oidc/settings", actor=node_operator, status=403)
        changed = settings["effective"] | {"workerHeapMiB": settings["effective"]["workerHeapMiB"] + 64}
        update = {"expectedRevision": settings["revision"], "settings": changed}
        check("c", node_route + "/validate", update | {"settings": changed | {"auditMaxEvents": 1000}},
              "POST", actor=node_operator, status=403)
        check("c", node_route + "/validate", update | {"settings": changed | {"browserEntry": {
            "publicOrigin": "https://fixture.example", "secureCookie": True}}}, "POST", actor=node_operator, status=403)
        assert check("c", node_route + "/validate", update, "POST", actor=node_operator)[0]["requiresRestart"]
        wait_for(lambda: request("a", node_route, update, "PUT", actor=node_operator,
                                 request_id="delegated_node_runtime"), lambda reply: reply[0] == 202,
                 "Delegated node runtime settings were not published")
        assert check("c", node_route, actor=node_operator)[0]["published"]["workerHeapMiB"] == changed["workerHeapMiB"]
        account_mutation("/node-operator/grants", {"grants": []})
        check("c", node_route, actor=node_operator, status=403)
        report["checks"].append("Scoped node runtime management permits publishing operational settings and denies origin, retention and unrelated APIs")
        archive_permission = {"permission": "CONNECTION_ARCHIVE", "scope": "SELECTED", "resourceIds": ["delegated-routed"]}
        account_mutation("/connection-creator/grants", {"grants": [archive_permission]})
        archived_target = "/api/connections/delegated-routed"
        directory, _ = check("a", "/api/connection-status", actor=creator)
        exposed = directory["connections"][0]
        assert exposed["id"] == "delegated-routed" and not exposed.get("canRename")
        archive_payload = {"expectedRevision": exposed["archiveRevision"]}
        check("a", "/api/connections/orders-routed/archive", archive_payload, actor=creator, status=404)
        archived, _ = check("a", archived_target + "/archive", archive_payload, actor=creator)
        assert archived["archivedAt"] and "endpoint" not in archived and "credential" not in archived
        check("c", archived_target + "/restore", archive_payload, actor=creator, status=409)
        restored, _ = check("c", archived_target + "/restore", {"expectedRevision": archived["archiveRevision"]}, actor=creator)
        assert "archivedAt" not in restored
        assert check("b", archived_target)[0]["revision"] == saved["revision"]
        account_mutation("/connection-creator/grants", {"grants": []})
        check("a", archived_target + "/archive", {"expectedRevision": restored["archiveRevision"]}, actor=creator, status=403)
        report["checks"].append("Delegated archive and restore remain scoped, reject stale tokens and preserve bound connection revisions")

        if args.verify_ratis_rollback:
            snapshot_directory = home / "ratis-checkpoint"
            checkpoint_accounts, _ = check("c", "/api/accounts")
            for node in list(processes):
                stop(node)
            for node in controllers:
                volume = home / ("ratis-" + node)
                for directory in ("data", "tasks"):
                    if (volume / directory).is_dir():
                        shutil.copytree(volume / directory, snapshot_directory / node / directory)
            for node in controllers:
                start(node)
            for node in controllers:
                ready(node)
            refresh_admin()
        applied, _ = check("c", "/api/accounts")
        assert applied["formatVersion"] == 2
        check("a", "/api/accounts/task-roles/retired-role", {"expectedRevision": applied["revision"],
              "taskIds": ["delegated-snapshot"], "permission": "READ", "members": []}, "PUT", status=404)
        report["checks"].append("Controllers serve the unified directory and reject retired role routes")
        assert check("a", "/api/accounts")[0]["roles"] == applied["roles"]
        assert check("b", "/api/accounts")[0]["roles"] == applied["roles"]
        assert check("a", base + "/write-owner")[0]["nodeId"] == "b"
        stop("b")
        start("b")
        ready("b")
        _, restarted, _ = wait_for(lambda: request("b", "/api/accounts"), lambda reply: reply[0] == 200,
                                   "Ratis directory unavailable after executor restart")
        assert restarted["formatVersion"] == 2 and restarted["revision"] == applied["revision"]
        _, receipt, _ = wait_for(lambda: request("a", intents + "/" + intent["id"], actor=writer),
                                 lambda reply: reply[0] == 200, "Workspace receipt unavailable after executor restart")
        assert receipt["state"] == "COMMITTED"
        report["checks"].append("Ratis preserves role data and independent write receipts across restart")

        wait_for(lambda: request("a", "/api/accounts"), lambda reply: reply[0] == 200,
                 "Ratis account directory did not become readable after the restart")
        role_delegate = secrets.token_hex(24)
        account_mutation("", {"id": "role-delegate", "role": "MEMBER", "enabled": True, "token": role_delegate,
                              "displayName": "原授权负责人"}, method="POST", status=201)
        read_grant = {"permission": "CONNECTION_READ", "scope": "SELECTED", "resourceIds": ["delegated-routed"]}
        account_mutation("/roles/approved-reader", {"name": "Approved reader", "grants": [read_grant], "members": []})
        account_mutation("/roles/protected-role", {"name": "Protected operator", "grants": [archive_permission],
                                                  "members": ["connection-creator"]})
        account_mutation("/role-delegate/grants", {"grants": [
            {"permission": "ACCOUNT_MEMBERSHIP_MANAGE", "scope": "SELECTED",
             "resourceIds": ["approved-reader", "protected-role"]}]})
        delegated, _ = check("a", "/api/accounts", actor=role_delegate)
        assert delegated["membershipsOnly"] and set(delegated["roles"]) == {"approved-reader"}
        assert not {"role-delegate", "routed-admin"} & {user["id"] for user in delegated["users"]}
        current = {"expectedRevision": delegated["revision"], "roleIds": ["approved-reader"]}
        check("c", "/api/accounts/role-delegate/memberships", current, "PUT", actor=role_delegate, status=403)
        check("b", "/api/accounts/connection-creator/memberships", current | {"roleIds": ["protected-role"]},
              "PUT", actor=role_delegate, status=404)
        changed, _ = check("b", "/api/accounts/connection-creator/memberships", current, "PUT", actor=role_delegate)
        assert changed["membershipsOnly"] and changed["roles"]["approved-reader"]["members"] == ["connection-creator"]
        refresh_admin()
        assert check("c", "/api/accounts")[0]["roles"]["protected-role"]["members"] == ["connection-creator"]
        check("c", "/api/accounts/connection-creator/token", current, actor=role_delegate, status=403)
        account_mutation("/role-delegate", {"displayName": "新授权负责人", "role": "MEMBER", "enabled": True})
        search = "/api/cluster/audit?" + urlencode({"order": "desc", "action": "ACCOUNT_MEMBERSHIPS_SAVE",
                                                   "actorName": "原授权负责人"})
        membership, = check("c", search)[0]["events"]
        assert membership["actorId"] == "role-delegate" and membership["actorDisplayName"] == "原授权负责人"
        assert membership["authorizationChange"]["roles"]["added"]["ids"] == ["approved-reader"]
        export = check("b", "/api/cluster/audit/export?" + urlencode({"after": membership["sequence"] - 1,
                       "through": membership["sequence"], "limit": 1}))[0]
        raw, = export["events"]
        assert raw["migrationAnchor"]["eventContext"]["actorNameAtEvent"] == "原授权负责人"
        assert raw["hash"] == export["throughHash"]
        report["checks"].append("Ratis historical actor names and membership summaries survive rename and export in the shared chain")
        report["checks"].append("Scoped membership operators assign read roles across controllers and cannot change privileged roles or themselves")

        provisioner = secrets.token_hex(24)
        account_mutation("", {"id": "task-provisioner", "role": "MEMBER", "enabled": True,
                              "token": provisioner, "nodeIds": ["b"]}, method="POST", status=201)
        source_credential = secrets.token_hex(24)
        target_credential = secrets.token_hex(24)
        sql(f"""
CREATE ROLE snapshot_reader LOGIN REPLICATION PASSWORD '{source_credential}';
GRANT USAGE ON SCHEMA business TO snapshot_reader;
GRANT SELECT ON TABLE business.stock TO snapshot_reader;
ALTER TABLE business.stock REPLICA IDENTITY FULL;
CREATE PUBLICATION delegated_snapshot_source FOR TABLE business.stock;
CREATE TABLE business.delivery_batch(id bigint PRIMARY KEY, note text);
CREATE TABLE business.billing_document(id bigint PRIMARY KEY, note text);
ALTER TABLE business.delivery_batch REPLICA IDENTITY FULL;
ALTER TABLE business.billing_document REPLICA IDENTITY FULL;
INSERT INTO business.delivery_batch VALUES (1, 'original delivery');
INSERT INTO business.billing_document VALUES (1, 'original bill');
GRANT SELECT ON business.delivery_batch, business.billing_document TO snapshot_reader;
CREATE PUBLICATION delegated_stream_source FOR TABLE business.delivery_batch, business.billing_document;
CREATE ROLE snapshot_writer LOGIN PASSWORD '{target_credential}';
CREATE DATABASE delegated_target OWNER snapshot_writer;
""")
        sql("""
CREATE SCHEMA delegated_copy AUTHORIZATION snapshot_writer;
CREATE TABLE delegated_copy.workspace_probe(id bigint PRIMARY KEY, note text);
ALTER TABLE delegated_copy.workspace_probe OWNER TO snapshot_writer;
INSERT INTO delegated_copy.workspace_probe VALUES (1, 'authorized destination schema');
CREATE SCHEMA delegated_stream_copy AUTHORIZATION snapshot_writer;
CREATE SCHEMA delegated_existing AUTHORIZATION snapshot_writer;
CREATE TABLE delegated_existing.delivery_batch(id bigint PRIMARY KEY, note text);
CREATE TABLE delegated_existing.billing_document(id bigint PRIMARY KEY, note text);
ALTER TABLE delegated_existing.delivery_batch OWNER TO snapshot_writer;
ALTER TABLE delegated_existing.billing_document OWNER TO snapshot_writer;
INSERT INTO delegated_existing.delivery_batch VALUES (1, 'original delivery');
INSERT INTO delegated_existing.billing_document VALUES (1, 'original bill');
CREATE SCHEMA delegated_mismatch AUTHORIZATION snapshot_writer;
CREATE TABLE delegated_mismatch.delivery_batch(id bigint PRIMARY KEY, note text);
CREATE TABLE delegated_mismatch.billing_document(id bigint PRIMARY KEY, note text);
ALTER TABLE delegated_mismatch.delivery_batch OWNER TO snapshot_writer;
ALTER TABLE delegated_mismatch.billing_document OWNER TO snapshot_writer;
INSERT INTO delegated_mismatch.delivery_batch VALUES (1, 'incorrect baseline');
INSERT INTO delegated_mismatch.billing_document VALUES (1, 'original bill');
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO snapshot_writer;
""", "delegated_target")
        pins = {}
        for name, role, database, user, credential in [
            ("task-snapshot-source", "SOURCE", "postgres", "snapshot_reader", source_credential),
            ("task-snapshot-target", "SINK", "delegated_target", "snapshot_writer", target_credential),
        ]:
            saved, _ = check("a", "/api/connections", {"id": name, "name": name, "product": "POSTGRESQL",
                "endpoint": f"jdbc:postgresql://localhost:{pg_port}/{database}", "username": user,
                "credential": credential, "roles": {role: {}}}, status=201)
            pins[role] = {"id": name, "revision": saved["revision"]}
        creation = {"id": "delegated-snapshot", "ownerNodeId": "b", "source": pins["SOURCE"], "target": pins["SINK"],
                    "sourceScope": "business", "targetScope": "delegated_copy", "table": "stock",
                    "sourcePublication": "delegated_snapshot_source"}
        path = "/api/tasks/delegated"
        options_path = "/api/task-connection-options"
        use_grant = {"permission": "CONNECTION_USE", "scope": "SELECTED",
                     "resourceIds": [pins["SOURCE"]["id"], pins["SINK"]["id"]]}
        create_grant = {"permission": "TASK_CREATE", "scope": "ALL", "resourceIds": []}
        account_mutation("/task-provisioner/grants", {"grants": [use_grant]})
        check("a", options_path, actor=provisioner, status=403)
        check("c", path, creation, actor=provisioner, status=403)
        account_mutation("/task-provisioner/grants", {"grants": [create_grant]})
        assert check("c", options_path, actor=provisioner)[0]["connections"] == []
        check("a", path, creation, actor=provisioner, status=403)
        account_mutation("/task-provisioner/grants", {"grants": [create_grant, use_grant]})
        assert check("a", "/api/session", actor=provisioner)[0]["delegatedTaskCluster"]
        options, _ = check("c", options_path, actor=provisioner)
        assert options["executors"] == [{"id": "b"}]
        source_choice = next(row for row in options["connections"] if row["id"] == pins["SOURCE"]["id"])
        assert source_choice["streamingTargets"]["POSTGRESQL"] == ["SNAPSHOT_AND_INCREMENTAL", "INCREMENTAL_ONLY"]
        without_publication = {key: value for key, value in creation.items() if key != "sourcePublication"}
        check("c", path, creation, actor=scoped, status=403)
        assert check("a", path, without_publication, actor=provisioner, status=409)[0]["code"] == "DELEGATED_TASK_PUBLICATION_REQUIRED"
        check("a", path, creation | {"ownerNodeId": "a"}, actor=provisioner, status=403)
        check("c", path, creation | {"target": {"id": "orders-routed", "revision": revision}},
              actor=provisioner, status=403)
        queued, _ = check("a", path, creation, actor=provisioner, status=202, request_id="dw_snapshot_placement")
        receipt_path = "/api/tasks/delegated-snapshot/control-commands/" + queued["requestId"]
        assert queued["ownerNodeId"] == "b" and queued["action"] == "DELEGATED_CREATE"
        replay, _ = check("c", path, creation, actor=provisioner, status=202, request_id=queued["requestId"])
        assert replay["requestId"] == queued["requestId"]
        check("a", path, creation | {"table": "other"}, actor=provisioner, status=409, request_id=queued["requestId"])
        assert request("c", receipt_path, actor=writer)[0] in (403, 404)
        def read_placement():
            status, payload, headers = request("c", receipt_path, actor=provisioner)
            placement.update(status=status, phase=payload.get("phase"), code=payload.get("code"))
            return status, payload, headers

        placement = {}
        try:
            _, complete, _ = wait_for(read_placement,
                                       lambda reply: reply[0] == 200 and reply[1]["phase"] not in ("QUEUED", "ACCEPTED"),
                                       "The delegated snapshot task was not placed")
        except AssertionError as failure:
            lines = (home / "ratis-b" / "application.log").read_text().splitlines()
            diagnostics = [lines[i:i + 9] for i, line in enumerate(lines) if "RATIS_TASK_COMMAND_" in line]
            raise AssertionError(str(failure), placement, diagnostics[-3:]) from failure
        assert complete["phase"] == "SUCCEEDED", complete
        report["checks"].append("Task creation independently requires a creation grant and both connection-use grants")
        assert [row["id"] for row in check("a", "/api/tasks", actor=provisioner)[0]["tasks"]] == ["delegated-snapshot"]
        task_path = "/api/tasks/delegated-snapshot"
        assert check("c", task_path, actor=provisioner)[0]["id"] == "delegated-snapshot"
        check("c", task_path + "/configuration", actor=provisioner, status=403)
        set_grant(scope_account, "TASK_READ", "delegated-snapshot")
        task, _ = check("c", task_path, actor=scoped)
        assert task["id"] == "delegated-snapshot"
        assert [row["id"] for row in check("a", "/api/cluster/tasks?limit=1", actor=scoped)[0]["tasks"]] == [task["id"]]
        check("c", task_path + "/actions", {"action": "START", "expectedRevision": task["revision"]}, actor=scoped, status=403)
        set_grant(scope_account, "GUIDE_READ")
        check("c", "/api/tasks", actor=scoped, status=403)
        report["checks"].append("An independent task-read grant sees only its remote task and cannot start it")
        set_grant(scope_account, "WORKSPACE_READ", pins["SINK"]["id"])
        target_query = "/api/connections/" + pins["SINK"]["id"]
        target_revision = pins["SINK"]["revision"]
        readable, _ = check("b", target_query + "/query-catalog?" + urlencode({"revision": target_revision}), actor=scoped)
        assert {"delegated_copy", "delegated_existing"} <= set(readable["schemas"])
        inferred, _ = check("b", target_query + "/query-catalog?" + urlencode({"revision": target_revision, "schema": "delegated_copy"}), actor=scoped)
        assert {(row["schema"], row["name"]) for row in inferred["relations"]} == {("delegated_copy", "workspace_probe")}
        row, _ = check("b", target_query + "/query", {"expectedRevision": target_revision, "queryId": str(uuid4()),
            "sql": "SELECT note FROM delegated_copy.workspace_probe WHERE id = ?", "parameters": [1], "limit": 10}, actor=scoped)
        assert row["rows"] == [["authorized destination schema"]]
        cross_read, _ = check("b", target_query + "/query", {"expectedRevision": target_revision, "queryId": str(uuid4()),
            "sql": "SELECT note FROM delegated_existing.billing_document", "parameters": [], "limit": 10}, actor=scoped)
        assert cross_read["rows"] == [["original bill"]]
        check("b", target_query + "/query", {"expectedRevision": target_revision, "queryId": str(uuid4()),
            "sql": "DELETE FROM delegated_existing.billing_document", "parameters": [], "limit": 10}, actor=scoped, status=403)
        set_grant(scope_account, "WORKSPACE_WRITE_SUBMIT", pins["SINK"]["id"])
        discovered, _ = check("b", target_query + "/query-catalog?" + urlencode({"revision": target_revision}), actor=scoped)
        assert {"delegated_copy", "delegated_existing"} <= set(discovered["schemas"])
        cross_schema, _ = check("b", target_query + "/query", {"expectedRevision": target_revision, "queryId": str(uuid4()),
            "sql": "SELECT note FROM delegated_existing.billing_document", "parameters": [], "limit": 10}, actor=scoped)
        assert cross_schema["rows"] == [["original bill"]]
        set_grant(scope_account, "GUIDE_READ")
        report["checks"].append("Read-only and submit grants discover readable schemas on the same connection revision and restricted queries cannot delete")
        print("PASS PostgreSQL connection-scoped reads and submitter schema discovery", flush=True)

        control_actor = secrets.token_hex(24)
        account_mutation("", {"id": "queued-operator", "role": "MEMBER", "enabled": True,
                              "token": control_actor, "nodeIds": ["b"]}, method="POST", status=201)
        grants = [{"permission": "TASK_CONTROL", "scope": "SELECTED", "resourceIds": ["delegated-snapshot"]}]
        account_mutation("/queued-operator/grants", {"grants": grants})

        def queue_stop(request_id):
            current, _ = check("a", task_path, actor=control_actor)
            stop("b")
            payload = {"action": "STOP", "expectedRevision": current["revision"]}
            status, ticket, _ = wait_for(lambda: request("a", task_path + "/actions", payload, actor=control_actor,
                                                        request_id=request_id),
                                         lambda reply: reply[0] != 503, "The remaining controllers did not accept task controls")
            assert status == 202, ticket
            assert ticket["phase"] == "QUEUED" and ticket["ownerNodeId"] == "b", ticket
            return payload

        def control_outcome(request_id):
            start("b")
            ready("b")
            receipt = task_path + "/control-commands/" + request_id
            _, result, _ = wait_for(lambda: request("a", receipt),
                                   lambda reply: reply[0] == 200 and reply[1]["phase"] not in ("QUEUED", "ACCEPTED"),
                                   "The queued task control did not reach a terminal receipt")
            return result

        original = queue_stop("dw_queued_control_kept")
        account_mutation("/roles/independent-guide", {"name": "Independent guide", "members": [],
                         "grants": [{"permission": "GUIDE_READ", "scope": "ALL", "resourceIds": []}]}, node="c")
        duplicate, _ = check("c", task_path + "/actions", original, actor=control_actor, status=202,
                             request_id="dw_queued_control_kept")
        assert duplicate["phase"] == "QUEUED"
        terminal = control_outcome("dw_queued_control_kept")
        assert terminal["phase"] == "SUCCEEDED", terminal
        replay, _ = check("c", task_path + "/actions", original, actor=control_actor, status=202,
                          request_id="dw_queued_control_kept")
        assert replay["phase"] == "SUCCEEDED"

        queue_stop("dw_queued_control_revoked")
        account_mutation("/queued-operator/grants", {"grants": []}, node="c")
        terminal = control_outcome("dw_queued_control_revoked")
        assert terminal["phase"] == "REJECTED" and terminal["code"] == "AUTHORIZATION_CHANGED", terminal
        report["checks"].append("Ratis preserves and replays a control queued on an offline owner after unrelated role edits, and rejects a separately revoked control before execution")

        stream_base = {key: value for key, value in creation.items() if key != "table"}
        stream_base |= {"tables": ["delivery_batch", "billing_document"], "sourcePublication": "delegated_stream_source"}
        first_xmin = sql("SELECT xmin::text FROM delegated_existing.delivery_batch WHERE id=1", "delegated_target")

        def wait_delegated_command(task_url, queued, action):
            receipt_url = task_url + "/control-commands/" + queued["requestId"]
            _, outcome, _ = wait_for(lambda: request("c", receipt_url, actor=provisioner),
                                     lambda reply: reply[0] == 200 and reply[1]["phase"] not in ("QUEUED", "ACCEPTED"),
                                     action + " did not complete on the assigned executor")
            assert outcome["phase"] == "SUCCEEDED", (action, outcome)
            return outcome

        def delegated_action(task_url, action):
            current, _ = check("c", task_url, actor=provisioner)
            queued, _ = check("a", task_url + "/actions", {"action": action, "expectedRevision": current["revision"]},
                              actor=provisioner, status=202)
            wait_delegated_command(task_url, queued, action)

        modes = [("delegated-stream", "delegated_stream_copy", "SNAPSHOT_AND_INCREMENTAL"),
                 ("delegated-changes", "delegated_existing", "INCREMENTAL_ONLY")]
        for name, schema, mode in modes:
            body = stream_base | {"id": name, "targetScope": schema, "syncMode": mode}
            receipt_id = "dw_place_" + name
            queued, _ = check("a", path, body, actor=provisioner, status=202, request_id=receipt_id)
            workflow = "/api/tasks/" + name
            wait_delegated_command(workflow, queued, mode)
            document, _ = check("b", workflow + "/configuration")
            assert document["config"]["sourceTables"]["business"] == stream_base["tables"]
            assert document["config"]["targets"][0]["syncMode"] == mode
            replay, _ = check("c", path, body, actor=provisioner, status=202, request_id=receipt_id)
            assert replay["requestId"] == queued["requestId"]
            check("a", path, body | {"tables": ["billing_document"]}, actor=provisioner, status=409, request_id=receipt_id)
            delegated_action(workflow, "START")

        wait_for(lambda: sql("SELECT to_regclass('sync_meta.rm_sink_table') IS NOT NULL", "delegated_target"),
                 lambda value: value == "t", "Delegated CDC tasks did not initialize target receipts")
        try:
            wait_for(lambda: sql("SELECT count(*) FROM sync_meta.rm_sink_table WHERE pipeline_id IN "
                                 "('delegated-stream', 'delegated-changes') AND snapshot_state='COMPLETE'", "delegated_target"),
                     lambda value: value == "4", "Delegated CDC tasks did not finish both tables' snapshots or baseline checks")
        except AssertionError as failure:
            states = []
            for name, _, _ in modes:
                current, _ = check("b", "/api/tasks/" + name)
                status = current.get("status", {})
                states.append((name, current.get("problem"), status.get("error_code"),
                               [target.get("errorCode") for target in status.get("subscriptions", [])]))
            raise AssertionError(str(failure), states) from failure
        mismatch_url = "/api/tasks/delegated-mismatch"
        mismatch_body = stream_base | {"id": "delegated-mismatch", "targetScope": "delegated_mismatch",
                                       "syncMode": "INCREMENTAL_ONLY"}
        queued, _ = check("a", path, mismatch_body, actor=provisioner, status=202)
        wait_delegated_command(mismatch_url, queued, "mismatched baseline placement")
        delegated_action(mismatch_url, "START")
        wait_for(lambda: check("b", mismatch_url)[0].get("status", {}).get("subscriptions", []),
                 lambda targets: any(target.get("errorCode") == "TARGET_BASELINE_ROW_MISMATCH" for target in targets),
                 "Delegated changes-only task did not stop on a mismatched baseline")
        assert sql("SELECT note FROM delegated_mismatch.delivery_batch WHERE id=1", "delegated_target") == "incorrect baseline"
        assert sql("SELECT count(*) FROM sync_meta.rm_sink_table WHERE pipeline_id='delegated-mismatch'", "delegated_target") == "0"
        delegated_action(mismatch_url, "STOP")
        report["checks"].append("A mismatched delegated changes-only baseline stops delivery without modifying existing target rows")
        assert sql("SELECT xmin::text FROM delegated_existing.delivery_batch WHERE id=1", "delegated_target") == first_xmin
        assert sql("SELECT note FROM delegated_stream_copy.billing_document WHERE id=1", "delegated_target") == "original bill"
        sql("BEGIN; UPDATE business.delivery_batch SET note='streamed update' WHERE id=1; "
            "DELETE FROM business.billing_document WHERE id=1; "
            "INSERT INTO business.billing_document VALUES(2, 'streamed insert'); COMMIT;")
        for _, schema, _ in modes:
            wait_for(lambda: sql(f"SELECT note FROM {schema}.delivery_batch WHERE id=1", "delegated_target"),
                     lambda value: value == "streamed update", f"{schema} did not receive the streamed update")
            wait_for(lambda: sql(f"SELECT string_agg(id::text || ':' || note, ',' ORDER BY id) FROM {schema}.billing_document",
                                 "delegated_target"),
                     lambda value: value == "2:streamed insert", f"{schema} did not receive the streamed insert and delete")
        report["checks"].append("Delegated tasks copy multiple tables or verify unchanged existing rows before applying the same PostgreSQL CDC transaction")

        stream_url = "/api/tasks/delegated-stream"
        slot_prefix = "rm_capture_" + hashlib.sha256(b"delegated-stream").hexdigest()[:16]
        slot_filter = " WHERE starts_with(slot_name, '" + slot_prefix + "')"
        slot = sql("SELECT slot_name FROM pg_replication_slots" + slot_filter)
        assert slot
        delegated_action(stream_url, "STOP")
        wait_for(lambda: sql("SELECT active FROM pg_replication_slots" + slot_filter),
                 lambda value: value == "f", "The delegated CDC slot did not become idle")
        sql("INSERT INTO business.delivery_batch VALUES(2, 'while worker stopped')")
        delegated_action(stream_url, "START")
        # A Worker stopped while releasing its journal can leave a 30-second lease to expire.
        deadline = time.monotonic() + 65
        while time.monotonic() < deadline:
            if sql("SELECT note FROM delegated_stream_copy.delivery_batch WHERE id=2", "delegated_target") == "while worker stopped":
                break
            time.sleep(0.4)
        else:
            current, _ = check("b", stream_url)
            status = current.get("status", {})
            log = home / "ratis-b" / "data" / "logs" / "delegated-stream.log"
            contexts = [json.loads(line.split(" ", 1)[1]) for line in log.read_text().splitlines()
                        if line.startswith("RIVOMESH_FAILURE_CONTEXT ")]
            slot_state = sql("SELECT active, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots" + slot_filter)
            raise AssertionError("The delegated task did not resume from its durable position",
                                 current.get("desired"), current.get("workerState"), current.get("problem"),
                                 {key: status.get(key) for key in ("error_code", "worker_error_code", "capture_lsn", "epoch")},
                                 [target.get("errorCode") for target in status.get("subscriptions", [])],
                                 slot_state, [(context.get("phase"), context.get("code")) for context in contexts[-5:]])
        assert sql("SELECT slot_name FROM pg_replication_slots" + slot_filter) == slot
        report["checks"].append("A delegated CDC Worker restart resumes the original PostgreSQL slot and replays changes made while stopped")

        account_mutation("/task-provisioner/grants", {"grants": []})
        assert check("a", task_path, actor=provisioner)[0]["id"] == "delegated-snapshot"
        task, _ = check("a", task_path)
        assert task["creatorAccessActive"]
        tuning_path = task_path + "/tuning"
        tune = {"expectedRevision": task["revision"], "tuning": {"chunkSize": 25, "pollIntervalMillis": 250}}
        check("c", tuning_path, tune, "PUT", actor=writer, status=403)
        tuned, _ = check("a", tuning_path, tune, "PUT", actor=provisioner, status=202)
        tuning_receipt = task_path + "/control-commands/" + tuned["requestId"]
        _, outcome, _ = wait_for(lambda: request("c", tuning_receipt, actor=provisioner),
                                 lambda reply: reply[0] == 200 and reply[1]["phase"] not in ("QUEUED", "ACCEPTED"),
                                 "Task tuning receipt did not finish")
        assert outcome["phase"] == "SUCCEEDED", outcome
        task, _ = check("a", task_path)
        assert task["tuning"]["chunkSize"] == 25 and task["tuning"]["pollIntervalMillis"] == 250
        report["checks"].append("The task creator updates approved runtime fields on the owner through a different ingress")
        started, _ = check("a", task_path + "/actions", {"action": "START", "expectedRevision": task["revision"]},
                           actor=provisioner, status=202)
        try:
            wait_for(lambda: sql("SELECT to_regclass('delegated_copy.stock') IS NOT NULL;", "delegated_target"),
                     lambda value: value == "t", "Delegated snapshot worker did not create the target table")
            wait_for(lambda: sql("SELECT note FROM delegated_copy.stock WHERE id=1;", "delegated_target"),
                     lambda value: value == "cluster-written", "Delegated snapshot worker did not copy the row")
        except AssertionError as failure:
            worker, _ = check("b", task_path)
            _, receipt, _ = request("b", task_path + "/control-commands/" + started["requestId"])
            log = home / "ratis-b" / "data" / "logs" / "delegated-snapshot.log"
            events = []
            if log.is_file():
                for line in log.read_text().splitlines():
                    if line.startswith("RIVOMESH_FAILURE_CONTEXT "):
                        context = json.loads(line.split(" ", 1)[1])
                        events.append((context.get("phase"), context.get("code"),
                                       [(cause.get("sqlState"), cause.get("vendorCode")) for cause in context["causes"]]))
            raise AssertionError(str(failure), worker.get("problem"), receipt.get("phase"),
                                 receipt.get("code"), events[-4:]) from failure
        timeline, _ = check("a", task_path + "/diagnostics", actor=provisioner)
        assert timeline["ownerNodeId"] == "b" and len(timeline["events"]) > 0
        assert not {"failureContexts", "sourceEndpoints", "sourceConnectionFailures"} & timeline.keys()
        check("a", task_path + "/diagnostic-bundle", actor=provisioner, status=403)
        check("a", task_path + "/diagnostics", {"days": 7}, actor=provisioner, status=403)
        check("c", task_path + "/creator-access", {"expectedRevision": task["creatorAccessRevision"]}, "DELETE")
        assert request("a", task_path, actor=provisioner)[0] in (403, 404)
        assert request("a", task_path + "/diagnostics", actor=provisioner)[0] in (403, 404)
        report["checks"].append("Scoped task diagnostics route to the current owner and exclude technical details and cleanup")
        assert check("b", task_path)[0]["id"] == "delegated-snapshot"
        for name, _, _ in modes:
            workflow = "/api/tasks/" + name
            assert check("a", workflow, actor=provisioner)[0]["id"] == name
            details, _ = check("b", workflow)
            check("a", workflow + "/creator-access", {"expectedRevision": details["creatorAccessRevision"]}, "DELETE")
            assert request("c", workflow, actor=provisioner)[0] in (403, 404)
        sql("INSERT INTO business.billing_document VALUES(3, 'after creator revocation')")
        wait_for(lambda: sql("SELECT note FROM delegated_stream_copy.billing_document WHERE id=3", "delegated_target"),
                 lambda value: value == "after creator revocation", "Revoking creator access stopped the delegated CDC task")
        report["checks"].append("Ratis delegated snapshot placement, receipt replay, worker copy and creator revocation across ingress nodes")

        policy_actor = create_account("session-policy-manager", [])
        account_mutation("/session-policy-manager/grants", {"grants": [
            {"permission": "SESSION_POLICY_MANAGE", "scope": "ALL", "resourceIds": []}]})
        for forbidden in ("/api/accounts", "/api/oidc/settings", "/api/nodes"):
            check("c", forbidden, actor=policy_actor, status=403)
        policy_path = "/api/session/settings"
        policy, _ = check("c", policy_path, actor=policy_actor)
        change = {"expectedRevision": policy["revision"], "idleSeconds": 1800, "absoluteSeconds": 7200,
                  "rememberBrowser": False}
        updated, _ = check("a", policy_path, change, "PUT", actor=policy_actor)
        assert check("b", policy_path, actor=policy_actor)[0] == updated
        account_mutation("/session-policy-manager/grants", {"grants": []})
        check("c", policy_path, change, "PUT", actor=policy_actor, status=403)
        report["checks"].append("Session policy managers can update the replicated policy, with account and identity settings unavailable")

        revoker = create_account("session-revoker", [])
        account_mutation("/session-revoker/grants", {"grants": [
            {"permission": "SESSION_REVOKE_ALL", "scope": "ALL", "resourceIds": []}]})
        revocation = "/api/session/revocation"
        check("a", "/api/accounts", actor=revoker, status=403)
        check("b", "/api/session/settings", actor=revoker, status=403)
        plan, _ = check("a", revocation, actor=revoker)
        revoked, _ = check("b", revocation, {"expectedRevision": plan["revision"]}, actor=revoker)
        assert revoked["status"] == "REVOKED" and "users" not in revoked
        check("c", "/api/session", status=401)
        refresh_admin()
        account_mutation("/session-revoker/grants", {"grants": []})
        check("a", revocation, actor=revoker, status=403)
        report["checks"].append("A standalone revocation grant ends browser sessions across controllers without access to accounts or policy")

        rotator = create_account("credential-rotator", [])
        account_mutation("/credential-rotator/grants", {"grants": [{"permission": "CONNECTION_CREDENTIAL_ROTATE",
                          "scope": "SELECTED", "resourceIds": ["task-snapshot-target"]}]})
        directory, _ = check("c", "/api/connection-status", actor=rotator)
        entry, = directory["connections"]
        assert entry["id"] == "task-snapshot-target" and "endpoint" not in entry
        rotation = {"credential": secrets.token_hex(24), "expectedRevision": entry["credentialRevision"]}
        check("a", "/api/connections/task-snapshot-source/credentials", rotation, "PUT", actor=rotator, status=404)
        replacement = rotation["credential"]
        sql(f"ALTER ROLE snapshot_writer PASSWORD '{replacement}';")
        rotated, _ = check("a", "/api/connections/task-snapshot-target/credentials", rotation, "PUT", actor=rotator)
        assert rotated["credentialRevision"] != entry["credentialRevision"] and "credential" not in rotated
        assert check("b", "/api/connection-status", actor=rotator)[0]["connections"] == [rotated]
        probe, _ = check("b", "/api/connections/task-snapshot-target/test",
                         {"expectedRevision": rotated["credentialRevision"], "role": "SINK"})
        assert probe["lastTest"]["status"] == "REACHABLE", probe["lastTest"].get("code")
        check("b", "/api/connections/task-snapshot-target/credentials", rotation, "PUT", actor=rotator, status=409)
        account_mutation("/credential-rotator/grants", {"grants": []})
        check("c", "/api/connections/task-snapshot-target/credentials", rotation, "PUT", actor=rotator, status=403)
        report["checks"].append("Ratis publishes connection credential revisions across ingress nodes with scope, revision and revocation checks")

        maintainer = create_account("connection-maintainer", [], nodes=["a", "b"])
        target_id = "task-snapshot-target"
        connection_path = "/api/connections/" + target_id
        set_grant("connection-maintainer", "CONNECTION_CONFIGURE", target_id)
        directory, _ = check("a", "/api/connection-status", actor=maintainer)
        saved, = directory["connections"]
        assert saved["id"] == target_id
        check("a", connection_path + "/test", {"expectedRevision": saved["configurationRevision"],
              "role": "SINK", "executorNodeId": "b"}, actor=maintainer, status=403)
        patch = {"expectedRevision": saved["configurationRevision"], "role": "SINK",
                 "settings": {"businessSchema": "delegated_copy"}}
        check("a", connection_path + "/role-settings", patch | {"settings": {"endpoint": "jdbc:postgresql://localhost/other"}},
              "PUT", actor=maintainer, status=400)
        edited, _ = check("a", connection_path + "/role-settings", patch, "PUT", actor=maintainer)
        current_revision = edited["configurationRevision"]
        assert current_revision != saved["configurationRevision"] and "endpoint" not in edited
        set_grant("connection-maintainer", "CONNECTION_TEST", target_id)
        check("a", connection_path + "/role-settings", patch | {"expectedRevision": current_revision}, "PUT", actor=maintainer, status=403)
        directory, _ = check("a", "/api/connection-status", actor=maintainer)
        assert {node["id"] for node in directory["probeExecutors"]} == {"a", "b"}
        probe = {"expectedRevision": current_revision, "role": "SINK", "executorNodeId": "b"}
        check("a", connection_path + "/test", probe | {"executorNodeId": "c"}, actor=maintainer, status=403)
        check("a", "/api/connections/task-snapshot-source/test", probe, actor=maintainer, status=404)
        check("a", connection_path + "/test", probe | {"expectedRevision": saved["configurationRevision"]}, actor=maintainer, status=409)
        checked, _ = check("a", connection_path + "/test", probe, actor=maintainer)
        assert checked["lastTest"]["status"] == "REACHABLE" and checked["lastTest"]["nodeId"] == "b"
        assert "endpoint" not in checked and "username" not in checked and checked["lastTest"].get("serverVersion") is None
        visible, _ = check("b", "/api/connection-status", actor=maintainer)
        assert visible["connections"][0]["lastTest"] == checked["lastTest"]
        account_mutation("/connection-maintainer/grants", {"grants": []})
        check("a", connection_path + "/test", probe, actor=maintainer, status=403)
        check("a", connection_path + "/role-settings", patch, "PUT", actor=maintainer, status=403)
        report["checks"].append("Independent connection test and role settings grants enforce scope and redact cross-node login results")

        if args.verify_ratis_rollback:
            for node in list(processes):
                stop(node)
            for node in controllers:
                volume = home / ("ratis-" + node)
                for directory in ("data", "tasks"):
                    if (volume / directory).is_dir():
                        (volume / directory).rename(volume / ("post-checkpoint-" + directory))
                    backup = snapshot_directory / node / directory
                    if backup.is_dir():
                        shutil.copytree(backup, volume / directory)
            for node in controllers:
                start(node)
            for node in controllers:
                ready(node)
            refresh_admin()
            restored, _ = check("c", "/api/accounts")
            assert restored["formatVersion"] == checkpoint_accounts["formatVersion"] and restored["revision"] == checkpoint_accounts["revision"]
            assert restored["roles"] == checkpoint_accounts["roles"]
            _, existing, _ = wait_for(lambda: request("a", intents + "/" + intent["id"], actor=writer),
                                      lambda reply: reply[0] == 200, "Restored workspace write receipt is unavailable")
            assert existing["state"] == "COMMITTED"
            report["checks"].append("Ratis all-member restore returns the account directory, audit, and write ledger to a common checkpoint")
        report["checks"].append("Delegated connection creation, replay, metadata and creator revocation work across controllers")
        report["checks"].append("A disabled controller cannot reopen the local ledger for a pinned connection")
        report["checks"].append("Three-controller routing preserves connection and node scope, pinned ledger and local profile credentials")
        report["checks"].append("Cross-node submission replay, remote approval, executor restart, single commit, revocation and replicated audit")
    finally:
        for node in list(processes):
            stop(node)

def shared_role_restore(args, home, pg_port, root, sql, dump, report):
    ports = dict(a=reserve_port(), b=reserve_port())
    processes = {}
    token = secrets.token_hex(24)
    reader = secrets.token_hex(24)
    password = secrets.token_hex(24)
    sql(f"""
CREATE ROLE shared_governance LOGIN PASSWORD '{password}';
CREATE SCHEMA dw_access AUTHORIZATION shared_governance;
GRANT CREATE ON DATABASE postgres TO shared_governance;
""")
    opener = build_opener(ProxyHandler({}))

    def start(node, artifact=None):
        parent = home / ("shared-access-" + node)
        parent.mkdir(exist_ok=True)
        config = parent / "platform.json"
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": ports[node], "authToken": token,
            "dataDirectory": str(parent / "data"), "tasksDirectory": str(parent / "tasks"),
            "sessions": {"secureCookie": False},
            "cluster": {
                "id": "shared-access-restore-fixture", "nodeId": node, "namespace": "dw_access",
                "url": f"jdbc:postgresql://localhost:{pg_port}/postgres?sslmode=verify-full&sslrootcert={root}",
                "username": "shared_governance", "password": password,
                "sharedAccess": True, "heartbeatMillis": 200, "leaseMillis": 5000,
                **({"authorizationMigrationNodes": sorted(ports)} if not artifact else {}),
            },
        }))
        log = (parent / "application.log").open("a")
        with log:
            processes[node] = subprocess.Popen([args.java_home / "bin/java", "-Xmx192m", "-XX:ActiveProcessorCount=2",
                                                "-jar", (artifact or args.artifact).resolve(), "serve", config],
                                               stdout=log, stderr=log)

    def stop(node):
        process = processes.pop(node)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def exchange(node, path, body=None, method=None, actor=token, request_id=None):
        headers = {"Authorization": "Bearer " + actor} if isinstance(actor, str) else dict(actor)
        if body is not None:
            headers.update({"Content-Type": "application/json",
                            "X-Request-ID": request_id or "shared_" + secrets.token_hex(16)})
        req = Request(f"http://127.0.0.1:{ports[node]}" + path, headers=headers,
                      method=method, data=json.dumps(body).encode() if body is not None else None)
        try:
            reply = opener.open(req, timeout=12)
        except HTTPError as failure:
            reply = failure
        with reply:
            return reply.status, json.load(reply), reply.headers

    def request(node, path, body=None, method=None, actor=token, request_id=None):
        return exchange(node, path, body, method, actor, request_id)[:2]

    def check(node, path, body=None, method=None, actor=token, status=200, request_id=None):
        result, payload = request(node, path, body, method, actor, request_id)
        assert result == status, (node, path, result, status, payload.get("code"))
        return payload

    def ready(node):
        try:
            wait_for(lambda: request(node, "/readyz"), lambda reply: reply[0] == 200,
                     "Shared access controller unavailable")
        except AssertionError as error:
            log = home / ("shared-access-" + node) / "application.log"
            reasons = [line for line in log.read_text().splitlines()
                       if line.startswith(("Exception in thread", "Caused by:", "ERROR "))]
            raise AssertionError((str(error), node, reasons[-5:])) from error

    try:
        previous = args.session_baseline
        start("b", previous)
        ready("b")
        start("a")
        ready("a")
        ingress = "b" if args.session_baseline else "a"
        original = check(ingress, "/api/accounts")
        account = check(ingress, "/api/accounts", {"expectedRevision": original["revision"],
                        "id": "legacy-reader", "role": "MEMBER",
                        "enabled": True, "token": reader}, status=201)
        grants = [{"permission": "TASK_READ", "scope": "SELECTED", "resourceIds": ["orders"]}]
        before = check(ingress, "/api/accounts/roles/legacy-orders", {"expectedRevision": account["revision"],
                       "name": "legacy-orders", "grants": grants, "members": ["legacy-reader"]}, "PUT")
        if args.session_baseline:
            status, original, headers = exchange("b", "/api/session", {}, actor=reader)
            assert status == 200, original
            original_cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
            refresh_cookie = original_cookie | {"X-Rivomesh-Session-Refresh": "1"}
            status, mixed, headers = exchange("a", "/api/session", actor=refresh_cookie)
            assert status == 200 and mixed["csrfToken"] == original["csrfToken"] and headers.get("Set-Cookie") is None
            blocked = check("a", "/api/accounts/legacy-reader/grants", {"expectedRevision": before["revision"],
                             "grants": grants}, "PUT", status=409)
            assert blocked["code"] == "ACCOUNT_PERMISSION_ROLLOUT_BLOCKED", blocked
            assert check("b", "/api/accounts")["revision"] == before["revision"]
            stop("b")
            start("b")
            ready("b")
            status, renewed, headers = wait_for(
                lambda: exchange("a", "/api/session", actor=refresh_cookie),
                lambda reply: reply[0] == 200 and reply[2].get("Set-Cookie"),
                "Shared JDBC did not resume browser credential renewal after the controller upgrade")
            assert renewed["csrfToken"] != original["csrfToken"] and renewed["expiresAt"] == original["expiresAt"]
            check("b", "/api/session", actor=original_cookie, status=401)
            report["checks"].append("Shared JDBC preserves a real older browser session during rollout and renews it after the final controller upgrades")
        previous_scope = check("b", "/api/session", actor=reader)["taskScope"]
        backup = dump("dw_access")
        state = check("a", "/api/accounts")
        assert state["formatVersion"] == 2
        assert state["roles"]["legacy-orders"] == {"name": "legacy-orders", "grants": grants, "members": ["legacy-reader"]}
        assert check("b", "/api/session", actor=reader)["taskScope"] == previous_scope
        assert check("b", "/api/accounts")["revision"] == state["revision"]
        status, old, headers = exchange("a", "/api/session", {}, actor=reader)
        assert status == 200, old
        old_cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
        status, admin_session, headers = exchange("a", "/api/session", {})
        assert status == 200, admin_session
        admin_cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
        check("a", "/api/accounts/roles/legacy-orders", {"expectedRevision": state["revision"],
              "name": "legacy-orders", "grants": [], "members": ["legacy-reader"]}, "PUT")
        shared_events = check("b", "/api/audit?order=desc&action=ACCOUNT_ROLE_SAVE")["events"]
        role_event = next(event for event in shared_events if event.get("subjectId") == "legacy-orders")
        assert role_event["actorNameSource"] == "EVENT"
        assert role_event["authorizationChange"]["grantScopes"]["TASK_READ"]["after"]["scope"] == "NONE"
        raw, = check("a", "/api/audit/export?" + urlencode({"after": role_event["sequence"] - 1,
                     "through": role_event["sequence"], "limit": 1}))["events"]
        assert raw["migrationAnchor"]["eventContext"]["authorizationChange"] == role_event["authorizationChange"]
        report["checks"].append("PostgreSQL shared audit exports the committed role scope change")
        check("b", "/api/tasks", actor=old_cookie, status=409)
        status, renewed, headers = exchange("b", "/api/session", actor=old_cookie | {"X-Rivomesh-Session-Refresh": "1"})
        assert status == 200, renewed
        assert renewed["csrfToken"] != old["csrfToken"] and renewed["expiresAt"] == old["expiresAt"]
        check("a", "/api/session", actor=old_cookie, status=401)
        cookie = {"Cookie": headers["Set-Cookie"].split(";", 1)[0]}
        check("a", "/api/session", actor=cookie)
        check("a", "/api/tasks", actor=cookie, status=403)
        status, unaffected, headers = exchange("b", "/api/session", actor=admin_cookie | {"X-Rivomesh-Session-Refresh": "1"})
        assert status == 200 and unaffected["csrfToken"] == admin_session["csrfToken"] and headers.get("Set-Cookie") is None
        report["checks"].append("PostgreSQL shared sessions rotate a changed user's browser and CSRF credentials across two controllers without extending expiry")
        updated = check("a", "/api/accounts")
        rotated = secrets.token_hex(24)
        check("b", "/api/accounts/legacy-reader/token", {"expectedRevision": updated["revision"], "token": rotated})
        check("a", "/api/session", actor=cookie, status=401)
        unchanged = check("b", "/api/session", actor=admin_cookie)
        assert unchanged["csrfToken"] == admin_session["csrfToken"]
        status, _, new_headers = exchange("a", "/api/session", {}, actor=rotated)
        assert status == 200
        new_cookie = {"Cookie": new_headers["Set-Cookie"].split(";", 1)[0]}
        check("b", "/api/session", actor=new_cookie)
        updated = check("a", "/api/accounts")
        check("a", "/api/session/revocation", {"expectedRevision": updated["revision"]})
        check("b", "/api/session", actor=admin_cookie, status=401)
        check("b", "/api/session", actor=new_cookie, status=401)
        report["checks"].append("Shared JDBC persists an account-specific credential revision and separately revokes every browser session")
        for node in list(processes):
            stop(node)
        # Isolated database: restore the directory and its exact audit checkpoint together.
        # Revoke restored sessions before admitting clients to the restored control store.
        sql(backup + "\nDELETE FROM dw_access.rmc_session;")
        start("a", args.session_baseline)
        ready("a")
        rolled_back = check("a", "/api/accounts")
        assert rolled_back["revision"] == before["revision"]
        assert rolled_back["roles"] == before["roles"]
        assert check("a", "/api/session", actor=reader)["taskScope"] == previous_scope
        report["checks"].append("A coordinated PostgreSQL directory and audit restore preserves the original revision, role scope and audit checkpoint")
    finally:
        for node in list(processes):
            stop(node)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workspace-tls", choices=("deployment-ca", "connection-ca", "no-ca"),
                        default="deployment-ca", help="TLS configuration of the standalone write fixture")
    parser.add_argument("--verify-grid-ledger", action="store_true", help="Verify isolated mixed batches through the internal owner ledger")
    parser.add_argument("--verify-result-preview", action="store_true", help="Verify read-only result batch previews")
    parser.add_argument("--verify-ddl", action="store_true", help="Also check the separately configured nullable-column profile")
    parser.add_argument("--verify-ratis", action="store_true", help="Also verify writes routed through three controllers")
    parser.add_argument("--csv-provider", type=Path, help="Verify routed CSV preview with this plugin on two fixture nodes")
    parser.add_argument("--verify-ratis-rollback", action="store_true",
                        help="Restore the isolated three-node control volumes to their backup checkpoint")
    parser.add_argument("--verify-shared", action="store_true", help="Verify shared JDBC account restore on PostgreSQL")
    parser.add_argument("--chrome", type=Path, help="Verify the routed workspace in Chrome with --verify-ratis")
    parser.add_argument("--previous-grid-artifact", type=Path, help="Pre-grid Ratis voter for mixed-version checks")
    parser.add_argument("--previous-editor-artifact", type=Path,
                        help="Generate a historical approved editor DELETE and execute it with the candidate")
    parser.add_argument("--session-baseline", type=Path,
                        help="Verify rolling from a JAR with the current roles API and pre-renewal browser sessions")
    args = parser.parse_args()
    if args.previous_grid_artifact and not (args.verify_ratis and args.verify_grid_ledger and not args.csv_provider):
        parser.error("--previous-grid-artifact requires --verify-ratis --verify-grid-ledger without a CSV plugin")
    if args.session_baseline and not (args.verify_ratis or args.verify_shared):
        parser.error("--session-baseline requires --verify-ratis or --verify-shared")
    if args.csv_provider and not args.verify_ratis:
        parser.error("--csv-provider requires --verify-ratis with a single core artifact")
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
                        "-c", "wal_level=logical", "-c", "ssl=on", "-c", "ssl_key_file=" + str(key), "-c", "ssl_cert_file=" + str(certificate)]
            try:
                pg("pg_ctl", "start", "-D", data, "-w", "-l", home / "postgres.log", "-o", shlex.join(settings))
            except subprocess.CalledProcessError as failure:
                raise AssertionError((home / "postgres.log").read_text()) from failure
            try:
                def sql(statement, database="postgres"):
                    return pg("psql", "-h", socket_directory, "-p", str(port), "-U", "admin", "-d", database,
                              "-v", "ON_ERROR_STOP=1", "-Atq", body=statement)

                def dump(schema):
                    binary = args.psql.with_name("pg_dump") if args.psql else args.pg_bin / "pg_dump"
                    return subprocess.run([binary, "-h", socket_directory, "-p", str(port), "-U", "admin",
                                           "-d", "postgres", "--schema", schema, "--clean", "--if-exists",
                                           "--no-comments"],
                                          text=True, capture_output=True, check=True, timeout=30).stdout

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
                if args.verify_grid_ledger:
                    sql("CREATE DATABASE grid_other;")
                    sql("REVOKE CREATE,TEMP ON DATABASE grid_other FROM PUBLIC;")
                    sql("CREATE SCHEMA business; CREATE TABLE business.grid_test(id bigint PRIMARY KEY, note text); "
                        "INSERT INTO business.grid_test VALUES (1,'other');", "grid_other")
                    grid_secret = secrets.token_hex(24)
                    sql(f"""
CREATE TABLE business.grid_test(id bigint PRIMARY KEY, note text);
INSERT INTO business.grid_test VALUES (1,'before'), (2,'before');
CREATE ROLE grid_writer LOGIN PASSWORD '{grid_secret}';
GRANT USAGE ON SCHEMA business TO grid_writer;
GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_test TO grid_writer;
""")
                    sql("GRANT USAGE ON SCHEMA business TO grid_writer; "
                        "GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_test TO grid_writer;", "grid_other")
                    probe = Path(__file__).resolve().parent / "fixtures/workspace/BatchLedgerProbe.java"
                    artifact = str(args.artifact.resolve())
                    subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", artifact,
                                    "-d", home, probe, probe.with_name("CommitBoundaryProbe.java")], check=True, timeout=30)
                    subprocess.run([args.java_home / "bin/java", "-cp", os.pathsep.join([str(home), artifact]),
                                    "io.github.rivomesh.platform.BatchLedgerProbe", home / "grid", str(port), root],
                                   env=os.environ | {"RM_GRID_SECRET": grid_secret}, check=True, timeout=30)
                    assert sql("SELECT id,note FROM business.grid_test ORDER BY id;").splitlines() == ["1|concurrent","4|direct"]
                    assert sql("SELECT id,note FROM business.grid_test;", "grid_other") == "1|approved"
                    subprocess.run([args.java_home / "bin/java", "-cp", os.pathsep.join([str(home), artifact]),
                                    "io.github.rivomesh.CommitBoundaryProbe", str(port), root],
                                   env=os.environ | {"RM_GRID_SECRET": grid_secret}, check=True, timeout=30)
                    assert sql("SELECT id,note FROM business.grid_test WHERE id >= 8 ORDER BY id;").splitlines() == [
                        "8|once", "9|second"]
                    report["checks"].append("Commit acknowledged by PostgreSQL but lost to client returns unknown without replay")
                    tenant_grid(args, home / "tenant-grid", port, root, sql, report)
                    sql("DROP DATABASE grid_other;")
                    sql("DROP TABLE business.grid_test; REVOKE USAGE ON SCHEMA business FROM grid_writer; DROP ROLE grid_writer;")
                    report["checks"].append("Mixed ledger approval, direct execution, duplicate claims and stale-row rollback")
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
                if args.verify_ratis:
                    routed_writes(args, home, port, root, sql, report, password)
                if args.verify_shared:
                    shared_role_restore(args, home, port, root, sql, dump, report)
                report["status"] = "PASS"
            finally:
                pg("pg_ctl", "stop", "-D", data, "-m", "immediate", "-w")
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print("PASS PostgreSQL scoped workspace writes and approval transaction boundaries")


if __name__ == "__main__":
    main()
