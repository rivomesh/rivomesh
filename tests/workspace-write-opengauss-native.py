#!/usr/bin/env python3
"""Qualify the openGauss controlled DML provider against an isolated TLS-enabled database."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


fixtures = runpy.run_path(str(Path(__file__).with_name("connection-workspace-native.py")))
reserve_port = fixtures["reserve_port"]
trusted_tls = fixtures["trusted_tls"]
wait_for = fixtures["wait_for"]


def interrupted_commit(java, artifact, home, root, port, writer, gsql):
    marker, release = home / "before-commit", home / "commit-release"
    probe = home / "OpenGaussCommitProbe.java"
    probe.write_text("""
import io.github.rivomesh.OpenGaussWorkspaceWriteProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

class OpenGaussCommitProbe {
    public static void main(String[] args) throws Exception {
        var provider = new OpenGaussWorkspaceWriteProvider();
        var endpoint = new Endpoint("localhost", Integer.parseInt(args[0]), "controlled_write",
                "workspace_writer", System.getenv("RM_OG_FIXTURE_PASSWORD"), args[1], "verify-full",
                "rivomesh-opengauss-commit-fixture");
        var table = new Table("business", "stock", "id", Type.BIGINT,
                Map.of("note", Type.TEXT, "available", Type.BOOLEAN));
        var identity = provider.inspect(endpoint, table, false);
        var json = JsonNodeFactory.instance;
        var change = new Change(Operation.UPDATE, json.numberNode(2),
                Map.of("note", json.textNode("commit-unconfirmed")), Map.of("note", json.textNode("left")));
        var outcome = provider.execute(endpoint, table, identity, null, change, () -> {
            Files.createFile(Path.of(args[2]));
            var deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(6);
            while (!Files.isRegularFile(Path.of(args[3])) && System.nanoTime() < deadline) {
                java.util.concurrent.locks.LockSupport.parkNanos(25_000_000);
            }
            if (!Files.isRegularFile(Path.of(args[3]))) throw new java.io.IOException("Fixture did not release commit");
        });
        if (outcome.state() != State.OUTCOME_UNKNOWN || !"WORKSPACE_WRITE_OUTCOME_UNKNOWN".equals(outcome.code()))
            throw new AssertionError(outcome);
    }
}
""")
    process = subprocess.Popen([java, "--class-path", str(artifact.resolve()), str(probe), str(port), str(root),
                               str(marker), str(release)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                               env=os.environ | {"RM_OG_FIXTURE_PASSWORD": writer})
    try:
        def reached_commit():
            if process.poll() is not None:
                raise AssertionError(process.communicate()[1])
            return marker.exists()

        wait_for(reached_commit, bool, "provider did not reach commit")
        result = gsql("SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity "
                      "WHERE usename='workspace_writer' AND datname='controlled_write';")
        assert result.stdout.strip() == "t", result.stdout
        release.touch()
        _, error = process.communicate(timeout=15)
        assert process.returncode == 0, error
        assert gsql("SELECT note FROM business.stock WHERE id=2;").stdout.strip() == "left"
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="opengauss/opengauss-server:latest")
    parser.add_argument("--without-workspace-ca", action="store_true",
                        help="Require TLS at the connection without mounting a CA in RivoMesh")
    parser.add_argument("--chrome", type=Path, help="Exercise editor submission, approval and execution in Chrome")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.artifact.open("rb") as jar:
        evidence = {"status": "FAIL", "artifactSha256": hashlib.file_digest(jar, "sha256").hexdigest(), "checks": []}

    name = "rivomesh-workspace-opengauss-" + secrets.token_hex(4)
    owner, writer, source = ("Ri8!" + secrets.token_hex(12) for _ in range(3))
    proposer, approver = (secrets.token_hex(24) for _ in range(2))
    secret_values = (owner, writer, source, proposer, approver)
    env = os.environ | {"GS_PASSWORD": owner, "GS_DB": "compat_a", "GS_HOST_AUTH_METHOD": "sha256",
                        "OTHER_PG_CONF": "password_encryption_type = 2", "RM_OG_WRITER_PROPOSER": proposer,
                        "RM_OG_WRITER_APPROVER": approver}

    def accepted(label):
        evidence["checks"].append(label)
        print("PASS " + label, flush=True)

    def docker(*argv, body=None, check=True):
        return subprocess.run(["docker", *argv], input=body, text=True, capture_output=True, env=env,
                              timeout=60, check=check)

    def redacted(log):
        for value in secret_values:
            log = log.replace(value, "[fixture credential]")
        return log

    def gsql(statement, database="controlled_write", check=True):
        result = docker("exec", "-i", name, "su", "-", "omm", "-c",
                        f"gsql -X -q -A -t -v ON_ERROR_STOP=1 -d {database}", body=statement, check=False)
        if check:
            assert result.returncode == 0, redacted(result.stderr)
        return result

    def await_database():
        def ready():
            booted = docker("exec", name, "sh", "-c", 'test "$(cat /proc/1/comm)" = gaussdb', check=False)
            if booted.returncode != 0:
                return False
            result = gsql("SELECT version();", "compat_a", check=False)
            return result.stdout.strip() if result.returncode == 0 else False
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            version = ready()
            if version:
                return version
            time.sleep(0.5)
        raise AssertionError("isolated openGauss did not start")

    try:
        docker("run", "--pull", "never", "-d", "--name", name, "--memory", "2600m", "--shm-size", "512m",
               "-p", "127.0.0.1::5432", "-e", "GS_PASSWORD", "-e", "GS_DB", "-e", "GS_HOST_AUTH_METHOD",
               "-e", "OTHER_PG_CONF", args.image)
        evidence["databaseVersion"] = await_database()
        with tempfile.TemporaryDirectory(prefix="rvm-og-write-") as temporary:
            home = Path(temporary)
            root, key, certificate = trusted_tls(home)
            data_dir = docker("exec", name, "printenv", "PGDATA").stdout.strip()
            assert data_dir.startswith("/"), data_dir
            tls_key = home / "opengauss-server.key"
            subprocess.run(["openssl", "rsa", "-traditional", "-in", str(key), "-out", str(tls_key)],
                           capture_output=True, check=True, timeout=15)
            docker("cp", str(certificate), f"{name}:{data_dir}/server.crt")
            docker("cp", str(tls_key), f"{name}:{data_dir}/server.key")
            docker("cp", str(root), f"{name}:{data_dir}/root.crt")
            docker("exec", name, "sh", "-c", '''set -eu
                chown omm "$PGDATA/server.crt" "$PGDATA/server.key" "$PGDATA/root.crt"
                chmod 600 "$PGDATA/server.crt" "$PGDATA/server.key" "$PGDATA/root.crt"
                printf "\nssl = on\nssl_cert_file = 'server.crt'\nssl_key_file = 'server.key'\nssl_ca_file = 'root.crt'\n" >> "$PGDATA/postgresql.conf"
            ''')
            docker("restart", name)
            await_database()
            assert gsql("SHOW ssl;", "compat_a").stdout.strip() == "on"
            gsql("CREATE DATABASE controlled_write DBCOMPATIBILITY 'PG';", "compat_a")
            gsql(f"""
REVOKE CREATE,TEMP ON DATABASE controlled_write FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE USAGE ON SCHEMA dbe_pldeveloper FROM PUBLIC;
CREATE SCHEMA business;
CREATE TABLE business.stock(id bigint PRIMARY KEY, note text NOT NULL, available boolean)
WITH (orientation=row, storage_type=astore);
INSERT INTO business.stock VALUES (1, 'original', true);
CREATE ROLE workspace_writer LOGIN PASSWORD '{writer}';
CREATE ROLE source_login LOGIN PASSWORD '{source}';
GRANT USAGE ON SCHEMA business TO workspace_writer, source_login;
GRANT SELECT,INSERT,UPDATE ON business.stock TO workspace_writer;
GRANT SELECT ON business.stock TO source_login;
""")
            evidence["compatibility"] = gsql("SHOW sql_compatibility;").stdout.strip()
            source_port = docker("port", name, "5432/tcp").stdout.strip().splitlines()[0].rsplit(":", 1)[1]
            port = reserve_port()
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": port, "accessMode": "MANAGED",
                                          "authToken": "${RM_OG_WRITER_PROPOSER}", "dataDirectory": str(home / "state"),
                                          "tasksDirectory": str(home / "tasks"), "sessions": {"secureCookie": False},
                                          **({} if args.without_workspace_ca else {"postgresQueryCaFile": str(root)}),
                                          "users": [{"id": "reviewer", "role": "ADMIN", "token": "${RM_OG_WRITER_APPROVER}"}]}))
            opener = build_opener(ProxyHandler({}))

            def request(path, body=None, method=None, actor=proposer, expect=200, request_id=None):
                headers = {"Authorization": "Bearer " + actor} if actor else {}
                if body is not None:
                    headers |= {"X-Request-ID": request_id or "og_write_" + secrets.token_hex(12),
                                "Content-Type": "application/json"}
                call = Request(f"http://127.0.0.1:{port}" + path, method=method, headers=headers,
                               data=None if body is None else json.dumps(body).encode())
                try:
                    reply = opener.open(call, timeout=20)
                except HTTPError as failure:
                    reply = failure
                with reply:
                    raw = reply.read().decode()
                    assert not any(value in raw for value in secret_values)
                    result = json.loads(raw)
                    if isinstance(expect, tuple):
                        assert reply.status in expect, (path, reply.status, result)
                        return reply.status, result
                    assert reply.status == expect, (path, reply.status, result)
                    return result

            def boot():
                with (home / "runtime.log").open("a") as log:
                    process = subprocess.Popen([args.java, "-Xmx192m", "-jar", str(args.artifact.resolve()), "serve", config],
                                               stdout=log, stderr=log, env=env)
                try:
                    wait_for(lambda: request("/readyz", actor=None), bool, "RivoMesh did not start")
                    return process
                except BaseException:
                    stop(process)
                    raise

            def stop(process):
                if process.poll() is not None:
                    return
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

            def register(ident, database):
                transport = "?sslmode=require" if args.without_workspace_ca else ""
                return request("/api/connections", {"id": ident, "name": ident, "product": "OPENGAUSS",
                    "endpoint": f"jdbc:postgresql://localhost:{source_port}/{database}{transport}", "username": "source_login",
                    "credential": source, "roles": {"SOURCE": {}}}, expect=201)

            server = boot()
            try:
                gsql("CREATE TABLE business.reviewed_sql (slot integer, note text NOT NULL); "
                     "INSERT INTO business.reviewed_sql VALUES (1, 'old'), (2, 'old'); "
                     "GRANT SELECT, UPDATE ON business.reviewed_sql TO source_login;")
                shared = register("og-reviewed-sql", "controlled_write")
                gsql("CREATE TABLE business.direct_fixture (slot integer PRIMARY KEY, counter integer NOT NULL); "
                     "INSERT INTO business.direct_fixture VALUES (1, 0), (2, 0); "
                     "GRANT SELECT, UPDATE ON business.direct_fixture TO source_login;")
                direct_connection = register("og-direct-sql", "controlled_write")
                direct_check = runpy.run_path(str(Path(__file__).with_name("workspace-write-postgres-native.py")))["direct_workspace_writes"]

                def direct_request(path, body=None, actor=proposer, method=None, request_id=None):
                    return request(path, body, method=method, actor=actor, request_id=request_id,
                                   expect=(200, 201, 403, 409))

                direct_check(direct_request, lambda statement: gsql(statement).stdout.strip(),
                             direct_connection, "controlled_write", "og-reviewed-sql")
                accepted("Scoped openGauss SQL uses the saved login and records commit, replay, and constraint rollback")
                resource = "/api/v1/connections/og-reviewed-sql/write-intents"
                draft = "UPDATE business.reviewed_sql SET note='approved; text' WHERE slot IN (1, 2)"
                submitted = request(resource, {"expectedRevision": shared["revision"], "database": "controlled_write",
                                               "sql": draft}, expect=201)
                assert submitted["reviewedSql"]["sql"] == draft and submitted.get("profileRevision") is None
                assert gsql("SELECT count(*) FROM business.reviewed_sql WHERE note='old';").stdout.strip() == "2"
                approved = request(resource + "/" + submitted["id"],
                                   {"expectedVersion": submitted["version"], "action": "APPROVE"}, actor=approver)
                finished = request(resource + "/" + approved["id"],
                                   {"expectedVersion": approved["version"], "action": "EXECUTE"})
                receipt_events = request("/api/audit?" + urlencode({"request": submitted["id"], "type": "SQL_EXECUTION"}))
                receipt = next(event for event in receipt_events["events"] if event.get("code") == finished["code"])
                assert finished["state"] == "COMMITTED" and finished["affectedRows"] == 2, (finished, receipt.get("sql"))
                assert request("/api/audit/sql-details/" + receipt["id"])["statement"] == draft
                assert gsql("SELECT count(*) FROM business.reviewed_sql WHERE note='approved; text';").stdout.strip() == "2"
                bad_sql = "UPDATE business.reviewed_sql SET note=NULL WHERE slot=1"
                submitted = request(resource, {"expectedRevision": shared["revision"], "sql": bad_sql}, expect=201)
                approved = request(resource + "/" + submitted["id"],
                                   {"expectedVersion": submitted["version"], "action": "APPROVE"}, actor=approver)
                failed = request(resource + "/" + approved["id"],
                                 {"expectedVersion": approved["version"], "action": "EXECUTE"})
                assert failed["state"] == "ROLLED_BACK" and failed["failure"]["sqlState"] == "23502", failed["state"]
                assert gsql("SELECT count(*) FROM business.reviewed_sql WHERE note='approved; text';").stdout.strip() == "2"
                accepted("openGauss SQLSTATE identifies a NOT NULL violation and the saved receipt reports rollback")
                gsql("DROP TABLE business.reviewed_sql;")
                accepted("Review and execute the original SQL on two rows without a writer profile or primary key")

                connection = register("og-write", "controlled_write")
                assert connection["workspaceWrites"] and connection["workspaceDdlWrites"] is False
                api = "/api/v1/connections/og-write"
                table = {"schema": "business", "table": "stock", "key": "id", "keyType": "BIGINT",
                         "fields": {"note": "TEXT", "available": "BOOLEAN"}}
                profile_input = {"expectedRevision": connection["revision"], "expectedProfileRevision": None,
                                 "login": "workspace_writer", "credential": writer, "table": table, "maxRows": 4}
                gsql("CREATE TABLE business.unapproved(id bigint PRIMARY KEY); "
                     "GRANT UPDATE ON business.unapproved TO workspace_writer;")
                assert request(api + "/write-profile", profile_input, "PUT", expect=409
                               )["code"] == "WORKSPACE_WRITE_PROFILE_REJECTED"
                gsql("DROP TABLE business.unapproved;")
                profile = request(api + "/write-profile", profile_input, "PUT")
                assert profile["active"] and profile["maxRows"] == 4 and not profile["canPreviewFilter"]
                assert request(api + "/write-ddl-profile?" + urlencode({"revision": connection["revision"]}), expect=409
                               )["code"] == "WORKSPACE_WRITE_DDL_UNAVAILABLE"
                wrong_db = register("og-compat-a", "compat_a")
                assert request("/api/v1/connections/og-compat-a/write-profile",
                               profile_input | {"expectedRevision": wrong_db["revision"]}, "PUT", expect=409
                               )["code"] == "WORKSPACE_WRITE_SERVER_PROFILE_UNSUPPORTED"
                accepted("Product discovery, TLS writer admission, PostgreSQL compatibility and DDL capability")

                if args.chrome:
                    member = secrets.token_hex(24)
                    accounts = request("/api/accounts")
                    added = request("/api/accounts", {"expectedRevision": accounts["revision"], "id": "browser-writer",
                                    "role": "MEMBER", "token": member, "enabled": True}, expect=201)
                    request("/api/accounts/browser-writer/grants", {"expectedRevision": added["revision"], "grants": [
                        {"permission": "WORKSPACE_WRITE_SUBMIT", "scope": "SELECTED", "resourceIds": ["og-write"]}
                    ]}, "PUT")
                    browser = Path(__file__).parent / "ui/browser-controlled-sql.mjs"
                    browser_direct = secrets.token_hex(24)
                    added = request("/api/accounts", {"expectedRevision": request("/api/accounts")["revision"],
                                    "id": "browser-direct", "role": "MEMBER", "token": browser_direct, "enabled": True}, expect=201)
                    request("/api/accounts/browser-direct/grants", {"expectedRevision": added["revision"], "grants": [
                        {"permission": permission, "scope": "SELECTED", "resourceIds": ["og-direct-sql"]}
                        for permission in ("WORKSPACE_WRITE_SUBMIT", "WORKSPACE_WRITE_DIRECT")
                    ]}, "PUT")
                    gsql("GRANT INSERT ON business.stock TO source_login;")
                    try:
                        subprocess.run(["node", browser], input=json.dumps({"origin": f"http://127.0.0.1:{port}",
                                       "chrome": str(args.chrome), "proposer": member, "approver": approver, "direct": browser_direct}),
                                       text=True, check=True, timeout=75)
                    finally:
                        gsql("REVOKE INSERT ON business.stock FROM source_login;")
                    assert gsql("SELECT note FROM business.stock WHERE id=88;").stdout.strip() == "chrome-approved"
                    accepted("Chrome queries with inherited access, keeps editor focus and commits the approved request as its original proposer")
                    assert gsql("SELECT sum(counter) FROM business.direct_fixture;").stdout.strip() == "4"
                    accepted("Chrome offers direct execution and approval side by side, then shows the direct execution receipt")

                intents = api + "/write-intents"
                revisions = {"expectedRevision": connection["revision"], "expectedProfileRevision": profile["profileRevision"]}

                def submit(operation, rows):
                    return request(intents, revisions | {"operation": operation, "rows": rows}, expect=201)

                def decide(intent, action, actor=proposer, expect=200):
                    return request(intents + "/" + intent["id"], {"action": action, "expectedVersion": intent["version"]},
                                   actor=actor, expect=expect)

                def reviewed(operation, rows):
                    return decide(submit(operation, rows), "APPROVE", approver)

                def change(key, new, old):
                    return {"key": key, "values": {"note": new}, "expected": {"note": old}}

                pending = submit("UPDATE", [change(1, "after-restart", "original")])
                decide(pending, "APPROVE", expect=409)
                approved = decide(pending, "APPROVE", approver)
                decide(approved, "EXECUTE", approver, expect=409)
                assert gsql("SELECT note FROM business.stock WHERE id=1;").stdout.strip() == "original"
                stop(server)
                server = boot()
                assert decide(approved, "EXECUTE")["state"] == "COMMITTED"
                decide(approved, "EXECUTE", expect=409)
                assert gsql("SELECT note FROM business.stock WHERE id=1;").stdout.strip() == "after-restart"
                accepted("Distinct approval and durable intent across controller restart")

                batch = reviewed("INSERT", [
                    {"key": 2, "values": {"note": "left", "available": None}, "expected": {}},
                    {"key": 9223372036854775807, "values": {"note": "right", "available": True}, "expected": {}},
                ])
                with ThreadPoolExecutor(max_workers=2) as clients:
                    def concurrent_execute():
                        return decide(batch, "EXECUTE", expect=(200, 409))
                    result = [future.result(timeout=25) for future in
                              [clients.submit(concurrent_execute), clients.submit(concurrent_execute)]]
                assert sorted(status for status, _ in result) == [200, 409], result
                assert next(item for status, item in result if status == 200)["state"] == "COMMITTED"
                assert gsql("SELECT count(*) FROM business.stock WHERE id IN (2,9223372036854775807);").stdout.strip() == "2"
                valid = reviewed("UPDATE", [
                    {"key": 2, "values": {"available": True}, "expected": {"available": None}},
                    change(9223372036854775807, "", "right"),
                ])
                assert decide(valid, "EXECUTE")["state"] == "COMMITTED"
                assert gsql("SELECT note IS NULL, length(note) FROM business.stock WHERE id=9223372036854775807;"
                            ).stdout.strip() == "f|0"
                stale = reviewed("UPDATE", [change(2, "never-commit", "left"),
                                             change(9223372036854775807, "also-never", "stale")])
                result = decide(stale, "EXECUTE")
                assert result["state"] == "ROLLED_BACK" and result["code"] == "WORKSPACE_WRITE_ROW_CHANGED"
                assert gsql("SELECT note FROM business.stock WHERE id=2;").stdout.strip() == "left"
                accepted("Atomic batched INSERT/UPDATE, NULL and bigint binding, concurrent execution fencing and rollback")

                locked = reviewed("UPDATE", [change(2, "blocked-by-lock", "left")])
                with ThreadPoolExecutor(max_workers=1) as holder:
                    locking = holder.submit(gsql, "BEGIN; LOCK TABLE ONLY business.stock IN ACCESS EXCLUSIVE MODE; "
                                            "SELECT pg_catalog.pg_sleep(7); ROLLBACK;")
                    wait_for(lambda: gsql("SELECT count(*) FROM pg_catalog.pg_locks WHERE relation = "
                        "'business.stock'::pg_catalog.regclass AND mode = 'AccessExclusiveLock' AND granted;").stdout.strip(),
                        lambda count: count == "1", "isolated lock not acquired")
                    result = decide(locked, "EXECUTE")
                    assert result["state"] == "ROLLED_BACK" and result["code"] == "WORKSPACE_WRITE_TIMEOUT", result
                    locking.result(timeout=12)
                interrupted_commit(args.java, args.artifact, home, root, source_port, writer, gsql)
                accepted("Database lock fails promptly and a disconnect at commit produces an explicit unknown outcome")

                denied = reviewed("UPDATE", [change(2, "denied", "left")])
                gsql("REVOKE UPDATE ON business.stock FROM workspace_writer;")
                assert decide(denied, "EXECUTE")["state"] == "ROLLED_BACK"
                gsql("GRANT UPDATE ON business.stock TO workspace_writer;")
                editor_preview = api + "/write-editor-preview"
                delete_rows = [
                    {"key": 2, "values": {}, "expected": {"note": "left", "available": True}},
                    {"key": 9223372036854775807, "values": {}, "expected": {"note": "", "available": True}},
                ]
                exact_sql = ("-- editor revision\nDELETE FROM business.stock WHERE "
                             "(id=2 AND note='left' AND available=TRUE) OR "
                             "(id=9223372036854775807 AND note='' AND available=TRUE);")
                assert request(editor_preview, revisions | {"operation": "DELETE", "rows": delete_rows, "sql": exact_sql},
                               expect=409)["code"] == "WORKSPACE_WRITE_DELETE_UNAVAILABLE"
                allow_delete = profile_input | {"expectedProfileRevision": profile["profileRevision"], "allowDelete": True}
                assert request(api + "/write-profile", allow_delete, "PUT", expect=409
                               )["code"] == "WORKSPACE_WRITE_PROFILE_REJECTED"
                gsql("GRANT DELETE ON business.stock TO workspace_writer;")
                delete_profile = request(api + "/write-profile", allow_delete, "PUT")
                assert delete_profile["allowDelete"] and delete_profile["supportsDelete"]
                delete_revision = revisions | {"expectedProfileRevision": delete_profile["profileRevision"]}

                def preview_delete(rows, text=exact_sql, actor=proposer, expect=200):
                    return request(editor_preview, delete_revision | {"operation": "DELETE", "rows": rows, "sql": text},
                                   actor=actor, expect=expect)

                assert request(intents, delete_revision | {"operation": "DELETE", "rows": delete_rows},
                               expect=409)["code"] == "WORKSPACE_WRITE_EDITOR_PREVIEW_REQUIRED"
                preview_delete([{"key": 2, "values": {}, "expected": {"note": "left"}}], expect=400)
                preview_delete([{"key": index, "values": {}, "expected": {"note": "", "available": True}}
                                for index in range(5)], expect=400)

                def propose_delete(preview, actor=proposer, expect=201, request_id=None):
                    return request(intents, delete_revision | {"editorPreviewToken": preview["token"]}, actor=actor,
                                   expect=expect, request_id=request_id)

                preview = preview_delete(delete_rows)
                assert preview["table"] == "business.stock" and preview["operation"] == "DELETE"
                assert [row["key"] for row in preview["rows"]] == ["2", "9223372036854775807"]
                propose_delete(preview, actor=approver, expect=409)
                assert gsql("SELECT count(*) FROM business.stock WHERE id IN (2,9223372036854775807);").stdout.strip() == "2"
                deletion = propose_delete(preview, request_id="fixture_editor_delete")
                assert "editor revision" not in json.dumps(deletion)
                assert propose_delete(preview_delete(delete_rows), request_id="fixture_editor_delete")["id"] == deletion["id"]
                assert propose_delete(preview_delete(delete_rows, text=exact_sql + " -- different"),
                                      expect=409, request_id="fixture_editor_delete")["code"] == "REQUEST_ID_REUSED"
                submitted_events = request("/api/audit?" + urlencode({"request": deletion["id"], "type": "WORKSPACE_CHANGE"}))
                submit_event = next(row for row in submitted_events["events"] if row.get("code") == "WORKSPACE_WRITE_PROPOSED")
                assert "editor revision" not in json.dumps(submitted_events)
                assert request("/api/audit/sql-details/" + submit_event["id"])["statement"] == exact_sql
                assert not request("/api/audit?" + urlencode({"request": deletion["id"], "type": "SQL_EXECUTION"}))["events"]
                approved_delete = decide(deletion, "APPROVE", approver)
                gsql("UPDATE business.stock SET note='changed' WHERE id=9223372036854775807;")
                rolled_back = decide(approved_delete, "EXECUTE")
                assert rolled_back["state"] == "ROLLED_BACK" and rolled_back["code"] == "WORKSPACE_WRITE_ROW_CHANGED", rolled_back
                assert gsql("SELECT note FROM business.stock WHERE id=2;").stdout.strip() == "left"
                gsql("UPDATE business.stock SET note='' WHERE id=9223372036854775807;")
                approved_delete = decide(propose_delete(preview_delete(delete_rows)), "APPROVE", approver)
                assert decide(approved_delete, "EXECUTE")["state"] == "COMMITTED"
                assert gsql("SELECT count(*) FROM business.stock WHERE id IN (2,9223372036854775807);").stdout.strip() == "0"
                gsql("INSERT INTO business.stock VALUES (2, 'left', true); REVOKE DELETE ON business.stock FROM workspace_writer;")
                profile = request(api + "/write-profile", profile_input | {
                    "expectedProfileRevision": delete_profile["profileRevision"]}, "PUT")
                revisions = revisions | {"expectedProfileRevision": profile["profileRevision"]}
                accepted("Opt-in DELETE preview and scoped approval, original SQL audit, request replay and atomic stale-row rollback")

                state = request("/api/accounts")
                pending = reviewed("UPDATE", [change(2, "denied-approval", "left")])
                request("/api/accounts/reviewer", {"expectedRevision": state["revision"], "role": "ADMIN", "enabled": False},
                        "PUT")
                decide(pending, "EXECUTE", expect=(403, 409))
                assert gsql("SELECT note FROM business.stock WHERE id=2;").stdout.strip() == "left"
                events = request("/api/audit?" + urlencode({"order": "desc", "type": "SQL_EXECUTION", "request": stale["id"]}))
                finished = next(row for row in events["events"] if row["kind"] == "WORKSPACE_WRITE_FINISHED")
                detail = request("/api/audit/sql-details/" + finished["id"])
                assert finished["sql"]["affectedRows"] == 0 and len(detail["batchStatements"]) == 2
                assert detail["batchStatements"][0]["affectedRows"] == 1
                assert detail["batchStatements"][1]["affectedRows"] == 0
                accepted("DB and approval revocation prevent writes and audit preserves database statement evidence")
            except BaseException:
                print(redacted((home / "runtime.log").read_text()[-3000:]), flush=True)
                raise
            finally:
                stop(server)
            evidence["status"] = "PASS"
    except BaseException:
        log = docker("logs", "--tail", "35", name, check=False)
        print(redacted(log.stderr + log.stdout), flush=True)
        raise
    finally:
        docker("rm", "-f", "-v", name, check=False)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
