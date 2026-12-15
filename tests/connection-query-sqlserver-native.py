#!/usr/bin/env python3
"""Validate a SQL Server 2025 reporting login with and without a TLS trust store."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import runpy
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

fixture = runpy.run_path(str(Path(__file__).with_name("connection-workspace-native.py")))
trusted_tls = fixture["trusted_tls"]


PROBE = r"""
package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public final class SqlServerBoundedQueryProbe {
    private static final String READ = "SELECT id, title, secret, active FROM reporting.orders WHERE id = ? AND active = ?";
    private static final String QUERY = "SELECT id FROM reporting.orders";
    private static final ConnectionQuery.Scope SCOPE = new ConnectionQuery.Scope("test", PlatformConfig.Role.ADMIN,
            "reports", "revision1", "native", null);

    public static void main(String[] args) throws Exception {
        var table = new BoundedSelect.Table("reporting", "orders");
        var columns = Map.of("id", column(BoundedSelect.Type.BIGINT, false), "title", column(BoundedSelect.Type.TEXT, false),
                "secret", column(BoundedSelect.Type.TEXT, true), "active", column(BoundedSelect.Type.BOOLEAN, false),
                "derived", column(BoundedSelect.Type.INTEGER, false), "amount", column(BoundedSelect.Type.INTEGER, false));
        var views = new BoundedSelect.Table("reporting", "order_view");
        var provider = NativeQueryProfile.provider("SQLSERVER");
        var endpoint = new RestrictedJdbcQueryProvider.Endpoint(args[0], Integer.parseInt(args[1]), "query_fixture",
                "query_reader", System.getenv("RM_SQL_QUERY_PASSWORD"), null, "false", "rivomesh-connection-query");
        var transport = new RestrictedJdbcQueryProvider.Transport(args[2].isEmpty() ? null : args[2],
                System.getenv("RM_SQL_QUERY_TRUST"), false, JdbcConnections::open);
        var nativeProfile = new NativeQueryProfile(provider, endpoint.database(), endpoint.login(),
                Map.of(table, columns, views, Map.of("id", columns.get("id"))), () -> provider.open(endpoint, transport));
        var receipts = new java.util.concurrent.CopyOnWriteArrayList<ConnectionQuery.AuditEvent>();
        try (var query = new ConnectionQuery((scope, action) -> SCOPE.equals(scope), unused -> nativeProfile, receipts::add)) {
            switch (args[3]) {
                case "checks" -> checks(query, receipts);
                case "wrong-host" -> rejects(query, ConnectionQuery.Code.FAILED, QUERY, List.of());
                case "bad-grant" -> rejects(query, ConnectionQuery.Code.PROFILE_REJECTED, QUERY, List.of());
                case "cancel" -> cancel(query);
                default -> throw new AssertionError("Unknown test");
            }
        }
    }

    private static void checks(ConnectionQuery query, List<ConnectionQuery.AuditEvent> receipts) {
        var result = query.execute(SCOPE, UUID.randomUUID(), READ, List.of(9223372036854775807L, true), 10);
        var row = result.rows().getFirst();
        if (!row.get(0).equals("9223372036854775807") || !row.get(1).equals("😀".repeat(128))
                || row.get(2) != null || !row.get(3).equals("true") || !result.truncated()) throw new AssertionError(result);
        for (var text : List.of("EXACT", "Exact ", "exact")) {
            var exact = query.execute(SCOPE, UUID.randomUUID(), QUERY + " WHERE title = ?", List.of(text), 10);
            if (!exact.rows().isEmpty()) throw new AssertionError(exact);
        }
        var exact = query.execute(SCOPE, UUID.randomUUID(), QUERY + " WHERE title = ? AND amount = ?", List.of("Exact", 7), 10);
        if (!exact.rows().equals(List.of(List.of("2")))) throw new AssertionError(exact);
        var bounded = query.execute(SCOPE, UUID.randomUUID(), QUERY, List.of(), 1);
        if (bounded.rows().size() != 1 || !bounded.truncated()) throw new AssertionError(bounded);
        rejects(query, ConnectionQuery.Code.INVALID, "UPDATE reporting.orders SET title = ?", List.of("write"));
        rejects(query, ConnectionQuery.Code.INVALID, QUERY + "; " + QUERY, List.of());
        rejects(query, ConnectionQuery.Code.FORBIDDEN, "SELECT id FROM reporting.other", List.of());
        rejects(query, ConnectionQuery.Code.FORBIDDEN, QUERY + " WHERE secret = ?", List.of("secret-value"));
        rejects(query, ConnectionQuery.Code.PROFILE_REJECTED, "SELECT id FROM reporting.order_view", List.of());
        rejects(query, ConnectionQuery.Code.PROFILE_REJECTED, "SELECT derived FROM reporting.orders", List.of());
        if (receipts.stream().noneMatch(event -> event.code() == ConnectionQuery.Code.SUCCEEDED)
                || receipts.toString().contains("secret-value")) throw new AssertionError("Unsafe or missing audit receipts");
    }

    private static void cancel(ConnectionQuery query) throws Exception {
        UUID id = UUID.randomUUID();
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            var running = pool.submit(() -> query.execute(SCOPE, id, QUERY, List.of(), 10));
            Thread.sleep(280);
            if (!query.cancel(SCOPE, id)) throw new AssertionError("SQL Server query was not running at cancellation");
            try {
                running.get(6, TimeUnit.SECONDS);
                throw new AssertionError("Cancelled query returned rows");
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof ConnectionQuery.Failure error)
                        || error.code() != ConnectionQuery.Code.CANCELLED) throw failure;
            }
        }
    }

    private static void rejects(ConnectionQuery query, ConnectionQuery.Code wanted, String text, List<?> params) {
        try {
            query.execute(SCOPE, UUID.randomUUID(), text, params, 10);
        } catch (ConnectionQuery.Failure error) {
            if (error.code() == wanted) return;
            throw new AssertionError("Expected " + wanted + " but got " + error.code(), error);
        }
        throw new AssertionError("Expected " + wanted);
    }

    private static BoundedSelect.Column column(BoundedSelect.Type type, boolean redacted) {
        return new BoundedSelect.Column(type, redacted);
    }
}
"""


def run(*command, input=None, env=None, timeout=45):
    result = subprocess.run(command, input=input, env=env, timeout=timeout, text=True, capture_output=True)
    if result.returncode:
        raise subprocess.CalledProcessError(result.returncode, command, result.stdout[-2400:], result.stderr[-2400:])
    return result.stdout.strip()


def wait_for(check, timeout=110):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if value := check():
                return value
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(.4)
    raise AssertionError("SQL Server fixture did not become ready")


def exercise(args, folder, port, trust, sql, report, env, name):
    source = folder / "SqlServerBoundedQueryProbe.java"
    source.write_text(PROBE)
    dependencies = os.pathsep.join([str(args.artifact.resolve()), str(args.jdbc_driver.resolve())])
    try:
        run(args.java_home / "bin/javac", "--release", "21", "-cp", dependencies, "-d", folder, source)
    except subprocess.CalledProcessError as failure:
        raise AssertionError(failure.stderr) from failure
    classes = os.pathsep.join([str(folder), dependencies])

    def probe(mode, host="localhost"):
        try:
            run(args.java_home / "bin/java", "-Xmx192m", "-cp", classes,
                "io.github.rivomesh.platform.SqlServerBoundedQueryProbe", host, port, trust or "", mode, env=env, timeout=25)
        except subprocess.CalledProcessError as failure:
            raise AssertionError(failure.stderr) from failure

    probe("checks")
    if trust:
        probe("wrong-host", "127.0.0.1")
    transport = "chain and hostname validation" if trust else "no forced data encryption or trust file"
    report["checks"].append(f"{transport}, typed predicates, exact Unicode, bounded results and masking")
    report["checks"].append("write, stacked SQL, unapproved object and predicate, view and computed-column rejection")
    sql("query_fixture", "GRANT UPDATE ON reporting.orders TO query_reader;")
    probe("bad-grant")
    sql("query_fixture", "REVOKE UPDATE ON reporting.orders FROM query_reader;")
    probe("checks")
    report["checks"].append("effective table write privileges rejected and recovery observed")

    locker = subprocess.Popen(["docker", "exec", "-i", name, "bash", "-ec",
                               'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; exec /opt/mssql-tools18/bin/sqlcmd '
                               "-S 127.0.0.1 -U sa -C -b -d query_fixture"], stdin=subprocess.PIPE,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)
    try:
        locker.stdin.write("SET NOCOUNT ON; BEGIN TRAN; SELECT TOP(1) id FROM reporting.orders WITH(TABLOCKX,HOLDLOCK);"
                           " WAITFOR DELAY '00:00:06'; ROLLBACK;" + chr(10) + "GO" + chr(10))
        locker.stdin.close()
        wait_for(lambda: sql("query_fixture", "SELECT COUNT(*) FROM sys.dm_tran_locks WHERE resource_type='OBJECT'"
                                            " AND resource_associated_entity_id=OBJECT_ID('reporting.orders')"
                                            " AND request_mode='X' AND request_status='GRANT';") == "1", 10)
        probe("cancel")
    finally:
        locker.wait(timeout=15)
    probe("checks")
    report["checks"].append("cancel during a native table lock and retry after releasing it")


def console_api(args, folder, port, trust, report, env):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        control = reservation.getsockname()[1]
    token, operational = (secrets.token_hex(24) for _ in range(2))
    env = env | {"RM_SQL_QUERY_TOKEN": token}
    configuration = folder / "platform.json"
    platform = {"bind": "127.0.0.1", "port": control, "authToken": "${RM_SQL_QUERY_TOKEN}",
                "dataDirectory": str(folder / "data"), "tasksDirectory": str(folder / "tasks")}
    if args.workspace_chrome:
        platform["sessions"] = {"secureCookie": False}
    if trust:
        platform.update(sqlServerQueryTrustStoreFile=str(trust), sqlServerQueryTrustStorePassword="${RM_SQL_QUERY_TRUST}")
    configuration.write_text(json.dumps(platform))
    classpath = os.pathsep.join([str(args.artifact.resolve()), str(args.jdbc_driver.resolve())])
    client = build_opener(ProxyHandler({}))

    def request(path, payload=None, method=None, auth=True):
        headers = {"Authorization": "Bearer " + token} if auth else {}
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode()
        query = Request(f"http://127.0.0.1:{control}" + path, body, headers, method=method)
        try:
            result = client.open(query, timeout=12)
        except HTTPError as error:
            result = error
        with result:
            return result.status, json.load(result)

    with (folder / "console.log").open("w") as log:
        server = subprocess.Popen([args.java_home / "bin/java", "-cp", classpath, "-Xmx192m", "io.github.rivomesh.Main",
                                   "serve", configuration], env=env, stdout=log, stderr=log)
        try:
            wait_for(lambda: request("/readyz", auth=False)[0] == 200, 20)
            status, products = request("/api/connection-products")
            assert status == 200, (status, products)
            if isinstance(products, dict):
                products = products["products"]
            product = next(item for item in products if item["id"] == "SQLSERVER")
            assert product["connectionQuery"] == "LOCAL_SQL", product

            def profile(id, endpoint, code):
                status, saved = request("/api/connections", {"id": id, "product": "SQLSERVER", "name": id,
                    "endpoint": endpoint, "username": "sync_login", "credential": operational, "roles": {"SOURCE": {}}})
                assert status == 201 and operational not in json.dumps(saved), (status, saved)
                route = "/api/connections/" + id
                revision = saved["revision"]
                status, result = request(route + "/query-profile", {"expectedRevision": revision,
                    "expectedProfileRevision": None, "login": "query_reader", "credential": env["RM_SQL_QUERY_PASSWORD"],
                    "tables": [{"schema": "reporting", "table": "orders", "columns": [
                        {"name": "id", "type": "BIGINT", "redacted": False},
                        {"name": "title", "type": "TEXT", "redacted": False},
                        {"name": "secret", "type": "TEXT", "redacted": True}]}]}, method="PUT")
                assert status == code and env["RM_SQL_QUERY_PASSWORD"] not in json.dumps(result), (status, result)
                return route, revision, result

            endpoint = f"jdbc:sqlserver://localhost:{port};databaseName=query_fixture"
            base, revision, _ = profile("query-sqlserver", endpoint, 200)
            native_endpoint = endpoint + (";encrypt=false" if args.without_tls_trust else ";encrypt=true;trustServerCertificate=true")
            status, reader = request("/api/connections", {"id": "native-sqlserver-reader", "product": "SQLSERVER",
                "name": "Native SQL Server reader", "endpoint": native_endpoint, "username": "query_reader",
                "credential": env["RM_SQL_QUERY_PASSWORD"],
                "roles": {"SOURCE": {}}})
            assert status == 201, (status, reader)
            status, saved = request("/api/connections", {"id": "native-sqlserver", "product": "SQLSERVER",
                "name": "Native SQL Server", "endpoint": native_endpoint, "username": "sa", "credential": env["MSSQL_SA_PASSWORD"], "roles": {"SINK": {}}})
            assert status == 201, (status, saved)
            native_route = "/api/v1/connections/native-sqlserver"
            native_pin = {"revision": saved["revision"], "database": "query_fixture", "limit": 2}
            status, databases = request(native_route + "/sql-databases?role=SINK&revision=" + saved["revision"])
            assert status == 200 and "query_fixture" in databases["databases"], databases

            def native(statement, role="SINK"):
                if role == "SOURCE":
                    return request(native_route + "-reader/sql", native_pin | {"revision": reader["revision"], "role": role, "sql": statement})
                return request(native_route + "/sql", native_pin | {"role": role, "sql": statement})

            status, created = native("CREATE TABLE dbo.native_workspace (id INT)")
            assert status == 200, created
            status, inserted = native("INSERT INTO dbo.native_workspace VALUES (1),(2),(3)")
            assert status == 200 and inserted["results"][0]["affectedRows"] == 3, inserted
            status, result = native("SELECT id FROM dbo.native_workspace ORDER BY id")
            assert status == 200 and result["results"][0]["rows"] == [["1"], ["2"]] and result["results"][0]["truncated"], result
            status, denied = native("DELETE FROM reporting.orders", "SOURCE")
            assert status == 422 and denied["code"] == "SQL_WORKSPACE_DATABASE_ERROR", denied
            if args.workspace_chrome:
                status, created = native("CREATE TABLE dbo.[Sales ]]Q1] ([Item Value] nvarchar(40))")
                assert status == 200, created
                status, inserted = native("INSERT INTO dbo.[Sales ]]Q1] VALUES (N'quoted result')")
                assert status == 200, inserted
                subprocess.run(["node", Path(__file__).parent / "ui/browser-sql-native.mjs", args.workspace_chrome,
                                f"http://127.0.0.1:{control}", "sqlserver", "native-sqlserver", saved["revision"]],
                               env=env | {"RIVOMESH_NATIVE_BROWSER_TOKEN": token}, check=True, timeout=120)
                report["checks"].append("Chrome SQL Server quoted completion, GO batch execution, CSV and cancellation history")
            status, objects = request(base + "/query-catalog?revision=" + revision)
            assert status == 200 and objects["database"] == "query_fixture", (status, objects)
            status, detail = request(base + "/query-catalog?revision=" + revision + "&schema=reporting&table=orders")
            assert status == 200 and detail["type"] == "TABLE", (status, detail)
            assert {"id", "title", "secret"} == {item["name"] for item in detail["columns"]}, detail
            assert request(base + "/query-catalog?revision=" + revision + "&schema=reporting&table=hidden")[0] == 403
            _, _, rejected = profile("query-sqlserver-options", endpoint + ";applicationName=unapproved", 400)
            assert rejected.get("code") == "CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED", rejected
            query_id = str(uuid4())
            status, result = request(base + "/query", {"expectedRevision": revision, "queryId": query_id,
                "sql": "SELECT id, title, secret FROM reporting.orders WHERE id = ?",
                "parameters": [9223372036854775807], "limit": 1})
            assert status == 200 and result["rows"] == [["9223372036854775807", "😀" * 128, None]]
            assert result["truncated"], result

            status, audit = request(f"/api/audit?request={query_id}")
            assert status == 200, (status, audit)
            events = [item for item in audit["events"] if item.get("correlation") == query_id]
            assert any(item.get("code") == "SUCCEEDED" for item in events) and "secret-value" not in json.dumps(events)
            report["checks"].append("packaged Controller advertises the SQL Server workspace, enforces endpoint and revision policy, and audits results")
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--jdbc-driver", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--image", default="mcr.microsoft.com/mssql/server:2025-latest")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--with-api", action="store_true", help="Also verify the packaged Controller routes")
    parser.add_argument("--without-tls-trust", action="store_true", help="Use the default SQL Server transport without a provisioned CA")
    parser.add_argument("--workspace-chrome", type=Path, help="Verify the packaged SQL editor through Chrome")
    args = parser.parse_args()
    if args.workspace_chrome:
        args.with_api = True
    if os.environ.get("ACCEPT_EULA") != "Y":
        parser.error("Set ACCEPT_EULA=Y before starting the disposable SQL Server Developer fixture")
    report = {"status": "FAIL", "checks": [], "hostArchitecture": platform.machine(), "containerPlatform": "linux/amd64"}
    for key, path in [("artifactSha256", args.artifact), ("driverSha256", args.jdbc_driver)]:
        with path.open("rb") as data:
            report[key] = hashlib.file_digest(data, "sha256").hexdigest()
    name = "rvm-sql-query-" + secrets.token_hex(5)
    root, password = ("Aa9!" + secrets.token_hex(20) for _ in range(2))
    trust_password = secrets.token_hex(20)
    env = os.environ | {"MSSQL_SA_PASSWORD": root, "RM_SQL_QUERY_PASSWORD": password, "RM_SQL_QUERY_TRUST": trust_password}

    def docker(*arguments, data=None, timeout=45):
        return run("docker", *arguments, input=data, env=env, timeout=timeout)

    def sql(database, statement):
        return docker("exec", "-i", name, "bash", "-ec",
                      'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; exec /opt/mssql-tools18/bin/sqlcmd '
                      '-S 127.0.0.1 -U sa -C -d "$1" -b -h-1 -W -s "|"',
                      "sql-fixture", database, data=chr(10).join(("SET NOCOUNT ON;", statement, "GO", "")))

    try:
        with tempfile.TemporaryDirectory(prefix="rvm-sql-query-") as directory:
            folder = Path(directory)
            trust = None
            if not args.without_tls_trust:
                ca, key, certificate = trusted_tls(folder)
                trust = folder / "trust.p12"
                run(args.java_home / "bin/keytool", "-importcert", "-noprompt", "-storetype", "PKCS12", "-keystore", trust,
                    "-storepass:env", "RM_SQL_QUERY_TRUST", "-alias", "fixture", "-file", ca, env=env)
                (folder / "mssql.conf").write_text("""[network]
tlscert = /var/opt/mssql/certificates/server.crt
tlskey = /var/opt/mssql/certificates/server.key
forceencryption = 1
""")
            launch = """
install -d -o mssql -g mssql -m 0700 /var/opt/mssql/certificates
install -o mssql -g mssql -m 0600 /fixture/server.crt /fixture/server.key /var/opt/mssql/certificates/
install -o mssql -g mssql -m 0600 /fixture/mssql.conf /var/opt/mssql/mssql.conf
exec runuser -u mssql -- /opt/mssql/bin/sqlservr
"""
            common = ("run", "-d", "--rm", "--name", name, "--platform", "linux/amd64", "--memory", "3g", "--cpus", "4",
                      "-e", "ACCEPT_EULA", "-e", "MSSQL_SA_PASSWORD", "-e", "MSSQL_PID=Developer", "-p", "127.0.0.1::1433")
            if trust:
                docker(*common, "-v", str(folder) + ":/fixture:ro", "--user", "root", "--entrypoint", "/bin/bash", args.image, "-ec", launch)
            else:
                docker(*common, args.image)
            report["databaseVersion"] = wait_for(lambda: sql("master", "SELECT CONVERT(varchar(30),SERVERPROPERTY('ProductVersion'));"))
            sql("master", f"""CREATE LOGIN query_reader WITH PASSWORD='{password}';
GO
CREATE DATABASE query_fixture;""")
            sql("query_fixture", """
CREATE USER query_reader FOR LOGIN query_reader;
EXEC(N'CREATE SCHEMA reporting AUTHORIZATION dbo');
CREATE TABLE reporting.orders(id bigint NOT NULL, title nvarchar(400), secret nvarchar(30),
 active bit, amount int, derived AS (amount + 1));
INSERT INTO reporting.orders(id,title,secret,active,amount) VALUES
(9223372036854775807, REPLICATE(CAST(N'😀' AS nvarchar(max)),200), N'secret-value',1,3),
(2,N'Exact',N'secret-value',0,7),(3,N'Unrelated',NULL,1,5);
CREATE TABLE reporting.other(id bigint);
GO
CREATE VIEW reporting.order_view AS SELECT id FROM reporting.orders;
GO
GRANT SELECT ON reporting.orders TO query_reader;
GRANT SELECT ON reporting.order_view TO query_reader;
""")
            port = docker("port", name, "1433/tcp").splitlines()[0].rsplit(":", 1)[-1]
            exercise(args, folder, port, trust, sql, report, env, name)
            if args.with_api:
                console_api(args, folder, port, trust, report, env)
            report["status"] = "PASS"
    finally:
        subprocess.run(["docker", "stop", "-t", "5", name], env=env, capture_output=True, timeout=30)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + chr(10))
    print("PASS SQL Server 2025 bounded read-only queries")


if __name__ == "__main__":
    main()
