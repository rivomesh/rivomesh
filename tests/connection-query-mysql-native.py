#!/usr/bin/env python3
"""Verify the bounded SQL workspace against isolated MySQL 8.4 transport profiles."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import build_opener, ProxyHandler, Request
from uuid import uuid4


def run(*arguments, **options):
    return subprocess.run(arguments, check=True, text=True, capture_output=True, timeout=40, **options).stdout.strip()


def ready(check):
    deadline = time.monotonic() + 70
    while time.monotonic() < deadline:
        try:
            if outcome := check():
                return outcome
        except (OSError, URLError, subprocess.CalledProcessError):
            pass
        time.sleep(.4)
    raise AssertionError("Fixture startup timed out")


def certificates(directory, java_home, password):
    def openssl(*options):
        run("openssl", *options, cwd=directory)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
            "-subj", "/CN=RivoMesh disposable query CA", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-sha256", "-subj", "/CN=mysql-query-fixture",
            "-keyout", "server.key", "-out", "server.csr")
    (directory / "server.ext").write_text("basicConstraints=critical,CA:FALSE\n"
                                          "subjectAltName=IP:127.0.0.1\n"
                                          "extendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-sha256", "-days", "2", "-in", "server.csr", "-extfile", "server.ext",
            "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-out", "server.crt")
    run(str(java_home / "bin/keytool"), "-importcert", "-noprompt", "-storetype", "PKCS12",
        "-keystore", str(directory / "trust.p12"), "-storepass:env", "RM_QUERY_TRUST_PASSWORD",
        "-alias", "fixture", "-file", str(directory / "ca.pem"),
        env=os.environ | {"RM_QUERY_TRUST_PASSWORD": password})


def observe(home, mysql_port, sql, args, env, report, query_password, token):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config = home / "platform.json"
    platform = {"bind": "127.0.0.1", "port": port, "authToken": "${RM_QUERY_TOKEN}",
                "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks")}
    if args.workspace_chrome:
        platform["sessions"] = {"secureCookie": False}
    if not args.without_tls:
        platform.update(mysqlQueryTrustStoreFile="trust.p12", mysqlQueryTrustStorePassword="${RM_QUERY_TRUST_PASSWORD}")
    config.write_text(json.dumps(platform))
    client = build_opener(ProxyHandler({}))

    def request(path, payload=None, method=None, auth=True):
        headers = {"Authorization": "Bearer " + token} if auth else {}
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload).encode()
        try:
            response = client.open(Request(f"http://127.0.0.1:{port}" + path, headers=headers,
                                           data=data, method=method), timeout=12)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    with (home / "application.log").open("w") as log:
        server = subprocess.Popen([str(args.java_home / "bin/java"), "-Xmx192m", "-jar",
                                   str(args.artifact.resolve()), "serve", str(config)],
                                  env=env, stdout=log, stderr=log)
        try:
            ready(lambda: request("/readyz", auth=False)[0] == 200)
            status, products = request("/api/connection-products")
            assert status == 200, (status, products)
            if isinstance(products, dict):
                products = products["products"]
            capabilities = {item["id"]: item["connectionQuery"] for item in products}
            assert capabilities["MYSQL"] == capabilities["POSTGRESQL"] == "LOCAL_SQL"

            tables = [{"schema": "sales", "table": "orders", "columns": [
                {"name": "id", "type": "BIGINT", "redacted": False},
                {"name": "message", "type": "TEXT", "redacted": False},
                {"name": "private_note", "type": "TEXT", "redacted": True},
                {"name": "derived", "type": "INTEGER", "redacted": False},
                {"name": "enabled", "type": "BOOLEAN", "redacted": False}]},
                {"schema": "sales", "table": "order_view", "columns": [
                    {"name": "id", "type": "BIGINT", "redacted": False}]}]

            def connection(host, id):
                options = "?sslMode=DISABLED&allowPublicKeyRetrieval=true" if args.without_tls else ""
                status, saved = request("/api/connections", {
                    "id": id, "product": "MYSQL", "name": id, "username": "sync_login",
                    "credential": secrets.token_hex(24), "roles": {"SOURCE": {}},
                    "endpoint": f"jdbc:mysql://{host}:{mysql_port}/sales{options}"})
                assert status == 201, (status, saved)
                base = "/api/connections/" + id
                revision = saved["revision"]
                status, profile = request(base + "/query-profile",
                                          {"expectedRevision": revision, "expectedProfileRevision": None,
                                           "login": "query_login", "credential": query_password, "tables": tables},
                                          "PUT")
                assert status == 200 and query_password not in json.dumps(profile), (status, profile)
                return base, revision

            base, revision = connection("127.0.0.1", "verified-mysql")
            native_secret = secrets.token_hex(24)
            sql(f"CREATE USER 'workspace_writer'@'%' IDENTIFIED BY '{native_secret}';"
                " GRANT ALL ON sales.* TO 'workspace_writer'@'%';")
            transport = "sslMode=DISABLED&allowPublicKeyRetrieval=true" if args.without_tls else "sslMode=REQUIRED"
            status, reader = request("/api/connections", {"id": "native-mysql-reader", "product": "MYSQL",
                "name": "Native MySQL reader", "username": "query_login", "credential": query_password,
                "roles": {"SOURCE": {}},
                "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/sales?{transport}"})
            assert status == 201, (status, reader)
            status, saved = request("/api/connections", {"id": "native-mysql", "product": "MYSQL",
                "name": "Native MySQL", "username": "workspace_writer", "credential": native_secret, "roles": {"SINK": {}},
                "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/sales?{transport}"})
            assert status == 201, (status, saved)
            native_route = "/api/v1/connections/native-mysql"
            native_pin = {"revision": saved["revision"], "database": "sales", "limit": 2}
            status, databases = request(native_route + "/sql-databases?role=SINK&revision=" + saved["revision"])
            assert status == 200 and "sales" in databases["databases"], databases

            def native(statement, role="SINK"):
                if role == "SOURCE":
                    return request(native_route + "-reader/sql", native_pin | {"revision": reader["revision"], "role": role, "sql": statement})
                return request(native_route + "/sql", native_pin | {"role": role, "sql": statement})

            assert native("CREATE TABLE native_workspace (id INT)")[0] == 200
            status, inserted = native("INSERT INTO native_workspace VALUES (1),(2),(3)")
            assert status == 200 and inserted["results"][0]["affectedRows"] == 3, inserted
            status, result = native("SELECT id FROM native_workspace ORDER BY id")
            assert status == 200 and result["results"][0]["rows"] == [["1"], ["2"]] and result["results"][0]["truncated"], result
            status, denied = native("DELETE FROM sales.orders", "SOURCE")
            assert status == 422 and denied["code"] == "SQL_WORKSPACE_DATABASE_ERROR", denied
            if args.workspace_chrome:
                quoted_table = "`Sales ``Q1`"
                sql(f"CREATE TABLE sales.{quoted_table} (`Item Value` varchar(30));"
                    f" INSERT INTO sales.{quoted_table} VALUES ('quoted result');")
                subprocess.run(["node", Path(__file__).parent / "ui/browser-sql-native.mjs",
                                args.workspace_chrome, f"http://127.0.0.1:{port}", "mysql", "native-mysql", saved["revision"]],
                               env=env | {"RIVOMESH_NATIVE_BROWSER_TOKEN": token}, check=True, timeout=120)
                report["checks"].append("Chrome MySQL quoted completion, formatting, statement execution, CSV, cancellation and history")
            status, objects = request(base + "/query-catalog?revision=" + revision)
            assert status == 200 and objects["database"] == "sales", (status, objects)
            status, detail = request(base + "/query-catalog?revision=" + revision + "&schema=sales&table=orders")
            assert status == 200 and detail["type"] == "TABLE", (status, detail)
            assert {"id", "message", "private_note", "enabled", "derived"} == {item["name"] for item in detail["columns"]}, detail
            assert not next(item for item in detail["columns"] if item["name"] == "derived")["queryable"], detail
            assert request(base + "/query-catalog?revision=" + revision + "&schema=sales&table=hidden")[0] == 403

            def query(statement, parameters=(), limit=10, route=base, rev=revision, query_id=None):
                return request(route + "/query", {"expectedRevision": rev, "queryId": query_id or str(uuid4()),
                                                 "sql": statement, "parameters": parameters, "limit": limit})

            status, result = query("SELECT id, message, private_note, enabled FROM sales.orders WHERE id = ? AND enabled = ?", [1, True])
            assert status == 200, (status, result)
            assert result["rows"] == [["1", "x" * 128, None, "true"]] and result["truncated"], result
            assert result["columns"][2] == {"name": "private_note", "redacted": True}
            status, result = query("SELECT id FROM sales.orders WHERE message = ?", ["EXACT"])
            assert status == 200 and result["rows"] == [], (status, result)
            status, result = query("SELECT id FROM sales.orders WHERE message = ?", ["Exact"])
            assert status == 200 and result["rows"] == [["2"]], (status, result)
            transport = "TLS disabled without a trust file" if args.without_tls else "verified TLS"
            report["checks"].append(f"{transport}, typed query, bytewise text filter, redaction and bounded results")

            for statement, parameters, wanted in [
                ("INSERT INTO sales.orders VALUES (3)", [], "CONNECTION_QUERY_READ_ONLY"),
                ("SELECT id FROM sales.orders; SELECT id FROM sales.orders", [], "CONNECTION_QUERY_INVALID"),
                ("SELECT id FROM sales.other", [], "CONNECTION_QUERY_FORBIDDEN"),
                ("SELECT id FROM sales.orders WHERE private_note = ?", ["private"], "CONNECTION_QUERY_FORBIDDEN"),
                ("SELECT derived FROM sales.orders", [], "CONNECTION_QUERY_PROFILE_REJECTED"),
                ("SELECT id FROM sales.order_view", [], "CONNECTION_QUERY_PROFILE_REJECTED"),
            ]:
                status, result = query(statement, parameters)
                assert status != 200 and result.get("code") == wanted, (status, result)
            report["checks"].append("writes, stacked SQL, unapproved tables, hidden filters, generated columns and views rejected")

            if not args.without_tls:
                unverified_base, unverified_revision = connection("localhost", "unverified-mysql")
                status, result = query("SELECT id FROM sales.orders", route=unverified_base, rev=unverified_revision)
                assert status != 200 and result.get("code") == "CONNECTION_QUERY_FAILED", (status, result)
                report["checks"].append("unverified TLS hostname rejected")

            sql("GRANT INSERT ON sales.orders TO 'query_login'@'%';")
            status, result = query("SELECT id FROM sales.orders")
            assert status != 200 and result.get("code") == "CONNECTION_QUERY_PROFILE_REJECTED", (status, result)
            sql("REVOKE INSERT ON sales.orders FROM 'query_login'@'%';")
            status, result = query("SELECT id FROM sales.orders", limit=1)
            assert status == 200 and len(result["rows"]) == 1 and result["truncated"], (status, result)
            report["checks"].append("live permission drift blocked and recovery verified")

            with ThreadPoolExecutor(max_workers=2) as pool:
                lock = pool.submit(sql, "LOCK TABLES sales.orders WRITE; DO SLEEP(4); UNLOCK TABLES;")
                ready(lambda: sql("SELECT count(*) FROM information_schema.PROCESSLIST WHERE INFO='DO SLEEP(4)';") == "1")
                query_id = str(uuid4())
                running = pool.submit(query, "SELECT id FROM sales.orders", query_id=query_id)
                cancel = lambda: request(base + "/query/cancel", {"expectedRevision": revision, "queryId": query_id})
                def cancelled():
                    status, response = cancel()
                    assert status == 200, (status, response)
                    return response["cancelled"]
                assert ready(cancelled)
                status, result = running.result(timeout=8)
                assert status != 200 and result.get("code") == "CONNECTION_QUERY_CANCELLED", (status, result)
                lock.result(timeout=8)
            assert query("SELECT id FROM sales.orders")[0] == 200
            report["checks"].append("cancellation during native table lock and successful retry")

            status, page = request(f"/api/audit?request={query_id}")
            assert status == 200, (status, page)
            events = [item for item in page["events"] if item.get("correlation") == query_id]
            actions = {(item.get("action"), item.get("code")) for item in events}
            assert ("EXECUTE_CONNECTION_QUERY", "CANCELLED") in actions and ("CANCEL_CONNECTION_QUERY", "CANCELLED") in actions, events
            values = json.dumps(page)
            assert all(secret not in values for secret in [query_password, "SELECT id FROM", "private_note"]), events
            report["checks"].append("execute and cancel audit receipts exclude SQL, data and credentials")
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
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--image", default="mysql:8.4.13")
    parser.add_argument("--without-tls", action="store_true", help="Run against MySQL with TLS disabled")
    parser.add_argument("--workspace-chrome", type=Path, help="Exercise the native MySQL editor through Chrome")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(), "checks": []}
    name = "rivomesh-dw-query-" + secrets.token_hex(5)
    root, query_password, token, trust = (secrets.token_hex(24) for _ in range(4))
    env = os.environ | {"MYSQL_ROOT_PASSWORD": root, "MYSQL_PWD": root,
                        "RM_QUERY_TOKEN": token, "RM_QUERY_TRUST_PASSWORD": trust}

    def sql(statement):
        return run("docker", "exec", "-i", "-e", "MYSQL_PWD", name, "mysql", "--user=root",
                   "--batch", "--skip-column-names", input=statement, env=env)

    try:
        with tempfile.TemporaryDirectory(prefix="rivomesh-query-fixture-") as directory:
            home = Path(directory)
            if not args.without_tls:
                certificates(home, args.java_home, trust)
            entrypoint = """install -d -o mysql -g mysql -m 0700 /run/fixture-tls
install -o mysql -g mysql -m 0600 /fixture/server.key /run/fixture-tls/server.key
install -o mysql -g mysql -m 0644 /fixture/server.crt /fixture/ca.pem /run/fixture-tls
exec docker-entrypoint.sh "$@"
"""
            common = ("docker", "run", "-d", "--rm", "--name", name, "-e", "MYSQL_ROOT_PASSWORD", "-p", "127.0.0.1::3306")
            if args.without_tls:
                run(*common, args.image, "--tls-version=", env=env)
            else:
                run(*common, "-v", str(home) + ":/fixture:ro", "--entrypoint", "bash", args.image,
                    "-ceu", entrypoint, "fixture", "mysqld", "--require-secure-transport=ON",
                    "--ssl-ca=/run/fixture-tls/ca.pem", "--ssl-cert=/run/fixture-tls/server.crt",
                    "--ssl-key=/run/fixture-tls/server.key", env=env)
            def network_version():
                version, skip_networking = sql("SELECT VERSION(), @@skip_networking;").split("\t")
                return version if skip_networking == "0" else None

            report["databaseVersion"] = ready(network_version)
            require_ssl = "" if args.without_tls else " REQUIRE SSL"
            sql(f"""
CREATE DATABASE sales CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE TABLE sales.orders(id bigint PRIMARY KEY, message text, private_note varchar(64),
  derived int AS (id + 1) VIRTUAL, enabled bit(1));
INSERT INTO sales.orders(id,message,private_note,enabled) VALUES (1,REPEAT('x',200),'private',true),(2,'Exact','private',false);
CREATE VIEW sales.order_view AS SELECT id FROM sales.orders;
CREATE TABLE sales.other(id bigint PRIMARY KEY);
CREATE USER 'query_login'@'%' IDENTIFIED BY '{query_password}'{require_ssl};
GRANT LOCK TABLES ON sales.* TO 'query_login'@'%';
GRANT SELECT ON sales.orders TO 'query_login'@'%';
GRANT SELECT ON sales.order_view TO 'query_login'@'%';
""")
            mysql_port = run("docker", "port", name, "3306/tcp", env=env).splitlines()[0].rsplit(":", 1)[-1]
            observe(home, mysql_port, sql, args, env, report, query_password, token)
        report["status"] = "PASS"
        print("PASS bounded MySQL SQL workspace")
    finally:
        subprocess.run(["docker", "stop", "-t", "4", name], env=env, capture_output=True, timeout=30)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
