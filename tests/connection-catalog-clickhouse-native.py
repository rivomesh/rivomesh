#!/usr/bin/env python3
"""Verify native ClickHouse catalog and PostgreSQL projection with a disposable server."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request


def wait_until(check):
    for _ in range(100):
        try:
            if result := check():
                return result
        except (OSError, URLError, subprocess.CalledProcessError):
            pass
        time.sleep(.4)
    raise AssertionError("Fixture startup timed out")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--image", default="clickhouse/clickhouse-server:25.8.33.6")
    parser.add_argument("--java", default="java")
    parser.add_argument("--previous", type=Path, help="Compare source identity and target structure across JARs")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    with artifact.open("rb") as stream:
        report = {"status": "FAIL", "artifactSha256": file_digest(stream, "sha256").hexdigest(), "checks": []}
    container = "rivomesh-catalog-ch-" + secrets.token_hex(5)
    owner_password, reader_password, token = (secrets.token_hex(24) for _ in range(3))
    env = dict(os.environ, CLICKHOUSE_PASSWORD=owner_password, RM_CATALOG_TOKEN=token)

    def docker(*command, data=None, check=True):
        return subprocess.run(["docker", *command], env=env, input=data, text=True, capture_output=True,
                              check=check, timeout=60).stdout.strip()

    def sql(statement):
        return docker("exec", "-i", container, "sh", "-ec",
                      'exec clickhouse-client --user default --password "$CLICKHOUSE_PASSWORD" --multiquery',
                      data=statement)

    def passed(check):
        report["checks"].append(check)
        print("PASS " + check, flush=True)

    try:
        docker("run", "--rm", "--detach", "--name", container, "-e", "CLICKHOUSE_PASSWORD",
               "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", "-p", "127.0.0.1::8123", args.image)
        report["databaseVersion"] = wait_until(lambda: sql("SELECT version()"))
        sql(f"""
CREATE DATABASE rm_catalog;
CREATE DATABASE rm_hidden;
CREATE TABLE rm_hidden.secret (id UInt64) ENGINE=MergeTree ORDER BY id;
CREATE TABLE rm_catalog.private_table (id UInt64) ENGINE=MergeTree ORDER BY id;
CREATE TABLE rm_catalog.orders (
    id UInt64, quantity UInt32 DEFAULT 2 COMMENT 'Order quantity',
    converted UInt64 MATERIALIZED quantity * 2,
    label Nullable(String), INDEX ix_quantity quantity TYPE minmax GRANULARITY 4
) ENGINE=MergeTree ORDER BY id COMMENT 'Orders catalog';
CREATE VIEW rm_catalog.orders_view AS SELECT id,quantity FROM rm_catalog.orders;
CREATE USER catalog_reader IDENTIFIED WITH sha256_password BY '{reader_password}';
GRANT SELECT ON rm_catalog.orders TO catalog_reader;
GRANT SELECT ON rm_catalog.orders_view TO catalog_reader;
""")
        native_port = int(docker("port", container, "8123/tcp").rsplit(":", 1)[-1])
        if args.previous:
            compare = runpy.run_path(str(Path(__file__).with_name("analytical-source-continuity.py")))["compare"]
            sql("INSERT INTO rm_catalog.orders (id, quantity, label) VALUES (11, 4, 'fixture')")
            compare(args.java, args.previous.resolve(strict=True), artifact, "CLICKHOUSE",
                    f"http://127.0.0.1:{native_port}", "default", "rm_catalog", "orders", owner_password)
            passed("Legacy V1 fingerprint, source position, rows and target structure survive the module migration")
        with tempfile.TemporaryDirectory(prefix="rivomesh-clickhouse-catalog-") as directory:
            home = Path(directory)
            with socket.socket() as server:
                server.bind(("127.0.0.1", 0))
                local_port = server.getsockname()[1]
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": local_port,
                                          "authToken": "${RM_CATALOG_TOKEN}", "tasksDirectory": str(home / "tasks"),
                                          "dataDirectory": str(home / "state")}))
            with (home / "server.log").open("w") as log:
                process = subprocess.Popen([args.java, "-Xmx192m", "-jar", artifact, "serve", config],
                                           env=env, stdout=log, stderr=subprocess.STDOUT)
                try:
                    client = build_opener(ProxyHandler({}))

                    def call(path, document=None):
                        request = Request(f"http://127.0.0.1:{local_port}" + path,
                                          data=None if document is None else json.dumps(document).encode(),
                                          headers={"Authorization": "Bearer " + token,
                                                   "Content-Type": "application/json",
                                                   "X-Request-ID": "clickhouse_" + secrets.token_hex(12)})
                        try:
                            result = client.open(request, timeout=12)
                        except HTTPError as error:
                            result = error
                        with result:
                            return result.status, json.load(result)

                    wait_until(lambda: call("/readyz")[0] == 200)
                    status, saved = call("/api/connections", {
                        "id": "catalog-ch", "product": "CLICKHOUSE", "endpoint": f"http://127.0.0.1:{native_port}",
                        "name": "ClickHouse catalog fixture", "username": "catalog_reader",
                        "credential": reader_password, "roles": {"SINK": {}}})
                    assert status == 201 and reader_password not in json.dumps(saved), status

                    def catalog(action, **scope):
                        query = {"revision": saved["revision"], "role": "SINK", **scope}
                        return call("/api/v1/connections/catalog-ch/" + action + "?" + urlencode(query))

                    status, catalogs = catalog("catalog")
                    assert status == 200 and "rm_catalog" in [item["name"] for item in catalogs["items"]], catalogs
                    assert "rm_hidden" not in [item["name"] for item in catalogs["items"]], catalogs
                    status, tables = catalog("catalog", catalog="rm_catalog", limit=1)
                    assert status == 200 and [item["name"] for item in tables["items"]] == ["orders"], tables
                    status, next_page = catalog("catalog", catalog="rm_catalog", after=tables["next"])
                    assert status == 200 and [item["name"] for item in next_page["items"]] == ["orders_view"], next_page
                    passed("The reader sees only its native databases and tables across pages")

                    status, result = catalog("relation", catalog="rm_catalog", table="orders", format="POSTGRESQL")
                    assert status == 200, result
                    relation = result["relation"]
                    columns = {column["name"]: column for column in relation["columns"]}
                    assert relation["schema"] == "public" and relation["nativeSchema"] is None
                    assert relation["comment"] == "Orders catalog"
                    assert columns["id"]["projection"]["type"] == "numeric(20,0)"
                    assert columns["quantity"]["comment"] == "Order quantity"
                    assert columns["quantity"]["defaultExpression"] == "2"
                    assert "quantity" in columns["converted"]["generatedExpression"]
                    assert columns["label"]["nullable"] and columns["label"]["projection"]["status"] == "REVIEW_REQUIRED"
                    indexes = relation["constraintsAndIndexes"]
                    assert indexes["storage"]["sortingKey"] == "id" and indexes["storage"]["primaryKeyExpression"] == "id"
                    assert "indexes" in relation["unavailable"] and not indexes["indexes"]
                    sql("GRANT SELECT(name,type,expr,database,table) ON system.data_skipping_indices TO catalog_reader")
                    status, permitted = catalog("relation", catalog="rm_catalog", table="orders", format="NATIVE")
                    assert status == 200 and "indexes" not in permitted["relation"]["unavailable"], permitted
                    assert any(item["name"] == "ix_quantity" and not item["unique"]
                               for item in permitted["relation"]["constraintsAndIndexes"]["indexes"])
                    passed("ClickHouse types, comments, default and generated expressions, sorting and granted skipping index are preserved")

                    status, view = catalog("relation", catalog="rm_catalog", table="orders_view", format="NATIVE")
                    assert status == 200 and "orders" in view["relation"]["viewDefinition"], view
                    status, absent = catalog("relation", catalog="rm_catalog", table="private_table", format="NATIVE")
                    assert status == 400 and absent["code"] == "CONNECTION_EXPLORER_TABLE_NOT_VISIBLE", absent
                    passed("The saved role can read its view and is refused on a private relation")
                    status, products = call("/api/connection-products")
                    assert status == 200 and any(p["id"] == "CLICKHOUSE" and p["nativeSql"] for p in products), products
                    status, databases = catalog("sql-databases")
                    assert status == 200 and databases["databases"] == ["rm_catalog"], databases

                    def execute(connection, sql, limit=2):
                        return call("/api/v1/connections/" + connection["id"] + "/sql", {
                            "revision": connection["revision"], "role": "SINK", "database": "rm_catalog",
                            "sql": sql, "limit": limit})

                    status, context = execute(saved, "SELECT currentDatabase() AS current_database, currentUser() AS actor;")
                    assert status == 200 and context["results"][0]["rows"] == [["rm_catalog", "catalog_reader"]], context
                    status, result = execute(saved, "SELECT number AS value, CAST(NULL AS Nullable(String)) AS missing FROM numbers(3)")
                    assert status == 200 and result["results"] == [{
                        "columns": ["value", "missing"], "rows": [["0", None], ["1", None]],
                        "affectedRows": None, "truncated": True, "detailColumns": [1], "truncatedCells": []}], result
                    assert result["automaticLimit"] == 100, result
                    status, precise = execute(saved, "SELECT CAST('1234567890.123456789' AS Decimal(30,9)) AS amount")
                    assert status == 200 and precise["results"][0]["rows"] == [["1234567890.123456789"]], precise
                    status, denied = execute(saved, "INSERT INTO orders (id) VALUES (900)")
                    assert status == 422 and denied.get("detail") == "CLICKHOUSE_SERVER_497", denied
                    passed("ClickHouse SQL uses the selected database and saved reader, preserves NULL, limits results and enforces grants")

                    status, writer = call("/api/connections", {
                        "id": "sql-ch-writer", "product": "CLICKHOUSE", "endpoint": f"http://127.0.0.1:{native_port}",
                        "name": "ClickHouse SQL writer", "username": "default",
                        "credential": owner_password, "roles": {"SINK": {}}})
                    assert status == 201 and owner_password not in json.dumps(writer), status
                    assert execute(writer, "CREATE TABLE workspace_probe (id UInt64, n Int64 DEFAULT 0) ENGINE=MergeTree ORDER BY id")[0] == 200
                    assert execute(writer, "INSERT INTO workspace_probe (id) SELECT number FROM numbers(3)")[0] == 200
                    status, persisted = execute(writer, "SELECT count() AS total FROM workspace_probe")
                    assert status == 200 and persisted["results"][0]["rows"] == [["3"]], persisted
                    passed("ClickHouse DDL and all three inserted rows persist when the result limit is two")

                    for mutation, expected in (
                            ("UPDATE n = -17 WHERE id = 1", [["0","0"],["1","-17"],["2","0"]]),
                            ("DELETE WHERE id = 1 AND n = 0", [["0","0"],["1","-17"],["2","0"]]),
                            ("DELETE WHERE id = 1 AND n = -17", [["0","0"],["2","0"]])):
                        status, outcome = execute(writer, "ALTER TABLE workspace_probe " + mutation +
                                                  " SETTINGS mutations_sync=1")
                        assert status == 200, outcome
                        status, check = execute(writer, "SELECT id,n FROM workspace_probe ORDER BY id", 10)
                        assert status == 200 and check["results"][0]["rows"] == expected, check
                    passed("ClickHouse MergeTree update, stale delete and matched delete verified by SQL readback")

                    status, format_error = execute(saved, "SELECT 1 FORMAT TSV")
                    assert status == 422 and format_error["code"] == "SQL_WORKSPACE_FORMAT_UNSUPPORTED", format_error
                    status, response_limit = execute(saved, "SELECT repeat('A', 800000) FROM numbers(3)")
                    assert status == 422 and response_limit["code"] == "SQL_WORKSPACE_RESPONSE_LIMIT", response_limit
                    status, timeout = execute(saved, "SELECT sleepEachRow(2) FROM numbers(6) SETTINGS max_block_size=1")
                    assert status == 422 and timeout["code"] == "SQL_WORKSPACE_TIMEOUT", timeout
                    passed("The ClickHouse workspace reports output-format, response-budget and timeout failures")
                    report["status"] = "PASS"
                finally:
                    process.terminate()
                    process.wait(timeout=12)
    finally:
        docker("rm", "-f", container, check=False)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
