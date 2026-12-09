#!/usr/bin/env python3
"""Exercise the internal Doris catalog with isolated FE/BE containers and saved least-privilege accounts."""

import argparse
import hashlib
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="apache/doris:all-in-one-4.1.3")
    parser.add_argument("--previous", type=Path, help="Compare source identity and target structure across JARs")
    parser.add_argument("--startup-seconds", type=int, default=90,
                        help="Maximum time to wait for the disposable FE and BE (default 90)")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.startup_seconds < 1:
        parser.error("--startup-seconds must be positive")
    with args.artifact.open("rb") as artifact:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(), "checks": []}
    name = "rivomesh-catalog-doris-" + secrets.token_hex(4)
    token, credential, limited, writer_password = ("Riv8!" + secrets.token_hex(16) for _ in range(4))
    environment = os.environ | {"RM_DORIS_CATALOG_TOKEN": token}

    def docker(*command, statement=None, check=True):
        return subprocess.run(["docker", *command], input=statement, text=True, capture_output=True,
                              check=check, timeout=60)

    def sql(statement, check=True):
        return docker("exec", "-i", name, "mysql", "--protocol=TCP", "-h127.0.0.1", "-P9030", "-uroot", "-N", "-B",
                      statement=statement, check=check)

    def eventually(read, label, seconds=90):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                result = read()
                if result:
                    return result
            except (OSError, URLError):
                pass
            time.sleep(0.5)
        raise AssertionError(label + " did not become ready")

    def record(description):
        print("PASS " + description, flush=True)
        report["checks"].append(description)

    try:
        docker("run", "-d", "--pull", "never", "--name", name, "--memory", "6g", "--cpus", "3",
               "-p", "127.0.0.1::9030", "-e", "FE_HEAP=768m", "-e", "BE_HEAP=256m",
               "-e", "BE_CONFIG_EXTRA=mem_limit = 2g", "-v", "/opt/apache-doris/fe/doris-meta",
               "-v", "/opt/apache-doris/be/storage", args.image)

        def version():
            result = sql("SELECT Version FROM BACKENDS() WHERE CAST(Alive AS STRING)='1';", check=False)
            return result.stdout.strip() if result.returncode == 0 else None

        report["databaseVersion"] = eventually(version, "Doris FE and BE", args.startup_seconds)
        sql(f"""
CREATE DATABASE catalog_analytical;
CREATE DATABASE catalog_second;
CREATE DATABASE catalog_hidden;
CREATE TABLE catalog_hidden.private_rows(id BIGINT NOT NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
CREATE TABLE catalog_analytical.events(
  id BIGINT NOT NULL, units INT DEFAULT "2", amount DECIMAL(9,2), note VARCHAR(128) COMMENT "Event note", data JSON,
  INDEX note_index(note) USING INVERTED
) DUPLICATE KEY(id) COMMENT "Events catalog" DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
CREATE TABLE catalog_analytical.unique_events(id BIGINT NOT NULL,note VARCHAR(64))
  UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
CREATE TABLE catalog_analytical.metrics(id BIGINT NOT NULL, quantity INT SUM)
  AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
CREATE VIEW catalog_analytical.event_view AS SELECT id,note FROM catalog_analytical.events;
CREATE TABLE catalog_second.filtered(id BIGINT NOT NULL)
  DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
CREATE USER 'catalog_reader'@'%' IDENTIFIED BY '{credential}';
CREATE USER 'catalog_viewer'@'%' IDENTIFIED BY '{limited}';
CREATE USER 'catalog_writer'@'%' IDENTIFIED BY '{writer_password}';
GRANT SELECT_PRIV ON internal.catalog_analytical.* TO 'catalog_reader'@'%';
GRANT SHOW_VIEW_PRIV ON internal.catalog_analytical.event_view TO 'catalog_reader'@'%';
GRANT SELECT_PRIV ON internal.catalog_second.filtered TO 'catalog_reader'@'%';
GRANT SELECT_PRIV ON internal.catalog_analytical.event_view TO 'catalog_viewer'@'%';
GRANT LOAD_PRIV ON internal.catalog_analytical.events TO 'catalog_writer'@'%';
""")
        endpoint = docker("port", name, "9030/tcp").stdout.splitlines()[0].strip()
        if args.previous:
            compare = runpy.run_path(str(Path(__file__).with_name("analytical-source-continuity.py")))["compare"]
            sql("INSERT INTO catalog_analytical.unique_events VALUES (11, 'fixture');")
            compare(args.java, args.previous.resolve(strict=True), args.artifact.resolve(strict=True), "DORIS",
                    f"jdbc:mysql://{endpoint}/?sslMode=DISABLED", "catalog_reader", "catalog_analytical", "unique_events", credential)
            record("Legacy V1 fingerprint, source position, rows and target structure survive the module migration")
        with tempfile.TemporaryDirectory(prefix="rivomesh-doris-catalog-") as directory:
            fixture = Path(directory)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                control = listener.getsockname()[1]
            config = fixture / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                          "authToken": "${RM_DORIS_CATALOG_TOKEN}", "dataDirectory": str(fixture / "data"),
                                          "tasksDirectory": str(fixture / "tasks")}))
            client = build_opener(ProxyHandler({}))

            def request(path, body=None):
                http = Request(f"http://127.0.0.1:{control}{path}",
                               headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                               data=None if body is None else json.dumps(body).encode())
                try:
                    response = client.open(http, timeout=15)
                except HTTPError as rejected:
                    response = rejected
                with response:
                    encoded = response.read()
                    assert not any(value.encode() in encoded for value in (token, credential, limited, writer_password))
                    return response.status, json.loads(encoded)

            def pin(ident, user, password):
                status, saved = request("/api/connections", {"id": ident, "name": ident, "product": "DORIS",
                    "endpoint": f"jdbc:mysql://{endpoint}/?sslMode=DISABLED", "username": user,
                    "credential": password, "roles": {"SINK": {}}})
                assert status == 201, (status, saved)
                return "/api/v1/connections/" + ident, {"revision": saved["revision"], "role": "SINK"}

            def relation(connection, table, **parameters):
                path, pinned = connection
                return request(path + "/relation?" + urlencode(pinned | {
                    "catalog": "catalog_analytical", "table": table} | parameters))

            with (fixture / "runtime.log").open("w") as log:
                runtime = subprocess.Popen([args.java, "-Xmx192m", "-jar", str(args.artifact.resolve()), "serve", str(config)],
                                           stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=environment)
                try:
                    eventually(lambda: request("/readyz")[0] == 200, "RivoMesh")
                    authorized = pin("authorized", "catalog_reader", credential)
                    restricted = pin("restricted", "catalog_viewer", limited)
                    path, binding = authorized
                    def browse(**options):
                        return request(path + "/catalog?" + urlencode(binding | options))

                    status, databases = browse(limit=1)
                    assert status == 200 and databases["items"][0]["name"] == "catalog_analytical", databases
                    status, more = browse(limit=1, after=databases["next"])
                    assert status == 200 and more["items"][0]["name"] == "catalog_second" and more["next"] is None, more
                    status, table = browse(catalog="catalog_analytical", limit=1)
                    assert status == 200 and table["items"][0]["name"] == "event_view" and table["next"], table
                    status, columns = browse(catalog="catalog_analytical", table="events", limit=1)
                    assert status == 200 and columns["items"][0]["name"] == "id" and columns["next"] == "1", columns
                    status, columns = browse(catalog="catalog_analytical", table="events", limit=1, after=columns["next"])
                    assert status == 200 and columns["items"][0]["name"] == "units", columns
                    assert browse(catalog="catalog_analytical", table="events", after="1a")[0] == 400
                    record("Database, table and ordinal column pagination stays within native permissions")

                    status, payload = relation(authorized, "events")
                    assert status == 200, (status, payload)
                    native = payload["relation"]
                    assert native["format"] == "NATIVE" and native["nativeSchema"] is None and native["comment"] == "Events catalog"
                    fields = {col["name"]: col for col in native["columns"]}
                    assert fields["note"]["comment"] == "Event note" and fields["note"]["nativeType"] == "varchar(128)"
                    assert fields["units"]["defaultExpression"] == "2"
                    attributes = native["constraintsAndIndexes"]
                    assert attributes["primaryKeys"] == [] and attributes["dorisKeys"][0]["model"] == "DUPLICATE_KEY"
                    index = next(row for row in attributes["indexes"] if row["name"] == "note_index")
                    assert index["method"] == "INVERTED" and "unique" not in index and "position" not in index
                    assert set(native["unavailable"]) >= {"generatedExpressions", "indexColumnOrder", "indexUniqueness", "primaryKeys"}
                    for relation_name, model in (("unique_events", "UNIQUE_KEY"), ("metrics", "AGGREGATE_KEY")):
                        status, detail = relation(authorized, relation_name)
                        assert status == 200 and detail["relation"]["constraintsAndIndexes"]["dorisKeys"][0]["model"] == model, detail
                    record("Duplicate, unique and aggregate keys stay distinct from transactional primary keys and native inverted indexes")

                    status, projected = relation(authorized, "events", format="POSTGRESQL")
                    assert status == 200 and projected["relation"]["schema"] == "public", projected
                    mapped = {col["name"]: col["projection"] for col in projected["relation"]["columns"]}
                    assert mapped["id"]["type"] == "bigint" and mapped["amount"]["type"] == "numeric(9,2)"
                    assert mapped["note"]["status"] == "REVIEW_REQUIRED" and mapped["data"]["status"] == "REVIEW_REQUIRED"
                    record("PostgreSQL projection retains precise numeric scale and flags string and JSON conversion review")

                    status, view = relation(authorized, "event_view")
                    assert status == 200 and "SELECT" in view["relation"]["viewDefinition"].upper(), view
                    status, view = relation(restricted, "event_view")
                    assert status == 200 and view["relation"]["viewDefinition"] is None, view
                    assert "viewDefinition" in view["relation"]["unavailable"]
                    assert relation(restricted, "events")[0] == 400
                    assert relation(authorized, "private_rows", catalog="catalog_hidden")[0] == 400
                    assert relation(authorized, "EVENTS")[0] == 400
                    assert relation(authorized, "events", schema="public")[0] == 400
                    assert relation(authorized, "events", revision="stale")[0] == 409
                    record("View SQL needs SHOW VIEW and hidden objects, stale revisions and incorrect scope are denied")
                    status, visible = request(path + "/sql-databases?" + urlencode(binding))
                    assert status == 200 and visible["databases"] == ["catalog_analytical", "catalog_second"], visible

                    def execute(connection, statement):
                        route, pinned = connection
                        return request(route + "/sql", pinned | {"database": "catalog_analytical", "sql": statement, "limit": 2})

                    status, result = execute(authorized, "SELECT current_user() AS actor, database() AS selected_database")
                    assert status == 200 and result["automaticLimit"] == 100, result
                    actor, database = result["results"][0]["rows"][0]
                    assert "catalog_reader" in actor and database == "catalog_analytical", result
                    assert execute(authorized, "INSERT INTO events (id,note) VALUES (1,'denied')")[0] == 422
                    writer = pin("writer", "catalog_writer", writer_password)
                    assert execute(writer, "INSERT INTO events (id,note) VALUES (2,'allowed')")[0] == 200
                    status, persisted = execute(authorized, "SELECT id,note FROM events WHERE id=2")
                    assert status == 200 and persisted["results"][0]["rows"] == [["2", "allowed"]], persisted
                    record("Saved Doris accounts control SQL access, native database selection, and writes that are visible after reconnect")
                    report["status"] = "PASS"
                finally:
                    runtime.terminate()
                    try:
                        runtime.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        runtime.kill()
                        runtime.wait(timeout=5)
                    if report["status"] != "PASS":
                        details = (fixture / "runtime.log").read_text()[-4000:]
                        for secret in (token, credential, limited, writer_password):
                            details = details.replace(secret, "[REDACTED]")
                        print(details)
    finally:
        docker("rm", "-f", "-v", name, check=False)
        report["fixtureRemoved"] = docker("inspect", name, check=False).returncode != 0
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
