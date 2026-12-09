#!/usr/bin/env python3
"""Run a separately compiled H2 JDBC target on a frozen core without the PostgreSQL product."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import subprocess
from urllib.error import HTTPError
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_H2_FIXTURE"
MAIN = "io.github.rivomesh.Main"
PROVIDER = "io.github.rivomesh.fixture.jdbc.H2JdbcTargetFixture"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, port, launch, stop, free_origin, api, check_logo = (
    helpers[key] for key in ("command", "wait_for", "port", "launch", "stop", "free_origin", "auth_request", "check_logo")
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("java", "core", "output"):
        parser.add_argument("--" + key, required=True, type=lambda value: Path(value).absolute())
    args = parser.parse_args()
    root = args.output
    root.mkdir(parents=True, mode=0o700)
    tree_digest = runpy.run_path(str(ROOT / "tests/product-bundle-isolation.py"))["core_tree_digest"]
    digest = tree_digest()
    core_hash = sha(args.core)

    def build(name, replacement=None):
        directory = root / name
        classes = directory / "classes"
        services = classes / "META-INF/services"
        logo = classes / "META-INF/rivomesh/h2-fixture/logo.png"
        services.mkdir(parents=True)
        (services / "io.github.rivomesh.api.JdbcTargetProvider").write_text(PROVIDER + "\n")
        source = ROOT / "tests/connectors/H2JdbcTargetFixture.java"
        text = source.read_text()
        if replacement:
            src = directory / source.name
            src.write_text(text.replace('ENGINE = "H2_MVSTORE_V1"', f'ENGINE = "{replacement}"'))
            source = src
        else:
            logo.parent.mkdir(parents=True)
            logo.write_bytes(next((ROOT / "connectors/products/relational/postgresql/src/main/resources").rglob("logo.png")).read_bytes())
        command(str(args.java.with_name("javac")), "--release", "21", "-cp", str(args.core),
                "-d", str(classes), str(source))
        jar = directory / "module.jar"
        command(str(args.java.with_name("jar")), "cf", str(jar), "-C", str(classes), ".")
        return jar

    initial = build("initial")
    changed = build("changed-engine", "H2_MVSTORE_V2")
    server_dir = root / "target-database"
    server_dir.mkdir()
    tcp_port = free_origin().rsplit(":", 1)[1]
    origin = free_origin()
    token, mysql_password, target_password = (secrets.token_hex(20) for _ in range(3))
    mysql = "rm-jdbc-engine-" + secrets.token_hex(4)
    endpoint = f"jdbc:h2:tcp://127.0.0.1:{tcp_port}/fixture"
    platform = root / "platform.json"
    private_write(platform, {"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]), "authToken": token,
        "tasksDirectory": str(root / "tasks"), "dataDirectory": str(root / "controller"), "pollMillis": 500,
        "sessions": {"secureCookie": False}})

    def read(path, body=None):
        try:
            return api(origin, token, path, body)
        except HTTPError as failure:
            raise RuntimeError(f"{path}: {failure.code}: {failure.read().decode()}") from failure

    def mysql_sql(query, check=True):
        return command("docker", "exec", "-e", f"MYSQL_PWD={mysql_password}", mysql,
                       "mysql", "--protocol=TCP", "-h127.0.0.1", "-uroot", "-BNe", query, check=check)

    def h2_sql(query):
        return command(str(args.java), "-cp", str(args.core), "org.h2.tools.Shell",
                   "-url", endpoint, "-user", "sa", "-password", target_password, "-sql", query,
                   "-list", check=False).stdout

    def receipt():
        result = h2_sql("""SELECT FINGERPRINT || '|' || GENERATION || '|' || STREAM_SEQ || '|' ||
            TRANSACTION_HASH AS EVIDENCE FROM "sync_meta"."_fixture_receipt_job"
            WHERE PIPELINE_ID = 'provider-engine' AND STREAM_SEQ > 0""")
        match = re.search(r"EVIDENCE:\s+([a-f0-9]{64}\|[^\r\n]+)", result)
        return match.group(1).split("|") if match else None

    def controller(label, module):
        child = launch(str(args.java), args.core, platform, root / (label + ".log"), module)
        try:
            wait_for("Controller readiness", lambda: api(origin, token, "/readyz"))
        except BaseException:
            stop(child)
            raise
        return child

    def cli(module, action, config):
        path = root / "cli.json"
        private_write(path, config)
        classpath = os.pathsep.join(map(str, [args.core, module] if module else [args.core]))
        try:
            return command(str(args.java), "-cp", classpath, MAIN, action, str(path), check=False)
        finally:
            path.unlink()

    with ExitStack() as cleanup:
        log = cleanup.enter_context((root / "h2.log").open("w"))
        server = subprocess.Popen([str(args.java), "-Dh2.bindAddress=127.0.0.1", "-cp", str(args.core), "org.h2.tools.Server",
            "-tcp", "-tcpPort", tcp_port, "-baseDir", str(server_dir), "-ifNotExists"], stdout=log, stderr=log)
        cleanup.callback(stop, server)
        wait_for("H2 readiness", lambda: "H2_OK" in h2_sql("SELECT 'H2_OK'"))
        command("docker", "run", "--rm", "-d", "--pull=never", "--name", mysql, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}", "-e", "MYSQL_ROOT_HOST=%",
                "mysql:8.4.13", "--server-id=83", "--log-bin=mysql-bin", "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL")
        cleanup.callback(command, "docker", "stop", mysql, check=False)
        wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0)
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id bigint PRIMARY KEY, note varchar(50));"
                  "INSERT INTO fixture.orders VALUES (1,'snapshot');")
        mysql_port = port(mysql, 3306)
        config = {"formatVersion": 1, "pipelineId": "provider-engine", "nodeId": "engine-test",
                  "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 914701, "expectedVersion": "8.4"},
                  "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]}, "journal": {"mode": "LOCAL"},
                  "targets": [{"id": "sink", "product": PRODUCT, "metadataSchema": "sync_meta",
                               "mappings": {"fixture": "orders"}}]}
        raw = json.loads(json.dumps(config))
        raw["source"].update(host="127.0.0.1", port=mysql_port, username="root", password=mysql_password)
        raw["targets"][0].update(url=endpoint, username="sa", password=target_password, connectorKind="JDBC")
        raw["journal"]["path"] = str(root / "probe-journal")
        assert "JDBC_TARGET_PROVIDER_NOT_INSTALLED" in cli(None, "check", raw).stderr
        checked = cli(initial, "check", raw)
        assert checked.returncode == 0, checked.stderr
        assert "FIXTURE_H2_ADMIN" in checked.stdout
        altered = json.loads(json.dumps(raw))
        altered["targets"][0]["syncMode"] = "SNAPSHOT_ONLY"
        assert "JDBC_TARGET_PROFILE_UNSUPPORTED" in cli(initial, "check", altered).stderr
        assert "TABLE_ABSENT" in h2_sql("""SELECT CASE WHEN COUNT(*) = 0 THEN 'TABLE_ABSENT' ELSE 'EXISTS' END
            FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'orders'""")

        with ExitStack() as first:
            first.callback(stop, controller("initial", initial))
            products = {row["id"]: row for row in read("/api/connection-products")}
            descriptor = products[PRODUCT]["jdbcConnector"]
            assert descriptor["engine"] == "H2_MVSTORE_V1"
            assert descriptor["recovery"] == [] and descriptor["existingStructure"] is False
            assert descriptor["targetNamespace"] == "SCHEMA"
            assert descriptor["gaussCaptureProfiles"] == descriptor["gaussDdlProfiles"] == []
            assert descriptor["incrementalBaselineProgress"] is False
            assert descriptor["taskProfile"] == {"sourceProducts": ["MYSQL"], "modes": ["SNAPSHOT_AND_INCREMENTAL"]}
            check_logo(origin, descriptor["logo"])
            src = read("/api/connections", {"id": "fixture-source", "name": "MySQL source", "product": "MYSQL",
                "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture", "username": "root", "credential": mysql_password,
                "roles": {"SOURCE": {}}})
            dst = read("/api/connections", {"id": "fixture-target", "name": "H2 destination", "product": PRODUCT,
                "endpoint": endpoint, "username": "sa", "credential": target_password, "roles": {"SINK": {}}})
            tested = read("/api/connections/fixture-target/test", {"expectedRevision": dst["revision"], "role": "SINK"})
            assert "CONNECTION_REACHABLE" in json.dumps(tested)
            binding = lambda definition, role: {"id": definition["id"], "revision": definition["revision"], "role": role}
            read("/api/v1/tasks", {"config": config, "bindings": {"source": binding(src, "SOURCE"),
                 "targets": {"sink": binding(dst, "SINK")}}})
            task = read("/api/tasks/provider-engine")
            read("/api/tasks/provider-engine/actions", {"action": "START", "expectedRevision": task["revision"]})
            wait_for("H2 snapshot", lambda: "snapshot" in h2_sql('SELECT "note" FROM "orders"."orders" WHERE "id"=1'))
            scope = {"revision": dst["revision"], "role": "SINK"}
            path = "/api/v1/connections/fixture-target/catalog?"
            catalog = read(path + urlencode(scope))["items"][0]["name"]
            schemas = read(path + urlencode(dict(scope, catalog=catalog)))
            assert any(item["name"] == "orders" for item in schemas["items"]), schemas
            tables = read(path + urlencode(dict(scope, catalog=catalog, schema="orders")))
            assert any(item["name"] == "orders" for item in tables["items"]), tables
            mysql_sql("INSERT INTO fixture.orders VALUES(2,'before restart')")
            before = wait_for("First native receipt", receipt)

        with ExitStack() as missing:
            missing.callback(stop, controller("missing-module", None))
            assert "JDBC_TARGET_PROVIDER_NOT_INSTALLED" in json.dumps(read("/api/tasks"))
            assert receipt() == before
        stored = (root / "tasks/provider-engine.yml").read_text()
        changed_config = root / "tasks/changed-config.yml"
        changed_config.write_text(stored)
        changed_config.chmod(0o600)
        try:
            launched = command(str(args.java), "-cp", os.pathsep.join(map(str, (args.core, changed))), MAIN,
                               "run", str(changed_config), check=False)
            assert launched.returncode and "JOURNAL_IDENTITY_MISMATCH" in launched.stderr, launched.stderr
            assert receipt() == before
        finally:
            changed_config.unlink()
        mysql_sql("START TRANSACTION; UPDATE fixture.orders SET note='after restart' WHERE id=1;"
                  "DELETE FROM fixture.orders WHERE id=2; COMMIT")
        with ExitStack() as resumed:
            resumed.callback(stop, controller("resumed", initial))
            def advanced():
                current = receipt()
                return current if current and int(current[2]) == int(before[2]) + 1 else None
            after = wait_for("Original native receipt resumed", advanced)
            assert after[:2] == before[:2] and after[3] != before[3]
            assert "after restart" in h2_sql('SELECT "note" FROM "orders"."orders" WHERE "id"=1')
            assert "ROW_REMOVED" in h2_sql("""SELECT CASE WHEN COUNT(*) = 0 THEN 'ROW_REMOVED' ELSE 'EXISTS' END
                FROM "orders"."orders" WHERE "id"=2""")
    assert core_hash == sha(args.core) and digest == tree_digest()
    (root / "manifest.json").write_text(json.dumps({"coreSha256": core_hash, "sources": digest, "engine": "H2",
        "artifacts": [sha(initial), sha(changed)], "nativeReceiptBefore": before, "nativeReceiptAfter": after},
        indent=2) + "\n")
    print("EXTERNAL_NATIVE_JDBC_ENGINE_ACCEPTED " + core_hash)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def private_write(path, data):
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(json.dumps(data))


if __name__ == "__main__":
    main()
