#!/usr/bin/env python3
"""Exercise an independently packaged analytical engine on native MySQL and PostgreSQL."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
HELPERS = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, stop, port, launch, free_origin, auth_request = (
    HELPERS[key] for key in ("command", "wait_for", "stop", "port", "launch", "free_origin", "auth_request"))
PRODUCT = "RIVOMESH_PG_ANALYTICS"
ENGINE = "POSTGRESQL_WAREHOUSE"
TASK = "analytical-engine"
MAIN = "io.github.rivomesh.Main"


def build_providers(java, core, output):
    classes = output / "classes"
    command(str(java.with_name("javac")), "--release", "21", "-cp", str(core), "-d", str(classes),
            str(ROOT / "tests/analytics/PostgresAnalyticalFixture.java"))
    entry = "fixture.analytics.PostgresAnalyticalFixture"
    jars = {}
    for label, provider in (("original", entry), ("replacement", entry + "$Replacement"),
                            ("incompatible", entry + "$IncompatibleEngine")):
        jar = output / f"{label}.jar"
        with zipfile.ZipFile(jar, "w", zipfile.ZIP_DEFLATED) as archive:
            for path in sorted(classes.rglob("*.class")):
                archive.write(path, path.relative_to(classes).as_posix())
            archive.writestr("META-INF/services/io.github.rivomesh.api.AnalyticalTargetProvider", provider + "\n")
        jars[label] = jar
    return jars


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, core, output = (path.resolve() for path in (args.java, args.core, args.output))
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    modules = build_providers(java, core, output)
    core_hash = digest(core)
    token, mysql_password, pg_password = (secrets.token_hex(24) for _ in range(3))
    origin = free_origin()
    tag = "rivo-external-analysis-" + uuid.uuid4().hex[:8]
    mysql, postgres = tag + "-mysql", tag + "-pg"
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "control"),
        "pollMillis": 500}))
    platform.chmod(0o600)
    cli = output / "config.json"
    child = None
    containers = []

    def api(path, body=None):
        return auth_request(origin, token, path, body)

    def start(label, provider=None):
        process = launch(str(java), core, platform, output / (label + ".log"), provider)
        try:
            wait_for("Controller readiness", lambda: api("/readyz"))
        except BaseException:
            stop(process)
            raise
        return process

    def mysql_sql(sql, check=True):
        return subprocess.run(["docker", "exec", "-e", "MYSQL_PWD", mysql, "mysql", "-h127.0.0.1", "-uroot",
                               "-BNe", sql], env={**os.environ, "MYSQL_PWD": mysql_password}, capture_output=True,
                              text=True, check=check, timeout=75)

    def pg(sql, check=True):
        return command("docker", "exec", postgres, "psql", "-U", "postgres", "-d", "postgres", "-At",
                       "-v", "ON_ERROR_STOP=1", "-c", sql, check=check).stdout.strip()

    def descriptor():
        return next((item["analyticalConnector"] for item in api("/api/connection-products")
                     if item["id"] == PRODUCT), None)

    def worker(command_name, module=None, check=True):
        jars = [core] if module is None else [core, modules[module]]
        return command(str(java), "-cp", os.pathsep.join(map(str, jars)), MAIN, command_name, str(cli), check=check)

    def receipts():
        return set(pg("SELECT event_id || ':' || payload_hash FROM analytical_meta.event_receipts").splitlines())

    def sequence():
        task = api("/api/tasks/" + TASK)
        subscriptions = (task.get("status") or {}).get("subscriptions") or [{}]
        return subscriptions[0].get("acknowledged", 0) if task.get("statusAvailable") else 0

    try:
        child = start("without-provider")
        assert descriptor() is None
        stop(child)
        child = None
        command("docker", "run", "-d", "--name", mysql, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}", "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13",
                "--server-id=84", "--log-bin=mysql-bin", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
        containers.append(mysql)
        command("docker", "run", "-d", "--name", postgres, "-p", "127.0.0.1::5432",
                "-e", f"POSTGRES_PASSWORD={pg_password}", "postgres:17.12")
        containers.append(postgres)
        wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0, seconds=120)
        wait_for("PostgreSQL readiness", lambda: pg("SELECT 1", check=False) == "1")
        mysql_sql("CREATE DATABASE sales; CREATE TABLE sales.orders(id int PRIMARY KEY,note varchar(50));"
                  " INSERT INTO sales.orders VALUES(1,'snapshot')")
        mysql_port = port(mysql, 3306)
        endpoint = f"jdbc:postgresql://127.0.0.1:{port(postgres, 5432)}/postgres"
        config = {"formatVersion": 1, "pipelineId": TASK, "nodeId": "console-worker",
                  "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 909390, "expectedVersion": "8.4"},
                  "databases": ["sales"], "sourceTables": {"sales": ["orders"]}, "journal": {"mode": "LOCAL"},
                  "targets": [{"id": "warehouse", "product": PRODUCT, "connectorKind": "ANALYTICAL",
                               "metadataSchema": "analytical_meta", "mappings": {"sales": "warehouse"}}]}
        local = copy.deepcopy(config)
        local["source"].update(host="127.0.0.1", port=mysql_port, username="root", password=mysql_password)
        local["targets"][0].update(url=endpoint, username="postgres", password=pg_password)
        local["journal"]["path"] = str(output / "control" / "journals" / TASK)
        cli.write_text(json.dumps(local))
        cli.chmod(0o600)
        missing = worker("check", check=False)
        assert missing.returncode and "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED" in missing.stderr
        plan = json.loads(worker("check", "original").stdout)
        assert plan["analyticalIndexPlans"][0]["plan"]["layout"] == "APPEND_ONLY_EVENT_RECEIPTS", plan
        assert plan["projectionPreview"]["tables"][0]["columns"][1]["targetType"] == "jsonb", plan
        assert pg("SELECT to_regnamespace('analytical_meta') IS NULL") == "t", "Check wrote destination objects"

        child = start("original", modules["original"])
        installed = descriptor()
        assert installed["engine"] == ENGINE and installed["available"] and installed["external"], installed
        source = api("/api/connections", {"id": "source", "name": "MySQL source", "product": "MYSQL",
            "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/sales", "username": "root", "credential": mysql_password,
            "roles": {"SOURCE": {}}})
        target = api("/api/connections", {"id": "target", "name": "Analytical target", "product": PRODUCT,
            "endpoint": endpoint, "username": "postgres", "credential": pg_password, "roles": {"SINK": {}}})
        assert "CONNECTION_REACHABLE" in json.dumps(api("/api/connections/target/test",
            {"expectedRevision": target["revision"], "role": "SINK"}))
        source_pin = {"id": "source", "revision": source["revision"], "role": "SOURCE"}
        target_pin = {"id": "target", "revision": target["revision"], "role": "SINK"}
        api("/api/v1/tasks", {"config": config, "bindings": {"source": source_pin, "targets": {"warehouse": target_pin}}})
        route = "/api/tasks/" + TASK
        task = api(route)
        api(route + "/actions", {"action": "START", "expectedRevision": task["revision"]})
        table = "analytical_meta.event_receipts"
        wait_for("sealed snapshot", lambda: pg(
            f"SELECT payload->>'rows' FROM {table} WHERE payload->>'kind'='SNAPSHOT_END'", check=False) == "1")
        mysql_sql("INSERT INTO sales.orders VALUES (2,'before restart')")
        before = wait_for("first acknowledgment", lambda: sequence())
        receipt_state = receipts()
        physical = pg(f"SELECT '{table}'::regclass::oid")
        binding = pg(f"SELECT DISTINCT fingerprint || ':' || generation FROM {table}")
        assert before == 1 and ":" in binding and physical
        stop(child)
        child = None
        assert json.loads(worker("status", "original").stdout)
        changed_engine = worker("status", "incompatible", check=False)
        assert changed_engine.returncode and "JOURNAL_IDENTITY_MISMATCH" in changed_engine.stderr
        child = start("missing-after-save")
        assert descriptor() is None and "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED" in json.dumps(api("/api/tasks"))
        assert receipts() == receipt_state
        stop(child)
        child = None

        mysql_sql("UPDATE sales.orders SET note='after restart' WHERE id=1")
        child = start("replacement", modules["replacement"])
        assert descriptor()["engine"] == ENGINE
        after = wait_for("replacement acknowledgment", lambda: (current if (current := sequence()) > before else 0))
        assert after == before + 1 and receipts() > receipt_state
        assert pg(f"SELECT '{table}'::regclass::oid") == physical
        assert pg(f"SELECT DISTINCT fingerprint || ':' || generation FROM {table}") == binding
        assert pg(f"SELECT count(*) FROM {table} WHERE payload->>'kind'='COMMIT'") == "2"
        assert digest(core) == core_hash
        (output / "evidence.json").write_text(json.dumps({
            "coreSha256": core_hash, "product": PRODUCT, "engine": ENGINE, "before": before, "after": after,
            "sameReceiptBinding": True, "changedEngine": "JOURNAL_IDENTITY_MISMATCH",
            "missingProvider": "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED",
        }, indent=2) + "\n")
        print(f"ANALYTICAL_PROVIDER_ENGINE_RESUMED {before} -> {after}, {ENGINE}", flush=True)
    finally:
        if child is not None:
            stop(child)
        cli.unlink(missing_ok=True)
        platform.unlink(missing_ok=True)
        for container in reversed(containers):
            command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
