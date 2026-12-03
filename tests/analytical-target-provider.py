#!/usr/bin/env python3
"""Verify a standalone ClickHouse provider with a frozen core and real MySQL/ClickHouse."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import sys
import uuid
import zipfile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_CH_ATOMIC"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, stop, port, launch, free_origin, auth_request, check_logo = (
    helpers[key] for key in ("command", "wait_for", "stop", "port", "launch", "free_origin", "auth_request", "check_logo")
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--plugin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--chrome", required=True)
    args = parser.parse_args()
    core, plugin, output = (path.resolve() for path in (args.core, args.plugin, args.output))
    output.mkdir(parents=True, exist_ok=False)
    core_hash = hashlib.file_digest(core.open("rb"), "sha256").hexdigest()
    token, mysql_secret, clickhouse_secret = (secrets.token_hex(24) for _ in range(3))
    tag = "rivomesh-stage3-analytics-" + uuid.uuid4().hex[:8]
    mysql, clickhouse = tag + "-mysql", tag + "-ch"
    origin = free_origin()
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller"),
        "pollMillis": 500, "sessions": {"secureCookie": False}}))
    platform.chmod(0o600)
    cli_config = output / "cli.json"
    process = None
    containers = []

    def api(path, payload=None):
        return auth_request(origin, token, path, payload)

    def start(label, artifact=None):
        child = launch(args.java, core, platform, output / (label + ".log"), artifact)
        try:
            wait_for("Controller readiness", lambda: api("/readyz"))
        except BaseException:
            stop(child)
            raise
        return child

    def mysql_sql(sql, check=True):
        return subprocess.run(["docker", "exec", "-e", "MYSQL_PWD", mysql, "mysql", "-h127.0.0.1",
                               "-uroot", "-BNe", sql], env={**os.environ, "MYSQL_PWD": mysql_secret},
                              capture_output=True, text=True, check=check, timeout=75)

    def ch(sql, check=True):
        return command("docker", "exec", clickhouse, "sh", "-c",
                       'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                       "clickhouse-query", sql, check=check)

    def products():
        return {row["id"]: row for row in api("/api/connection-products")}

    def browser_check(mode, receiver=""):
        result = subprocess.run(["node", str(ROOT / "tests/ui/browser-message-provider.mjs"), args.chrome, origin,
            receiver, str(output / "wizard.png"), mode],
            cwd=ROOT, text=True, capture_output=True, timeout=100,
            env={**os.environ, "RM_PROVIDER_BROWSER_TOKEN": token, "RM_ANALYTICAL_FIXTURE_PASSWORD": clickhouse_secret})
        assert result.returncode == 0, result.stderr
        return result.stdout.strip()

    def acknowledged(after):
        task = api("/api/tasks/provided-target")
        subscriptions = (task.get("status") or {}).get("subscriptions") or [{}]
        value = subscriptions[0].get("acknowledged", 0)
        return value if task.get("statusAvailable") and value > after else None

    root_name = "rm_ch_" + hashlib.sha256(b"provided-target:target-1").hexdigest()

    def receipts():
        return set(ch("SELECT id, toString(hash) FROM sync_meta." + root_name
                      + " WHERE kind='RECEIPT' FORMAT TSV").stdout.splitlines())

    def physical_id():
        return ch("SELECT toString(uuid) FROM system.tables WHERE database='sync_meta' AND name='"
                  + root_name + "'").stdout.strip()

    try:
        process = start("without-provider")
        assert PRODUCT not in products() and {"DORIS", "CLICKHOUSE"} <= products().keys()
        stop(process)
        process = None
        without_logo = output / "without-logo.jar"
        with zipfile.ZipFile(plugin) as original, zipfile.ZipFile(without_logo, "w") as stripped:
            for entry in original.infolist():
                if not entry.filename.endswith("/logo.png"):
                    stripped.writestr(entry, original.read(entry))
        process = start("without-logo", without_logo)
        descriptor = products()[PRODUCT]["analyticalConnector"]
        assert descriptor["available"] and not descriptor["logo"], descriptor
        assert "BROWSER_PROVIDER_LOGO_FALLBACK" in browser_check("missingAnalyticalLogo")
        stop(process)
        process = None

        command("docker", "run", "-d", "--name", mysql, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={mysql_secret}", "-e", "MYSQL_ROOT_HOST=%",
                "mysql:8.4.13", "--server-id=83", "--log-bin=mysql-bin", "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
        containers.append(mysql)
        command("docker", "run", "-d", "--name", clickhouse, "-p", "127.0.0.1::8123", "--ulimit", "nofile=262144:262144",
                "-v", f"{ROOT / 'tests/clickhouse-config.xml'}:/etc/clickhouse-server/config.d/stage3.xml:ro",
                "-e", "CLICKHOUSE_USER=rivomesh", "-e", f"CLICKHOUSE_PASSWORD={clickhouse_secret}",
                "clickhouse/clickhouse-server:25.8.33.6")
        containers.append(clickhouse)
        wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0, seconds=120)
        wait_for("ClickHouse readiness", lambda: ch("SELECT version()", check=False).returncode == 0)
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50), "
                  " INDEX note_lookup(note)); INSERT INTO fixture.orders VALUES (1,'snapshot');")
        mysql_port, ch_port = port(mysql, 3306), port(clickhouse, 8123)
        endpoint = f"http://127.0.0.1:{ch_port}"
        process = start("with-provider", plugin)
        descriptor = products()[PRODUCT]["analyticalConnector"]
        assert descriptor["available"] and descriptor["options"][0]["key"] == "indexPolicy"
        check_logo(origin, descriptor["logo"])
        with zipfile.ZipFile(plugin) as package:
            source_logo = package.read("META-INF/rivomesh/clickhouse-atomic/logo.png")
        with urlopen(origin + descriptor["logo"]) as response:
            assert response.read() == source_logo
        api("/api/connections", {"id": "fixture-source", "name": "Fixture MySQL", "product": "MYSQL",
            "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture", "username": "root", "credential": mysql_secret,
            "roles": {"SOURCE": {}}})

        config = {"formatVersion": 1, "pipelineId": "cli-stage3", "nodeId": "cli",
            "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 901374, "expectedVersion": "8.4",
                       "host": "127.0.0.1", "port": mysql_port, "username": "root", "password": mysql_secret},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
            "journal": {"mode": "LOCAL", "path": str(output / "cli-journal")},
            "targets": [{"id": "target-1", "product": PRODUCT, "connectorKind": "ANALYTICAL", "metadataSchema": "sync_meta",
                "mappings": {"fixture": "orders"}, "connectorOptions": {"indexPolicy": "DATA_SKIPPING"},
                "url": endpoint, "username": "rivomesh", "password": clickhouse_secret}]}
        cli_config.write_text(json.dumps(config))
        cli_config.chmod(0o600)
        java = [args.java, "-cp", os.pathsep.join(map(str, (core, plugin))), "io.github.rivomesh.Main"]
        result = json.loads(command(*java, "check", str(cli_config)).stdout)
        assert "DATA_SKIPPING_V1" in json.dumps(result["clickhouseIndexPlans"]), result
        assert json.dumps(result).count(PRODUCT) and "String" in json.dumps(result["projectionPreview"]), result
        assert ch("SELECT count() FROM system.databases WHERE name IN ('orders','sync_meta')").stdout.strip() == "0"
        target_options = config["targets"][0]["connectorOptions"]
        target_options["indexPolicy"] = "unknown"
        cli_config.write_text(json.dumps(config))
        invalid_plan = command(*java, "check", str(cli_config), check=False)
        assert invalid_plan.returncode and "CLICKHOUSE_ATOMIC_INDEX_POLICY_INVALID" in invalid_plan.stderr
        target_options["indexPolicy"] = "DATA_SKIPPING"
        cli_config.write_text(json.dumps(config))
        missing = command(args.java, "-jar", str(core), "check", str(cli_config), check=False)
        assert missing.returncode and "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED" in missing.stderr

        browser = browser_check("analytical", endpoint)
        target = api("/api/connections/fixture-receiver")
        tested = api("/api/connections/fixture-receiver/test", {"expectedRevision": target["revision"], "role": "SINK"})
        assert "CONNECTION_REACHABLE" in json.dumps(tested) and clickhouse_secret not in json.dumps(tested), tested

        task = api("/api/tasks/provided-target")
        assert task["targetType"] == PRODUCT, task
        api("/api/tasks/provided-target/actions", {"action": "START", "expectedRevision": task["revision"]})
        wait_for("ClickHouse worker snapshot",
                 lambda: ch("SELECT note FROM orders.orders WHERE id=1", check=False).stdout.strip() == "snapshot")
        mysql_sql("INSERT INTO fixture.orders VALUES (2,'before restart');")
        before = wait_for("ClickHouse first acknowledgment", lambda: acknowledged(0))
        identity, history = physical_id(), receipts()
        assert identity and history, (identity, history)
        stop(process)
        process = None
        mysql_sql("START TRANSACTION; UPDATE fixture.orders SET note='after restart' WHERE id=1;"
                  " DELETE FROM fixture.orders WHERE id=2; COMMIT;")
        process = start("after-save-without-provider")
        invalid = api("/api/tasks")["invalidConfigs"]
        assert "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED" in json.dumps(invalid), invalid
        assert physical_id() == identity and receipts() == history
        stop(process)
        process = start("worker-restart-with-provider", plugin)
        after = wait_for("ClickHouse resumed acknowledgment", lambda: acknowledged(before))
        assert after == before + 1 and history < receipts() and physical_id() == identity
        assert ch("SELECT id,note FROM orders.orders ORDER BY id").stdout.strip() == "1\tafter restart"
        assert hashlib.file_digest(core.open("rb"), "sha256").hexdigest() == core_hash
        (output / "evidence.json").write_text(json.dumps({
            "coreSha256": core_hash, "product": PRODUCT, "version": "25.8.33.6",
            "browser": browser, "targetUuid": identity, "retainedReceipts": len(history),
            "acknowledgedBefore": before, "acknowledgedAfter": after, "missingLogoFallback": True,
            "missingProvider": "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED",
        }, indent=2) + "\n")
        print(f"CLICKHOUSE_EXTERNAL_PROVIDER_RESUMED {before} -> {after}", flush=True)
    finally:
        if sys.exc_info()[0] is not None:
            for container in containers:
                report = command("docker", "logs", "--tail", "30", container, check=False)
                log = (report.stdout + report.stderr).replace(mysql_secret, "[redacted]").replace(clickhouse_secret, "[redacted]")
                (output / (container + ".log")).write_text(log)
        if process is not None:
            stop(process)
        cli_config.unlink(missing_ok=True)
        platform.unlink(missing_ok=True)
        for container in containers:
            command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
