#!/usr/bin/env python3
"""Exercise a separate JDBC target on the same core with real MySQL, PostgreSQL and Chrome."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import runpy
import secrets
import subprocess
import urllib.error
import urllib.parse
import uuid

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_PG_TEXT"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, stop, port, launch, free_origin, auth_request, check_logo = (
    helpers[name] for name in ("command", "wait_for", "stop", "port", "launch", "free_origin", "auth_request", "check_logo")
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--plugin", type=Path, required=True)
    parser.add_argument("--engine-module", type=Path, help="PostgreSQL product JAR when using an external core")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--chrome")
    args = parser.parse_args()
    core, plugin, output = (path.resolve() for path in (args.core, args.plugin, args.output))
    output.mkdir(parents=True, exist_ok=False)
    core_sha = hashlib.file_digest(core.open("rb"), "sha256").hexdigest()
    token, mysql_password, pg_password = (secrets.token_hex(24) for _ in range(3))
    tag = "rivomesh-jdbc-provider-" + uuid.uuid4().hex[:8]
    origin = free_origin()
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller"),
        "pollMillis": 500, "sessions": {"secureCookie": False}}))
    platform.chmod(0o600)
    cli_path = output / "check-task.json"
    process = None
    containers = []
    mysql, pg = tag + "-mysql", tag + "-postgres"

    def run(label, provider):
        dependencies = [item for item in (args.engine_module, provider) if item is not None]
        modules = os.pathsep.join(str(item.resolve()) for item in dependencies) or None
        result = launch(args.java, core, platform, output / (label + ".log"), modules)
        try:
            wait_for("Controller was not ready", lambda: auth_request(origin, token, "/readyz"))
        except BaseException:
            stop(result)
            raise
        return result

    def api(path, body=None):
        try:
            return auth_request(origin, token, path, body)
        except urllib.error.HTTPError as failure:
            raise RuntimeError(f"{path} returned {failure.code}: {failure.read().decode()}") from failure

    def mysql_sql(statement, check=True):
        return command("docker", "exec", "-e", f"MYSQL_PWD={mysql_password}", mysql,
                       "mysql", "-uroot", "-BNe", statement, check=check)

    def postgres_sql(statement, check=True):
        return command("docker", "exec", pg, "psql", "-U", "postgres", "-d", "postgres", "-At",
                       "-v", "ON_ERROR_STOP=1", "-c", statement, check=check)

    try:
        process = run("without-provider", None)
        products = {row["id"]: row for row in api("/api/connection-products")}
        assert PRODUCT not in products and "POSTGRESQL" in products
        stop(process)

        command("docker", "run", "-d", "--name", mysql, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}", "-e", "MYSQL_ROOT_HOST=%",
                "mysql:8.4.13", "--server-id=83", "--log-bin=mysql-bin", "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL")
        containers.append(mysql)
        command("docker", "run", "-d", "--name", pg, "-p", "127.0.0.1::5432",
                "-e", f"POSTGRES_PASSWORD={pg_password}", "postgres:17.12")
        containers.append(pg)
        # The image's temporary bootstrap server accepts socket clients before TCP is available.
        wait_for("MySQL was not ready", lambda: command(
            "docker", "exec", "-e", f"MYSQL_PWD={mysql_password}", mysql, "mysql",
            "--protocol=TCP", "-h127.0.0.1", "-uroot", "-e", "SELECT 1", check=False).returncode == 0)
        wait_for("PostgreSQL was not ready", lambda: postgres_sql("SELECT 1", check=False).returncode == 0)
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50));"
                  " INSERT INTO fixture.orders VALUES (1,'snapshot');")
        mysql_port, pg_port = port(mysql, 3306), port(pg, 5432)
        endpoint = f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres"
        process = run("with-provider", plugin)
        products = {row["id"]: row for row in api("/api/connection-products")}
        descriptor = products[PRODUCT]["jdbcConnector"]
        assert descriptor["available"] and descriptor["options"][0]["key"] == "textStorage"
        check_logo(origin, descriptor["logo"])
        assert any(row["id"] == PRODUCT and row["role"] == "SINK" for row in api("/api/capabilities"))
        source = api("/api/connections", {"id": "fixture-source", "name": "Fixture MySQL", "product": "MYSQL",
            "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture", "username": "root", "credential": mysql_password,
            "roles": {"SOURCE": {}}})
        config = {"formatVersion": 1, "pipelineId": "provided-target", "nodeId": "console-worker",
            "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 901374, "expectedVersion": "8.4"},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]}, "journal": {"mode": "LOCAL"},
            "targets": [{"id": "target-1", "product": PRODUCT, "connectorKind": "JDBC", "metadataSchema": "sync_meta",
                         "mappings": {"fixture": "orders"}, "connectorOptions": {"textStorage": "TEXT"}}]}
        cli = json.loads(json.dumps(config))
        cli["source"].update(host="127.0.0.1", port=mysql_port, username="root", password=mysql_password)
        cli["targets"][0].update(url=endpoint, username="postgres", password=pg_password)
        cli["journal"]["path"] = str(output / "cli-journal")
        cli_path.write_text(json.dumps(cli))
        cli_path.chmod(0o600)
        dependencies = [item for item in (core, args.engine_module, plugin) if item is not None]
        java = [args.java, "-cp", os.pathsep.join(str(item.resolve()) for item in dependencies), "io.github.rivomesh.Main"]
        if args.engine_module is not None:
            missing_engine = command(args.java, "-cp", os.pathsep.join(map(str, (core, plugin))),
                                     "io.github.rivomesh.Main", "check", str(cli_path), check=False)
            assert missing_engine.returncode and "JDBC_TARGET_ENGINE_PROVIDER_NOT_INSTALLED" in missing_engine.stderr

        def preview_type(task):
            cli_path.write_text(json.dumps(task))
            result = json.loads(command(*java, "check", str(cli_path)).stdout)
            columns = result["projectionPreview"]["tables"][0]["columns"]
            return next(column["targetType"] for column in columns if column["source"] == "note")

        assert preview_type(cli) == "TEXT"
        cli["targets"][0]["connectorOptions"]["textStorage"] = "VARCHAR"
        assert preview_type(cli) == "VARCHAR(50)"
        missing = command(args.java, "-jar", str(core), "check", str(cli_path), check=False)
        assert missing.returncode and "JDBC_TARGET_PROVIDER_NOT_INSTALLED" in missing.stderr
        cli_path.unlink()
        assert postgres_sql("SELECT to_regnamespace('orders') IS NULL AND to_regnamespace('sync_meta') IS NULL").stdout.strip() == "t"

        browser = None
        if args.chrome:
            result = subprocess.run(["node", str(ROOT / "tests/ui/browser-message-provider.mjs"), args.chrome,
                origin, endpoint, str(output / "wizard.png"), "jdbc"], cwd=ROOT, text=True, capture_output=True,
                env={**os.environ, "RM_PROVIDER_BROWSER_TOKEN": token, "RM_JDBC_FIXTURE_PASSWORD": pg_password},
                timeout=100)
            if result.returncode:
                raise RuntimeError(result.stderr)
            browser = result.stdout.strip()
            target = api("/api/connections/fixture-receiver")
        else:
            target = api("/api/connections", {"id": "fixture-receiver", "name": "Fixture PostgreSQL", "product": PRODUCT,
                "endpoint": endpoint, "username": "postgres", "credential": pg_password, "roles": {"SINK": {}}})
            api("/api/v1/tasks", {"config": config, "bindings": {
                "source": {"id": source["id"], "revision": source["revision"], "role": "SOURCE"},
                "targets": {"target-1": {"id": target["id"], "revision": target["revision"], "role": "SINK"}}}})
        tested = api("/api/connections/fixture-receiver/test", {"expectedRevision": target["revision"], "role": "SINK"})
        assert "CONNECTION_REACHABLE" in json.dumps(tested) and pg_password not in json.dumps(tested)
        query = urllib.parse.urlencode({"revision": target["revision"], "role": "SINK", "catalog": "postgres"})
        catalog = api("/api/v1/connections/fixture-receiver/catalog?" + query)
        assert catalog["kind"] == "SCHEMA" and any(item["name"] == "public" for item in catalog["items"]), catalog
        task = api("/api/tasks/provided-target")
        assert task["targetType"] == PRODUCT
        api("/api/tasks/provided-target/actions", {"action": "START", "expectedRevision": task["revision"]})
        wait_for("The JDBC worker did not apply its snapshot",
                 lambda: postgres_sql("SELECT note FROM orders.orders WHERE id=1", check=False).stdout.strip() == "snapshot")
        physical_type = postgres_sql("""
            SELECT pg_catalog.format_type(atttypid, atttypmod) FROM pg_catalog.pg_attribute
            WHERE attrelid='orders.orders'::regclass AND attname='note'
            """).stdout.strip()
        assert physical_type == "text"
        mysql_sql("INSERT INTO fixture.orders VALUES (2,'before restart');")

        def acknowledged(after):
            task = api("/api/tasks/provided-target")
            state = task.get("status") or {}
            value = (state.get("subscriptions") or [{}])[0].get("acknowledged", 0)
            return value if task.get("statusAvailable") and value > after else None

        def native_receipt():
            return postgres_sql("SELECT fingerprint,generation,stream_seq,transaction_id,transaction_hash "
                                "FROM sync_meta.rm_sink_job WHERE pipeline_id='provided-target'").stdout.strip().split("|")

        before_ack = wait_for("The first increment did not commit", lambda: acknowledged(0))
        before = native_receipt()
        assert int(before[2]) == before_ack and len(before[4]) == 64
        stop(process)
        saved_projection = (output / "tasks/provided-target.yml").read_text()
        incompatible, changed = re.subn(r'(?m)^(\s*textStorage: )"TEXT"$', r'\1"VARCHAR"', saved_projection)
        assert changed == 1
        cli_path.write_text(incompatible)
        cli_path.chmod(0o600)
        mismatch = command(*java, "run", str(cli_path), check=False, timeout=20)
        assert mismatch.returncode and "JOURNAL_IDENTITY_MISMATCH" in mismatch.stderr
        assert native_receipt() == before
        cli_path.unlink()
        mysql_sql("START TRANSACTION; UPDATE fixture.orders SET note='after restart' WHERE id=1;"
                  " DELETE FROM fixture.orders WHERE id=2; COMMIT;")
        process = run("without-provider-after-save", None)
        unavailable = api("/api/tasks")
        assert "JDBC_TARGET_PROVIDER_NOT_INSTALLED" in json.dumps(unavailable["invalidConfigs"]), unavailable
        assert native_receipt() == before
        stop(process)
        process = run("with-provider-restart", plugin)
        after_ack = wait_for("The JDBC worker did not resume the old checkpoint", lambda: acknowledged(before_ack))
        after = native_receipt()
        assert before[:2] == after[:2] and after_ack == before_ack + 1 == int(after[2])
        assert before[3] != after[3] and before[4] != after[4]
        assert postgres_sql("SELECT id,note FROM orders.orders ORDER BY id").stdout.strip() == "1|after restart"
        assert hashlib.file_digest(core.open("rb"), "sha256").hexdigest() == core_sha
        (output / "evidence.json").write_text(json.dumps({
            "coreSha256": core_sha,
            "pluginSha256": hashlib.file_digest(plugin.open("rb"), "sha256").hexdigest(),
            "product": PRODUCT, "browser": browser, "catalog": "SCHEMA", "nativeType": physical_type,
            "beforeAcknowledgment": before_ack, "afterAcknowledgment": after_ack,
            "fingerprintRetained": True, "generationRetained": True, "missingProvider": "JDBC_TARGET_PROVIDER_NOT_INSTALLED",
            "changedPhysicalOption": "JOURNAL_IDENTITY_MISMATCH",
        }, indent=2) + "\n")
        print(f"JDBC_TARGET_PROVIDER_RESUMED {before_ack} -> {after_ack}", flush=True)
    finally:
        if process is not None:
            stop(process)
        cli_path.unlink(missing_ok=True)
        platform.unlink(missing_ok=True)
        for container in containers:
            command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
