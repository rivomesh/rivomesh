#!/usr/bin/env python3
"""Verify a new external journal product against a frozen core with native CDC and journal databases."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
from urllib.request import ProxyHandler, Request, build_opener
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_EXTERNAL_JOURNAL"
PROFILE = "FIXTURE_RELATIONAL_JOURNAL_V1"
PROVIDER = "io.github.rivomesh.fixture.journal.ExternalJournalStore"
MAIN = "io.github.rivomesh.Main"
HELPERS = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, free_origin, port, stop, wait_for = (
    HELPERS[name] for name in ("command", "free_origin", "port", "stop", "wait_for")
)


def digest(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def build_providers(java, core, output):
    classes = output / "classes"
    command(str(java.with_name("javac")), "--release", "21", "-cp", str(core), "-d", str(classes),
            str(ROOT / "tests/journal/ExternalJournalStore.java"))
    jars = {}
    for label, provider in (("original", PROVIDER), ("replacement", PROVIDER + "$Replacement"),
                            ("incompatible", PROVIDER + "$Incompatible")):
        jar = output / f"{label}.jar"
        with zipfile.ZipFile(jar, "w", zipfile.ZIP_DEFLATED) as module:
            for entry in sorted(classes.rglob("*.class")):
                module.write(entry, entry.relative_to(classes).as_posix())
            module.writestr("META-INF/services/io.github.rivomesh.api.JournalStoreProvider", provider + "\n")
        jars[label] = jar
    return jars


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--postgresql", type=Path, required=True, help="Independently built PostgreSQL target product JAR")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--previous-postgresql", type=Path, help="Verify older source modules fail closed")
    parser.add_argument("--chrome", type=Path, help="Create and bind the journal using the console wizard")
    args = parser.parse_args()
    java, core, postgres_module, output = (path.resolve() for path in
                                          (args.java, args.core, args.postgresql, args.output))
    output.mkdir(parents=True)
    baseline = digest(core)
    jars = build_providers(java, core, output)
    assert len({digest(jar) for jar in jars.values()}) == len(jars)
    journal_password, mysql_password, token = (secrets.token_hex(24) for _ in range(3))
    tag = "rivomesh-journal-provider-" + uuid.uuid4().hex[:8]
    mysql, postgres = tag + "-mysql", tag + "-postgres"
    containers = []
    origin = free_origin()
    opener = build_opener(ProxyHandler({}))
    task_id = "external-journal"
    task_api = f"/api/tasks/{task_id}"
    platform = output / "platform.json"
    task_config = output / "cli-task.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "control"),
        "pollMillis": 500, "sessions": {"secureCookie": False}}))
    platform.chmod(0o600)

    def api(path, body=None):
        request = Request(origin + path, json.dumps(body).encode() if body is not None else None,
                          {"Authorization": f"Bearer {token}", "Content-Type": "application/json",
                           "X-Request-ID": uuid.uuid4().hex})
        with opener.open(request, timeout=12) as response:
            return json.load(response)

    def invocation(provider, postgresql=postgres_module):
        classpath = [core, postgresql]
        if provider is not None:
            classpath.append(provider)
        return [str(java), "-cp", os.pathsep.join(map(str, classpath)), MAIN]

    def start(label, provider):
        with (output / f"{label}.log").open("w") as diagnostic:
            child = subprocess.Popen([*invocation(provider), "serve", str(platform)],
                                     cwd=ROOT, stdout=diagnostic, stderr=subprocess.STDOUT)
        try:
            wait_for("Controller readiness", lambda: api("/readyz"))
        except BaseException:
            stop(child)
            raise
        return child

    def mysql_sql(sql, check=True):
        return command("docker", "exec", "-e", f"MYSQL_PWD={mysql_password}", mysql, "mysql",
                       "-h127.0.0.1", "-uroot", "-BNe", sql, check=check)

    def pg_sql(sql, database="postgres", check=True):
        return command("docker", "exec", postgres, "psql", "-U", "postgres", "-d", database,
                       "-At", "-v", "ON_ERROR_STOP=1", "-c", sql, check=check).stdout.strip()

    def receipt():
        return pg_sql("SELECT fingerprint,generation,stream_seq,transaction_hash FROM sink_meta.rm_sink_job"
                      f" WHERE pipeline_id='{task_id}'").split("|")

    def journal_state():
        return pg_sql("SELECT generation,fingerprint,next_seq FROM external_log.rm_job"
                      f" WHERE pipeline_id='{task_id}'", "journal_fixture")

    def save_connection(id_, name, product, url, username, credential, role):
        return api("/api/connections", {"id": id_, "name": name, "product": product,
            "endpoint": url, "username": username, "credential": credential, "roles": {role: {}}})

    def reference(row, role):
        return {"id": row["id"], "revision": row["revision"], "role": role}

    process = None
    try:
        process = start("no-provider", None)
        assert PRODUCT not in {row["id"] for row in api("/api/connection-products")}
        stop(process)
        process = None

        command("docker", "run", "-d", "--name", mysql, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}", "-e", "MYSQL_ROOT_HOST=%",
                "mysql:8.4.13", "--server-id=98", "--log-bin=mysql-bin", "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
        containers.append(mysql)
        command("docker", "run", "-d", "--name", postgres, "-p", "127.0.0.1::5432",
                "-e", f"POSTGRES_PASSWORD={journal_password}", "postgres:17.12", "-c", "wal_level=logical")
        containers.append(postgres)
        wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0)
        wait_for("PostgreSQL readiness", lambda: pg_sql("SELECT 1", check=False) == "1")
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50));"
                  " INSERT INTO fixture.orders VALUES (1,'snapshot');")
        pg_sql("CREATE DATABASE journal_fixture")
        mysql_port, pg_port = port(mysql, 3306), port(postgres, 5432)
        sink_url = f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres"
        journal_url = f"jdbc:fixture-journal://127.0.0.1:{pg_port}/journal_fixture"

        config = {"formatVersion": 1, "pipelineId": task_id, "nodeId": "console-worker",
            "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 901376, "expectedVersion": "8.4"},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
            "journal": {"mode": "EXTERNAL", "product": PRODUCT, "namespace": "external_log"},
            "targets": [{"id": "target-1", "product": "POSTGRESQL", "metadataSchema": "sink_meta",
                         "mappings": {"fixture": "replica"}}]}
        cli = json.loads(json.dumps(config))
        cli["source"].update(host="127.0.0.1", port=mysql_port, username="root", password=mysql_password)
        cli["journal"].update(url=journal_url, username="postgres", password=journal_password)
        cli["targets"][0].update(url=sink_url, username="postgres", password=journal_password)
        task_config.write_text(json.dumps(cli))
        task_config.chmod(0o600)

        no_plugin = command(*invocation(None), "check", str(task_config), check=False)
        assert no_plugin.returncode and "JOURNAL_STORE_PROVIDER_NOT_INSTALLED" in no_plugin.stderr
        check = command(*invocation(jars["original"]), "check", str(task_config), check=False)
        assert check.returncode == 0, check.stderr
        report = json.loads(check.stdout)
        assert report["journal"]["storageProfile"] == PROFILE, report["journal"]
        assert pg_sql("SELECT to_regnamespace('external_log') IS NULL", "journal_fixture") == "t"

        pg_sql("CREATE SCHEMA fixture; CREATE TABLE fixture.orders (id bigint PRIMARY KEY, note text);"
               " ALTER TABLE fixture.orders REPLICA IDENTITY FULL;"
               " CREATE PUBLICATION fixture_publication FOR TABLE fixture.orders", "journal_fixture")
        feedback = json.loads(json.dumps(cli))
        feedback["pipelineId"] = "external-journal-feedback"
        feedback["source"] = {"type": "POSTGRESQL", "clusterId": "feedback",
            "topology": "SINGLE", "database": "journal_fixture", "username": "postgres",
            "password": journal_password, "postgresql": {
                "url": f"jdbc:postgresql://127.0.0.1:{pg_port}/journal_fixture",
                "publication": "fixture_publication", "slotPrefix": "feedback_slot",
            }}
        feedback["journal"]["namespace"] = "blocked_log"
        task_config.write_text(json.dumps(feedback))
        for action in ("check", "run"):
            blocked = command(*invocation(jars["original"]), action, str(task_config), check=False, timeout=20)
            assert blocked.returncode and "SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP" in blocked.stderr, blocked.stderr
        if args.previous_postgresql:
            earlier = args.previous_postgresql.resolve()
            for action in ("check", "run"):
                blocked = command(*invocation(jars["original"], earlier), action, str(task_config),
                                  check=False, timeout=20)
                assert blocked.returncode and "SOURCE_JOURNAL_IDENTITY_UNAVAILABLE" in blocked.stderr, blocked.stderr
        assert pg_sql("SELECT to_regnamespace('blocked_log') IS NULL", "journal_fixture") == "t"
        feedback["journal"]["url"] = f"jdbc:fixture-journal://127.0.0.1:{pg_port}/postgres"
        task_config.write_text(json.dumps(feedback))
        distinct = command(*invocation(jars["original"]), "check", str(task_config), check=False)
        assert distinct.returncode == 0, distinct.stderr
        assert pg_sql("SELECT to_regnamespace('blocked_log') IS NULL") == "t"

        process = start("original-provider", jars["original"])
        products = {row["id"]: row for row in api("/api/connection-products")}
        assert products[PRODUCT]["journalOnly"] and products[PRODUCT]["journalConnection"]
        assert products[PRODUCT]["journalConnector"]["profile"] == PROFILE
        assert any(row["id"] == PRODUCT and row["role"] == "JOURNAL" and row["status"] == "AVAILABLE"
                   for row in api("/api/capabilities"))
        source = save_connection("mysql-source", "Fixture MySQL", "MYSQL",
            f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture", "root", mysql_password, "SOURCE")
        sink = save_connection("postgres-sink", "Fixture PostgreSQL", "POSTGRESQL",
                               sink_url, "postgres", journal_password, "SINK")
        browser = None
        if args.chrome:
            result = subprocess.run(["node", str(ROOT / "tests/ui/browser-journal-provider.mjs"), str(args.chrome),
                origin, journal_url, str(output / "wizard.png")], cwd=ROOT, text=True, capture_output=True,
                env={**os.environ, "RM_PROVIDER_BROWSER_TOKEN": token, "RM_JOURNAL_FIXTURE_PASSWORD": journal_password},
                timeout=100)
            if result.returncode:
                raise RuntimeError(result.stderr)
            browser = result.stdout.strip()
            journal = api("/api/connections/external-log")
        else:
            journal = save_connection("external-log", "External fixture journal", PRODUCT,
                                      journal_url, "postgres", journal_password, "SINK")
            bindings = {"source": reference(source, "SOURCE"), "targets": {"target-1": reference(sink, "SINK")},
                        "journal": reference(journal, "SINK")}
            api("/api/v1/tasks", {"config": config, "bindings": bindings})
        selected = {"expectedRevision": journal["revision"], "role": "SINK"}
        tested = api("/api/connections/external-log/test", selected)
        assert "CONNECTION_REACHABLE" in json.dumps(tested) and journal_password not in json.dumps(tested)
        preflight = api("/api/connections/external-log/preflight", {**selected, "journalNamespace": "external_log"})
        checks = {row["id"]: row["status"] for row in preflight["checks"]}
        assert list(checks.values()).count("VERIFIED") >= 2, checks
        assert journal_password not in json.dumps(preflight)
        binding = reference(journal, "SINK")
        saved = api(task_api + "/configuration")["config"]
        assert saved["journal"]["product"] == PRODUCT and saved["connectionBindings"]["journal"] == binding
        exported = api(task_api + "/configuration/export")["yaml"]
        assert PRODUCT in exported and journal_password not in exported and mysql_password not in exported
        task = api(task_api)
        api(task_api + "/actions", {"action": "START", "expectedRevision": task["revision"]})
        wait_for("Worker snapshot", lambda: pg_sql("SELECT note FROM replica.orders WHERE id=1", check=False) == "snapshot")
        mysql_sql("INSERT INTO fixture.orders VALUES (2,'captured')")
        wait_for("Worker increment", lambda: pg_sql("SELECT note FROM replica.orders WHERE id=2", check=False) == "captured")
        before, state = receipt(), journal_state()
        assert len(before) == 4 and int(before[2]) > 0 and len(before[3]) == 64
        stop(process)
        process = None
        assert journal_state() == state

        task_config.write_text((output / "tasks" / f"{task_id}.yml").read_text())
        bad = command(*invocation(jars["incompatible"]), "run", str(task_config), check=False, timeout=20)
        assert bad.returncode and "JOURNAL_IDENTITY_MISMATCH" in bad.stderr, bad.stderr
        assert journal_state() == state and receipt() == before
        mysql_sql("START TRANSACTION; UPDATE fixture.orders SET note='restarted' WHERE id=1;"
                  " DELETE FROM fixture.orders WHERE id=2; COMMIT;")
        process = start("missing-provider-after-save", None)
        invalid = api("/api/tasks")["invalidConfigs"]
        assert "JOURNAL_STORE_PROVIDER_NOT_INSTALLED" in json.dumps(invalid), invalid
        assert journal_state() == state and receipt() == before
        stop(process)
        process = start("replacement-provider", jars["replacement"])
        wait_for("Replacement resumed original cut", lambda:
                 pg_sql("SELECT id,note FROM replica.orders ORDER BY id") == "1|restarted")
        after = receipt()
        assert before[:2] == after[:2] and int(after[2]) == int(before[2]) + 1 and before[3] != after[3]
        assert api(task_api + "/configuration")["config"]["connectionBindings"]["journal"] == binding
        assert baseline == digest(core)
    finally:
        if process is not None:
            stop(process)
        task_config.unlink(missing_ok=True)
        platform.unlink(missing_ok=True)
        for container in containers:
            command("docker", "rm", "-f", "-v", container, check=False)

    (output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "coreSha256": baseline, "postgresqlSha256": digest(postgres_module),
        "modules": {label: digest(jar) for label, jar in jars.items()}, "product": PRODUCT, "profile": PROFILE,
        "beforeAcknowledgment": int(before[2]), "afterAcknowledgment": int(after[2]), "browser": browser,
        "fingerprintRetained": True, "generationRetained": True,
        "missingProvider": "JOURNAL_STORE_PROVIDER_NOT_INSTALLED", "changedProfile": "JOURNAL_IDENTITY_MISMATCH",
        "feedbackGuard": "SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP",
        "legacySourceGuard": "SOURCE_JOURNAL_IDENTITY_UNAVAILABLE" if args.previous_postgresql else None,
    }, indent=2) + "\n")
    print(f"EXTERNAL_JOURNAL_PROVIDER_RESUMED {before[2]} -> {after[2]}", flush=True)


if __name__ == "__main__":
    main()
