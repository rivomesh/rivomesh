#!/usr/bin/env python3
"""Open an existing external PostgreSQL journal using the new storage provider."""

import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]
helpers = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, port, stop, launch, free_origin, auth_request = (
    helpers[key] for key in ("command", "wait_for", "port", "stop", "launch", "free_origin", "auth_request")
)
MAIN = "io.github.rivomesh.cdc.PostgresqlJournalProviderAcceptance"



def worker_upgrade(args, output, pg, password):
    mysql = pg + "-mysql"
    mysql_password = secrets.token_hex(24)
    task_file = output / "existing-task.json"
    child = None

    def pg_sql(sql, check=True):
        return command("docker", "exec", pg, "psql", "-U", "postgres", "-At",
                       "-v", "ON_ERROR_STOP=1", "-c", sql, check=check).stdout.strip()

    def mysql_sql(sql, check=True):
        return subprocess.run(["docker", "exec", "-e", "MYSQL_PWD", mysql, "mysql", "-h127.0.0.1",
                               "-uroot", "-BNe", sql], env={**os.environ, "MYSQL_PWD": mysql_password},
                              capture_output=True, text=True, check=check, timeout=75)

    def start(label, artifact):
        with (output / (label + ".log")).open("w") as log:
            return subprocess.Popen([str(args.java), "-jar", str(artifact), "run", str(task_file)],
                                    stdout=log, stderr=subprocess.STDOUT)

    def receipt():
        return pg_sql("SELECT fingerprint,generation,stream_seq,transaction_hash FROM worker_meta.rm_sink_job",
                      check=False).split("|")

    command("docker", "run", "-d", "--name", mysql, "-p", "127.0.0.1::3306",
            "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}", "-e", "MYSQL_ROOT_HOST=%",
            "mysql:8.4.13", "--server-id=85", "--log-bin=mysql-bin", "--gtid-mode=ON",
            "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
    try:
        wait_for("MySQL readiness for the external journal", lambda: mysql_sql("SELECT 1", check=False).returncode == 0,
                 seconds=120)
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50));"
                  " INSERT INTO fixture.orders VALUES (1,'snapshot');")
        pg_sql("CREATE DATABASE journal_worker")
        pg_url = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}"
        config = {"formatVersion": 1, "pipelineId": "external-journal-worker", "nodeId": "local",
            "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 901377, "expectedVersion": "8.4",
                       "host": "127.0.0.1", "port": port(mysql, 3306), "username": "root", "password": mysql_password},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
            "journal": {"mode": "EXTERNAL", "product": "POSTGRESQL", "url": pg_url + "/journal_worker",
                        "username": "postgres", "password": password, "namespace": "worker_journal"},
            "targets": [{"id": "target-1", "product": "POSTGRESQL", "metadataSchema": "worker_meta",
                "mappings": {"fixture": "worker_copy"}, "url": pg_url + "/postgres",
                "username": "postgres", "password": password}]}
        task_file.write_text(json.dumps(config))
        task_file.chmod(0o600)
        current, previous = args.core.resolve(), args.previous.resolve()
        cli = json.loads(command(str(args.java), "-jar", str(current), "check", str(task_file)).stdout)
        assert cli["journal"]["storageProfile"] == "POSTGRESQL_RELATIONAL_JOURNAL_V1"
        child = start("old-worker", previous)
        wait_for("old worker snapshot",
                 lambda: pg_sql("SELECT note FROM worker_copy.orders WHERE id=1", check=False) == "snapshot")
        mysql_sql("INSERT INTO fixture.orders VALUES (2,'first increment')")
        wait_for("old worker increment",
                 lambda: pg_sql("SELECT note FROM worker_copy.orders WHERE id=2", check=False) == "first increment")
        before = receipt()
        assert len(before) == 4 and int(before[2]) > 0, before
        stop(child)
        child = None
        mysql_sql("UPDATE fixture.orders SET note='after upgrade' WHERE id=2")
        child = start("new-worker", current)
        wait_for("new worker resumed from external journal",
                 lambda: pg_sql("SELECT note FROM worker_copy.orders WHERE id=2", check=False) == "after upgrade")
        after = receipt()
        assert before[:2] == after[:2] and int(after[2]) == int(before[2]) + 1 and before[3] != after[3]
        print(f"POSTGRESQL_JOURNAL_WORKER_UPGRADE {before[2]} -> {after[2]}", flush=True)
    finally:
        if child is not None:
            stop(child)
        task_file.unlink(missing_ok=True)
        command("docker", "rm", "-f", "-v", mysql, check=False)


def console_check(args, output, url, password):
    token = secrets.token_hex(24)
    origin = free_origin()
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller"),
        "pollMillis": 500, "sessions": {"secureCookie": False}}))
    platform.chmod(0o600)
    child = launch(str(args.java), args.core.resolve(), platform, output / "console.log")
    try:
        wait_for("Journal console readiness", lambda: auth_request(origin, token, "/readyz"))
        saved = auth_request(origin, token, "/api/connections", {"id": "journal-db", "name": "Journal PostgreSQL",
            "product": "POSTGRESQL", "endpoint": url, "username": "postgres", "credential": password,
            "roles": {"SINK": {}}})
        report = auth_request(origin, token, "/api/connections/journal-db/preflight", {
            "expectedRevision": saved["revision"], "role": "SINK", "journalNamespace": "stage3_journal"})
        checks = {check["id"]: check for check in report["checks"]}
        assert checks["POSTGRESQL_JOURNAL_PROFILE"]["status"] == "VERIFIED", report
        assert checks["POSTGRESQL_JOURNAL_DATABASE"]["status"] == "VERIFIED", report
        assert checks["POSTGRESQL_JOURNAL_WRITE"]["status"] == "NOT_CHECKED", report
        assert password not in json.dumps(report)
        print("POSTGRESQL_JOURNAL_CONNECTION_PREFLIGHT_ACCEPTED", flush=True)
    finally:
        stop(child)
        platform.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    previous, current = args.previous.resolve(), args.core.resolve()
    tag = "rivomesh-stage3-journal-" + uuid.uuid4().hex[:8]
    password = secrets.token_hex(24)
    env = {**os.environ, "RIVOMESH_JOURNAL_FIXTURE_PASSWORD": password}
    command(str(args.java.with_name("javac")), "-cp", str(current), "-d", str(output),
            str(ROOT / "tests/journal/PostgresqlJournalProviderAcceptance.java"))
    command("docker", "run", "-d", "--name", tag, "-p", "127.0.0.1::5432",
            "-e", f"POSTGRES_PASSWORD={password}", "postgres:17.12")
    try:
        wait_for("PostgreSQL did not start", lambda: command("docker", "exec", tag, "pg_isready",
                 "-U", "postgres", "-h", "127.0.0.1", check=False).returncode == 0)
        jdbc = f"jdbc:postgresql://127.0.0.1:{port(tag, 5432)}/postgres"
        for action, artifact in (("seed", previous), ("verify", current)):
            subprocess.run([str(args.java), "-cp", os.pathsep.join((str(output), str(artifact))),
                              MAIN, action, jdbc, str(output / "old-epoch")], env=env, check=True, timeout=75)
        console_check(args, output, jdbc, password)
        worker_upgrade(args, output, tag, password)
    finally:
        command("docker", "rm", "-f", "-v", tag, check=False)


if __name__ == "__main__":
    main()
