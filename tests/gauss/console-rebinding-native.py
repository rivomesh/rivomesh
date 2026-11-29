#!/usr/bin/env python3
"""Rebind a running PostgreSQL replication task to an explicit openGauss profile."""

import argparse
from datetime import datetime, timezone
from hashlib import file_digest
import json
import os
from pathlib import Path
import secrets
import shlex
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


def reserve_port():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


def wait_for(condition, description):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.25)
    raise AssertionError(description)


def artifact_hash(path):
    with path.open("rb") as artifact:
        return file_digest(artifact, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", default="java")
    parser.add_argument("--gauss-container", default="opengauss")
    parser.add_argument("--gauss-port", type=int, default=5432)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    artifact = args.artifact.resolve()
    suffix = secrets.token_hex(6)
    gauss_database = f"rm_cw05_db_{suffix}"
    gauss_user = f"rm_cw05_user_{suffix}"
    gauss_password = "Aa9!" + secrets.token_urlsafe(20)
    source_password = secrets.token_hex(24)
    token = secrets.token_hex(32)
    source_port, console_port = reserve_port(), reserve_port()
    while console_port == source_port:
        console_port = reserve_port()
    base = f"http://127.0.0.1:{console_port}"
    jdbc_target = f"jdbc:postgresql://127.0.0.1:{args.gauss_port}/{gauss_database}?connectTimeout=3&socketTimeout=10"

    def redact(message):
        for secret in (gauss_password, source_password, token):
            message = message.replace(secret, "[redacted]")
        return message

    def command(argv, sql=None):
        result = subprocess.run(argv, input=sql, text=True, encoding="utf-8", capture_output=True, timeout=35)
        if result.returncode != 0:
            raise RuntimeError(redact((result.stdout + result.stderr).strip()[-1800:]))
        return result.stdout.strip()

    def gauss(database, statement):
        return command(["docker", "exec", "-i", "-u", "omm", args.gauss_container, "bash", "-lc",
                        'exec gsql -X -q -v ON_ERROR_STOP=1 -d "$1" -At', "fixture-gsql", database], statement)

    def container_start():
        return command(["docker", "inspect", "--format", "{{.State.StartedAt}}", args.gauss_container])

    report = {"status": "FAIL", "startedAtUtc": datetime.now(timezone.utc).isoformat(),
              "artifactSha256": artifact_hash(artifact), "fixtureSha256": artifact_hash(Path(__file__)),
              "checks": []}

    def passed(text):
        print(f"PASS {text}", flush=True)
        report["checks"].append(text)

    opener = build_opener(ProxyHandler({}))

    def api(path, method="GET", payload=None, status=200):
        request = Request(base + path, json.dumps(payload).encode() if payload is not None else None,
                          method=method, headers={"Authorization": f"Bearer {token}",
                                                  "Content-Type": "application/json",
                                                  "X-Request-ID": f"cw05_{secrets.token_hex(12)}"})
        try:
            with opener.open(request, timeout=12) as response:
                observed_status, data = response.status, json.load(response)
        except HTTPError as response:
            observed_status, data = response.code, json.load(response)
        assert observed_status == status, (method, path, observed_status, data.get("code"))
        assert not any(secret in json.dumps(data) for secret in (gauss_password, source_password, token))
        return data

    database_created = False
    role_created = False
    with tempfile.TemporaryDirectory(prefix="rm-cw05-gauss-") as temporary:
        fixture = Path(temporary)
        pg_data = fixture / "pg"
        pg_socket = fixture / "socket"
        pg_socket.mkdir(mode=0o700)
        state = fixture / "state"
        platform = fixture / "platform.json"
        platform.write_text(json.dumps({"port": console_port, "bind": "127.0.0.1",
                                       "authToken": "${RM_CW05_GAUSS_TOKEN}", "autoStart": False,
                                       "workerHeapMiB": 96, "pollMillis": 300,
                                       "tasksDirectory": str(fixture / "tasks"), "dataDirectory": str(state)}))
        cli = [args.java, "-XX:ActiveProcessorCount=2", "-Xms24m", "-Xmx160m", "-jar", artifact]
        pg_started = False
        process = None
        console_log = fixture / "console.log"

        def start_console():
            nonlocal process
            with console_log.open("ab") as log:
                process = subprocess.Popen([*cli, "serve", platform], stdout=log, stderr=subprocess.STDOUT,
                                           env=dict(os.environ, RM_CW05_GAUSS_TOKEN=token))

            def ready():
                if process.poll() is not None:
                    raise RuntimeError("Fixture console exited")
                try:
                    return api("/readyz").get("status") == "UP"
                except (URLError, ConnectionResetError, AssertionError):
                    return False

            wait_for(ready, "Fixture console did not become ready")

        def stop_console():
            nonlocal process
            if process is not None:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=12)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                process = None

        def pg_tool(name, *options):
            return command([args.pg_bin.resolve() / name, *options])

        def pg(statement):
            return command([args.psql, "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-U", "admin",
                            "-h", pg_socket, "-p", str(source_port), "-d", "postgres"], statement)

        def receipt():
            return gauss(gauss_database, "SELECT fingerprint,generation,stream_seq,transaction_id,transaction_hash "
                         "FROM cw_control.rm_sink_job WHERE pipeline_id='gauss-rebinding'").split("|")

        def objects():
            return gauss(gauss_database, "SELECT n.nspname||'.'||c.relname,c.oid FROM pg_catalog.pg_class c "
                         "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                         "WHERE n.nspname IN ('cw_data','cw_control') AND c.relkind='r' ORDER BY 1")

        def snapshot():
            return gauss(gauss_database, "SELECT snapshot_id,snapshot_state FROM cw_control.rm_sink_table "
                         "WHERE pipeline_id='gauss-rebinding' ORDER BY table_id")

        def rows():
            return gauss(gauss_database, "SELECT id FROM cw_data.items ORDER BY id")

        route = "/api/tasks/gauss-rebinding"
        configuration_route = route + "/configuration"

        def action(name):
            return api(route + "/actions", "POST", {"action": name, "expectedRevision": api(route)["revision"]}, 202)

        def journal():
            document = state / "worker-configs" / "gauss-rebinding.yml"
            return json.loads(command([*cli, "status", document]))

        try:
            started = container_start()
            gauss("postgres", f"CREATE ROLE {gauss_user} LOGIN PASSWORD '{gauss_password}';")
            role_created = True
            gauss("postgres", f"CREATE DATABASE {gauss_database} OWNER {gauss_user} DBCOMPATIBILITY 'PG';")
            database_created = True
            gauss("postgres", f"REVOKE CONNECT ON DATABASE {gauss_database} FROM PUBLIC;\n"
                  f"GRANT CONNECT ON DATABASE {gauss_database} TO {gauss_user};")
            report["targetVersion"] = gauss(gauss_database, "SELECT pg_catalog.version()")
            report["targetCompatibility"] = gauss(gauss_database, "SELECT datcompatibility FROM pg_catalog.pg_database "
                                                  "WHERE datname=current_database()")
            assert "openGauss" in report["targetVersion"] and report["targetCompatibility"] == "PG"
            report["sourceVersion"] = pg_tool("postgres", "--version")
            pg_tool("initdb", "-D", pg_data, "--username=admin", "--auth-local=trust",
                    "--auth-host=scram-sha-256", "--encoding=UTF8", "--no-locale")
            pg_tool("pg_ctl", "start", "-D", pg_data, "-w", "-l", fixture / "postgres.log", "-o",
                    f"-p {source_port} -h 127.0.0.1 -c wal_level=logical -c unix_socket_directories={shlex.quote(str(pg_socket))}")
            pg_started = True
            pg(f"CREATE ROLE capture LOGIN REPLICATION PASSWORD '{source_password}';\n"
               "CREATE SCHEMA origin; CREATE TABLE origin.items(id bigint PRIMARY KEY);\n"
               "ALTER TABLE origin.items REPLICA IDENTITY FULL; INSERT INTO origin.items VALUES (1);\n"
               "GRANT USAGE ON SCHEMA origin TO capture; GRANT SELECT ON origin.items TO capture;\n"
               "CREATE PUBLICATION cw05 FOR TABLE origin.items;")
            start_console()
            api("/api/tasks", "POST", {"config": {
                "formatVersion": 1, "pipelineId": "gauss-rebinding", "nodeId": "cw05-worker",
                "source": {"type": "POSTGRESQL", "clusterId": "cw05-source", "database": "postgres",
                           "topology": "SINGLE", "username": "capture", "password": source_password,
                           "postgresql": {"url": f"jdbc:postgresql://127.0.0.1:{source_port}/postgres",
                                          "publication": "cw05", "slotPrefix": "cw05"}},
                "databases": ["origin"], "journal": {"mode": "LOCAL"},
                "leaseMillis": 5000, "heartbeatMillis": 300, "retryDelayMillis": 200,
                "targets": [{"id": "gauss", "product": "GAUSS", "url": jdbc_target,
                             "username": gauss_user, "password": gauss_password,
                             "metadataSchema": "cw_control", "mappings": {"origin": "cw_data"}}],
            }}, 201)
            action("START")

            def delivered(sequence):
                task = api(route)
                status = task.get("status") or {}
                if status.get("error_code"):
                    raise AssertionError((task.get("workerState"), status.get("error_code")))
                targets = status.get("subscriptions", [])
                return (targets and int(targets[0]["acknowledged"]) == sequence
                        and status.get("snapshotAcknowledgments", {}).get("gauss") == 1)

            wait_for(lambda: delivered(0), "Legacy GAUSS snapshot did not reach the target")
            assert rows() == "1"
            pg("INSERT INTO origin.items VALUES (2)")
            wait_for(lambda: delivered(1), "Legacy GAUSS did not receive the first WAL transaction")
            action("STOP")
            wait_for(lambda: api(route)["workerState"] == "STOPPED", "Worker did not stop")
            slot_query = "SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary"
            slot = pg(slot_query)
            assert slot.startswith("cw05_") and "\n" not in slot
            assert pg(f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{slot}'") == "t"
            before, original_objects, original_snapshot = receipt(), objects(), snapshot()
            prior_journal = journal()
            assert before[1] == prior_journal["generation"] and before[2] == "1" and before[4]
            assert original_snapshot.endswith("|COMPLETE") and len(original_objects.splitlines()) == 4
            assert rows() == "1\n2"
            passed("Legacy GAUSS completed a snapshot and committed a real PostgreSQL WAL transaction")

            config = api(configuration_route)
            assert config["config"]["targets"][0]["product"] == "GAUSS"
            connection = {"name": "Rebinding fixture", "product": "OPENGAUSS", "endpoint": jdbc_target,
                          "username": gauss_user, "credential": gauss_password, "roles": {"SINK": {}}}
            saved = api("/api/connections", "POST", dict(connection, id="gauss-fixture"), 201)
            different = api("/api/connections", "POST", dict(connection, id="gauss-different-url",
                                                            endpoint=jdbc_target + "&applicationName=other"), 201)

            def binding(entry):
                return {"expectedRevision": config["revision"], "bindings": {"targets": {
                    "gauss": {"id": entry["id"], "revision": entry["revision"], "role": "SINK"}}}}

            binding_route = configuration_route + "/connections"
            assert api(binding_route + "/validate", "POST", binding(different), 409)["code"] == "CONNECTION_GAUSS_ENDPOINT_CHANGED"
            proposed = binding(saved)
            preview = api(binding_route + "/validate", "POST", proposed)
            assert preview["migrationRequired"] is False and api(configuration_route)["revision"] == config["revision"]
            assert receipt() == before and objects() == original_objects and snapshot() == original_snapshot
            updated = api(binding_route, "PUT", proposed)
            assert updated["workerState"] == "STOPPED"
            after = api(configuration_route)
            assert after["revision"] != config["revision"]
            assert after["config"]["targets"][0]["product"] == "OPENGAUSS"
            assert after["config"]["connectionBindings"]["targets"] == proposed["bindings"]["targets"]
            assert api(binding_route, "PUT", proposed, 409)["code"] == "REVISION_CHANGED"
            assert receipt() == before and objects() == original_objects and snapshot() == original_snapshot
            assert journal()["generation"] == before[1]
            passed("Console preview and commit retained the journal, native receipt, snapshot and physical relations")

            stop_console()
            pg("INSERT INTO origin.items VALUES (3)")
            start_console()
            assert api(configuration_route)["revision"] == after["revision"] and api(route)["workerState"] == "STOPPED"
            assert rows() == "1\n2"
            action("START")
            wait_for(lambda: delivered(2), "Explicit openGauss Worker did not resume the original WAL slot")
            current = receipt()
            assert rows() == "1\n2\n3" and current[:2] == before[:2] and current[2] == "2"
            assert current[3:5] != before[3:5]
            assert objects() == original_objects and snapshot() == original_snapshot and pg(slot_query) == slot
            action("STOP")
            wait_for(lambda: api(route)["workerState"] == "STOPPED", "Rebound Worker did not stop")
            assert journal()["generation"] == current[1]
            report["continuity"] = {"receiptBefore": 1, "receiptAfter": 2, "journalGeneration": current[1],
                                    "snapshotId": original_snapshot.split("|")[0],
                                    "relationOids": dict(row.split("|") for row in original_objects.splitlines()),
                                    "slot": slot, "rows": [1, 2, 3]}
            passed("Controller restart and Worker resume consumed one retained WAL transaction on the original slot")
            assert artifact_hash(artifact) == report["artifactSha256"]
            report["status"] = "PASS"
        except (AssertionError, RuntimeError, OSError, subprocess.TimeoutExpired) as failure:
            report["failure"] = redact(str(failure))
            if console_log.exists():
                report["consoleTail"] = redact(console_log.read_text(errors="replace")[-2400:])
            worker_log = state / "logs" / "gauss-rebinding.log"
            if worker_log.exists():
                report["workerTail"] = redact(worker_log.read_text(errors="replace")[-2400:])
        finally:
            stop_console()
            if pg_started:
                pg_tool("pg_ctl", "stop", "-D", pg_data, "-m", "fast", "-w")
            if database_created:
                gauss("postgres", f"DROP DATABASE {gauss_database};")
            if role_created:
                gauss("postgres", f"DROP ROLE {gauss_user};")
                report["cleanupVerified"] = gauss("postgres", "SELECT NOT EXISTS (SELECT 1 FROM pg_database "
                                                  f"WHERE datname='{gauss_database}') AND NOT EXISTS "
                                                  f"(SELECT 1 FROM pg_roles WHERE rolname='{gauss_user}')") == "t"
                report["targetRestarted"] = container_start() != started
                if not report["cleanupVerified"] or report["targetRestarted"]:
                    report["status"] = "FAIL"
    report["finishedAtUtc"] = datetime.now(timezone.utc).isoformat()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    (args.output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{report['status']} {args.output / 'report.json'}")
    return report["status"] != "PASS"


if __name__ == "__main__":
    raise SystemExit(main())
