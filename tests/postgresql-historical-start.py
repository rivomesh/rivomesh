#!/usr/bin/env python3
"""Verify a prepared PostgreSQL logical slot against an isolated Redis Streams target."""
import argparse
import copy
from hashlib import file_digest
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from zipfile import ZipFile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--previous-artifact", type=Path, help="Initialize the journal and receipts with this executable")
parser.add_argument("--verify-missing-service", action="store_true", help="Strip the history service using zip and verify refusal")
parser.add_argument("--java", default="java")
parser.add_argument("--provider", type=Path, action="append", default=[],
                    help="Candidate provider JAR when using the external product runtime")
postgres = parser.add_mutually_exclusive_group(required=True)
postgres.add_argument("--postgres-bin", type=Path, help="Use local PostgreSQL server binaries")
postgres.add_argument("--postgres-image", help="Use an isolated Docker server, for example postgres:17.12")
parser.add_argument("--psql", default="psql")
parser.add_argument("--redis", default="redis-server")
parser.add_argument("--redis-cli", default="redis-cli")
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
args.output.mkdir(parents=True, exist_ok=False)
candidate = args.artifact.resolve(strict=True)
previous = args.previous_artifact.resolve(strict=True) if args.previous_artifact else candidate
packages = [candidate, *(path.resolve(strict=True) for path in args.provider)]
candidate_path = os.pathsep.join(map(str, packages))


def entry(artifact):
    if isinstance(artifact, tuple):
        return ("-cp", os.pathsep.join(map(str, artifact)), "io.github.rivomesh.Main")
    if args.provider and artifact == candidate:
        return ("-cp", candidate_path, "io.github.rivomesh.Main")
    return ("-jar", artifact)

def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]

def until(label, check, timeout=90):
    deadline = time.monotonic() + timeout
    failure = None
    while time.monotonic() < deadline:
        try:
            if check():
                print("PASS", label, flush=True)
                return
        except subprocess.CalledProcessError as unavailable:
            failure = unavailable
        time.sleep(0.4)
    raise AssertionError(label) from failure

def command(*parts):
    return subprocess.run(parts, capture_output=True, text=True, check=True, timeout=25).stdout.strip()

def stop(process):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)

with tempfile.TemporaryDirectory(prefix="rivomesh-pg-historical-") as temporary:
    root = Path(temporary)
    pg_port, redis_port = free_port(), free_port()
    db = root / "postgres"
    def launch(name, *parts):
        with (args.output / (name + ".log")).open("ab") as log:
            return subprocess.Popen(parts, stdout=log, stderr=subprocess.STDOUT)

    def sql(statement):
        return command(args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres",
                       "-d", "postgres", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement)

    def redis(*parts):
        return command(args.redis_cli, "-h", "127.0.0.1", "-p", str(redis_port), *parts)

    def records(stream):
        return json.loads(redis("--json", "-2", "XRANGE", stream, "-", "+"))

    def events(stream):
        return [json.loads(dict(zip(fields[::2], fields[1::2]))["body"]) for _, fields in records(stream)]

    def rows(stream):
        return [event["change"]["after"][0]["value"] for event in events(stream) if event["kind"] == "ROW"]

    def write_task(task, label):
        configuration = root / (label + ".json")
        configuration.write_text(json.dumps(task))
        configuration.chmod(0o600)
        return configuration

    def start(task, label, artifact=candidate):
        return launch(label, args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", *entry(artifact),
                      "run", write_task(task, label))

    def inspect(action, configuration, artifact=candidate):
        return json.loads(command(args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", *entry(artifact),
                                  action, configuration))

    def assert_refused(task, name, expected, *, artifact=candidate, **scope):
        rejected = copy.deepcopy(task)
        rejected["pipelineId"] = name
        rejected["journal"]["path"] = str(root / name)
        rejected["source"]["postgresql"].update(scope)
        rejected["targets"][0]["messaging"]["stream"] = name
        worker = start(rejected, name, artifact)
        try:
            until(expected, lambda: expected in (args.output / (name + ".log")).read_text(), timeout=40)
            assert not events(name)
        finally:
            stop(worker)

    pg = broker = worker = container = None
    try:
        if args.postgres_image:
            container = "rivomesh-pg-history-" + uuid.uuid4().hex[:12]
            command("docker", "run", "--detach", "--name", container, "--publish", "127.0.0.1::5432",
                    "--env", "POSTGRES_HOST_AUTH_METHOD=trust", args.postgres_image,
                    "postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=8")
            pg_port = int(command("docker", "port", container, "5432/tcp").rsplit(":", 1)[1])
        else:
            command(args.postgres_bin / "initdb", "-D", db, "-A", "trust", "-U", "postgres",
                    "--encoding=UTF8", "--no-locale")
            pg = launch("postgres", args.postgres_bin / "postgres", "-D", db, "-p", str(pg_port), "-h", "127.0.0.1",
                        "-k", root, "-c", "wal_level=logical", "-c", "max_replication_slots=8")
        broker = launch("redis", args.redis, "--bind", "127.0.0.1", "--port", str(redis_port), "--dir", root,
                        "--appendonly", "yes", "--appendfsync", "always", "--maxmemory-policy", "noeviction")
        until("PostgreSQL and Redis are listening", lambda: sql("SELECT 1") == "1" and redis("PING") == "PONG")
        postgres_version = sql("SHOW server_version").split()[0]
        print("PostgreSQL " + postgres_version, flush=True)
        sql("""CREATE SCHEMA sales;
            CREATE TABLE sales.items (id bigint PRIMARY KEY, note text NOT NULL);
            ALTER TABLE sales.items REPLICA IDENTITY FULL;
            CREATE PUBLICATION history_pub FOR TABLE sales.items;
            INSERT INTO sales.items VALUES (1,'before cut');""")
        slot = "rivomesh_history_test"
        lsn = sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{slot}','pgoutput')")
        system = sql("SELECT system_identifier FROM pg_control_system()")
        timeline = sql("SELECT timeline_id FROM pg_control_checkpoint()")
        sql("BEGIN; INSERT INTO sales.items VALUES (2,'first'),(3,'second'); COMMIT;")
        task = dict(formatVersion=1,pipelineId="history",nodeId="fixture",databases=["sales"],leaseMillis=5000,
                    heartbeatMillis=500,source=dict(type="POSTGRESQL",database="postgres",clusterId="fixture",
                    topology="SINGLE",username="postgres",postgresql=dict(url=f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres",
                    publication="history_pub",startLsn=lsn,startSlot=slot,startSystemId=system,startTimeline=timeline)),
                    journal=dict(mode="LOCAL",path=str(root / "journal")),
                    targets=[dict(id="history",product="REDIS_STREAMS",syncMode="INCREMENTAL_ONLY",
                        url=f"redis://127.0.0.1:{redis_port}/0",mappings={"sales":"events"},messaging=dict(stream="history"))])
        assert_refused(task,"wrong_system","POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED",startSystemId="1")
        assert_refused(task,"wrong_timeline","POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED",startTimeline="2")
        assert_refused(task,"missing_slot","POSTGRESQL_HISTORICAL_SLOT_REQUIRED",startSlot="missing_slot")
        assert_refused(task,"unconfirmed","POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED",startLsn="ffffffff/ffffffff")
        assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='missing_slot'") == "0"

        configuration = write_task(task, "history")
        profile = inspect("check", configuration)
        checks = profile["permissionReview"]["checks"]
        assert any(check["evidence"] == "POSTGRESQL_HISTORICAL_SLOT_OBSERVED" for check in checks)
        assert sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{slot}'") == lsn
        assert not (Path(task["journal"]["path"]) / "rivomesh.mv.db").exists()
        print("PASS preflight checks the original slot without moving its LSN or creating a journal", flush=True)
        if args.verify_missing_service:
            stripped = root / "missing-history-service.jar"
            service = "META-INF/services/io.github.rivomesh.api.HistoricalStartProvider"
            owners = []
            for package in packages:
                with ZipFile(package) as jar:
                    if service in jar.namelist():
                        owners.append(package)
            assert len(owners) == 1, owners
            shutil.copyfile(owners[0], stripped)
            command("zip", "-dq", stripped, service)
            missing = tuple(stripped if path == owners[0] else path for path in packages)
            code = "HISTORICAL_START_PROVIDER_NOT_INSTALLED"
            refusal = subprocess.run([args.java, *entry(missing), "check", configuration],
                                     capture_output=True, text=True, timeout=25)
            assert refusal.returncode != 0 and code in refusal.stderr, refusal.stderr
            assert_refused(task, "missing_service", code, artifact=missing)
            assert sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{slot}'") == lsn
            assert not (root / "missing_service" / "rivomesh.mv.db").exists()
            print("PASS missing provider refuses preflight and fresh capture without touching the slot or creating a journal", flush=True)

        worker = start(task, "history-initial", previous)
        until("only transactions after the prepared LSN arrive", lambda: rows("history") == ["2","3"])
        assert [event["kind"] for event in events("history")] == ["SCHEMA","BEGIN","ROW","ROW","COMMIT"]
        until("PostgreSQL confirms a newer LSN", lambda: sql(
            f"SELECT confirmed_flush_lsn > '{lsn}'::pg_lsn FROM pg_replication_slots WHERE slot_name='{slot}'") == "t")
        stop(worker)
        worker = None
        preceding_records = records("history")
        previous_state = inspect("status", configuration, previous)
        reopened_state = inspect("status", configuration)
        for field in ("generation", "lastSequence", "subscriptions"):
            assert previous_state[field] == reopened_state[field], field
        preceding_lsn = sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{slot}'")
        print("PASS candidate opens the original fingerprint, generation and subscription ACK", flush=True)
        assert_refused(task, "no_longer_retained", "POSTGRESQL_HISTORICAL_START_NOT_RETAINED")
        checks = inspect("check", configuration)["permissionReview"]["checks"]
        assert any(check["evidence"] == "POSTGRESQL_HISTORICAL_START_NOT_RETAINED" for check in checks)
        sql("INSERT INTO sales.items VALUES (4,'after restart')")
        worker = start(task, "history-resumed")
        until("restart resumes from the durable journal without duplicating historical rows",
              lambda: rows("history") == ["2", "3", "4"])
        until("the original slot confirms the new transaction", lambda: sql(
            f"SELECT confirmed_flush_lsn > '{preceding_lsn}'::pg_lsn FROM pg_replication_slots WHERE slot_name='{slot}'") == "t")
        stop(worker)
        worker = None
        resumed_state = inspect("status", configuration)
        assert resumed_state["generation"] == previous_state["generation"]
        assert resumed_state["lastSequence"] == previous_state["lastSequence"] + 1
        assert resumed_state["subscriptions"][0]["acknowledged"] == previous_state["subscriptions"][0]["acknowledged"] + 1
        assert records("history")[:len(preceding_records)] == preceding_records
        assert [event["kind"] for event in events("history")[len(preceding_records):]] == ["BEGIN", "ROW", "COMMIT"]
        print("PASS the newest transaction keeps the former Redis IDs and receipt bodies unchanged", flush=True)
        current = copy.deepcopy(task)
        current["pipelineId"] = "current_only"
        current["journal"]["path"] = str(root / "current")
        current["targets"][0]["messaging"]["stream"] = "current_only"
        for field in ("startLsn","startSlot","startSystemId","startTimeline"):
            current["source"]["postgresql"].pop(field)
        worker = start(current,"current")
        until("the ordinary source creates its own active logical slot", lambda: sql(
            f"SELECT count(*) FROM pg_replication_slots WHERE active AND NOT temporary AND slot_name<>'{slot}'") == "1")
        until("the ordinary target establishes its post-snapshot boundary",
              lambda: any(event["kind"] == "SCHEMA" for event in events("current_only")))
        sql("INSERT INTO sales.items VALUES (5,'ordinary incremental start')")
        until("ordinary incremental tasks still receive only new changes", lambda: rows("current_only") == ["5"])
        stop(worker)
        worker = None

        fresh = copy.deepcopy(task)
        fresh_slot = "rivomesh_history_candidate"
        fresh_lsn = sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{fresh_slot}','pgoutput')")
        fresh["pipelineId"] = "fresh_history"
        fresh["journal"]["path"] = str(root / "fresh")
        fresh["targets"][0]["messaging"]["stream"] = "fresh_history"
        fresh["source"]["postgresql"].update(startSlot=fresh_slot, startLsn=fresh_lsn)
        sql("INSERT INTO sales.items VALUES (6,'new retained transaction')")
        worker = start(fresh, "fresh")
        until("candidate proves and consumes a fresh native historical cut", lambda: rows("fresh_history") == ["6"])
        stop(worker)
        worker = None

        unsafe_slot = "rivomesh_schema_change"
        unsafe_lsn = sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{unsafe_slot}','pgoutput')")
        sql("INSERT INTO sales.items VALUES (7,'old row layout')")
        sql("ALTER TABLE sales.items ADD COLUMN modified_at timestamptz")
        assert_refused(task,"changed_relation","POSTGRESQL_RELATION_CHANGED",startSlot=unsafe_slot,startLsn=unsafe_lsn)
        with previous.open("rb") as old, candidate.open("rb") as new:
            summary = dict(previousSha256=file_digest(old, "sha256").hexdigest(),
                           artifactSha256=file_digest(new, "sha256").hexdigest(),
                           postgresVersion=postgres_version, redisVersion=command(args.redis, "--version"),
                           originalAck=previous_state["subscriptions"][0]["acknowledged"],
                           resumedAck=resumed_state["subscriptions"][0]["acknowledged"],
                           preservedRedisRecords=len(preceding_records))
        (args.output / "manifest.json").write_text(json.dumps(summary, indent=2) + "\n")
    finally:
        stop(worker)
        stop(broker)
        stop(pg)
        if container:
            log = subprocess.run(["docker", "logs", container], text=True, capture_output=True)
            (args.output / "postgres.log").write_text(log.stdout + log.stderr)
            subprocess.run(["docker", "rm", "--force", "--volumes", container], capture_output=True, check=True)
