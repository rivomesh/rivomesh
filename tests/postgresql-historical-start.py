#!/usr/bin/env python3
"""Verify a prepared PostgreSQL logical slot against an isolated Redis Streams target."""
import argparse
import copy
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--java", default="java")
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--psql", default="psql")
parser.add_argument("--redis", default="redis-server")
parser.add_argument("--redis-cli", default="redis-cli")
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
args.output.mkdir(parents=True, exist_ok=False)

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
    command(args.postgres_bin / "initdb", "-D", db, "-A", "trust", "-U", "postgres", "--encoding=UTF8", "--no-locale")

    def launch(name, *parts):
        with (args.output / (name + ".log")).open("ab") as log:
            return subprocess.Popen(parts, stdout=log, stderr=subprocess.STDOUT)

    def sql(statement):
        return command(args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres",
                       "-d", "postgres", "-At", "-v", "ON_ERROR_STOP=1", "-c", statement)

    def redis(*parts):
        return command(args.redis_cli, "-h", "127.0.0.1", "-p", str(redis_port), *parts)

    def events(stream):
        records = json.loads(redis("--json", "-2", "XRANGE", stream, "-", "+"))
        return [json.loads(dict(zip(fields[::2], fields[1::2]))["body"]) for _, fields in records]

    def rows(stream):
        return [event["change"]["after"][0]["value"] for event in events(stream) if event["kind"] == "ROW"]

    def start(task, label):
        configuration = root / (label + ".json")
        configuration.write_text(json.dumps(task))
        configuration.chmod(0o600)
        return launch(label, args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-jar", args.artifact, "run", configuration)

    def assert_refused(task, name, expected, **scope):
        rejected = copy.deepcopy(task)
        rejected["pipelineId"] = name
        rejected["journal"]["path"] = str(root / name)
        rejected["source"]["postgresql"].update(scope)
        rejected["targets"][0]["messaging"]["stream"] = name
        worker = start(rejected, name)
        try:
            until(expected, lambda: expected in (args.output / (name + ".log")).read_text(), timeout=40)
            assert not events(name)
        finally:
            stop(worker)

    pg = launch("postgres", args.postgres_bin / "postgres", "-D", db, "-p", str(pg_port), "-h", "127.0.0.1",
                "-k", root, "-c", "wal_level=logical", "-c", "max_replication_slots=8")
    broker = launch("redis", args.redis, "--bind", "127.0.0.1", "--port", str(redis_port), "--dir", root,
                    "--appendonly", "yes", "--appendfsync", "always", "--maxmemory-policy", "noeviction")
    worker = None
    try:
        until("PostgreSQL and Redis are listening", lambda: sql("SELECT 1") == "1" and redis("PING") == "PONG")
        print(sql("SELECT version()"), flush=True)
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

        worker = start(task,"history")
        until("only transactions after the prepared LSN arrive", lambda: rows("history") == ["2","3"])
        assert [event["kind"] for event in events("history")] == ["SCHEMA","BEGIN","ROW","ROW","COMMIT"]
        until("PostgreSQL confirms a newer LSN", lambda: sql(
            f"SELECT confirmed_flush_lsn > '{lsn}'::pg_lsn FROM pg_replication_slots WHERE slot_name='{slot}'") == "t")
        stop(worker)
        worker = None
        assert_refused(task,"no_longer_retained","POSTGRESQL_HISTORICAL_START_NOT_RETAINED")
        sql("INSERT INTO sales.items VALUES (4,'after restart')")
        worker = start(task,"history")
        until("restart resumes from the durable journal without duplicating historical rows",
              lambda: rows("history") == ["2","3","4"])
        stop(worker)
        worker = None
        current = copy.deepcopy(task)
        current["pipelineId"] = "current_only"
        current["journal"]["path"] = str(root / "current")
        current["targets"][0]["messaging"]["stream"] = "current_only"
        for field in ("startLsn","startSlot","startSystemId","startTimeline"):
            current["source"]["postgresql"].pop(field)
        worker = start(current,"current")
        until("the ordinary source creates its own active logical slot", lambda: sql(
            f"SELECT count(*) FROM pg_replication_slots WHERE active AND slot_name<>'{slot}'") == "1")
        sql("INSERT INTO sales.items VALUES (5,'ordinary incremental start')")
        until("ordinary incremental tasks still receive only new changes", lambda: rows("current_only") == ["5"])
        stop(worker)
        worker = None

        unsafe_slot = "rivomesh_schema_change"
        unsafe_lsn = sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{unsafe_slot}','pgoutput')")
        sql("INSERT INTO sales.items VALUES (6,'old row layout')")
        sql("ALTER TABLE sales.items ADD COLUMN modified_at timestamptz")
        assert_refused(task,"changed_relation","POSTGRESQL_RELATION_CHANGED",startSlot=unsafe_slot,startLsn=unsafe_lsn)
    finally:
        stop(worker)
        stop(broker)
        stop(pg)
