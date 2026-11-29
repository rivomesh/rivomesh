#!/usr/bin/env python3
"""Verify a packaged standalone DM migration on a dedicated, pre-started DM8 fixture."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--legacy-artifact", type=Path, required=True)
parser.add_argument("--driver", type=Path, required=True)
parser.add_argument("--java-home", type=Path, required=True)
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--dm-listener-file", type=Path, required=True)
parser.add_argument("--dm-container-file", type=Path, required=True)
parser.add_argument("--dm-password-file", type=Path, required=True)
args = parser.parse_args()
os.umask(0o077)
args.output.mkdir(mode=0o700)
root = args.output
name = args.dm_container_file.read_text().strip()
listener = args.dm_listener_file.read_text().strip()
password = args.dm_password_file.read_text().strip()
if not re.fullmatch(r"rm-dm-layout-exec-[a-z0-9]+", name) or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", listener):
    raise ValueError("Dedicated disposable DM fixture required")
pg_password = secrets.token_hex(20)
pg_env = dict(os.environ, PGPASSWORD=pg_password)
with socket.socket() as server:
    server.bind(("127.0.0.1", 0))
    port = server.getsockname()[1]


def run(parts, *, exit_code=0, contains=None, env=None, timeout=40):
    result = subprocess.run(parts, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, timeout=timeout)
    output = result.stdout.replace(password, "[fixture-secret]").replace(pg_password, "[fixture-secret]")
    if result.returncode != exit_code or contains and contains not in output:
        raise AssertionError(f"Expected exit {exit_code} and {contains!r}, observed {result.returncode}\n{output}")
    return output.strip()


def stop(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)


def launch(log, parts):
    with (root / log).open("wb") as out:
        return subprocess.Popen(parts, stdout=out, stderr=subprocess.STDOUT)


def until(verify, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if verify():
                return
        except AssertionError as error:
            last = error
        time.sleep(0.6)
    raise AssertionError("Native state was not reached before timeout") from last


def sql(query):
    return run([args.postgres_bin / "psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-d", "postgres",
                "-At", "-v", "ON_ERROR_STOP=1", "-c", query], env=pg_env)


def ready():
    return run(["docker", "container", "inspect", "--format", "{{.State.Health.Status}}", name]) == "healthy"


pwfile = root / "pg-password"
pwfile.write_text(pg_password + "\n")
pg_data = root / "pgdata"
run([args.postgres_bin / "initdb", "-D", pg_data, "-U", "postgres", "--auth-local=trust", "--auth-host=scram-sha-256",
     "--pwfile", pwfile, "--encoding=UTF8", "--no-locale"])
pwfile.unlink()
postgres = launch("postgres-native.log", [args.postgres_bin / "postgres", "-D", pg_data, "-p", str(port), "-h", "127.0.0.1",
                  "-k", root, "-c", "wal_level=logical", "-c", "shared_buffers=32MB", "-c", "max_replication_slots=3"])
worker = None
try:
    until(lambda: sql("SELECT 1") == "1")
    until(ready)
    assert run(["docker", "port", name, "5236/tcp"]) == listener
    sql("CREATE SCHEMA sales; CREATE TABLE sales.items(id bigint PRIMARY KEY,code bigint NOT NULL); "
        "ALTER TABLE sales.items REPLICA IDENTITY FULL; CREATE PUBLICATION dm_native_pub FOR TABLE sales.items; "
        "INSERT INTO sales.items VALUES (1,10);")
    task = dict(formatVersion=1, pipelineId="dm-layout-exec", nodeId="fixture", databases=["sales"],
                leaseMillis=5000, heartbeatMillis=500, pollIntervalMillis=200,
                source=dict(type="POSTGRESQL", database="postgres", clusterId="native-pg-dm-exec", topology="SINGLE",
                            username="postgres", password=pg_password,
                            postgresql=dict(url=f"jdbc:postgresql://127.0.0.1:{port}/postgres", publication="dm_native_pub")),
                journal=dict(mode="LOCAL", path=str(root / "journal")),
                targets=[dict(id="dm", product="DM", url=f"jdbc:dm://{listener}", username="SYSDBA", password=password,
                              metadataSchema="DM_EXEC_CONTROL", mappings={"sales":"DM_EXEC_BUSINESS"})])
    config = root / "fixture-task.json"
    config.write_text(json.dumps(task))
    classpath = os.pathsep.join(map(str, (args.artifact, args.driver)))
    java = [args.java_home / "bin/java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-Dh2.bindAddress=127.0.0.1"]
    cli = java + ["-cp", classpath, "io.github.rivomesh.Main"]
    legacy_cli = java + ["-cp", os.pathsep.join(map(str, (args.legacy_artifact, args.driver))), "io.github.rivomesh.Main"]
    testclasses = root / "test-classes"
    testclasses.mkdir()
    run([args.java_home / "bin/javac", "--release", "21", "-cp", classpath, "-d", testclasses,
         Path(__file__).with_name("DmTargetLayoutExecutionNative.java")])
    fixture = java + ["-cp", str(testclasses) + os.pathsep + classpath, "io.github.rivomesh.cdc.DmTargetLayoutExecutionNative"]
    legacy = java + ["-cp", os.pathsep.join(map(str, (testclasses, args.legacy_artifact, args.driver))),
                     "io.github.rivomesh.cdc.DmLegacyEpochProbe"]

    def probe():
        return json.loads(run(fixture + ["probe", config]))

    def cut_applied(sequence, rows):
        state = probe()
        return (state["rows"], state["targetSequence"], state["ack"], state["sourceSequence"], state["normalizedSequence"]) == (
            rows, sequence, sequence, sequence, sequence) and state["snapshotState"] == "COMPLETE"

    run(fixture + ["reset", config])
    worker = launch("worker-original.log", legacy_cli + ["run", config])
    until(lambda: cut_applied(0, 1))
    sql("INSERT INTO sales.items VALUES (2,20)")
    until(lambda: cut_applied(1, 2))
    run(cli + ["prepare-dm-target-layout", config, "dm", "--export-plan", root / "unexpected-plan.json"],
        exit_code=1, contains="DM_TARGET_MIGRATION_STOP_WORKER_REQUIRED")
    assert not (root / "unexpected-plan.json").exists()
    stop(worker)
    worker = None
    time.sleep(5.2)
    original = probe()
    assert original["stage"] == 0 and original["marker"] is None and original["sum"] == 30
    print("PASS packaged live PostgreSQL snapshot and first CDC transaction produced a stopped legacy cut", flush=True)

    plan = root / "sealed-plan.json"
    proof = json.loads(run(cli + ["prepare-dm-target-layout", config, "dm", "--export-plan", plan]))
    sha = proof["sha256"]
    assert hashlib.sha256(plan.read_bytes()).hexdigest() == sha
    plan_args = [config, "dm", "--plan", plan, "--expect-plan-sha256", sha]
    apply = cli + ["apply-dm-target-layout"] + plan_args + ["--confirm-offline-exclusive-writers"]
    run(apply[:-1], exit_code=1, contains="DM_TARGET_MIGRATION_APPLY_USAGE")
    run(apply[:-2] + ["0" * 64, apply[-1]], exit_code=1, contains="DM_TARGET_MIGRATION_PLAN_DIGEST_CHANGED")
    assert probe() == original
    keys = ["capturedHash", "targetSequence", "targetId", "targetHash", "snapshotId", "snapshotState", "ack", "rows", "sum"]
    for step, count, marker in [("JOURNAL_RESERVED", 0, None), ("TARGET_INTENT_DURABLE", 0, "PENDING"),
                                ("TARGET_EPOCH_FENCED", 0, "PENDING"), ("SNAPSHOT_RENAMED", 1, "PENDING"), ("OWNERSHIP_RENAMED", 2, "PENDING"),
                                ("JOB_RENAMED", 3, "PENDING"), ("CERTIFICATE_DURABLE", 3, "CURRENT"),
                                ("JOURNAL_RELEASED", 3, "CURRENT")]:
        run(fixture + ["halt", config, plan, sha, step], exit_code=87)
        state = probe()
        if step == "JOURNAL_RELEASED":
            assert state["state"] == "RUNNING" and state["errorCode"] is None
        else:
            assert state["state"] == "MAINTENANCE" and state["errorCode"].endswith(sha)
            run(fixture + ["gate", config])
        assert state["stage"] == count and state["marker"] == marker
        assert all(state[key] == original[key] for key in keys)
        print("PASS exact captured position, receipts, snapshot, business rows and admission after halt at", step, flush=True)
        if step == "JOURNAL_RESERVED":
            worker = launch("worker-maintenance.log", cli + ["run", config])
            time.sleep(3)
            assert probe() == state
            stop(worker)
            worker = None
        if step == "TARGET_EPOCH_FENCED":
            assert state["targetEpoch"] == original["journalEpoch"] + 1
            assert run(legacy + [config, str(original["targetEpoch"])]) == "STALE_TARGET_EPOCH_FENCED"
            run(fixture + ["writer", config], exit_code=1, contains="DM_TARGET_MIGRATION_CERTIFICATE_NOT_CURRENT")
            print("PASS prior released target writer cannot activate its parked native receipt epoch", flush=True)
        if step == "SNAPSHOT_RENAMED":
            run(fixture + ["business-object", config, "replace"])
            run(apply, exit_code=1, contains="DM_TARGET_MIGRATION_BUSINESS_OBJECT_CHANGED")
            run(fixture + ["business-object", config, "restore"])
            run(fixture + ["native-restart-marker", config, "hide"])
            run(apply, exit_code=1, contains="DM_TARGET_MIGRATION_TARGET_INTENT_MISSING")
            run(fixture + ["native-restart-marker", config, "show"])
            run(["docker", "container", "stop", "-t", "60", name], timeout=75)
            run(["docker", "container", "start", name])
            until(ready, timeout=150)
            assert run(["docker", "port", name, "5236/tcp"]) == listener
            until(lambda: probe() == state, timeout=30)
            print("PASS missing native intent fails closed and one DM service restart retains exact stage", flush=True)

    assert json.loads(run(apply))["status"] == "DM_TARGET_MIGRATION_APPLIED"
    generation = run(fixture + ["journal-generation", config, "fixture-foreign-generation"])
    run(apply, exit_code=1, contains="DM_TARGET_MIGRATION_COMPLETED_JOURNAL_MISMATCH")
    run(fixture + ["journal-generation", config, generation])
    run(fixture + ["business-object", config, "replace"])
    run(fixture + ["writer", config], exit_code=1, contains="DM_TARGET_MIGRATION_CERTIFICATE_BUSINESS_OBJECT_CHANGED")
    run(fixture + ["business-object", config, "restore"])
    assert run(fixture + ["writer", config]) == "1"
    print("PASS wrong journal generation and same-name business object replacement refuse recovery and certified writer admission", flush=True)
    sql("INSERT INTO sales.items VALUES (3,30)")
    worker = launch("worker-current.log", cli + ["run", config])
    until(lambda: cut_applied(2, 3))
    stop(worker)
    worker = None
    time.sleep(5.2)
    final = probe()
    assert final["snapshotId"] == original["snapshotId"] and final["sum"] == 60 and final["stage"] == 3
    assert final["capturedHash"] != original["capturedHash"]
    assert json.loads(run(apply))["originalAcknowledged"] == 1
    print("PASS packaged live Worker continued CDC to native current receipt sequence 2 without restarting snapshot", flush=True)
    (root / "result.json").write_text(json.dumps(dict(status="PASS", original=original, final=final), indent=2) + "\n")
finally:
    stop(worker)
    stop(postgres)
