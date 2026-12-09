#!/usr/bin/env python3
"""Verify an external JDBC profile opts into only-incremental mode through a checked baseline."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
from zipfile import ZIP_DEFLATED, ZipFile

parser = argparse.ArgumentParser(description=__doc__)
for key in ("java", "core", "postgresql", "legacy-module", "output"):
    parser.add_argument("--" + key, required=True, type=lambda value: Path(value).absolute())
args = parser.parse_args()
root = Path(__file__).resolve().parents[1]
work, java, core, postgres = args.output, args.java, args.core, args.postgresql
work.mkdir(mode=0o700, parents=True)
core_hash = hashlib.file_digest(core.open("rb"), "sha256").hexdigest()
helpers = runpy.run_path(str(root / "tests/message-connector-external.py"))
command, stop, port, wait_for = (helpers[name] for name in ("command", "stop", "port", "wait_for"))
provider = next((root / "connectors/products/relational/postgresql/profiles/text/src/main/java").rglob("PostgresTextProvider.java"))
original = provider.read_text()
qualifications = """
    @Override public TaskProfile taskProfile() {
        return new TaskProfile(Set.of("MYSQL"), Set.of(io.github.rivomesh.api.TaskScope.Mode.INCREMENTAL_ONLY));
    }
    @Override public Set<RecoveryCapability> recoveryCapabilities() {
        return Set.of(RecoveryCapability.VERIFIED_BASELINE);
    }
    @Override public Wizard wizard() {
        return new Wizard(Set.of("MYSQL"), Set.of(), Set.of(), false);
    }
"""
new_source = work / provider.name
new_source.write_text(original.replace("    private static URI address", qualifications + "\n    private static URI address", 1))
classes = work / "baseline-classes"
classes.mkdir()
command(str(java.with_name("javac")), "--release", "21", "-cp", str(core), "-d", str(classes), str(new_source))
plugin = work / "external-baseline.jar"
with ZipFile(args.legacy_module) as old, ZipFile(plugin, "w", compression=ZIP_DEFLATED) as output:
    for item in old.infolist():
        if not item.is_dir() and not item.filename.endswith(".class"):
            output.writestr(item, old.read(item))
    for path in classes.rglob("*.class"):
        output.write(path, str(path.relative_to(classes)))

secret = secrets.token_hex(24)
environment = dict(os.environ, RIVOMESH_BASELINE_TEST_PASSWORD=secret)
mysql = "rm-jdbc-baseline-mysql-" + secrets.token_hex(4)
pg = "rm-jdbc-baseline-pg-" + secrets.token_hex(4)
def db(name, *sql_args, check=True):
    return subprocess.run(["docker", "exec", "-e", "MYSQL_PWD", name, *sql_args],
                          env=dict(environment, MYSQL_PWD=secret), capture_output=True, text=True,
                          check=check, timeout=20)

def mysql_sql(sql, check=True):
    return db(mysql, "mysql", "--protocol=TCP", "-h127.0.0.1", "-uroot", "-BNe", sql, check=check)

def pg_sql(sql, check=True):
    return db(pg, "psql", "-U", "postgres", "-d", "postgres", "-At", "-v", "ON_ERROR_STOP=1",
              "-c", sql, check=check)

def executable(module, *invocation):
    classpath = os.pathsep.join(map(str, (core, postgres, module)))
    return (str(java), "-Xmx256m", "-cp", classpath, "io.github.rivomesh.Main", *invocation)

config_file = work / "baseline.json"
secret_ref = "${RIVOMESH_BASELINE_TEST_PASSWORD}"
def worker(label):
    log = work / (label + ".log")
    with log.open("w") as output:
        return subprocess.Popen(executable(plugin, "run", str(config_file)), env=environment,
                                stdout=output, stderr=output)

with ExitStack() as cleanup:
    for name, password_var, image, docker_port, flags in (
        (mysql, "MYSQL_ROOT_PASSWORD", "mysql:8.4.13", 3306,
         ("--server-id=194", "--log-bin=mysql-bin", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
          "--binlog-row-image=FULL")),
        (pg, "POSTGRES_PASSWORD", "postgres:17.12", 5432, ()),
    ):
        subprocess.run(["docker", "run", "--rm", "-d", "--pull=never", "--name", name,
                        "-p", f"127.0.0.1::{docker_port}", "-e", password_var, "-e", "MYSQL_ROOT_HOST=%",
                        image, *flags], env=dict(environment, **{password_var: secret}),
                       check=True, capture_output=True, timeout=60)
        cleanup.callback(command, "docker", "stop", name, check=False)
    wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0)
    wait_for("PostgreSQL readiness", lambda: pg_sql("SELECT 1", check=False).returncode == 0)
    mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders(id INT PRIMARY KEY, note VARCHAR(50));"
              "INSERT INTO fixture.orders VALUES (1,'seed');")
    pg_sql("CREATE SCHEMA replica; CREATE TABLE replica.orders(id BIGINT PRIMARY KEY, note TEXT);"
           "INSERT INTO replica.orders VALUES (1,'different');")
    config = {"formatVersion": 1, "pipelineId": "external-baseline", "nodeId": "baseline-worker",
              "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": 941766, "expectedVersion": "8.4",
                         "host": "127.0.0.1", "port": port(mysql, 3306), "username": "root", "password": secret_ref},
              "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
              "journal": {"mode": "LOCAL", "path": str(work / "baseline-journal")},
              "targets": [{"id": "sink", "product": "RIVOMESH_PG_TEXT", "connectorKind": "JDBC",
                           "url": f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}/postgres",
                           "username": "postgres", "password": secret_ref, "metadataSchema": "baseline_meta",
                           "mappings": {"fixture": "replica"}, "syncMode": "INCREMENTAL_ONLY",
                           "connectorOptions": {"textStorage": "TEXT"}}]}
    config_file.touch(mode=0o600)
    config_file.write_text(json.dumps(config))
    def check_task(module):
        return subprocess.run(executable(module, "check", str(config_file)), env=environment,
                              capture_output=True, text=True, timeout=40)

    rejected = check_task(args.legacy_module)
    assert rejected.returncode and "JDBC_TARGET_PROFILE_UNSUPPORTED" in rejected.stderr, rejected.stderr
    checked = check_task(plugin)
    assert checked.returncode == 0, checked.stderr
    print("PASS baseline admission requires the provider capability", flush=True)
    first = worker("baseline-mismatch")
    cleanup.callback(stop, first)
    wait_for("Baseline row mismatch", lambda: "TARGET_BASELINE_ROW_MISMATCH" in (work / "baseline-mismatch.log").read_text())
    stop(first)
    assert pg_sql("SELECT id,note FROM replica.orders").stdout.strip() == "1|different"
    partial = pg_sql("SELECT count(*) FROM baseline_meta.rm_sink_table WHERE snapshot_state='COMPLETE'", check=False)
    assert partial.returncode != 0 or partial.stdout.strip() == "0"
    print("PASS row mismatch preserves both the target data and the unadvanced snapshot receipt", flush=True)
    pg_sql("UPDATE replica.orders SET note='seed' WHERE id=1")
    status = subprocess.check_output(executable(plugin, "status", str(config_file)), env=environment, text=True)
    subscription = next(item for item in json.loads(status)["subscriptions"] if item["id"] == "sink")
    subprocess.run(executable(plugin, "resume", str(config_file), "sink", str(subscription["errorGeneration"])),
                   env=environment, check=True, capture_output=True, text=True, timeout=30)
    baseline = worker("baseline-success")
    cleanup.callback(stop, baseline)
    def receipt():
        result = pg_sql("SELECT j.fingerprint,j.generation,j.stream_seq,t.snapshot_id "
                        "FROM baseline_meta.rm_sink_job j JOIN baseline_meta.rm_sink_table t USING(pipeline_id,subscription_id) "
                        "WHERE t.snapshot_state='COMPLETE'", check=False)
        return result.stdout.strip().split("|") if result.returncode == 0 and result.stdout.strip() else None
    original_receipt = wait_for("A completed baseline", receipt)
    assert original_receipt[2] == "0"
    mysql_sql("INSERT INTO fixture.orders VALUES (2,'increment');")
    wait_for("The qualified target receives incremental changes",
             lambda: pg_sql("SELECT note FROM replica.orders WHERE id=2").stdout.strip() == "increment")
    first_ack = receipt()
    assert first_ack[2] == "1"
    stop(baseline)
    mysql_sql("UPDATE fixture.orders SET note='resumed' WHERE id=2;")
    cleanup.callback(stop, worker("baseline-resumed"))
    wait_for("Receipt resumed",
             lambda: pg_sql("SELECT note FROM replica.orders WHERE id=2").stdout.strip() == "resumed")
    resumed_ack = receipt()
    assert resumed_ack[:2] == first_ack[:2] and resumed_ack[2] == "2" and resumed_ack[3] == first_ack[3]
    print("PASS verified baseline continues from the original snapshot, fingerprint, generation and receipt after restart", flush=True)
assert core_hash == hashlib.file_digest(core.open("rb"), "sha256").hexdigest()
