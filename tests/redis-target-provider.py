#!/usr/bin/env python3
"""Verify an existing PostgreSQL to Redis KV pipeline over a provider migration."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import shutil
import socket
import subprocess

ROOT = Path(__file__).resolve().parents[1]
HELPERS = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (HELPERS[name] for name in ("command", "wait_for", "stop", "port"))
SERVICE = "META-INF/services/io.github.rivomesh.api.StatefulTargetProvider"
PASSWORD_VAR = "RIVOMESH_REDIS_FIXTURE_PASSWORD"
PASSWORD_REF = "${" + PASSWORD_VAR + "}"


def run_native_fixture(java, core, output, pg_url, redis_url, redis, env):
    classes = output / "classes"
    classes.mkdir()
    command(str(java.with_name("javac")), "--release", "21", "-cp", str(core), "-d", str(classes),
            str(ROOT / "tests/redis/RedisKeyValueSinkNative.java"))
    temporary = output / "tmp"
    temporary.mkdir()
    cmd = [str(java), "-Xmx256m", f"-Djava.io.tmpdir={temporary}", "-Dh2.bindAddress=127.0.0.1",
           "-cp", os.pathsep.join([str(classes), str(core)]), "io.github.rivomesh.RedisKeyValueSinkNative",
           pg_url, redis_url, "LOCAL", redis]
    with (output / "native-recovery.log").open("w") as log:
        run = subprocess.run(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180)
    assert run.returncode == 0, (output / "native-recovery.log").read_text().replace(env[PASSWORD_VAR], "[redacted]")
    print("REDIS_TARGET_AOF_RECOVERY_ACCEPTED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--baseline-only", action="store_true", help="Verify the previous artifact before building the candidate")
    args = parser.parse_args()
    java, previous, core, output = (item.resolve() for item in (args.java, args.previous, args.core, args.output))
    output.mkdir(parents=True, exist_ok=False)
    task = output / "task.json"
    suffix = secrets.token_hex(4)
    pg, redis = "rivo-redis-spi-pg-" + suffix, "rivo-redis-spi-kv-" + suffix
    password = secrets.token_hex(24)
    env = {**os.environ, PASSWORD_VAR: password, "POSTGRES_PASSWORD": password, "REDISCLI_AUTH": password}
    process = None
    containers = []

    def docker(*argv, check=True):
        result = subprocess.run(["docker", *argv], env=env, capture_output=True, text=True, timeout=75)
        if check and result.returncode:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
        return result

    def pg_sql(sql, check=True, database="postgres"):
        return docker("exec", pg, "psql", "-U", "postgres", "-d", database, "-At",
                      "-v", "ON_ERROR_STOP=1", "-c", sql, check=check).stdout.strip()

    def kv(*argv, check=True):
        return docker("exec", "-e", "REDISCLI_AUTH", redis, "redis-cli", "--raw", "-n", "2",
                      *argv, check=check).stdout.strip()

    def cli(artifact, verb, check=True):
        run = subprocess.run([str(java), "-Xmx256m", "-jar", str(artifact), verb, str(task)],
                             env=env, capture_output=True, text=True, timeout=75)
        if check and run.returncode:
            raise RuntimeError(run.stderr.replace(password, "[redacted]"))
        return run

    def start(artifact, label):
        with (output / (label + ".log")).open("w") as log:
            return subprocess.Popen([str(java), "-Xmx256m", "-jar", str(artifact), "run", str(task)],
                                    env=env, stdout=log, stderr=subprocess.STDOUT)

    def native_receipt():
        return json.loads(kv("GET", "rivo:catalog:control") or "{}")

    def snapshot():
        return json.loads(kv("GET", "rivo:catalog:state:orders") or "{}")

    def rows():
        return sorted((json.loads(kv("GET", key)) for key in kv("KEYS", "rivo:catalog:row:orders:*").splitlines()),
                key=lambda row: int(row["id"]))

    def journal():
        sql = """SELECT row_to_json(retained) FROM (
            SELECT j.fingerprint,j.generation,j.captured,j.next_seq,s.acknowledged
            FROM stage3_redis.rm_job j JOIN stage3_redis.rm_subscription s USING(pipeline_id)
            WHERE j.pipeline_id='kv-stage3' AND s.subscription_id='redis') retained"""
        return json.loads(pg_sql(sql, check=False, database="journal_store") or "{}")

    def syncs_at(sequence, expected_rows):
        return (int(native_receipt().get("sequence", -1)) == sequence
                and int(journal().get("acknowledged", -1)) == sequence and rows() == expected_rows)

    def observe(label, probe):
        def poll():
            assert process.poll() is None, (output / (label + ".log")).read_text().replace(password, "[redacted]")
            return probe()
        return poll

    try:
        docker("run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
               "postgres:17.12", "-c", "wal_level=logical")
        containers.append(pg)
        # Keep the configured endpoint stable when Docker restarts the same Redis container.
        with socket.socket() as endpoint:
            endpoint.bind(("127.0.0.1", 0))
            redis_port = endpoint.getsockname()[1]
        docker("run", "-d", "--pull=never", "--name", redis, "-p", f"127.0.0.1:{redis_port}:6379",
               "-e", "REDISCLI_AUTH", "--label", "io.github.rivomesh.fixture=redis-target-provider",
               "redis:7.4.2-alpine", "sh", "-ec",
               'exec redis-server --appendonly yes --appendfsync always --maxmemory-policy noeviction '
               '--requirepass "$REDISCLI_AUTH"')
        containers.append(redis)
        wait_for("PostgreSQL readiness", lambda: docker("exec", pg, "pg_isready", "-U", "postgres",
                "-h", "127.0.0.1", check=False).returncode == 0)
        wait_for("Redis readiness", lambda: kv("PING", check=False) == "PONG")
        pg_endpoint = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}"
        pg_url = pg_endpoint + "/postgres"
        pg_sql("CREATE DATABASE journal_store")
        redis_url = f"redis://127.0.0.1:{redis_port}/2"
        pg_sql("CREATE SCHEMA sales; CREATE TABLE sales.orders(id bigint primary key, note text not null);"
               " ALTER TABLE sales.orders REPLICA IDENTITY FULL;"
               " INSERT INTO sales.orders VALUES (1,'original'), (2,'delete me');"
               " CREATE PUBLICATION kvstage3 FOR TABLE sales.orders")
        config = {"formatVersion": 1, "pipelineId": "kv-stage3", "nodeId": "fixture",
                  "databases": ["sales"], "sourceTables": {"sales": ["orders"]},
                  "source": {"type": "POSTGRESQL", "topology": "SINGLE", "database": "postgres",
                             "clusterId": "kv-source", "username": "postgres", "password": PASSWORD_REF,
                             "postgresql": {"url": pg_url, "publication": "kvstage3", "slotPrefix": "kvstage3"}},
                  "journal": {"mode": "EXTERNAL", "product": "POSTGRESQL", "url": pg_endpoint + "/journal_store",
                              "username": "postgres", "password": PASSWORD_REF, "namespace": "stage3_redis"},
                  "targets": [{"id": "redis", "product": "REDIS", "url": redis_url, "username": "default",
                               "password": PASSWORD_REF, "mappings": {"sales": "catalog"}}]}
        task.write_text(json.dumps(config))
        task.chmod(0o600)
        observed = json.loads(cli(previous, "check").stdout)
        assert "Redis 7.4.2 standalone AOF" in observed["targets"][0], observed
        process = start(previous, "previous")
        initial = [{"id": "1", "note": "original"}, {"id": "2", "note": "delete me"}]
        wait_for("previous worker snapshot", observe("previous", lambda: snapshot().get("state") == "COMPLETE" and rows() == initial))
        starting_cursor = native_receipt()["sequence"]
        pg_sql("INSERT INTO sales.orders VALUES (3,'before upgrade')")
        first_rows = [*initial, {"id": "3", "note": "before upgrade"}]
        wait_for("previous worker CDC and receipt", observe("previous", lambda: syncs_at(starting_cursor + 1, first_rows)))
        stop(process)
        process = None
        before, retained_snapshot, cut = native_receipt(), snapshot(), journal()
        assert len(before["hash"]) == 64 and cut["captured"], (before, cut)
        assert before["sequence"] == cut["acknowledged"] == starting_cursor + 1
        print(f"REDIS_TARGET_BASELINE_ACCEPTED {before['sequence']}", flush=True)
        if args.baseline_only:
            return

        docker("kill", redis)
        docker("start", redis)
        wait_for("Redis readiness after AOF restart", lambda: kv("PING", check=False) == "PONG")
        wait_for("AOF reload preserves the old native receipt", lambda: native_receipt() == before and rows() == first_rows)

        pg_sql("BEGIN; UPDATE sales.orders SET id=11,note='after upgrade' WHERE id=1;"
               " DELETE FROM sales.orders WHERE id=2; COMMIT;")
        providerless = output / "without-stateful-services.jar"
        try:
            shutil.copyfile(core, providerless)
            command("zip", "-qd", str(providerless), SERVICE)
            for verb in ("check", "run"):
                rejected = cli(providerless, verb, check=False)
                assert rejected.returncode != 0 and "STATEFUL_TARGET_PROVIDER_NOT_INSTALLED" in rejected.stderr, rejected.stderr
            assert journal() == cut and native_receipt() == before and rows() == first_rows
        finally:
            providerless.unlink(missing_ok=True)

        observed = json.loads(cli(core, "check").stdout)
        assert "Redis 7.4.2 standalone AOF" in observed["targets"][0], observed
        process = start(core, "candidate")
        expected = [{"id": "3", "note": "before upgrade"}, {"id": "11", "note": "after upgrade"}]
        sequence = before["sequence"] + 1
        wait_for("candidate worker resumes and commits one new transaction", observe("candidate", lambda: syncs_at(sequence, expected)))
        stop(process)
        process = None
        after, resumed = native_receipt(), journal()
        assert retained_snapshot == snapshot()
        assert before["origin"] == after["origin"] and before["binding"] == after["binding"] and before["epoch"] < after["epoch"]
        assert before["hash"] != after["hash"] and after["transaction"]
        assert cut["fingerprint"] == resumed["fingerprint"] and cut["generation"] == resumed["generation"]
        assert cut["captured"] != resumed["captured"] and resumed["acknowledged"] == sequence
        print(f"REDIS_TARGET_PROVIDER_UPGRADE {before['sequence']} -> {sequence} same fingerprint, generation, snapshot and Redis origin",
              flush=True)
        run_native_fixture(java, core, output, pg_url, redis_url, redis, env)
        evidence = {"previousSha256": hashlib.file_digest(previous.open("rb"), "sha256").hexdigest(),
                    "coreSha256": hashlib.file_digest(core.open("rb"), "sha256").hexdigest(),
                    "postgres": "17.12", "redis": "7.4.2", "before": before["sequence"], "after": sequence,
                    "identityUnchanged": True, "snapshotUnchanged": True, "missingProviderLeftJournalUnchanged": True}
        (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    finally:
        if process is not None:
            stop(process)
        task.unlink(missing_ok=True)
        for name in reversed(containers):
            docker("rm", "-f", "-v", name, check=False)


if __name__ == "__main__":
    main()
