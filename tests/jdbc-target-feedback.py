#!/usr/bin/env python3
"""Verify feedback protection for an independently packaged custom JDBC target driver."""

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
command, wait_for, stop, port = (helpers[name] for name in ("command", "wait_for", "stop", "port"))
MAIN = "io.github.rivomesh.Main"
PRODUCT = "RIVOMESH_FEEDBACK_FIXTURE"
FEEDBACK = "SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--postgresql", type=Path)
    parser.add_argument("--previous-postgresql", type=Path, help="A module without opened-connection identity checking")
    parser.add_argument("--compatible-postgresql", type=Path, help="An earlier module with opened journal identity checking")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, core, output = (path.resolve() for path in (args.java, args.core, args.output))
    if (args.previous_postgresql or args.compatible_postgresql) and not args.postgresql:
        parser.error("earlier module checks require --postgresql and a core-only artifact")
    output.mkdir(parents=True, mode=0o700)
    classes = output / "classes"
    service = classes / "META-INF/services/io.github.rivomesh.api.JdbcTargetProvider"
    service.parent.mkdir(parents=True)
    service.write_text("io.github.rivomesh.fixture.jdbc.JdbcTargetFeedbackProvider\n")
    plugin = output / "feedback-target.jar"
    command(str(java.with_name("javac")), "--release", "21", "-cp", str(core), "-d", str(classes),
            str(ROOT / "tests/connectors/JdbcTargetFeedbackProvider.java"))
    native_service = service.with_name("io.github.rivomesh.api.DatabaseSourceProvider")
    native_service.write_text("io.github.rivomesh.fixture.jdbc.JdbcFeedbackSourceFixture\n")
    classpath = os.pathsep.join(str(path) for path in (core, args.postgresql) if path)
    command(str(java.with_name("javac")), "--release", "21", "-cp", classpath, "-d", str(classes),
            str(ROOT / "tests/connectors/JdbcFeedbackSourceFixture.java"))
    command(str(java.with_name("jar")), "--create", "--file", str(plugin), "-C", str(classes), ".")

    postgres = "rivomesh-target-feedback-" + uuid.uuid4().hex[:8]
    password_var = "RIVOMESH_TARGET_FEEDBACK_PASSWORD"
    environment = dict(os.environ, **{password_var: secrets.token_hex(24)})
    config_path = output / "task.json"
    process = None

    def sql(statement, database="postgres", check=True):
        return command("docker", "exec", postgres, "psql", "-U", "postgres", "-d", database, "-At",
                       "-v", "ON_ERROR_STOP=1", "-c", statement, check=check)

    def invoker(product):
        jars = [core, plugin]
        if product:
            jars.append(product.resolve())
        return [str(java), "-Xmx256m", "-cp", os.pathsep.join(map(str, jars)), MAIN]

    def run_cli(action, product):
        return subprocess.run([*invoker(product), action, str(config_path)], env=environment,
                              text=True, capture_output=True, timeout=30)

    def start(label):
        log = output / (label + ".log")
        with log.open("w") as target:
            worker = subprocess.Popen([*invoker(args.postgresql), "run", str(config_path)], env=environment,
                                      stdout=target, stderr=subprocess.STDOUT)
        return worker, log

    def no_target_writes():
        statement = "SELECT to_regnamespace('feedback_metadata') IS NULL AND to_regnamespace('replica') IS NULL"
        assert sql(statement).stdout.strip() == "t"
        assert sql(statement, database="fixture_target").stdout.strip() == "t"

    try:
        subprocess.run(["docker", "run", "-d", "--name", postgres, "-p", "127.0.0.1::5432",
                        "-e", "POSTGRES_PASSWORD", "postgres:17.12", "-c", "wal_level=logical"],
                       env=dict(environment, POSTGRES_PASSWORD=environment[password_var]),
                       check=True, capture_output=True, timeout=40)
        wait_for("PostgreSQL readiness", lambda: sql("SELECT 1", check=False).returncode == 0)
        sql("CREATE DATABASE fixture_target")
        sql("CREATE SCHEMA fixture; CREATE TABLE fixture.orders(id bigint PRIMARY KEY, note text);"
            "ALTER TABLE fixture.orders REPLICA IDENTITY FULL; INSERT INTO fixture.orders VALUES(1,'snapshot');"
            "CREATE PUBLICATION fixture_publication FOR TABLE fixture.orders")
        pg_port = port(postgres, 5432)
        endpoint = f"jdbc:feedback-fixture://localhost:{pg_port}/"
        secret = "${" + password_var + "}"
        config = {
            "formatVersion": 1, "pipelineId": "jdbc-destination-identity", "nodeId": "standalone",
            "source": {"type": "POSTGRESQL", "clusterId": "fixture", "topology": "SINGLE", "database": "postgres",
                "username": "postgres", "password": secret, "postgresql": {
                    "url": f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres",
                    "publication": "fixture_publication", "slotPrefix": "feedback_slot"}},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
            "journal": {"mode": "LOCAL", "path": str(output / "journal")},
            "targets": [{"id": "sink", "product": PRODUCT, "connectorKind": "JDBC",
                "url": endpoint + "postgres", "username": "postgres", "password": secret,
                "metadataSchema": "feedback_metadata", "mappings": {"fixture": "replica"}}],
        }
        config_path.write_text(json.dumps(config))
        for action in ("check", "run"):
            blocked = run_cli(action, args.postgresql)
            assert blocked.returncode != 0 and FEEDBACK in blocked.stderr, blocked.stderr
        no_target_writes()
        assert sql("SELECT count(*) FROM pg_replication_slots").stdout.strip() == "0"

        for module, error in ((args.previous_postgresql, "SOURCE_TARGET_IDENTITY_UNAVAILABLE"),
                              (args.compatible_postgresql, FEEDBACK)):
            if module is None:
                continue
            for action in ("check", "run"):
                blocked = run_cli(action, module)
                assert blocked.returncode != 0 and error in blocked.stderr, blocked.stderr
            no_target_writes()
            assert sql("SELECT count(*) FROM pg_replication_slots").stdout.strip() == "0"

        original_source = config["source"]
        config["source"] = {"type": "RIVOMESH_FEEDBACK_SOURCE", "connectorKind": "DATABASE_SOURCE",
                            "clusterId": "fixture", "topology": "SINGLE", "username": "postgres", "password": secret,
                            "jdbc": {"url": original_source["postgresql"]["url"]}}
        config_path.write_text(json.dumps(config))
        for action in ("check", "run"):
            blocked = run_cli(action, args.postgresql)
            assert blocked.returncode != 0 and FEEDBACK in blocked.stderr, blocked.stderr
        no_target_writes()
        assert sql("SELECT count(*) FROM pg_replication_slots").stdout.strip() == "0"
        config["source"] = original_source

        config["targets"][0]["url"] = endpoint + "fixture_target?fixtureRetarget=true"
        config_path.write_text(json.dumps(config))
        process, log = start("retargeted")
        wait_for("The live sink connection was redirected to source and blocked", lambda: FEEDBACK in log.read_text())
        stop(process)
        process = None
        no_target_writes()

        config["targets"][0]["url"] = endpoint + "fixture_target"
        config["pipelineId"] = "jdbc-distinct-destination"
        config["journal"]["path"] = str(output / "distinct-journal")
        config_path.write_text(json.dumps(config))
        distinct = run_cli("check", args.postgresql)
        assert distinct.returncode == 0, distinct.stderr
        process, _ = start("distinct")
        wait_for("The distinct destination received the snapshot", lambda:
                 sql("SELECT note FROM replica.orders WHERE id=1", database="fixture_target",
                     check=False).stdout.strip() == "snapshot")
        assert sql("SELECT to_regnamespace('replica') IS NULL").stdout.strip() == "t"
        print("JDBC_TARGET_FEEDBACK_BLOCKED alias, retargeted connection and distinct destination verified", flush=True)
    finally:
        if process is not None:
            stop(process)
        config_path.unlink(missing_ok=True)
        command("docker", "rm", "-f", "-v", postgres, check=False)


if __name__ == "__main__":
    main()
