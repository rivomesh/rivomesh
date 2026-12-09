#!/usr/bin/env python3
"""Verify native RabbitMQ queue requeue, stable message identity and PostgreSQL successor recovery."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.RabbitQueueIngressAcceptance"


def task():
    return {"formatVersion": 1, "pipelineId": "rabbit-queue-ingress", "databases": ["rabbitmq"],
            "leaseMillis": 7000, "heartbeatMillis": 1000, "retryDelayMillis": 500,
            "source": {"type": "RABBITMQ_QUEUE", "clusterId": "rabbit-source", "username": "ingress",
                       "password": "rabbit-fixture", "rabbitQueue": {"url": "amqp://rabbit:5672",
                                                                     "adminUrl": "http://rabbit:15672", "queue": "queue-ingress"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"rabbitmq": "landing"}}]}


def fixture(home, artifact, overlay):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", classpath]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts, "user": f"{os.getuid()}:{os.getgid()}"}
    return {"services": {
        "rabbit": {"image": "rabbitmq:4.1.4-alpine", "hostname": "rabbit",
                   "environment": {"RABBITMQ_DEFAULT_USER": "ingress", "RABBITMQ_DEFAULT_PASS": "rabbit-fixture",
                                   "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "+S 2:2 +A 2", "RABBITMQ_NODENAME": "rabbit@rabbit"},
                   "volumes": ["rabbit:/var/lib/rabbitmq", f"{home}/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro"]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
    }, "volumes": {"rabbit": {}, "postgres": {}}}, java


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    with tempfile.TemporaryDirectory(prefix="rivomesh-rabbit-queue-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        contents, java = fixture(home, artifact, overlay)
        config.write_text(json.dumps(contents), encoding="utf-8")
        (home / "enabled_plugins").write_text("[rabbitmq_management].\n", encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(task()), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task() | {"nodeId": "rabbit-successor"}), encoding="utf-8")
        compile_path = f"{overlay}{os.pathsep}{artifact}" if overlay else str(artifact)
        subprocess.run([args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/rabbit/RabbitQueueIngressAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08q-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase):
            subprocess.run([*compose, *phase], check=True, timeout=90)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        def expect_captured(service, task_file, expected):
            deadline = time.monotonic() + 115
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    status = subprocess.run([*compose, "exec", "-T", service, *java, "io.github.rivomesh.Main",
                                             "status", task_file], capture_output=True, text=True,
                                            timeout=min(45, remaining))
                except subprocess.TimeoutExpired:
                    continue
                if status.returncode == 0 and json.loads(status.stdout)["lastSequence"] == expected:
                    return
                time.sleep(0.2)
            raise AssertionError("Source journal did not retain the required capture frontier")

        try:
            run("up", "-d", "rabbit", "postgres")
            run("exec", "-T", "--user", "rabbitmq", "rabbit", "sh", "-c",
                "for trial in $(seq 1 70); do rabbitmq-diagnostics --timeout 2 -q ping >/dev/null 2>&1 && exit 0; "
                "sleep 1; done; exit 1")
            probe("initialize")
            probe("receipt")
            probe("seed", "1")
            run("up", "-d", "worker")
            probe("verify", "1")
            run("stop", "postgres")
            probe("seed", "2")
            expect_captured("worker", "/fixture/task.yml", 2)
            probe("empty")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "rabbit")
            run("up", "-d", "postgres", "successor")
            probe("verify", "2")
            probe("seed", "2")
            probe("empty")
            expect_captured("successor", "/fixture/successor.yml", 2)
            probe("verify", "2")
            probe("identity")
            print("RABBITMQ_4_1_4_QUEUE_POSTGRESQL_17_12_DEDUP_AND_TAKEOVER_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, AssertionError):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "80", "rabbit", "worker", "successor"], timeout=25)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
