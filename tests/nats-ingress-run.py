#!/usr/bin/env python3
"""Verify native NATS JetStream, PostgreSQL and Worker recovery on the original file storage."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.NatsIngressAcceptance"
CONTROL_TOKEN = "jetstream-ingress-catalog-fixture-admin-824621"


def task(relay_kafka):
    config = {"formatVersion": 1, "pipelineId": "nats-ingress-fixture", "databases": ["jetstream"],
            "leaseMillis": 6000, "heartbeatMillis": 1000, "retryDelayMillis": 500,
            "source": {"type": "NATS_JETSTREAM", "clusterId": "nats-source", "password": "nats-ingress-fixture",
                       "natsJetStream": {"url": "nats://nats:4222", "stream": "INGRESS", "durable": "rivomesh"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"jetstream": "landing"}}]}
    if relay_kafka:
        config["targets"].append({"id": "relay", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                                  "url": "kafka://kafka:9092", "mappings": {"jetstream": "landing"},
                                  "messaging": {"topic": "nats.relay", "autoCreate": True}})
    return config


def fixture(home, artifact, overlay, relay_kafka, previous=None, providers=()):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    for index, provider in enumerate(providers):
        path = f"/app/plugin-{index}.jar"
        mounts.append(f"{provider}:{path}:ro")
        classpath += ":" + path
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", classpath]
    first_worker = java
    if previous:
        mounts.append(f"{previous}:/app/previous.jar:ro")
        first_worker = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", "/app/previous.jar"]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts,
           "user": f"{os.getuid()}:{os.getgid()}"}
    config = {"services": {
        "nats": {"image": "nats:2.11.8-alpine", "command": ["-js", "-sd", "/data", "--auth", "nats-ingress-fixture"],
                 "volumes": ["nats:/data"]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": first_worker + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "console": app | {"entrypoint": java + ["io.github.rivomesh.Main", "serve", "/fixture/platform.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
    }, "volumes": {"nats": {}, "postgres": {}}}
    if relay_kafka:
        config["volumes"]["kafka"] = {}
        config["services"]["kafka"] = {"image": "apache/kafka:3.9.2", "volumes": ["kafka:/var/lib/kafka/data"],
            "environment": {"CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk", "KAFKA_NODE_ID": "1",
                "KAFKA_PROCESS_ROLES": "broker,controller", "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:9093",
                "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
                "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
                "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:9092",
                "KAFKA_LOG_DIRS": "/var/lib/kafka/data", "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_HEAP_OPTS": "-Xms128m -Xmx320m -XX:ActiveProcessorCount=2"}}
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--previous", type=Path, help="Use the older core for the first worker")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--provider", type=Path, action="append", default=[],
                        help="Product JAR to mount alongside an external core")
    parser.add_argument("--relay-kafka", action="store_true")
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    previous = args.previous.resolve(strict=True) if args.previous else None
    providers = [provider.resolve(strict=True) for provider in args.provider]
    with tempfile.TemporaryDirectory(prefix="rivomesh-nats-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        config.write_text(json.dumps(fixture(home, artifact, overlay, args.relay_kafka, previous, providers)), encoding="utf-8")
        task_config = task(args.relay_kafka)
        (home / "task.yml").write_text(json.dumps(task_config), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task_config | {"nodeId": "nats-successor"}), encoding="utf-8")
        (home / "platform.yml").write_text(json.dumps({"bind": "0.0.0.0", "port": 18080, "authToken": CONTROL_TOKEN,
                                                       "tasksDirectory": "tasks", "dataDirectory": "platform"}), encoding="utf-8")
        compile_path = os.pathsep.join(str(path) for path in (overlay, artifact, *providers) if path)
        subprocess.run([args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/nats/NatsIngressAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08n-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase):
            subprocess.run([*compose, *phase], check=True, timeout=100)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        try:
            run("up", "-d", "nats", "postgres", "console", *(["kafka"] if args.relay_kafka else []))
            probe("initialize")
            probe("seed", "1")
            probe("source-api", CONTROL_TOKEN)
            probe("receipt")
            run("up", "-d", "worker")
            probe("verify", "1")
            if args.relay_kafka:
                probe("relay", "1")
            run("stop", "postgres", *(["kafka"] if args.relay_kafka else []))
            probe("seed", "2")
            probe("captured", "2")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "nats")
            run("up", "-d", "postgres", "successor", *(["kafka"] if args.relay_kafka else []))
            probe("verify", "2")
            if args.relay_kafka:
                probe("relay", "2")
                print("NATS_2_11_8_KAFKA_3_9_2_RELAY_RECOVERED_OK")
            probe("retention")
            print("NATS_2_11_8_POSTGRESQL_17_12_WORKER_TAKEOVER_OK")
            if previous:
                print("NATS_JETSTREAM_LEGACY_WORKER_UPGRADE_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "80", "nats", "worker", "successor", "console",
                            *(["kafka"] if args.relay_kafka else [])], timeout=25)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
