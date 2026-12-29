#!/usr/bin/env python3
"""Verify Kafka ingestion, raw relay, PostgreSQL landing and restart using native containers."""
import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.KafkaIngressAcceptance"
TOKEN = "kafka-ingress-catalog-fixture-admin-123456"


def run(*args: str, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def fixture(home, artifact, overlay):
    cluster = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip("=")
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2",
            "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", classpath]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts,
           "user": f"{os.getuid()}:{os.getgid()}"}
    worker = app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]}
    return {"services": {
        "kafka": {"image": "apache/kafka:3.9.2", "hostname": "kafka",
                  "volumes": ["kafka:/var/lib/kafka/data", f"{home}/kafka.jks:/fixture/kafka.jks:ro"],
                  "environment": {
                      "CLUSTER_ID": cluster, "KAFKA_NODE_ID": "1",
                      "KAFKA_PROCESS_ROLES": "broker,controller",
                      "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:9093",
                      "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                      "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:SASL_SSL",
                      "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
                      "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
                      "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:9092,EXTERNAL://kafka:9094",
                      "KAFKA_SASL_ENABLED_MECHANISMS": "PLAIN",
                      "KAFKA_LISTENER_NAME_EXTERNAL_PLAIN_SASL_JAAS_CONFIG":
                          'org.apache.kafka.common.security.plain.PlainLoginModule required user_catalog="catalog-fixture" '
                          'user_reader="reader-fixture" user_writer="writer-fixture";',
                      "KAFKA_SSL_KEYSTORE_LOCATION": "/fixture/kafka.jks", "KAFKA_SSL_KEYSTORE_TYPE": "JKS",
                      "KAFKA_SSL_KEYSTORE_PASSWORD": "fixture-keystore", "KAFKA_SSL_KEY_PASSWORD": "fixture-keystore",
                      "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
                      "KAFKA_HEAP_OPTS": "-Xms128m -Xmx320m -XX:ActiveProcessorCount=2",
                      "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
                      "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "3",
                      "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
                      "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
                      "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": worker,
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "console": app | {"entrypoint": java + ["io.github.rivomesh.Main", "serve", "/fixture/platform.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
        "vendor-probe": app | {"entrypoint": java + ["io.github.rivomesh.cdc.VendorKafkaAcceptance"],
                               "environment": {"RIVOMESH_KAFKA_BOOTSTRAP": "kafka:9094",
                                               "RIVOMESH_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
                                               "RIVOMESH_KAFKA_CA_PEM": "/fixture/kafka.pem",
                                               "RIVOMESH_KAFKA_SOURCE_USER": "reader",
                                               "RIVOMESH_KAFKA_SOURCE_PASSWORD": "reader-fixture",
                                               "RIVOMESH_KAFKA_SINK_USER": "writer",
                                               "RIVOMESH_KAFKA_SINK_PASSWORD": "writer-fixture",
                                               "RIVOMESH_KAFKA_TEST_TOPIC": "vendor-acceptance",
                                               "RIVOMESH_KAFKA_TEST_GROUP": "vendor-acceptance-group",
                                               "RIVOMESH_KAFKA_TEST_EVENT": "vendor-test-event",
                                               "RIVOMESH_KAFKA_REPLICAS": "1"}},
    }, "volumes": {"kafka": {}, "postgres": {}}}


def task():
    return {"formatVersion": 1, "pipelineId": "kafka-ingress-fixture", "databases": ["kafka"],
            "leaseMillis": 5000, "heartbeatMillis": 1000, "retryDelayMillis": 500,
            "source": {"type": "KAFKA", "clusterId": "dw-kafka", "healthCheckMillis": 1000,
                       "kafka": {"bootstrapServers": ["kafka:9092"], "topic": "ingress",
                                 "groupId": "pipeline", "start": "EARLIEST"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [
                {"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                 "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                 "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"kafka": "landing"}},
                {"id": "relay", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                 "url": "kafka://kafka:9092", "mappings": {"kafka": "relay"},
                 "messaging": {"topic": "relay", "autoCreate": False}}]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path, help="Use independently compiled candidate classes")
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    with tempfile.TemporaryDirectory(prefix="rivomesh-kafka-ingress-") as directory:
        home = Path(directory)
        project = "rivomesh-dw07-" + secrets.token_hex(4)
        config = home / "compose.json"
        config.write_text(json.dumps(fixture(home, artifact, overlay)), encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(task()), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task() | {"nodeId": "successor"}), encoding="utf-8")
        (home / "platform.yml").write_text(json.dumps({"bind": "0.0.0.0", "port": 18080, "authToken": TOKEN,
                                                       "tasksDirectory": "tasks", "dataDirectory": "platform"}), encoding="utf-8")
        keytool = str(Path(args.javac).with_name("keytool"))
        run(keytool, "-genkeypair", "-alias", "broker", "-keyalg", "RSA", "-keysize", "2048",
            "-dname", "CN=kafka", "-ext", "SAN=dns:kafka", "-ext", "BC=ca:true", "-validity", "2", "-storetype", "JKS",
            "-keystore", str(home / "kafka.jks"), "-storepass", "fixture-keystore", "-keypass", "fixture-keystore", timeout=25)
        (home / "kafka.jks").chmod(0o644)
        run(keytool, "-exportcert", "-rfc", "-alias", "broker", "-keystore", str(home / "kafka.jks"),
            "-storepass", "fixture-keystore", "-file", str(home / "kafka.pem"), timeout=20)
        compile_path = f"{overlay}{os.pathsep}{artifact}" if overlay else str(artifact)
        run(args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
            str(ROOT / "tests/kafka/KafkaIngressAcceptance.java"),
            str(ROOT / "tests/kafka/VendorKafkaAcceptance.java"), timeout=35)
        compose = ["docker", "compose", "-p", project, "-f", str(config)]

        def phase(*command, **kwargs):
            return run(*compose, *command, timeout=90, **kwargs)

        try:
            phase("up", "-d", "kafka", "postgres", "console")
            phase("run", "--rm", "probe", "initialize")
            phase("run", "--rm", "probe", "seed", "1")
            phase("run", "--rm", "probe", "source-receipt")
            phase("run", "--rm", "probe", "source-safety")
            phase("run", "--rm", "probe", "source-catalog", TOKEN)
            phase("up", "-d", "worker")
            phase("run", "--rm", "probe", "verify", "1")
            phase("stop", "postgres")
            phase("run", "--rm", "probe", "seed", "2")
            phase("run", "--rm", "probe", "source", "2")
            phase("kill", "-s", "SIGKILL", "worker")
            def vendor(operation):
                result = subprocess.run([*compose, "run", "--rm", "vendor-probe", operation],
                                        capture_output=True, text=True, timeout=90)
                print(result.stderr, end="", flush=True)
                result.check_returncode()
                print(result.stdout, end="", flush=True)
                return next(line for line in result.stdout.splitlines() if line.startswith("VENDOR_KAFKA_TOPIC_IDENTITY "))

            identity = vendor("publish")
            phase("restart", "kafka")
            phase("exec", "-T", "kafka", "bash", "-c",
                  "for trial in {1..45}; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 "
                  "--describe --topic vendor-acceptance && exit 0; sleep 1; done; exit 1")
            assert vendor("consume") == identity, "test topic changed across broker restart"
            phase("up", "-d", "postgres", "successor")
            phase("run", "--rm", "probe", "verify", "2")
            print("KAFKA_3_9_2_INGRESS_AND_POSTGRESQL_17_12_WORKER_RESTART_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "100", "worker", "successor", "console", "kafka"], timeout=30)
            raise
        finally:
            phase("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
