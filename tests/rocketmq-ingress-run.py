#!/usr/bin/env python3
"""Verify native RocketMQ Pull offsets, PostgreSQL landing and takeover on the original broker store."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.RocketIngressAcceptance"
TOKEN = "rocketmq-ingress-console-fixture-admin-551901"


def task():
    return {"formatVersion": 1, "pipelineId": "rocket-ingress-fixture", "databases": ["rocketmq"],
            "leaseMillis": 8000, "heartbeatMillis": 1000, "retryDelayMillis": 600,
            "source": {"type": "ROCKETMQ", "clusterId": "rocket-source",
                       "rocketmq": {"url": "rocketmq://rocketnamesrv:9876", "cluster": "RivomeshTest",
                                    "broker": "rivomesh-broker", "topic": "rm_ingress", "groupId": "rivomesh-ingress"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"rocketmq": "landing"}}]}


def fixture(home, artifact, overlay):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-Duser.home=/fixture/user", "-cp", classpath]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts, "user": f"{os.getuid()}:{os.getgid()}"}
    rocket = "apache/rocketmq:5.5.0"
    volume = "rocket:/home/rocketmq/store"
    if os.environ.get("RIVOMESH_TEST_ROCKETMQ_BIND_STORE") == "1":
        # Keep the original store through the broker restart on Docker Desktop.
        store = home / "broker-store"
        store.mkdir()
        volume = f"{store}:/home/rocketmq/store"
    return {"services": {
        "rocket-init": {"image": rocket, "user": "0:0", "entrypoint": ["chown", "rocketmq:rocketmq", "/home/rocketmq/store"],
                        "volumes": [volume]},
        "rocketnamesrv": {"image": rocket, "environment": {"JAVA_OPT_EXT": "-Xms128m -Xmx256m -Xmn64m -XX:ActiveProcessorCount=2"},
                          "command": ["sh", "mqnamesrv"]},
        "rocketbroker": {"image": rocket, "depends_on": {"rocket-init": {"condition": "service_completed_successfully"}},
                         "environment": {"JAVA_OPT_EXT": "-Xms256m -Xmx512m -Xmn128m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2"},
                         "volumes": [volume, f"{home}/broker.properties:/home/rocketmq/broker.properties:ro"],
                         "command": ["sh", "mqbroker", "-c", "/home/rocketmq/broker.properties"]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "console": app | {"entrypoint": java + ["io.github.rivomesh.Main", "serve", "/fixture/platform.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
    }, "volumes": {"rocket": {}, "postgres": {}}}, java


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--javac", default=shutil.which("javac"))
    parser.add_argument("--acl2", action="store_true", help="Enable the broker's ACL 2.0 profile")
    parser.add_argument("--relay-kafka", action="store_true", help="Also deliver the RocketMQ events to Kafka")
    parser.add_argument("--relay-stream", action="store_true", help="Also deliver to a pre-created native RabbitMQ Stream")
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    with tempfile.TemporaryDirectory(prefix="rivomesh-rocket-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        contents, java = fixture(home, artifact, overlay)
        settings = task()
        credentials = {}
        if args.relay_kafka:
            contents["services"]["kafka"] = {
                "image": "apache/kafka:3.9.2",
                "environment": {"CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk", "KAFKA_NODE_ID": "1",
                                "KAFKA_PROCESS_ROLES": "broker,controller",
                                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:9093",
                                "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                                "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
                                "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
                                "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:9092",
                                "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
                                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
                                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_HEAP_OPTS": "-Xms128m -Xmx320m -XX:ActiveProcessorCount=2"},
                "volumes": ["kafka:/var/lib/kafka/data"]}
            contents["volumes"]["kafka"] = {}
            settings["targets"].append({"id": "relay", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                                        "url": "kafka://kafka:9092", "mappings": {"rocketmq": "landing"},
                                        "messaging": {"topic": "rocket.relay", "autoCreate": True}})
        if args.relay_stream:
            secret = secrets.token_hex(24)
            credentials["ROCKET_FIXTURE_RABBIT_SECRET"] = secret
            contents["services"]["rabbitstream"] = {
                "image": "rabbitmq:4.3.8-alpine", "hostname": "rabbitstream",
                "environment": {"RABBITMQ_DEFAULT_USER": "fixture", "RABBITMQ_DEFAULT_PASS": secret,
                                "RM_RABBIT_COOKIE": secrets.token_hex(24),
                                "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "+S 2:2 +A 2 -rabbitmq_stream advertised_host rabbitstream"},
                "entrypoint": ["sh", "-ec", """
                    cookie=/var/lib/rabbitmq/.erlang.cookie
                    if [ ! -s "$$cookie" ]; then
                        umask 077
                        printf '%s' "$$RM_RABBIT_COOKIE" > "$$cookie"
                        chown rabbitmq:rabbitmq "$$cookie"
                        chmod 400 "$$cookie"
                    fi
                    rabbitmq-plugins enable --offline rabbitmq_stream >/dev/null
                    chmod 644 /etc/rabbitmq/enabled_plugins
                    exec docker-entrypoint.sh rabbitmq-server
                """],
                "volumes": ["rabbitstream:/var/lib/rabbitmq"]}
            contents["volumes"]["rabbitstream"] = {}
            settings["targets"].append({"id": "stream", "product": "RABBITMQ_STREAM", "syncMode": "INCREMENTAL_ONLY",
                                        "url": "rabbitmq-stream://rabbitstream:5552/%2F", "username": "fixture",
                                        "password": "$" + "{ROCKET_FIXTURE_RABBIT_SECRET}",
                                        "mappings": {"rocketmq": "landing"},
                                        "messaging": {"stream": "rocket.relay", "autoCreate": False}})
        acl_config = ""
        if args.acl2:
            identity = "rm_fixture_capture"
            secret = secrets.token_hex(24)
            credentials.update({"ROCKET_FIXTURE_ACCESS_KEY": identity, "ROCKET_FIXTURE_SECRET_KEY": secret})
            settings["source"]["username"] = identity
            settings["source"]["password"] = "$" + "{ROCKET_FIXTURE_SECRET_KEY}"
            acl_config = ("\nauthenticationEnabled=true\nauthorizationEnabled=true\n"
                          "authenticationMetadataProvider=org.apache.rocketmq.auth.authentication.provider.LocalAuthenticationMetadataProvider\n"
                          "authorizationMetadataProvider=org.apache.rocketmq.auth.authorization.provider.LocalAuthorizationMetadataProvider\n"
                          "initAuthenticationUser=" + json.dumps({"username": identity, "password": secret}) + "\n"
                          "innerClientAuthenticationCredentials=" + json.dumps({"accessKey": identity, "secretKey": secret}) + "\n")
        for service in ("worker", "successor", "probe"):
            contents["services"][service]["environment"] = credentials
        config.write_text(json.dumps(contents), encoding="utf-8")
        properties = (ROOT / "tests/rocketmq-broker.properties").read_text(encoding="utf-8")
        (home / "broker.properties").write_text(properties + "\nflushConsumerOffsetInterval=500\n" + acl_config, encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(settings), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(settings | {"nodeId": "rocket-successor"}), encoding="utf-8")
        (home / "platform.yml").write_text(json.dumps({"bind": "0.0.0.0", "port": 18080, "authToken": TOKEN,
                                                       "tasksDirectory": "tasks", "dataDirectory": "platform"}), encoding="utf-8")
        compile_path = f"{overlay}{os.pathsep}{artifact}" if overlay else str(artifact)
        subprocess.run([args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/rocketmq/RocketIngressAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08m-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase, timeout=110):
            subprocess.run([*compose, *phase], check=True, timeout=timeout)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        def status(worker, task_file):
            try:
                response = subprocess.run([*compose, "exec", "-T", worker, *java, "io.github.rivomesh.Main",
                                           "status", task_file], capture_output=True, text=True, timeout=30)
            except subprocess.TimeoutExpired:
                return None
            return json.loads(response.stdout) if response.returncode == 0 else None

        def captured():
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                journal = status("worker", "/fixture/task.yml")
                if journal and journal["lastSequence"] == 2:
                    identity = ("rocket-ingress-fixture\0" + journal["generation"]).encode()
                    return "rivomesh-ingress_" + hashlib.sha256(identity).hexdigest()
                time.sleep(0.2)
            raise AssertionError("Original journal did not retain two RocketMQ captures")

        def refuse_replacement():
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                journal = status("successor", "/fixture/successor.yml")
                for subscription in journal.get("subscriptions", []) if journal else ():
                    if subscription["id"] == "stream" and subscription.get("errorCode") == "RABBIT_STREAM_TARGET_ORIGIN_MISSING":
                        assert subscription["acknowledged"] == 2, "Replacing the stream advanced the durable receipt"
                        return
                time.sleep(0.3)
            raise AssertionError("RabbitMQ rejected history was not reflected in the journal")

        relay = (["kafka"] if args.relay_kafka else []) + (["rabbitstream"] if args.relay_stream else [])
        try:
            run("up", "-d", "rocketnamesrv", "rocketbroker", "postgres", "console", *relay)
            run("exec", "-T", "rocketbroker", "sh", "-c",
                "for trial in $(seq 1 16); do "
                "timeout 9 sh mqadmin clusterList -n rocketnamesrv:9876 2>/dev/null | grep -q rivomesh-broker "
                "&& exit 0; sleep 2; done; echo 'RocketMQ broker did not register with NameServer' >&2; exit 1",
                timeout=185)
            probe("initialize")
            probe("seed", "1")
            probe("source-api", TOKEN)
            probe("receipt")
            if args.relay_stream:
                probe("stream-create")
            run("up", "-d", "worker")
            probe("verify", "1")
            if args.relay_kafka:
                probe("relay", "1")
            if args.relay_stream:
                probe("stream-verify", "1")
            run("stop", "postgres", *relay)
            probe("seed", "2")
            group = captured()
            probe("check-offset", group, "2")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "rocketbroker")
            probe("check-offset", group, "2")
            run("up", "-d", "postgres", "successor", *relay)
            probe("verify", "2")
            if args.relay_kafka:
                probe("relay", "2")
                print("ROCKETMQ_5_5_0_KAFKA_3_9_2_RELAY_RECOVERED_OK")
            if args.relay_stream:
                probe("stream-verify", "2")
                run("stop", "successor")
                probe("stream-replace")
                run("up", "-d", "successor")
                probe("seed", "3")
                refuse_replacement()
                probe("stream-empty")
                print("ROCKETMQ_5_5_0_RABBITMQ_4_3_8_NATIVE_STREAM_RECOVERY_AND_REPLACEMENT_REFUSAL_OK")
            print("ROCKETMQ_5_5_0_POSTGRESQL_17_12_NATIVE_OFFSET_AND_WORKER_TAKEOVER_OK")
            if args.acl2:
                print("ROCKETMQ_5_5_0_ACL2_NATIVE_OFFSET_AND_WORKER_TAKEOVER_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, AssertionError):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "80", "rocketbroker", "rocketnamesrv", "worker", "successor", "console", *relay], timeout=25)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
