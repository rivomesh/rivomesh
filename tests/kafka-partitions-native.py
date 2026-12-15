#!/usr/bin/env python3
"""Run the packaged partitioned publisher against an isolated Kafka 4.1.2 broker."""
import argparse
import base64
import hashlib
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--replicated-tls", action="store_true")
    args = parser.parse_args()
    image = "apache/kafka:4.1.2"
    artifact = args.artifact.resolve(strict=True)
    with artifact.open("rb") as candidate:
        print("Artifact SHA-256:", hashlib.file_digest(candidate, "sha256").hexdigest(), flush=True)
    print("Broker image:", image, flush=True)
    container = "rivomesh-kafka-partitions-" + secrets.token_hex(6)
    port = reserve_port()
    endpoint = f"127.0.0.1:{port}"

    def docker(*arguments):
        return subprocess.run(["docker", *arguments], text=True, capture_output=True, check=True, timeout=25).stdout.strip()

    settings = {
        "CLUSTER_ID": base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip("="),
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@127.0.0.1:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,LOCAL://:9094",
        "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://" + endpoint + ",LOCAL://127.0.0.1:9094",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "2",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_HEAP_OPTS": "-Xms128m -Xmx320m -XX:ActiveProcessorCount=2",
    }
    if args.replicated_tls:
        return replicated_tls(docker, image, container, settings, args.java, artifact)
    try:
        docker("run", "-d", "--pull", "never", "--name", container, "-p", f"{endpoint}:9092",
               *(value for item in settings.items() for value in ("-e", "=".join(item))), image)
        await_value(lambda: docker("exec", container, "/opt/kafka/bin/kafka-broker-api-versions.sh",
                                  "--bootstrap-server", "127.0.0.1:9094"),
                    lambda output: "Produce(0)" in output, "Kafka Produce protocol available", timeout=75)
        source = Path(__file__).with_name("kafka") / "KafkaPartitionAcceptance.java"
        with tempfile.TemporaryDirectory(prefix=container) as home:
            subprocess.run([args.java, "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", str(artifact), str(source), endpoint, home], check=True, timeout=180)
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", container], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30)


def replicated_tls(docker, image, name, settings, java, artifact):
    ports = set()
    while len(ports) < 3:
        ports.add(reserve_port())
    endpoints = [f"127.0.0.1:{port}" for port in ports]
    nodes = [f"{name}-{i}" for i in range(1, 4)]
    settings.update(
        KAFKA_CONTROLLER_QUORUM_VOTERS=",".join(f"{i}@{node}:9093" for i, node in enumerate(nodes, 1)),
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:SSL",
        KAFKA_LISTENERS="PLAINTEXT://:9094,CONTROLLER://:9093,EXTERNAL://:9092",
        KAFKA_SSL_KEYSTORE_LOCATION="/tmp/broker.p12", KAFKA_SSL_KEYSTORE_TYPE="PKCS12",
        KAFKA_SSL_KEYSTORE_PASSWORD="fixture-only", KAFKA_SSL_KEY_PASSWORD="fixture-only",
        KAFKA_LOG_DIRS="/data", KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="3")
    with tempfile.TemporaryDirectory(prefix=name) as directory:
        home = Path(directory)

        def openssl(*args):
            subprocess.run(["openssl", *args], cwd=home, check=True, capture_output=True, timeout=20)

        openssl("req", "-new", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                "-subj", "/CN=Fixture CA", "-keyout", "ca.key", "-out", "ca.pem")
        openssl("req", "-new", "-nodes", "-newkey", "rsa:2048", "-subj", "/CN=localhost",
                "-keyout", "broker.key", "-out", "broker.csr")
        (home / "ext").write_text("subjectAltName=IP:127.0.0.1")
        openssl("x509", "-req", "-in", "broker.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-days", "1", "-extfile", "ext", "-out", "broker.crt")
        openssl("pkcs12", "-export", "-in", "broker.crt", "-inkey", "broker.key", "-certfile", "ca.pem",
                "-out", "broker.p12", "-passout", "pass:fixture-only")
        (home / "broker.p12").chmod(0o644)
        docker("network", "create", name)
        try:
            for i, (node, endpoint) in enumerate(zip(nodes, endpoints), 1):
                settings.update(KAFKA_NODE_ID=str(i),
                                KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://{node}:9094,EXTERNAL://{endpoint}")
                docker("run", "-d", "--pull", "never", "--name", node, "--network", name,
                       "--tmpfs", "/data:rw,size=192m,mode=1777", "-p", endpoint + ":9092",
                       "-v", str(home / "broker.p12") + ":/tmp/broker.p12:ro",
                       *(v for k, value in settings.items() for v in ("-e", f"{k}={value}")), image)
            source = Path(__file__).with_name("kafka") / "KafkaPartitionAcceptance.java"
            with subprocess.Popen([java, "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", str(artifact),
                                   str(source), ",".join(endpoints), directory, "replicated-tls"]) as runner:
                try:
                    deadline = time.monotonic() + 110
                    while not (home / "kill-leader").exists():
                        if runner.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError("Kafka did not confirm both partitions")
                        time.sleep(0.25)
                    docker("kill", nodes[0])
                    if runner.wait(timeout=120):
                        raise RuntimeError("Kafka failover failed")
                finally:
                    if runner.poll() is None:
                        runner.kill()
        finally:
            subprocess.run(["docker", "rm", "-fv", *nodes], stdout=subprocess.DEVNULL, timeout=40)
            docker("network", "rm", name)


if __name__ == "__main__":
    main()
