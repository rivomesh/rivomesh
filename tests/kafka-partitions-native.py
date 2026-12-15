#!/usr/bin/env python3
"""Run the packaged partitioned publisher against an isolated Kafka 4.1.2 broker."""
import argparse
import base64
import hashlib
from pathlib import Path
import secrets
import subprocess
import tempfile

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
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


if __name__ == "__main__":
    main()
