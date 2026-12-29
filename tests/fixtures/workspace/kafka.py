"""Disposable broker and verification group for the read-only message cursor."""
import base64
import secrets
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from message_http import verify
from nosql import docker
from message_publication import publication


def main(jar):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        endpoint = "127.0.0.1:" + str(sock.getsockname()[1])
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
    cid = docker("run", "-d", "--pull=never", "--rm", "-p", f"{endpoint}:9092",
                 *(v for pair in settings.items() for v in ("-e", "=".join(pair))), "apache/kafka:3.9.2")
    try:
        with tempfile.TemporaryDirectory() as out:
            subprocess.run(["javac","--release","21","-proc:none","-cp",jar,"-d",out,
                            Path(__file__).with_name("MessageClaimProbe.java"),
                            Path(__file__).with_name("KafkaOffsetProbe.java")],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"io.github.rivomesh.cdc.KafkaOffsetProbe"],check=True,timeout=10)
            subprocess.run(["java","-Dorg.slf4j.simpleLogger.defaultLogLevel=error","-cp",out+":"+jar,
                            "io.github.rivomesh.platform.MessageClaimProbe",endpoint,out+"/claims"],check=True,timeout=100)
            source = Path(__file__).with_name("KafkaBrowseProbe.java")
            subprocess.run(["javac", "--release", "21", "-cp", jar, "-d", out, source], check=True)
            subprocess.run(["java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error", "-cp", out+":"+jar,
                            "KafkaBrowseProbe", endpoint], check=True, timeout=100)
            import time
            marker=Path(out)/"joined"
            consumer=subprocess.Popen(["java","-Dorg.slf4j.simpleLogger.defaultLogLevel=error","-cp",out+":"+jar,
                                       "KafkaBrowseProbe",endpoint,"active",str(marker)],stdin=subprocess.PIPE)
            try:
                for _ in range(150):
                    if marker.exists() or consumer.poll() is not None:
                        break
                    time.sleep(.1)
                assert marker.exists()
                publication(jar,"KAFKA","kafka://"+endpoint,{},"published","1",offsets=True)
                assert consumer.poll() is None
            finally:
                try:
                    consumer.communicate(input=b"stop",timeout=10)
                except subprocess.TimeoutExpired:
                    consumer.kill()
                    consumer.wait()
            subprocess.run(["java","-cp",out+":"+jar,"KafkaBrowseProbe",endpoint,"published"],check=True,timeout=45)
            verify(jar,"KAFKA","kafka://"+endpoint,{},dict(topic="fixture",partition=0,position="0",limit=2),[1,9000])
            subprocess.run(["java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error", "-cp", out+":"+jar,
                            "KafkaBrowseProbe", endpoint,"verify"], check=True, timeout=60)
    finally:
        docker("rm","-f","-v",cid)


if __name__ == "__main__":
    main(sys.argv[1])
