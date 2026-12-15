#!/usr/bin/env python3
"""Exercise the AMQP target's exchange and receipt contract on an isolated RabbitMQ broker."""
import argparse
import base64
import hashlib
import os
from pathlib import Path
import secrets
import subprocess
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="rabbitmq:4.3.8-alpine")
    args = parser.parse_args()
    fixture = "rivomesh-exchange-" + secrets.token_hex(6)
    password = secrets.token_hex(24)
    env = os.environ | {"RABBITMQ_DEFAULT_PASS": password}
    artifact = args.artifact.resolve(strict=True)
    root = Path(__file__).resolve().parent
    with artifact.open("rb") as candidate:
        print("Artifact SHA-256:", hashlib.file_digest(candidate, "sha256").hexdigest(), flush=True)
    print("Broker image:", args.image, flush=True)

    def docker(*argv):
        return subprocess.run(["docker", *argv], env=env, check=True, text=True,
                              capture_output=True, timeout=45).stdout.strip()

    try:
        docker("run", "--detach", "--pull=never", "--name", fixture,
               "-p", "127.0.0.1::5672", "-p", "127.0.0.1::15672",
               "-e", "RABBITMQ_DEFAULT_USER=fixture", "-e", "RABBITMQ_DEFAULT_PASS",
               "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2",
               "-v", f"{root / 'rabbit-receipt-enabled-plugins'}:/etc/rabbitmq/enabled_plugins:ro",
               args.image)
        amqp = "amqp://" + docker("port", fixture, "5672")
        admin = "http://" + docker("port", fixture, "15672")
        authorization = base64.b64encode(f"fixture:{password}".encode()).decode()
        opener = build_opener(ProxyHandler({}))

        def management_ready():
            request = Request(admin + "/api/overview", headers={"Authorization": "Basic " + authorization})
            with opener.open(request, timeout=2) as response:
                return response.status == 200

        await_value(management_ready, bool, "RabbitMQ management available")
        subprocess.run([args.java, "-cp", str(artifact), str(root / "rabbit/RabbitExchangeAcceptance.java"),
                        amqp, admin], env=env, check=True, timeout=120)
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", fixture], text=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=45)


if __name__ == "__main__":
    main()
