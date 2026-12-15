#!/usr/bin/env python3
"""Verify native Pulsar downstream subscriptions and optionally partitioned publication."""
import argparse
import hashlib
from pathlib import Path
import secrets
import subprocess
from urllib.request import urlopen

from broker_source_fixture import await_value, reserve_port
from pulsar_fixture import COMMAND, IMAGE, MEMORY, environment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--test-classes", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--partitioned", action="store_true")
    args = parser.parse_args()
    artifact, classes = (path.resolve(strict=True) for path in (args.artifact, args.test_classes))
    with artifact.open("rb") as candidate:
        print("Artifact SHA-256:", hashlib.file_digest(candidate, "sha256").hexdigest(), flush=True)
    print("Broker image:", IMAGE, flush=True)

    fixture = "rivomesh-pulsar-shared-" + secrets.token_hex(6)
    broker_port, admin_port = reserve_port(), reserve_port()
    while admin_port == broker_port:
        admin_port = reserve_port()
    service = f"pulsar://127.0.0.1:{broker_port}"
    admin = f"http://127.0.0.1:{admin_port}"
    settings = environment("127.0.0.1", broker_port, admin_port)

    def ready():
        with urlopen(admin + "/admin/v2/namespaces/public/default", timeout=2) as response:
            return response.status == 200

    try:
        subprocess.run(["docker", "run", "-d", "--pull", "never", "--name", fixture, "--memory", MEMORY,
                        "-p", f"127.0.0.1:{broker_port}:{broker_port}", "-p", f"127.0.0.1:{admin_port}:{admin_port}",
                        *(value for item in settings.items() for value in ("-e", "=".join(item))), IMAGE, *COMMAND],
                       capture_output=True, check=True, timeout=30)
        await_value(ready, bool, "Pulsar namespace available", timeout=90)
        scenarios = ["shared-groups"]
        if args.partitioned:
            scenarios.append("partitioned")
        for scenario in scenarios:
            subprocess.run([args.java, "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", f"{artifact}:{classes}",
                            "io.github.rivomesh.transport.pulsar.PulsarTransportAcceptance",
                            scenario, service, admin], check=True, timeout=135)
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", fixture], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30)


if __name__ == "__main__":
    main()
