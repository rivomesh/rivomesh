#!/usr/bin/env python3
"""Exercise native Artemis multicast and the independent Core transaction receipt."""
import argparse
import hashlib
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile

from artemis_fixture import BROKER_SETTINGS, CONFIG, ENVIRONMENT, IMAGE, MEMORY
from broker_source_fixture import await_value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--max-disk-usage", type=int, choices=range(90, 100), default=90,
                        help="Disk high-water mark for the disposable broker")
    args = parser.parse_args()
    fixture = "rivomesh-multicast-" + secrets.token_hex(6)
    env = os.environ | ENVIRONMENT | {"ARTEMIS_PASSWORD": secrets.token_hex(24)}
    artifact = args.artifact.resolve(strict=True)
    with artifact.open("rb") as candidate:
        print("Artifact SHA-256:", hashlib.file_digest(candidate, "sha256").hexdigest(), flush=True)
    print("Broker image:", IMAGE, flush=True)

    def docker(*argv):
        return subprocess.run(["docker", *argv], env=env, check=True, text=True,
                              capture_output=True, timeout=45).stdout.strip()

    with tempfile.TemporaryDirectory(prefix=fixture) as directory:
        config = Path(directory) / "broker.xml"
        config.write_text(BROKER_SETTINGS.read_text().replace(
            "<max-disk-usage>90</max-disk-usage>", f"<max-disk-usage>{args.max_disk_usage}</max-disk-usage>"))
        try:
            docker("run", "--detach", "--pull=never", "--name", fixture, "--memory", MEMORY, "-p", "127.0.0.1::61616",
                   "-e", "ARTEMIS_USER", "-e", "ARTEMIS_PASSWORD", "-e", "ANONYMOUS_LOGIN",
                   "-e", "EXTRA_ARGS", "-e", "JAVA_ARGS_APPEND", "-v", f"{config}:{CONFIG}:ro", IMAGE)
            port = docker("port", fixture, "61616").rsplit(":", 1)[1]
            source = Path(__file__).with_name("artemis") / "ArtemisMulticastAcceptance.java"
            run = [args.java, "-cp", str(artifact), str(source), port]

            def ready():
                with socket.create_connection(("127.0.0.1", int(port)), timeout=2):
                    return subprocess.run(run + ["ready"], env=env, capture_output=True, timeout=15).returncode == 0

            await_value(ready, bool, "Artemis Core available", timeout=75)
            subprocess.run(run, env=env, check=True, timeout=100)
        finally:
            subprocess.run(["docker", "rm", "-f", "-v", fixture], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=45)


if __name__ == "__main__":
    main()
