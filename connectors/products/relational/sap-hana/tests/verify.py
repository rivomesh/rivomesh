#!/usr/bin/env python3
"""Compare a V1 task against the previous release and both current assembly profiles."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java-home", "previous", "bundled", "core", "hana", "postgresql"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sources = Path(__file__).resolve().parent
    expected_files = ("Driver.java", "HanaCompatibility.java", "WorkspaceCompatibility.java")
    core_hash = digest(args.core)

    with tempfile.TemporaryDirectory(prefix="rivomesh-hana-jdbc-fixture-") as directory:
        subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", args.previous,
                        "-d", directory, *(sources / file for file in expected_files)], check=True)

        def run(artifacts, *options):
            classpath = os.pathsep.join(str(path.resolve()) for path in artifacts) + os.pathsep + directory
            return subprocess.check_output([args.java_home / "bin/java", "-cp", classpath,
                                            "io.github.rivomesh.HanaCompatibility", *options], text=True)

        run([args.bundled], "outbox")
        # The new delivery contract compiles against the current SPI only.
        current = os.pathsep.join([directory, str(args.bundled.resolve())])
        delivery = sources.parents[4] / "tests/fixtures/workspace/JdbcDeliveryProbe.java"
        subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", current,
                        "-d", directory, delivery, sources / "HanaDelivery.java"], check=True)
        subprocess.run([args.java_home / "bin/java", "-cp", current, "HanaDelivery"], check=True)
        previous = json.loads(run([args.previous]))
        if json.loads(run([args.bundled])) != previous:
            raise AssertionError("Bundled HANA changed the persisted or workspace evidence")
        run([args.core, args.postgresql], "missing")
        if json.loads(run([args.core, args.postgresql, args.hana])) != previous:
            raise AssertionError("External HANA changed the persisted or workspace evidence")
    if digest(args.core) != core_hash:
        raise AssertionError("External core was modified")
    evidence = {"status": "PASS", "previousSha256": digest(args.previous), "bundledSha256": digest(args.bundled),
                "coreSha256": core_hash, "providerSha256": digest(args.hana), **previous}
    args.output.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print("HANA_JDBC_COMPATIBILITY_ACCEPTED", args.output)


if __name__ == "__main__":
    main()
