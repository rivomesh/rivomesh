#!/usr/bin/env python3
"""Verify the Qdrant snapshot Provider against pinned native servers and an old core."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
PRODUCT_IMAGE = "qdrant/qdrant@sha256:0425e3e03e7fd9b3dc95c4214546afe19de2eb2e28ca621441a56663ac6e1f46"
POSTGRES_IMAGE = "postgres@sha256:846a7ddaa67a4b354ae1d21087b683901aa6113a4ed626d3787cfbf6c85e3e07"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, port = (helpers[name] for name in ("command", "wait_for", "port"))
FIXTURE = "io.github.rivomesh.QdrantSnapshotNative"


def digest(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--provider", required=True, type=Path)
    parser.add_argument("--dependency", action="append", type=Path, default=[],
                        help="additional JARs on the candidate core classpath")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, previous, core, provider, output = map(
        Path.resolve, (args.java, args.previous, args.core, args.provider, args.output)
    )
    dependencies = [path.resolve(strict=True) for path in args.dependency]
    artifacts = {path: digest(path) for path in (previous, core, provider, *dependencies)}
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    compiled = output / "classes"
    compiled.mkdir()
    fixture = ROOT / "tests/qdrant/QdrantSnapshotNative.java"
    current_cp = os.pathsep.join(map(str, (core, provider, *dependencies, compiled)))
    old_cp = os.pathsep.join(map(str, (previous, compiled)))
    compilation = command(str(java.with_name("javac")), "-cp", current_cp, "-d", str(compiled), str(fixture), check=False)
    if compilation.returncode:
        raise RuntimeError(compilation.stderr)
    tag = "rivo-snapshot-qdrant-" + uuid.uuid4().hex[:8]
    postgres, qdrant = tag + "-pg", tag + "-qd"
    containers = []

    def run(label, cp, worker_args):
        with (output / f"{label}.log").open("w") as log:
            result = subprocess.run([str(java), "-cp", cp, FIXTURE, *worker_args], stdout=log,
                                    stderr=subprocess.STDOUT, timeout=300)
        if result.returncode:
            raise RuntimeError((output / f"{label}.log").read_text())

    try:
        command("docker", "run", "-d", "--name", postgres, "-p", "127.0.0.1::5432",
                "-e", "POSTGRES_PASSWORD=rivoOpenSearchFixture", POSTGRES_IMAGE, "-c", "wal_level=logical")
        containers.append(postgres)
        command("docker", "run", "-d", "--name", qdrant, "-p", "127.0.0.1::6333",
                "-e", "QDRANT__SERVICE__API_KEY=rivoFixtureWriteKey",
                "-e", "QDRANT__SERVICE__READ_ONLY_API_KEY=rivoFixtureReadOnlyKey",
                PRODUCT_IMAGE)
        containers.append(qdrant)
        endpoint = f"http://127.0.0.1:{port(qdrant, 6333)}"
        pg = f"jdbc:postgresql://127.0.0.1:{port(postgres, 5432)}"

        def qdrant_ready():
            with urllib.request.urlopen(urllib.request.Request(endpoint, headers={"api-key": "rivoFixtureReadOnlyKey"}),
                                        timeout=2) as response:
                return json.load(response).get("version") == "1.16.3"

        def pg_sql(sql, check=True):
            return command("docker", "exec", "-e", "PGPASSWORD=rivoOpenSearchFixture", postgres,
                           "psql", "-h", "127.0.0.1", "-U", "postgres", "-d", "postgres",
                           "-v", "ON_ERROR_STOP=1", "-c", sql, check=check)

        wait_for("Qdrant 1.16.3 was not ready", qdrant_ready)
        wait_for("PostgreSQL was not ready", lambda: pg_sql("SELECT 1", check=False).returncode == 0)
        for database in ("source", "target", "external_journal"):
            pg_sql(f"CREATE DATABASE {database}")
        common = [endpoint, f"{pg}/source", f"{pg}/target", f"{pg}/external_journal"]
        run("previous", old_cp, common + [str(output), "seed"])
        run("resumed", current_cp, common + [str(output), "resume"])
        run("native", current_cp, common)
        if any(digest(path) != stamp for path, stamp in artifacts.items()):
            raise AssertionError("An acceptance artifact changed while the workers were running")
        (output / "artifacts.json").write_text(json.dumps({str(path): stamp for path, stamp in artifacts.items()}, indent=2) + "\n")
        print("QDRANT_1_16_3_NATIVE_AND_CROSS_ARTIFACT_SNAPSHOT_RECEIPTS_VERIFIED", flush=True)
    finally:
        for container in reversed(containers):
            command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
