#!/usr/bin/env python3
"""Verify a live OpenSearch 2.19.3 provider upgrade against the pre-provider release."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
PG_PASSWORD = "rivoOpenSearchFixture"
OPENSEARCH = "opensearchproject/opensearch:2.19.3"
POSTGRES = "postgres:17.12"
FIXTURE = Path(__file__).with_name("OpenSearchSnapshotNative.java")
WORKSPACE = Path(__file__).with_name("OpenSearchWorkspaceNative.java")


def checked(*args, timeout=45):
    return subprocess.run(list(map(str, args)), cwd=ROOT, text=True, capture_output=True,
                          check=True, timeout=timeout).stdout.strip()


def ready(probe, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if probe():
                return
        except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise TimeoutError("fixture readiness check timed out")


def search_version(endpoint):
    with urlopen(endpoint, timeout=3) as response:
        return json.load(response).get("version", {}).get("number") == "2.19.3"


def port(container, exposed):
    return int(checked("docker", "port", container, exposed).rsplit(":", 1)[1])


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def execute(java, classes, artifacts, endpoints, phase, output, run_id):
    classpath = os.pathsep.join(map(str, [classes, *artifacts]))
    result = subprocess.run([str(java), "-Xmx384m", "-cp", classpath,
                             "io.github.rivomesh.OpenSearchSnapshotNative",
                             *endpoints, phase, str(output), run_id],
                            cwd=ROOT, text=True, capture_output=True, timeout=200)
    (output / (phase + ".log")).write_text(result.stdout + result.stderr)
    if result.returncode != 0:
        raise AssertionError(f"{phase} fixture failed; see {output / (phase + '.log')}")
    checks = [f"OPENSEARCH_NATIVE_{phase.upper()}_{mode}_VERIFIED" for mode in ("LOCAL", "EXTERNAL")]
    if not all(marker in result.stdout for marker in checks):
        raise AssertionError("fixture did not reach both journal milestones")
    for marker in checks:
        print(marker, flush=True)
    return checks


def workspace(java, javac, classes, artifacts, endpoint, index, output):
    cp = os.pathsep.join(map(str, artifacts))
    checked(javac, "-cp", cp, "-d", classes, WORKSPACE)
    result = subprocess.run([str(java), "-Xmx128m", "-cp", str(classes) + os.pathsep + cp,
                             "io.github.rivomesh.OpenSearchWorkspaceNative", endpoint, index],
                            cwd=ROOT, text=True, capture_output=True, timeout=45)
    (output / "workspace.log").write_text(result.stdout + result.stderr)
    marker = "OPENSEARCH_PROVIDER_NATIVE_WORKSPACE_VERIFIED"
    if result.returncode or marker not in result.stdout:
        raise AssertionError(f"workspace fixture failed; see {output / 'workspace.log'}")
    print(marker, flush=True)
    return marker


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--javac", type=Path)
    parser.add_argument("--legacy", required=True, type=Path)
    parser.add_argument("--candidate", required=True, action="append", type=Path,
                        help="Bundled runtime archive, or one argument per split classpath entry")
    parser.add_argument("--candidate-wait", default=0, type=int,
                        help="Seconds to retain the isolated fixture after legacy phase while artifacts arrive")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java = args.java.resolve()
    javac = args.javac.resolve() if args.javac else java.with_name("javac")
    legacy = args.legacy.resolve()
    candidate = [path.resolve() for path in args.candidate]
    output = args.output.resolve()
    output.mkdir(parents=True)
    classes = output / "classes"
    classes.mkdir()
    checked(javac, "-cp", legacy, "-d", classes, FIXTURE)
    image_ids = {image: checked("docker", "image", "inspect", image, "--format", "{{.Id}}/{{.Architecture}}")
                 for image in (OPENSEARCH, POSTGRES)}
    run_id = secrets.token_hex(4)
    search_name, pg_name = (f"rivo-os-provider-{run_id}-{kind}" for kind in ("search", "pg"))
    label = f"rivomesh.fixture=opensearch-provider-{run_id}"
    run = ["docker", "run", "-d", "--pull", "never", "--label", label]
    try:
        checked(*run, "--name", search_name, "--memory", "1g", "--cpus", "1", "-p", "127.0.0.1::9200",
                "-e", "discovery.type=single-node", "-e", "DISABLE_INSTALL_DEMO_CONFIG=true",
                "-e", "DISABLE_SECURITY_PLUGIN=true", "-e", "OPENSEARCH_JAVA_OPTS=-Xms384m -Xmx384m", OPENSEARCH)
        checked(*run, "--name", pg_name, "--memory", "256m", "--cpus", "0.5", "-p", "127.0.0.1::5432",
                "-e", f"POSTGRES_PASSWORD={PG_PASSWORD}", POSTGRES, "-c", "wal_level=logical")
        search = f"http://127.0.0.1:{port(search_name, '9200/tcp')}"
        pg = f"jdbc:postgresql://127.0.0.1:{port(pg_name, '5432/tcp')}/"
        ready(lambda: "- accepting connections" in checked("docker", "exec", pg_name,
                                                           "pg_isready", "-h", "127.0.0.1", "-U", "postgres"))
        for database in ("source", "target", "journal"):
            checked("docker", "exec", pg_name, "createdb", "-U", "postgres", database)
        pg_version = checked("docker", "exec", pg_name, "psql", "-U", "postgres", "-Atc", "SHOW server_version")
        if not pg_version.startswith("17.12"):
            raise AssertionError(f"unexpected PostgreSQL fixture version {pg_version}")
        ready(lambda: search_version(search))
        endpoints = [search, pg + "source", pg + "target", pg + "journal"]
        markers = execute(java, classes, [legacy], endpoints, "legacy", output, run_id)
        if args.candidate_wait > 0:
            ready(lambda: all(path.is_file() for path in candidate), args.candidate_wait)
        elif not all(path.is_file() for path in candidate):
            raise FileNotFoundError("missing candidate archive")
        markers.extend(execute(java, classes, candidate, endpoints, "resume", output, run_id))
        markers.extend(execute(java, classes, candidate, endpoints, "normal", output, run_id))
        markers.append(workspace(java, javac, classes, candidate, search, f"os_{run_id}_l_src_docs", output))
        claims = ["source retained snapshot and original positions", "target hidden native part before local receipt",
                  "target sealed native alias before local completion", "fresh native capture and application-managed publication", "native workspace scope and previews"]
        manifest = {"status": "PASS", "legacySha256": digest(legacy),
                    "candidateSha256": {path.name: digest(path) for path in candidate},
                    "images": image_ids, "java": checked(java, "--version").splitlines()[0],
                    "checks": markers, "nativeCuts": claims, "journals": ["H2", "PostgreSQL"], "pgVersion": pg_version}
    finally:
        owned = checked("docker", "ps", "-a", "--filter", f"label={label}", "--format", "{{.Names}}").splitlines()
        for name in owned:
            try:
                (output / (name + ".log")).write_text(subprocess.run(["docker", "logs", "--tail", "100", name],
                    text=True, stderr=subprocess.STDOUT, stdout=subprocess.PIPE, timeout=15).stdout)
            except (OSError, subprocess.TimeoutExpired):
                pass
        if owned:
            checked("docker", "rm", "-fv", *owned)
        if checked("docker", "ps", "-aq", "--filter", f"label={label}"):
            raise AssertionError("fixture container cleanup incomplete")
    manifest["fixtureContainersRemoved"] = True
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print("OPENSEARCH_PROVIDER_NATIVE_UPGRADE_VERIFIED", flush=True)


if __name__ == "__main__":
    main()
