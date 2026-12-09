#!/usr/bin/env python3
"""Verify local Parquet publication, restart and scoped SQL against a disposable PostgreSQL."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (helpers[name] for name in ("command", "wait_for", "stop", "port"))
POSTGRES_IMAGE = "postgres:17.12"
MISSING = "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED"
PASSWORD = "rivoOpenSearchFixture"
managed = runpy.run_path(str(ROOT / "tests/csv-native.py"))
controller, save, managed_run, verify_logo = (managed[name] for name in ("controller", "save", "managed_run", "verify_logo"))


def digest(artifact):
    with artifact.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def verify_legacy_logo(address):
    with urlopen(f"http://127.0.0.1:{address}/brand/connections/parquet.png", timeout=10) as response:
        assert response.headers.get_content_type() == "image/png"
        assert response.read(8) == b"\x89PNG\r\n\x1a\n"


def verify_workspace(java, classpath, output, env, files, endpoint, core_without_provider):
    token = secrets.token_hex(32)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    (output / "tasks").mkdir()
    configuration = output / "platform.json"
    configuration.write_text(json.dumps({"bind": "127.0.0.1", "port": address,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "autoStart": False,
        "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller")}))
    arguments = java, classpath, configuration, env
    with controller(*arguments, "workspace", output, token, address) as request:
        products = {row["id"]: row for row in request("/api/connection-products")}
        descriptor = products["PARQUET"]["fileConnector"]
        assert descriptor["available"] and not descriptor["external"] and descriptor["namespace"] == "parquet", descriptor
        logo = descriptor["logo"]
        verify_logo(address, logo, installed=True)
        badges = {row["role"]: row for row in request("/api/capabilities") if row["id"] == "PARQUET"}
        assert set(badges) == {"SOURCE", "SINK"}, badges
        guidance = badges["SOURCE"]["fileSnapshotUi"]["hints"]
        assert guidance["labels"]["sourceRequirements"]["zh"].startswith("从挂载目录"), guidance
        assert guidance["labels"]["targetMapping"]["en"] == "Filename prefix", guidance
        assert guidance["mappingError"] == "PARQUET_TARGET_PREFIX_REQUIRED", guidance
        verify_legacy_logo(address)
        for row in badges.values():
            assert all(row[key] == "VERIFIED" for key in ("status", "connectionSetup", "sqlWorkspace",
                                                          "taskJournal", "journalConnection")), row
        connection = save(request, "parquet-native", "PARQUET", "parquet://local/export", ("SOURCE", "SINK", "SQL"))
        root = "/api/v1/connections/parquet-native"
        scope = {"revision": connection["revision"], "role": "SINK"}
        catalog = request(root + "/catalog?" + urlencode(scope | {"catalog": "parquet"}))
        assert set(files) <= {item["name"] for item in catalog["items"]}, catalog
        options = scope | {"limit": 10}
        for file in files:
            data = request(root + "/sql", options | {"sql": f"SELECT item, amount, shipping FROM {file} ORDER BY id"})
            result, = data["results"]
            assert result["columns"] == ["item", "amount", "shipping"], result
            assert result["rows"] == [
                ["验收", "1234567890123456789012345678901234.5678", "2026-12-03"], ["第二笔", None, None]
            ], result
        request(root + "/sql", options | {"sql": "SELECT * FROM read_parquet('not_in_connection.parquet')"}, expected=400)
        pg = save(request, "parquet-destination", "POSTGRESQL", endpoint + "destination", ("SINK",), PASSWORD)
        documents = sorted((output / "parquet/export").glob("*__docs.parquet"))[0].stem
        task = managed["config"]("parquet-saved-import", "LOCAL", {"type": "PARQUET", "jdbc": {}},
                                 "parquet", [documents], {"product": "POSTGRESQL", "mappings": {"parquet": "parquet_saved"}})
        complete = managed_run(request, task, connection, pg, None)
        assert complete["phase"] == "SNAPSHOT_DONE" and complete["rows"] == 3, complete
        task_path = "/api/tasks/parquet-saved-import"
        saved = request(task_path + "/configuration")
        config = saved["config"]
        assert config["source"]["type"] == "PARQUET" and "connectorKind" not in config["source"], config
        version_file = output / "controller/config-versions/parquet-saved-import" / (saved["configurationVersion"] + ".yml")
        version_hash = digest(version_file)

    if core_without_provider:
        with controller(java, core_without_provider, configuration, env, "without-provider", output, token, address) as request:
            verify_logo(address, logo, installed=False)
            verify_legacy_logo(address)
            product = next(row for row in request("/api/connection-products") if row["id"] == "PARQUET")
            assert product["providerProblem"] == MISSING and product["connectionExplorer"] == "UNAVAILABLE", product
            assert all(role["status"] == "PLANNED" for role in product["roles"]), product
            assert request("/api/connections/parquet-native")["revision"] == connection["revision"]
            blocked = request(task_path)
            assert blocked["workerState"] == "START_BLOCKED" and blocked["problem"] == MISSING, blocked
            denied = request(task_path + "/actions", {"action": "START", "expectedRevision": blocked["revision"]}, expected=409)
            assert MISSING in json.dumps(denied), denied
        with controller(*arguments, "restored-provider", output, token, address) as request:
            restored = request(task_path + "/configuration")
            assert restored["configurationVersion"] == saved["configurationVersion"] and digest(version_file) == version_hash
            assert all(restored["config"][field] == config[field] for field in ("connectionBindings", "databases", "sourceTables"))
            assert request("/api/connections/parquet-native")["revision"] == connection["revision"]
            verify_logo(address, logo, installed=True)
    return complete


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--provider", type=Path)
    parser.add_argument("--support-provider", action="append", type=Path, default=[],
                        help="Additional provider JAR for the candidate, for example PostgreSQL")
    parser.add_argument("--duckdb", type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    java, artifact, output = (path.resolve() for path in (args.java, args.artifact, args.output))
    if bool(args.provider) != bool(args.duckdb):
        parser.error("--provider and --duckdb are required together for external assembly")
    provider_jars = [args.provider.resolve(), args.duckdb.resolve()] if args.provider else []
    artifacts = [artifact, *provider_jars, *(path.resolve(strict=True) for path in args.support_provider)]
    hashes = {str(path): digest(path) for path in artifacts}
    if args.previous:
        hashes[str(args.previous.resolve())] = digest(args.previous.resolve())
    artifact_hash = hashes[str(artifact)]
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    classes = output / "classes"
    classes.mkdir()
    java_tmp = output / "tmp"
    java_tmp.mkdir()
    env = os.environ | {"RIVOMESH_PARQUET_ROOT": str(output / "parquet")}
    name = "rivomesh-parquet-" + secrets.token_hex(5)
    try:
        command("docker", "run", "-d", "--name", name, "-p", "127.0.0.1::5432", "-e",
                f"POSTGRES_PASSWORD={PASSWORD}", POSTGRES_IMAGE, "-c", "wal_level=logical")
        wait_for("PostgreSQL readiness", lambda: command("docker", "exec", name, "pg_isready",
                 "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0)
        databases = ["source", "destination", "journal"]
        for database in databases:
            command("docker", "exec", name, "createdb", "-U", "postgres", database)
        product_path = os.pathsep.join(map(str, artifacts))
        command(java.with_name("javac"), "--release", "21", "-cp", product_path, "-d", classes,
                ROOT / "tests/parquet/ParquetSnapshotNative.java")
        classpath = os.pathsep.join((str(classes), product_path))
        endpoint = f"jdbc:postgresql://127.0.0.1:{port(name, 5432)}/"

        def run_fixture(using, mode):
            result = subprocess.run([java, f"-Djava.io.tmpdir={java_tmp}", "-cp", using,
                                     "io.github.rivomesh.ParquetSnapshotNative",
                                     *(endpoint + database for database in databases), mode],
                                    env=env, capture_output=True, text=True, timeout=300)
            (output / f"pipeline-{mode}.log").write_text(result.stdout + result.stderr)
            result.check_returncode()
            return result.stdout

        run = run_fixture(classpath, "relational")
        files = [line.split()[1] for line in run.splitlines() if line.startswith("PARQUET_RELATIONAL_READBACK ")]
        assert len(files) == 2
        # A 31-character prefix and table name produce a 64-character file stem.
        maximum_name = "p" * 31 + "__" + "t" * 31
        exports = output / "parquet/export"
        (exports / (maximum_name + ".parquet")).hardlink_to(exports / (files[0] + ".parquet"))
        complete = verify_workspace(java, classpath, output, env, [*files, maximum_name], endpoint,
                                    str(artifact) if args.provider else None)
        identities = []
        if args.previous:
            before = run_fixture(os.pathsep.join((str(classes), str(args.previous.resolve()))), "upgrade-seed")
            after = run_fixture(classpath, "upgrade-resume")
            identities = [entry for entry in before.splitlines() if entry.startswith("PARQUET_UPGRADE_IDENTITY ")]
            assert len(identities) == 2 and identities == [
                entry for entry in after.splitlines() if entry.startswith("PARQUET_UPGRADE_IDENTITY ")
            ], (before, after)
        assert all(digest(Path(path)) == checksum for path, checksum in hashes.items())
        (output / "manifest.json").write_text(json.dumps({"status": "PASS", "artifactSha256": artifact_hash,
            "providerSha256": hashes.get(str(args.provider.resolve())) if args.provider else None,
            "previousSha256": hashes.get(str(args.previous.resolve())) if args.previous else None,
            "postgresImage": POSTGRES_IMAGE, "journals": ["LOCAL", "POSTGRESQL"], "workspace": True,
            "worker": complete, "missingProvider": MISSING if args.provider else None,
            "upgradeIdentities": identities}, indent=2) + "\n")
        print("PARQUET_RELATIONAL_SNAPSHOT_ACCEPTED artifact=" + artifact_hash)
    finally:
        command("docker", "stop", name, check=False)
        command("docker", "container", "rm", "-v", name, check=False)


if __name__ == "__main__":
    main()
