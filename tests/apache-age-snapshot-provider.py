#!/usr/bin/env python3
"""Exercise native Apache AGE graph snapshots and PostgreSQL destinations on disposable databases."""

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

ROOT = Path(__file__).resolve().parents[1]
HELPERS = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
wait_for, port = (HELPERS[name] for name in ("wait_for", "port"))
CONSOLE = runpy.run_path(str(ROOT / "tests/csv-native.py"))
controller, save = (CONSOLE[name] for name in ("controller", "save"))


def verify_workspace(java, classpath, endpoint, password, output, env, label):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    tasks = output / (label + "-tasks")
    tasks.mkdir()
    platform = output / (label + ".json")
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": address, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "tasksDirectory": str(tasks),
        "dataDirectory": str(output / (label + "-controller")), "sessions": {"secureCookie": False}}))
    with controller(java, classpath, platform, env, label, output, secrets.token_hex(32), address) as request:
        connection = save(request, "age-native", "APACHE_AGE", endpoint, ("SOURCE", "SINK"), password)
        pin = {"revision": connection["revision"], "role": "SOURCE"}
        root = "/api/v1/connections/age-native"
        catalogs = request(root + "/catalog?" + urlencode(pin))
        assert "workspace_probe" in {item["name"] for item in catalogs["items"]}, catalogs
        tables = request(root + "/catalog?" + urlencode(pin | {"catalog": "workspace_probe"}))
        assert [item["name"] for item in tables["items"]] == ["graph_entities"], tables
        query = ("SELECT found::text AS name FROM cypher('workspace_probe', "
                 "$$ MATCH (a:Person) RETURN a.name $$) AS (found agtype)")
        result, = request(root + "/sql", pin | {"sql": query, "limit": 2})["results"]
        assert result["columns"] == ["name"] and result["rows"] == [["王"]], result
        assert password not in json.dumps(connection)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--provider", type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--dependency", action="append", type=Path, default=[],
                        help="additional JARs on the candidate classpath")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, artifact, output = (item.resolve() for item in (args.java, args.artifact, args.output))
    provider = args.provider.resolve() if args.provider else None
    dependencies = [path.resolve(strict=True) for path in args.dependency]
    output.mkdir(parents=True, exist_ok=False)
    temporary = output / "tmp"
    temporary.mkdir()

    suffix = secrets.token_hex(4)
    age, pg = "rivo-age-spi-native-" + suffix, "rivo-age-spi-pg-" + suffix
    password = secrets.token_hex(24)
    env = {**os.environ, "POSTGRES_PASSWORD": password, "RIVOMESH_AGE_FIXTURE_PASSWORD": password}
    containers = []

    def docker(*argv, check=True):
        result = subprocess.run(["docker", *argv], env=env, capture_output=True, text=True, timeout=75)
        if check and result.returncode:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
        return result

    def pg_sql(container, sql):
        return docker("exec", container, "psql", "-U", "postgres", "-d", "postgres", "-At",
                      "-v", "ON_ERROR_STOP=1", "-c", sql).stdout.strip()

    def run_fixture(core, plugin, label, options=()):
        files = [str(path) for path in (core, plugin, *(dependencies if core == artifact else [])) if path is not None]
        classpath = os.pathsep.join(files)
        classes = output / (label + "-classes")
        classes.mkdir()
        source = ROOT / "tests/apache-age/ApacheAgeSnapshotNative.java"
        compile_result = subprocess.run([str(java.with_name("javac")), "--release", "21", "-cp", classpath, "-d", str(classes),
                                         str(source)], capture_output=True, text=True, timeout=90)
        assert compile_result.returncode == 0, compile_result.stderr
        log_file = output / (label + ".log")
        with log_file.open("w") as log:
            result = subprocess.run([str(java), "-Xmx384m", f"-Djava.io.tmpdir={temporary}", "-Dh2.bindAddress=127.0.0.1",
                                     "-cp", os.pathsep.join([str(classes), classpath]), "io.github.rivomesh.ApacheAgeSnapshotNative",
                                     age_url, pg_source, pg_target, journal, *options], env=env, stdout=log,
                                    stderr=subprocess.STDOUT, timeout=180)
        assert result.returncode == 0, log_file.read_text().replace(password, "[redacted]")
        return log_file.read_text()

    try:
        docker("run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
               "postgres:17.12", "-c", "wal_level=logical")
        containers.append(pg)
        docker("run", "-d", "--pull=never", "--name", age, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
               "apache/age:release_PG16_1.6.0")
        containers.append(age)
        for container in (pg, age):
            wait_for(container + " readiness", lambda: docker("exec", container, "pg_isready", "-U", "postgres",
                     "-h", "127.0.0.1", check=False).returncode == 0, seconds=75)
        pg_sql(age, "CREATE EXTENSION IF NOT EXISTS age")
        pg_sql(age, "LOAD 'age'; SELECT ag_catalog.create_graph('workspace_probe'); "
               "SELECT * FROM ag_catalog.cypher('workspace_probe', "
               "$$ CREATE (:Person {name:'王'}) $$) AS (none ag_catalog.agtype)")
        pg_sql(pg, "CREATE DATABASE source")
        pg_sql(pg, "CREATE DATABASE journal_store")
        engine = pg_sql(age, "SELECT extversion||'/'||current_setting('server_version') FROM pg_extension WHERE extname='age'")
        assert engine.startswith("1.6.0/16."), engine
        pg_version = pg_sql(pg, "SHOW server_version")
        assert pg_version.startswith("17.12"), pg_version
        pg_endpoint = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}"
        age_url = f"jdbc:postgresql://127.0.0.1:{port(age, 5432)}/postgres"
        pg_source, pg_target, journal = (pg_endpoint + "/" + database for database in ("source", "postgres", "journal_store"))
        completion = "AGE_NATIVE_VERTEX_EDGE_BOTH_DIRECTIONS_AND_JOURNAL_RECOVERY_VERIFIED"
        if args.previous:
            verify_workspace(java, str(args.previous.resolve()), age_url, password, output, env, "previous-workspace")
            assert completion in run_fixture(args.previous.resolve(), None, "previous")
            print("AGE_NATIVE_PREVIOUS_BIDIRECTIONAL_SNAPSHOTS_ACCEPTED", flush=True)
            cross = output / "cross-artifact"
            cross.mkdir()
            assert "AGE_PREVIOUS_WORKERS_LEFT_RETAINED_SOURCE_CUT_AND_NATIVE_GRAPH_RECEIPTS" in run_fixture(
                args.previous.resolve(), None, "previous-retain", ("retain", str(cross)))
            accepted = "AGE_CROSS_ARTIFACT_RETAINED_SOURCE_AND_TARGET_RECEIPTS_VERIFIED"
            assert accepted in run_fixture(artifact, provider, "cross-artifact-resume", ("resume", str(cross)))
            print(accepted, flush=True)
        classpath = os.pathsep.join(str(path) for path in (artifact, provider, *dependencies) if path is not None)
        verify_workspace(java, classpath, age_url, password, output, env, "native-workspace")
        print("AGE_NATIVE_SQL_AND_GRAPH_CATALOG_VERIFIED", flush=True)
        assert completion in run_fixture(artifact, provider, "native")
        print(completion, flush=True)
        manifest = {"status": "PASS", "artifactSha256": hashlib.file_digest(artifact.open("rb"), "sha256").hexdigest(),
                    "age": engine, "postgres": pg_version, "journalModes": ["LOCAL", "EXTERNAL"],
                    "liveCatalogAndSqlWorkspace": True}
        if args.previous:
            manifest["crossArtifactSourceAndTargetReceipts"] = True
            manifest["previousSha256"] = hashlib.file_digest(args.previous.open("rb"), "sha256").hexdigest()
        if provider:
            manifest["providerSha256"] = hashlib.file_digest(provider.open("rb"), "sha256").hexdigest()
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    finally:
        for name in reversed(containers):
            docker("rm", "-f", "-v", name, check=False)


if __name__ == "__main__":
    main()
