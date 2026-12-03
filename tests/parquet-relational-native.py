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
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (helpers[name] for name in ("command", "wait_for", "stop", "port"))
POSTGRES_IMAGE = "postgres:17.12"


def digest(artifact):
    with artifact.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def verify_workspace(java, classpath, output, env, files):
    token = secrets.token_hex(32)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    (output / "tasks").mkdir()
    configuration = output / "platform.json"
    configuration.write_text(json.dumps({"bind": "127.0.0.1", "port": address,
        "authToken": "${RM_PARQUET_WORKSPACE_TOKEN}", "autoStart": False,
        "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller")}))

    def request(path, body=None, authenticated=True):
        headers = {"Authorization": "Bearer " + token} if authenticated else {}
        if body is not None:
            headers.update({"Content-Type": "application/json", "X-Request-ID": "parquet_" + secrets.token_hex(8)})
        req = Request(f"http://127.0.0.1:{address}" + path, headers=headers,
                      data=None if body is None else json.dumps(body).encode())
        try:
            response = urlopen(req, timeout=10)
        except HTTPError as failure:
            response = failure
        with response:
            return response.status, json.load(response)

    with (output / "workspace.log").open("w") as log:
        controller = subprocess.Popen([java, "-Xmx256m", "-cp", classpath, "io.github.rivomesh.Main", "serve", configuration],
                                      env=env | {"RM_PARQUET_WORKSPACE_TOKEN": token}, stdout=log, stderr=log)
        try:
            wait_for("Controller workspace startup", lambda: request("/readyz", authenticated=False)[0] == 200)
            status, connection = request("/api/connections", {"id": "parquet-native", "name": "Parquet native",
                "product": "PARQUET", "endpoint": "parquet://local/export", "roles": {"SINK": {}}})
            assert status == 201, (status, connection)
            path = "/api/v1/connections/parquet-native/sql"
            options = {"revision": connection["revision"], "role": "SINK", "limit": 10}
            for file in files:
                status, data = request(path, options | {
                    "sql": f"SELECT item, amount, shipping FROM {file} ORDER BY id"})
                assert status == 200, (status, data)
                result, = data["results"]
                assert result["columns"] == ["item", "amount", "shipping"], result
                assert result["rows"] == [
                    ["验收", "1234567890123456789012345678901234.5678", "2026-12-03"], ["第二笔", None, None]
                ], result
            status, _ = request(path, options | {"sql": "SELECT * FROM read_parquet('not_in_connection.parquet')"})
            assert status == 400, status
        finally:
            stop(controller)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, artifact, output = (path.resolve() for path in (args.java, args.artifact, args.output))
    artifact_hash = digest(artifact)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    classes = output / "classes"
    classes.mkdir()
    java_tmp = output / "tmp"
    java_tmp.mkdir()
    env = os.environ | {"RIVOMESH_PARQUET_ROOT": str(output / "parquet")}
    name = "rivomesh-parquet-" + secrets.token_hex(5)
    try:
        command("docker", "run", "-d", "--name", name, "-p", "127.0.0.1::5432", "-e",
                "POSTGRES_PASSWORD=rivoOpenSearchFixture", POSTGRES_IMAGE, "-c", "wal_level=logical")
        wait_for("PostgreSQL readiness", lambda: command("docker", "exec", name, "pg_isready",
                 "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0)
        databases = ["source", "destination", "journal"]
        for database in databases:
            command("docker", "exec", name, "createdb", "-U", "postgres", database)
        command(java.with_name("javac"), "--release", "21", "-cp", artifact, "-d", classes,
                ROOT / "tests/parquet/ParquetSnapshotNative.java")
        classpath = os.pathsep.join(map(str, (classes, artifact)))
        endpoint = f"jdbc:postgresql://127.0.0.1:{port(name, 5432)}/"
        run = subprocess.run([java, f"-Djava.io.tmpdir={java_tmp}", "-cp", classpath,
                             "io.github.rivomesh.ParquetSnapshotNative",
                             *(endpoint + database for database in databases), "relational"],
                             env=env, capture_output=True, text=True, timeout=180)
        (output / "pipeline.log").write_text(run.stdout + run.stderr)
        run.check_returncode()
        files = [line.split()[1] for line in run.stdout.splitlines() if line.startswith("PARQUET_RELATIONAL_READBACK ")]
        assert len(files) == 2
        # A 31-character prefix and table name produce a 64-character file stem.
        maximum_name = "p" * 31 + "__" + "t" * 31
        exports = output / "parquet/export"
        (exports / (maximum_name + ".parquet")).hardlink_to(exports / (files[0] + ".parquet"))
        verify_workspace(java, classpath, output, env, [*files, maximum_name])
        assert digest(artifact) == artifact_hash
        (output / "manifest.json").write_text(json.dumps({"status": "PASS", "artifactSha256": artifact_hash,
            "postgresImage": POSTGRES_IMAGE, "journals": ["LOCAL", "POSTGRESQL"], "workspace": True}, indent=2) + "\n")
        print("PARQUET_RELATIONAL_SNAPSHOT_ACCEPTED artifact=" + artifact_hash)
    finally:
        command("docker", "stop", name, check=False)
        command("docker", "container", "rm", "-v", name, check=False)


if __name__ == "__main__":
    main()
