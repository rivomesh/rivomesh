#!/usr/bin/env python3
"""Verify an independently packaged native database source against one frozen runtime JAR."""

import argparse
from contextlib import ExitStack
import copy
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
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[1]
COMMON = runpy.run_path(str(ROOT / "tests/csv-native.py"))
command, controller, digest, managed_run, native_pg, port, verify_logo, wait_for = (
    COMMON[name] for name in ("command", "controller", "digest", "managed_run", "native_pg", "port",
                              "verify_logo", "wait_for"))
PRODUCT = "RIVOMESH_DATABASE_FIXTURE"
KIND = "DATABASE_SOURCE"
ENTRY = "io.github.rivomesh.fixture.database.ExternalDatabaseSource"
MISSING = "DATABASE_SOURCE_PROVIDER_NOT_INSTALLED"
LOGO = "META-INF/rivomesh/source-fixture/logo.png"
REDIS_LOGO = ROOT / "connectors/products/nosql/redis/src/main/resources/META-INF/rivomesh/redis/logo.png"


def build_module(classes, output, label, entry, include_logo, workspace=True):
    jar = output / (label + ".jar")
    with ZipFile(jar, "w", compression=ZIP_DEFLATED) as archive:
        for file in sorted(classes.rglob("*.class")):
            archive.write(file, file.relative_to(classes).as_posix())
        services = ["DatabaseSourceProvider"]
        if workspace:
            services.append("DataWorkspaceProvider")
        for contract in services:
            archive.writestr("META-INF/services/io.github.rivomesh.api." + contract, entry + "\n")
        if include_logo:
            archive.write(REDIS_LOGO, LOGO)
    return jar


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--dependency", type=Path, action="append", default=[],
                        help="Product or transport dependency; repeat for a runtime with external products")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without Python optimization so fixture assertions remain active")

    java = args.java.resolve(strict=True)
    core = args.core.resolve(strict=True)
    output = args.output.resolve()
    os.umask(0o077)
    output.mkdir(parents=True)
    base = os.pathsep.join(str(file.resolve(strict=True)) for file in (core, *args.dependency))
    core_hash = digest(core)
    classes = output / "classes"
    command(str(java.with_name("javac")), "--release", "21", "-cp", base, "-d", str(classes),
            str(ROOT / "tests/database-source/ExternalDatabaseSource.java"))
    provider = build_module(classes, output, "native-source", ENTRY, include_logo=True)
    replacement = build_module(classes, output, "native-source-no-logo", ENTRY + "$Replacement", include_logo=False)
    cli_only = build_module(classes, output, "native-source-cli-only", ENTRY, include_logo=False, workspace=False)
    installed = base + os.pathsep + str(provider)
    restored = base + os.pathsep + str(replacement)
    recovery_classes = output / "recovery-classes"
    command(str(java.with_name("javac")), "--release", "21", "-cp", base, "-d", str(recovery_classes),
            str(ROOT / "tests/database-source/ExternalDatabaseSourceCut.java"))

    secret, token, suffix = secrets.token_hex(24), secrets.token_hex(24), secrets.token_hex(5)
    pg, redis = f"rivo-native-source-pg-{suffix}", f"rivo-native-source-redis-{suffix}"
    env = os.environ | {"POSTGRES_PASSWORD": secret, "REDISCLI_AUTH": secret}
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    configuration = output / "controller.json"
    configuration.write_text(json.dumps({"bind": "127.0.0.1", "port": address, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(output / "state"),
        "tasksDirectory": str(output / "tasks")}))
    cli_file = output / "cli.json"

    def docker(*args, check=True):
        return subprocess.run(("docker", *args), env=env, capture_output=True, text=True, check=check, timeout=60)

    def postgres(sql):
        return native_pg(pg, "postgres", sql)

    def redis_command(*args, check=True):
        return docker("exec", "-e", "REDISCLI_AUTH", redis, "redis-cli", "--raw", "-n", "4", *args,
                      check=check).stdout.strip()

    def cli(packages, spec, action="check"):
        cli_file.write_text(json.dumps(spec))
        try:
            return subprocess.run([str(java), "-Xmx256m", "-cp", packages, "io.github.rivomesh.Main", action,
                                   str(cli_file)], cwd=ROOT, capture_output=True, text=True, timeout=60)
        finally:
            cli_file.unlink()

    proof_file = output / "source-cut.json"

    def check_worker_cut(packages, spec, action):
        cli_file.write_text(json.dumps(spec))
        try:
            command(java, "-Xmx256m", "-cp", packages + os.pathsep + str(recovery_classes),
                    "io.github.rivomesh.ExternalDatabaseSourceCut", action, cli_file, proof_file, timeout=90)
        finally:
            cli_file.unlink()

    def serve(label, packages):
        return controller(str(java), packages, str(configuration), env, label, output, token, address)

    def save(request, identifier, product, endpoint, username, role):
        return request("/api/connections", {"id": identifier, "name": identifier, "product": product,
            "endpoint": endpoint, "username": username, "credential": secret, "roles": {role: {}}}, expected=201)

    with ExitStack() as resources:
        docker("run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432",
               "-e", "POSTGRES_PASSWORD", "postgres:17.12")
        resources.callback(docker, "rm", "-fv", pg, check=False)
        docker("run", "-d", "--pull=never", "--name", redis, "-p", "127.0.0.1::6379",
               "-e", "REDISCLI_AUTH", "redis:7.4.2-alpine", "sh", "-ec",
               'exec redis-server --requirepass "$REDISCLI_AUTH"')
        resources.callback(docker, "rm", "-fv", redis, check=False)
        wait_for("Redis readiness", lambda: redis_command("PING", check=False) == "PONG")
        wait_for("PostgreSQL readiness", lambda: docker("exec", pg, "pg_isready", "-h", "127.0.0.1",
                 "-U", "postgres", check=False).returncode == 0)
        assert redis_command("SET", "one", "first") == "OK"
        source_url = f"redis://127.0.0.1:{port(redis, 6379)}/4"
        target_url = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}/postgres"
        config = {"formatVersion": 1, "pipelineId": "native-source", "nodeId": "native-fixture",
                  "source": {"clusterId": "native-source", "topology": "SINGLE", "type": PRODUCT, "jdbc": {}},
                  "databases": ["redis"], "sourceTables": {"redis": ["redis_strings"]},
                  "targets": [{"id": "target-1", "product": "POSTGRESQL", "syncMode": "SNAPSHOT_ONLY",
                               "metadataSchema": "native_source_meta", "mappings": {"redis": "native_source_data"}}],
                  "journal": {"mode": "LOCAL"}}
        resolved = copy.deepcopy(config)
        resolved["source"].update(connectorKind=KIND, jdbc={"url": source_url}, username="default", password=secret)
        resolved["targets"][0].update(url=target_url, username="postgres", password=secret)
        resolved["journal"]["path"] = str(output / "cli-journal")
        missing = cli(base, resolved)
        assert missing.returncode != 0 and MISSING in missing.stderr + missing.stdout, missing.stderr
        preflight = cli(base + os.pathsep + str(cli_only), resolved)
        assert preflight.returncode == 0, preflight.stderr
        assert postgres("SELECT to_regnamespace('native_source_data') IS NULL") == "t"

        with serve("uninstalled", base) as request:
            assert PRODUCT not in {row["id"] for row in request("/api/connection-products")}

        with serve("installed", installed) as request:
            capability, = [row for row in request("/api/capabilities") if row["id"] == PRODUCT]
            assert capability["role"] == "SOURCE" and capability["status"] == "VERIFIED", capability
            logo_url = capability["logo"]
            assert logo_url.startswith("/connector-logo/" + PRODUCT + "/"), logo_url
            verify_logo(address, logo_url, True)
            with urlopen(f"http://127.0.0.1:{address}" + logo_url, timeout=10) as response:
                assert hashlib.sha256(response.read()).hexdigest() == digest(REDIS_LOGO)

            connection = save(request, "native-source", PRODUCT, source_url, "default", "SOURCE")
            target = save(request, "native-target", "POSTGRESQL", target_url, "postgres", "SINK")
            login = request("/api/connections/native-source/test", {"role": "SOURCE",
                            "expectedRevision": connection["revision"]})
            assert "CONNECTION_REACHABLE" in json.dumps(login), login
            catalog_path = "/api/v1/connections/native-source/catalog?"
            selection = {"revision": connection["revision"], "role": "SOURCE"}
            namespaces = request(catalog_path + urlencode(selection))["items"]
            tables = request(catalog_path + urlencode(selection | {"catalog": "redis"}))["items"]
            assert [row["name"] for row in namespaces] == ["redis"], namespaces
            assert [row["name"] for row in tables] == ["redis_strings"], tables
            workspace = request("/api/v1/connections/native-source/sql", {"role": "SOURCE",
                "revision": connection["revision"], "limit": 10, "sql": '{"operation":"get","key":"one"}'})
            assert workspace["results"][0]["rows"] == [["one", "first"]], workspace
            assert managed_run(request, config, connection, target, None)["rows"] == 1
            source = request("/api/tasks/native-source/configuration")["config"]["source"]
            assert source["type"] == PRODUCT and source["connectorKind"] == KIND, source
            task = request("/api/tasks/native-source")
            structure = request("/api/tasks/native-source/structure", {"expectedRevision": task["revision"],
                                "selection": {"namespace": "redis", "table": "redis_strings"}})["table"]
            assert [column["name"] for column in structure["columns"]] == [
                "redis_key", "redis_value", "expires_at_ms"], structure

        def receipt():
            result = postgres("""SELECT json_build_array(snapshot_id, snapshot_state, next_part, row_count)
                FROM native_source_meta.rm_sink_table
                WHERE pipeline_id = 'native-source' AND subscription_id = 'target-1'""")
            return json.loads(result)

        def rows():
            return postgres("""SELECT convert_from(redis_key, 'UTF8') || ':' || convert_from(redis_value, 'UTF8')
                FROM native_source_data.redis_strings ORDER BY redis_key""")

        original = receipt()
        assert original[0] and original[1:] == ["COMPLETE", 1, 1], original
        assert rows() == "one:first"

        with serve("removed", base) as request:
            task = request("/api/tasks/native-source")
            assert task["workerState"] == "START_BLOCKED" and task["problem"] == MISSING, task
            failure = request("/api/tasks/native-source/actions",
                              {"action": "START", "expectedRevision": task["revision"]}, expected=409)
            assert failure["code"] == MISSING, failure
            verify_logo(address, logo_url, False)
            assert rows() == "one:first" and receipt() == original

        interrupted = copy.deepcopy(resolved)
        interrupted["pipelineId"] = "native-source-cut"
        interrupted["source"]["clusterId"] = "native-source-cut"
        interrupted["targets"][0].update(metadataSchema="native_cut_meta", mappings={"redis": "native_cut_data"})
        interrupted["journal"]["path"] = str(output / "worker-cut-journal")
        check_worker_cut(installed, interrupted, "interrupt")
        assert redis_command("SET", "two", "not-in-old-snapshot") == "OK"
        continuation = cli(restored, interrupted, action="run")
        assert continuation.returncode == 0, continuation.stdout + continuation.stderr
        check_worker_cut(restored, interrupted, "verify")
        cut_id = json.loads(proof_file.read_text())["snapshotId"]
        assert postgres("SELECT snapshot_id FROM native_cut_meta.rm_sink_table") == cut_id
        assert postgres("SELECT convert_from(redis_key, 'UTF8') FROM native_cut_data.redis_strings") == "one"
        with serve("replacement-without-logo", restored) as request:
            capability, = [row for row in request("/api/capabilities") if row["id"] == PRODUCT]
            assert capability["role"] == "SOURCE" and not capability.get("logo"), capability
            verify_logo(address, logo_url, False)
            wait_for("Completed native source resumed", lambda: (request("/api/tasks/native-source").get("status") or {})
                     .get("phase") == "SNAPSHOT_DONE")
            assert rows() == "one:first" and receipt() == original

    assert digest(core) == core_hash
    (output / "evidence.json").write_text(json.dumps({"coreSha256": core_hash, "product": PRODUCT,
        "externalPlugin": digest(provider), "replacementWithoutLogo": digest(replacement),
        "rows": 1, "receiptPreserved": True, "moduleMissing": MISSING,
        "checks": ["CLI", "savedConnection", "sourceCatalog", "workspace", "packagedSameOriginLogo", "projectedTableStructure", "workerSnapshot",
                   "workerRestartFromDurableCut", "noLogo"]}, indent=2) + "\n")
    print("EXTERNAL_DATABASE_SOURCE_ACCEPTED")


if __name__ == "__main__":
    main()
