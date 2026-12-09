#!/usr/bin/env python3
"""Verify an independently built catalog source and target on the same runtime JAR."""

import argparse
import json
import os
from contextlib import ExitStack
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[1]
COMMON = runpy.run_path(str(ROOT / "tests/csv-native.py"))
command, controller, digest, lock, managed_run, port, wait_for = (
    COMMON[key] for key in ("command", "controller", "digest", "lock", "managed_run", "port", "wait_for"))
PRODUCT = "RIVOMESH_EXTERNAL_CATALOG"
LOGO = "META-INF/rivomesh/starrocks/logo.png"


def module(java, classpath, output, name):
    starrocks = ROOT / "connectors/products/analytical/starrocks/src/main"
    template = starrocks / "java/io/github/rivomesh/cdc/StarRocksSnapshotProvider.java"
    source = template.read_text()
    for old, new in (
        ("public final class StarRocksSnapshotProvider", f"public final class {name}"),
        ('return "STARROCKS";', f'return "{PRODUCT}";'),
        ('"LOCAL_STARROCKS"', '"LOCAL_EXTERNAL_CATALOG"'),
    ):
        assert source.count(old) == 1, old
        source = source.replace(old, new)
    path = output / f"{name}.java"
    path.write_text(source)
    classes = output / (name + "-classes")
    classes.mkdir()
    command(str(java.with_name("javac")), "--release", "21", "-cp", classpath, "-d", str(classes), str(path))
    jar = output / f"{name}.jar"
    with ZipFile(jar, "w", compression=ZIP_DEFLATED) as archive:
        for file in sorted(classes.rglob("*.class")):
            archive.write(file, file.relative_to(classes).as_posix())
        for contract in ("CatalogSnapshotProvider", "JdbcWorkspaceProvider"):
            archive.writestr("META-INF/services/io.github.rivomesh.api." + contract, f"io.github.rivomesh.cdc.{name}\n")
        archive.write(starrocks / "resources" / LOGO, LOGO)
    return jar


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--postgresql", type=Path, required=True, help="PostgreSQL product JAR")
    parser.add_argument("--starrocks", type=Path, required=True, help="StarRocks product JAR")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without Python optimization so fixture assertions remain active")
    java, core, postgres, starrocks, output = (
        args.java.resolve(strict=True), args.core.resolve(strict=True), args.postgresql.resolve(strict=True),
        args.starrocks.resolve(strict=True), args.output.resolve())
    os.umask(0o077)
    output.mkdir(parents=True)
    classpath = os.pathsep.join(map(str, (core, postgres, starrocks)))
    core_digest = digest(core)
    alias_module = module(java, classpath, output, "ExternalCatalogFixture")
    replacement_module = module(java, classpath, output, "ExternalCatalogReplacement")
    assert digest(alias_module) != digest(replacement_module)
    external = os.pathsep.join((classpath, str(alias_module)))
    replacement = os.pathsep.join((classpath, str(replacement_module)))
    token = secrets.token_hex(24)
    password = secrets.token_hex(24)
    suffix = secrets.token_hex(4)
    star, pg = f"rm-external-catalog-{suffix}", f"rm-external-catalog-pg-{suffix}"
    checks = []
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    platform = output / "controller.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": address, "autoStart": False,
                                     "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(output / "state"),
                                     "tasksDirectory": str(output / "tasks")}))
    platform.chmod(0o600)

    def pg_sql(sql, check=True):
        return command("docker", "exec", pg, "psql", "-U", "postgres", "-d", "postgres", "-At",
                       "-v", "ON_ERROR_STOP=1", "-c", sql, check=check).stdout.strip()

    def star_sql(sql):
        result = subprocess.run(("docker", "exec", "-i", star, "mysql", "--protocol=TCP", "-h127.0.0.1",
                                 "-P9030", "-uroot", "--batch", "-N"),
                                input=sql, text=True, capture_output=True, timeout=60)
        if result.returncode:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
        return result.stdout.strip()

    def star_ready():
        result = command("docker", "exec", star, "mysql", "--protocol=TCP", "-h127.0.0.1", "-P9030", "-uroot",
                         "--batch", "-e", "SHOW BACKENDS", check=False)
        if result.returncode:
            return False
        rows = result.stdout.splitlines()
        return len(rows) > 1 and any(row.split("\t")[rows[0].split("\t").index("Alive")] == "true"
                                    for row in rows[1:])

    def saved(request, id_, product_id, endpoint, user, roles):
        return request("/api/connections", {"id": id_, "name": id_, "product": product_id, "endpoint": endpoint,
                                            "username": user, "credential": password, "roles": {role: {} for role in roles}},
                       expected=201)

    def config(task, source, namespace, table, target, metadata, mapped):
        return {"formatVersion": 1, "pipelineId": task, "nodeId": "catalog-fixture",
                "source": {"clusterId": task, "topology": "SINGLE", **source},
                "databases": [namespace], "sourceTables": {namespace: [table]},
                "targets": [{"id": "target-1", "product": target, "syncMode": "SNAPSHOT_ONLY",
                             "metadataSchema": metadata, "mappings": {namespace: mapped}}],
                "journal": {"mode": "LOCAL"}}


    def remove_starrocks():
        console = command("docker", "logs", "--tail", "100", star, check=False)
        frontend = command("docker", "exec", star, "tail", "-100", "/data/deploy/starrocks/fe/log/fe.out", check=False)
        (output / "starrocks.log").write_text(console.stdout + console.stderr + frontend.stdout + frontend.stderr)
        command("docker", "rm", "-fv", star, check=False)

    with ExitStack() as resources:
        # StarRocks requires 5 GiB of free metadata capacity even for a few fixture rows.
        command("docker", "run", "-d", "--pull=never", "--name", star, "-p", "127.0.0.1::9030",
                "--memory", "6g", "--tmpfs", "/data/deploy/starrocks/fe/meta:size=6g",
                "--tmpfs", "/data/deploy/starrocks/be/storage:size=6g", "starrocks/allin1-ubuntu:3.5.8")
        resources.callback(remove_starrocks)
        subprocess.run(("docker", "run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432",
                        "-e", "POSTGRES_PASSWORD", "postgres:17.12", "-c", "wal_level=logical"),
                       env=os.environ | {"POSTGRES_PASSWORD": password}, capture_output=True, check=True, timeout=60)
        resources.callback(command, "docker", "rm", "-fv", pg, check=False)
        wait_for("StarRocks backend readiness", star_ready, seconds=180)
        wait_for("PostgreSQL readiness", lambda: pg_sql("SELECT 1", check=False) == "1", seconds=60)
        pg_version = pg_sql("SHOW server_version").split()[0]
        star_version = star_sql("SELECT current_version()").partition("-")[0]
        assert pg_version == "17.12" and star_version == "3.5.8", (pg_version, star_version)
        pg_sql("""CREATE SCHEMA fixture_source;
            CREATE TABLE fixture_source.input (id BIGINT PRIMARY KEY, note text);
            INSERT INTO fixture_source.input VALUES (1, 'pg-to-star');
            ALTER TABLE fixture_source.input REPLICA IDENTITY FULL;

            CREATE PUBLICATION catalog_fixture FOR TABLE fixture_source.input;""")
        star_sql(f"""
            CREATE DATABASE star_source;
            CREATE DATABASE star_app;
            CREATE DATABASE star_meta;
            CREATE TABLE star_source.events (id BIGINT NOT NULL, note VARCHAR(64))
                PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1');
            INSERT INTO star_source.events VALUES (1, 'star-to-pg');
            CREATE USER 'rivo_star'@'%' IDENTIFIED BY '{password}';
            GRANT SELECT ON TABLE star_source.events TO USER 'rivo_star'@'%';
            GRANT CREATE TABLE, CREATE VIEW ON DATABASE star_app, star_meta TO USER 'rivo_star'@'%';
            GRANT SELECT, INSERT ON ALL TABLES IN DATABASE star_app TO USER 'rivo_star'@'%';
            GRANT SELECT, INSERT ON ALL TABLES IN DATABASE star_meta TO USER 'rivo_star'@'%';
            GRANT SELECT ON ALL VIEWS IN DATABASE star_app TO USER 'rivo_star'@'%';
        """)
        pg_endpoint = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}/postgres"
        star_endpoint = f"jdbc:mysql://127.0.0.1:{port(star, 9030)}/?sslMode=DISABLED"

        with controller(str(java), classpath, str(platform), os.environ, "before", output, token, address) as request:
            assert PRODUCT not in {row["id"] for row in request("/api/connection-products")}

        with controller(str(java), external, str(platform), os.environ, "installed", output, token, address) as request:
            caps = [row for row in request("/api/capabilities") if row["id"] == PRODUCT]
            assert {row["role"] for row in caps} == {"SOURCE", "SINK"}, caps
            assert all(row["catalogSnapshot"]["snapshotTarget"] and row["logo"].startswith("/connector-logo/" + PRODUCT + "/")
                       for row in caps), caps
            star_connection = saved(request, "catalog-star", PRODUCT, star_endpoint, "rivo_star", ("SOURCE", "SINK"))
            pg_connection = saved(request, "catalog-pg", "POSTGRESQL", pg_endpoint, "postgres", ("SOURCE", "SINK"))
            for role in ("SOURCE", "SINK"):
                status = request("/api/connections/catalog-star/test", {"role": role, "expectedRevision": star_connection["revision"]})
                assert "CONNECTION_REACHABLE" in json.dumps(status), status
            cfg = config("catalog-as-source", {"type": PRODUCT, "jdbc": {}}, "star_source", "events", "POSTGRESQL",
                         "fixture_meta", "fixture_app")
            assert managed_run(request, cfg, star_connection, pg_connection, None)["rows"] == 1
            cfg = config("catalog-as-target", {"type": "POSTGRESQL", "database": "postgres",
                         "postgresql": {"publication": "catalog_fixture", "slotPrefix": "catalog_case"}},
                         "fixture_source", "input", PRODUCT, "star_meta", "star_app")
            assert managed_run(request, cfg, pg_connection, star_connection, None)["rows"] == 1
            for task, role in (("catalog-as-source", "SOURCE"), ("catalog-as-target", "SINK")):
                saved_config = request(f"/api/tasks/{task}/configuration")["config"]
                section = saved_config["source"] if role == "SOURCE" else saved_config["targets"][0]
                assert section["connectorKind"] == "CATALOG_SNAPSHOT", saved_config
            assert pg_sql("SELECT note FROM fixture_app.events") == "star-to-pg"
            assert star_sql("SELECT note FROM star_app.input") == "pg-to-star"
            inferred = config("catalog-inferred-target", cfg["source"], "fixture_source", "input", PRODUCT,
                              "star_inferred_meta", "star_inferred")
            inferred["targets"][0].pop("product")
            inferred["targets"][0]["connectorKind"] = "CATALOG_SNAPSHOT"
            request("/api/v1/tasks", {"config": inferred, "bindings": {
                "source": lock(pg_connection, "SOURCE"),
                "targets": {"target-1": lock(star_connection, "SINK")},
            }}, expected=(200, 201, 202))
            target = request("/api/tasks/catalog-inferred-target/configuration")["config"]["targets"][0]
            assert target["product"] == PRODUCT and target["connectorKind"] == "CATALOG_SNAPSHOT", target
        checks.append("independent catalog source and target discovered, bound, persisted and ran full loads")
        checks.append("catalog target product inferred from a pinned connection with an explicit role")

        with controller(str(java), classpath, str(platform), os.environ, "missing", output, token, address) as request:
            for task, error in (("catalog-as-source", "CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED"),
                                ("catalog-as-target", "CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED")):
                task_path = f"/api/tasks/{task}"
                state = request(task_path)
                assert state["workerState"] == "START_BLOCKED" and state["problem"] == error, state
                assert request(task_path + "/actions", {"action": "START", "expectedRevision": state["revision"]},
                               expected=409)["code"] == error
            assert pg_sql("SELECT note FROM fixture_app.events") == "star-to-pg"
            assert star_sql("SELECT note FROM star_app.input") == "pg-to-star"
        checks.append("both tasks preserved and blocked specifically when the independent module was removed")

        with controller(str(java), replacement, str(platform), os.environ, "restored", output, token, address) as request:
            for task in ("catalog-as-source", "catalog-as-target"):
                wait_for("catalog task restored", lambda: (request(f"/api/tasks/{task}").get("status") or {}).get("phase") == "SNAPSHOT_DONE")
            assert pg_sql("SELECT count(*) FROM fixture_app.events") == "1"
            assert star_sql("SELECT count(*) FROM star_app.input") == "1"
        checks.append("independent replacement recovered both original journals and published outputs without reloading")

    assert core_digest == digest(core)
    (output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "coreSha256": core_digest, "moduleSha256": digest(alias_module),
        "replacementSha256": digest(replacement_module), "starRocksVersion": star_version,
        "postgresqlVersion": pg_version, "checks": checks,
    }, indent=2) + "\n")
    for check in checks:
        print("PASS", check, flush=True)


if __name__ == "__main__":
    main()
