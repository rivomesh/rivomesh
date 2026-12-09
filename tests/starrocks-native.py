#!/usr/bin/env python3
"""Verify StarRocks 3.5.8 snapshots, SQL workspace and publication recovery across runtime JARs."""

import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.parse import urlencode
from urllib.request import urlopen
from hashlib import sha256
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
common = runpy.run_path(str(ROOT / "tests/csv-native.py"))
command, controller, digest, port, wait_for = (common[key] for key in ("command", "controller", "digest", "port", "wait_for"))
PASSWORD = "rivoStarFixture"
STAR_IMAGE = "starrocks/allin1-ubuntu:3.5.8"
PG_IMAGE = "postgres:17.12"


def java_fixture(java, artifact, pg, journal, star, phase, config, output):
    with (output / f"{config.stem}-{phase}.log").open("w") as log:
        subprocess.run([java, "-Xmx384m", "-cp", artifact,
                        ROOT / "tests/analytics/StarRocksSnapshotNative.java",
                        pg, journal, star, phase, config], cwd=ROOT, check=True, timeout=300,
                       stdout=log, stderr=subprocess.STDOUT)


def check_workspace(java, candidate, star, output, provider_brand):
    token = secrets.token_hex(24)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        control = listener.getsockname()[1]
    config = output / "controller.json"
    config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                  "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(output / "state"),
                                  "tasksDirectory": str(output / "tasks")}))
    with controller(java, str(candidate), str(config), os.environ, "runtime", output, token, control) as request:
        if provider_brand:
            rows = [row for row in request("/api/capabilities") if row["id"] == "STARROCKS"]
            assert {row["role"] for row in rows} == {"SOURCE", "SINK"}, rows
            assert all(row["status"] == "VERIFIED" and row["category"] == "ANALYTICAL" for row in rows), rows
            alias = f"http://127.0.0.1:{control}/brand/connections/starrocks.png"
            with urlopen(alias, timeout=10) as response:
                logo = response.read()
                assert response.headers.get_content_type() == "image/png"
            href = f"/connector-logo/STARROCKS/{sha256(logo).hexdigest()}.png"
            assert all(row["logo"] == href for row in rows), rows
            with urlopen(f"http://127.0.0.1:{control}" + href, timeout=10) as response:
                assert response.read() == logo
        saved = request("/api/connections", {"id": "native-starrocks", "name": "StarRocks fixture",
                        "product": "STARROCKS", "endpoint": star, "username": "rivo_star",
                        "credential": PASSWORD, "roles": {"SOURCE": {}, "SINK": {}}}, expected=201)
        path = "/api/v1/connections/native-starrocks"
        queries = {"SOURCE": ("star_source", "SELECT note FROM events WHERE id=1", "original"),
                   "SINK": ("star_app", "SELECT count(*) FROM information_schema.views WHERE table_schema='star_app'", "4")}
        for role, (database, sql, expected) in queries.items():
            binding = {"revision": saved["revision"], "role": role}
            login = request("/api/connections/native-starrocks/test", {
                "role": role, "expectedRevision": saved["revision"]})
            assert "CONNECTION_REACHABLE" in json.dumps(login) and PASSWORD not in json.dumps(login), login
            databases = request(path + "/catalog?" + urlencode(binding))
            assert database in {item["name"] for item in databases["items"]}, databases
            if role == "SOURCE":
                columns = request(path + "/catalog?" + urlencode(binding | {
                    "catalog": database, "table": "events", "limit": 1}))
                assert columns["items"][0]["name"] == "id" and columns["next"] == "1", columns
            results = request(path + "/sql", binding | {"database": database, "sql": sql, "limit": 10})
            assert results["results"][0]["rows"] == [[expected]], results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    parser.add_argument("--external", action="store_true", help="Supply StarRocks through the module JAR")
    parser.add_argument("--provider", type=Path, action="append", default=[],
                        help="Additional provider JAR for the candidate, including PostgreSQL for an external core")
    parser.add_argument("--provider-brand", action="store_true", help="Verify provider-owned capability badges and logo")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without Python optimization so fixture assertions remain active")
    previous, candidate, module, output = (path.resolve() for path in
                                           (args.previous, args.candidate, args.module, args.output))
    os.umask(0o077)
    output.mkdir(parents=True)
    with ZipFile(module) as classes, ZipFile(candidate) as distribution:
        for name in ("StarRocksSnapshotSink", "StarRocksCatalog", "StarRocksProfile"):
            path = f"io/github/rivomesh/cdc/{name}.class"
            if args.external:
                assert path in classes.namelist() and path not in distribution.namelist(), path
            else:
                assert distribution.namelist().count(path) == 1 and classes.read(path) == distribution.read(path), path
    providers = [module, *args.provider] if args.external else args.provider
    classpath = os.pathsep.join([str(candidate), *(str(path.resolve(strict=True)) for path in providers)])
    suffix = secrets.token_hex(4)
    star_name, pg_name = f"rm-starrocks-{suffix}", f"rm-starrocks-pg-{suffix}"
    started = []

    def star_sql(sql, check=True):
        return command("docker", "exec", star_name, "mysql", "--protocol=TCP", "-h127.0.0.1", "-P9030", "-uroot",
                       "--batch", "-e", sql, check=check)

    def star_ready():
        result = star_sql("SHOW BACKENDS", check=False)
        if result.returncode:
            return False
        rows = result.stdout.splitlines()
        if len(rows) < 2:
            return False
        alive = rows[0].split("\t").index("Alive")
        return any(row.split("\t")[alive] == "true" for row in rows[1:])

    try:
        command("docker", "run", "-d", "--name", star_name, "-p", "127.0.0.1::9030", "--memory", "6g", STAR_IMAGE)
        started.append(star_name)
        command("docker", "run", "-d", "--name", pg_name, "-p", "127.0.0.1::5432", "-e",
                f"POSTGRES_PASSWORD={PASSWORD}", PG_IMAGE, "-c", "wal_level=logical")
        started.append(pg_name)
        wait_for("StarRocks backend did not become ready", star_ready, seconds=180)
        version = star_sql("SELECT current_version()").stdout.splitlines()[1]
        assert version.partition("-")[0] == "3.5.8", version
        wait_for("PostgreSQL did not become ready", lambda: command("docker", "exec", pg_name,
                 "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0)
        command("docker", "exec", pg_name, "createdb", "-U", "postgres", "rivomesh_journal")
        star_sql(f"""
            CREATE DATABASE star_source;
            CREATE DATABASE star_app;
            CREATE DATABASE star_meta;
            CREATE TABLE star_source.events (id BIGINT NOT NULL, note VARCHAR(64))
                PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1');
            INSERT INTO star_source.events VALUES (1, 'original'), (2, NULL);
            CREATE USER 'rivo_star'@'%' IDENTIFIED BY '{PASSWORD}';
            GRANT SELECT ON TABLE star_source.events TO USER 'rivo_star'@'%';
            GRANT CREATE TABLE, CREATE VIEW ON DATABASE star_app, star_meta TO USER 'rivo_star'@'%';
            GRANT SELECT, INSERT ON ALL TABLES IN DATABASE star_app TO USER 'rivo_star'@'%';
            GRANT SELECT, INSERT ON ALL TABLES IN DATABASE star_meta TO USER 'rivo_star'@'%';
            GRANT SELECT ON ALL VIEWS IN DATABASE star_app TO USER 'rivo_star'@'%';
        """)
        star = f"jdbc:mysql://127.0.0.1:{port(star_name, 9030)}/?sslMode=DISABLED"
        pg = f"jdbc:postgresql://127.0.0.1:{port(pg_name, 5432)}"
        for name, journal in (("h2", str(output / "h2-journal")), ("postgresql", pg + "/rivomesh_journal")):
            config = output / (name + ".json")
            java_fixture(args.java, previous, pg + "/postgres", journal, star, "prepare", config, output)
            java_fixture(args.java, classpath, pg + "/postgres", journal, star, "resume", config, output)
            print(f"STARROCKS_PREVIOUS_RECEIPT_RESUMED {name}", flush=True)
        check_workspace(args.java, classpath, star, output, args.provider_brand)
        (output / "manifest.json").write_text(json.dumps({
            "status": "PASS", "starRocksVersion": version, "previousSha256": digest(previous),
            "artifactSha256": digest(candidate), "moduleSha256": digest(module),
            "journals": ["H2", "PostgreSQL 17.12"], "providerBrand": args.provider_brand, "checks": [
                "StarRocks source and target snapshot runs", "V1 fingerprint and original journal identity",
                "existing native part and seal receipts", "same result without duplicate rows",
                "saved source and target logins, catalog and SQL workspace"],
        }, indent=2) + "\n")
        print("STARROCKS_PRODUCT_MODULE_VERIFIED", flush=True)
    finally:
        for name in started:
            logs = command("docker", "logs", "--tail", "120", name, check=False)
            (output / (name + ".log")).write_text(logs.stdout + logs.stderr)
            command("docker", "rm", "-fv", name, check=False)


if __name__ == "__main__":
    main()
