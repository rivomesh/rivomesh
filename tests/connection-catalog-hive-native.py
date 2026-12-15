#!/usr/bin/env python3
"""Verify saved Hive relation metadata with native HiveServer2 SASL and SQL-standard grants."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request
import xml.etree.ElementTree as ET
import zipfile

PROVIDER = """
package fixture;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import javax.security.sasl.AuthenticationException;
import org.apache.hive.service.auth.PasswdAuthenticationProvider;
public final class CatalogPasswordProvider implements PasswdAuthenticationProvider {
    public void Authenticate(String user, String password) throws AuthenticationException {
        String key = "hive".equals(user) ? "RM_HIVE_OWNER_PASSWORD"
                : "catalog_reader".equals(user) ? "RM_HIVE_READER_PASSWORD" : null;
        String expected = key == null ? null : System.getenv(key);
        if (expected == null || password == null || !MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8), password.getBytes(StandardCharsets.UTF_8)))
            throw new AuthenticationException("Fixture credentials rejected");
    }
}
"""


def create_config(directory):
    config = ET.parse(Path(__file__).parent / "hive" / "hive-site.xml")
    values = {
        "javax.jdo.option.ConnectionURL": "jdbc:derby:/tmp/rivomesh-catalog-metastore;create=true",
        "hive.metastore.warehouse.dir": "file:/tmp/rivomesh-catalog-warehouse",
        "hive.server2.authentication": "CUSTOM",
        "hive.server2.custom.authentication.class": "fixture.CatalogPasswordProvider",
        "hive.security.authorization.enabled": "true",
        "hive.security.authorization.manager": "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdHiveAuthorizerFactory",
        "hive.security.authenticator.manager": "org.apache.hadoop.hive.ql.security.SessionStateUserAuthenticator",
        "hive.users.in.admin.role": "hive",
    }
    for prop in config.findall("property"):
        name = prop.findtext("name")
        if name in values:
            prop.find("value").text = values.pop(name)
    for name, value in values.items():
        prop = ET.SubElement(config.getroot(), "property")
        ET.SubElement(prop, "name").text = name
        ET.SubElement(prop, "value").text = value
    path = directory / "hive-site.xml"
    config.write(path, encoding="utf-8", xml_declaration=True)
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="apache/hive:4.0.1")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(), "checks": []}
    name = "rivomesh-catalog-hive-" + secrets.token_hex(4)
    owner, reader, wrong, token = (secrets.token_hex(24) for _ in range(4))
    environment = os.environ | {"RM_HIVE_OWNER_PASSWORD": owner, "RM_HIVE_READER_PASSWORD": reader,
                                "RM_HIVE_CATALOG_TOKEN": token}

    def docker(*parameters, statement=None, check=True):
        return subprocess.run(["docker", *parameters], input=statement, text=True, capture_output=True,
                              env=environment, timeout=75, check=check)

    def sql(statement, check=True):
        return docker("exec", "-i", name, "bash", "-ec",
                      'exec beeline --silent=true --showHeader=false --outputformat=tsv2 '
                      '-n hive -p "$RM_HIVE_OWNER_PASSWORD" -u jdbc:hive2://127.0.0.1:10000/default -f /dev/stdin',
                      statement=statement, check=check)

    def wait_for(read, label, seconds=90):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                result = read()
                if result:
                    return result
            except (OSError, URLError):
                pass
            time.sleep(0.5)
        raise AssertionError(label + " did not become ready")

    def clean(value):
        for secret in (owner, reader, wrong, token):
            value = value.replace(secret, "[REDACTED]")
        return value

    def accepted(label):
        report["checks"].append(label)
        print("PASS " + label, flush=True)

    with tempfile.TemporaryDirectory(prefix="rivomesh-hive-catalog-") as temporary:
        home = Path(temporary)
        site = create_config(home)
        (home / "CatalogPasswordProvider.java").write_text(PROVIDER)
        try:
            with (home / "hive-service.jar").open("wb") as library:
                copied = subprocess.run(["docker", "run", "--rm", "--pull", "never", "--entrypoint", "bash",
                                         args.image, "-ec", 'for library in /opt/hive/lib/hive-service-[0-9]*.jar; '
                                         'do cat "$library"; exit; done; exit 1'], stdout=library,
                                        stderr=subprocess.PIPE, env=environment, timeout=45)
                if copied.returncode:
                    raise RuntimeError(clean(copied.stderr.decode(errors="replace")))
            java = shutil.which(args.java)
            if java is None:
                raise RuntimeError("The Hive fixture requires a local JDK 21")
            classes = home / "classes"
            classes.mkdir()
            built = subprocess.run([Path(java).with_name("javac"), "--release", "8", "-cp", home / "hive-service.jar",
                                    "-d", classes, home / "CatalogPasswordProvider.java"], text=True,
                                   capture_output=True, timeout=30)
            if built.returncode:
                raise RuntimeError(clean(built.stderr))
            with zipfile.ZipFile(home / "catalog-auth.jar", "w") as provider:
                provider.write(classes / "fixture/CatalogPasswordProvider.class", "fixture/CatalogPasswordProvider.class")
            docker("run", "-d", "--pull", "never", "--name", name, "--memory", "4g", "--cpus", "2",
                   "-p", "127.0.0.1::10000", "-e", "SERVICE_NAME=hiveserver2", "-e", "DB_DRIVER=derby",
                   "-e", "HADOOP_HEAPSIZE=1024", "-e", "HADOOP_CLIENT_OPTS=-Xmx1024m",
                   "-e", "RM_HIVE_OWNER_PASSWORD", "-e", "RM_HIVE_READER_PASSWORD",
                   "--mount", f"type=bind,src={site},dst=/opt/hive/conf/hive-site.xml,readonly",
                   "--mount", f"type=bind,src={home / 'catalog-auth.jar'},dst=/opt/hive/lib/rivomesh-catalog-auth.jar,readonly",
                   args.image)

            def version():
                result = sql("SELECT VERSION();", check=False)
                return result.stdout.strip() if result.returncode == 0 else None

            report["databaseVersion"] = wait_for(version, "HiveServer2")
            seed = sql("""
SET ROLE admin;
CREATE DATABASE catalog_native;
CREATE DATABASE catalog_other;
CREATE TABLE catalog_native.events(id BIGINT COMMENT 'Event ID', amount DECIMAL(9,2), tags ARRAY<STRING>)
  COMMENT 'Partitioned events' PARTITIONED BY (event_day DATE COMMENT 'Day UTC') STORED AS ORC;
CREATE TABLE catalog_native.denied_first(id BIGINT) STORED AS ORC;
CREATE TABLE catalog_native.zdenied(id BIGINT) STORED AS ORC;
CREATE TABLE catalog_other.other_events(id BIGINT) STORED AS ORC;
CREATE VIEW catalog_native.events_view COMMENT 'Projected events' AS SELECT id FROM catalog_native.events;
GRANT SELECT ON TABLE catalog_native.events TO USER catalog_reader;
GRANT SELECT ON TABLE catalog_native.events_view TO USER catalog_reader;
GRANT SELECT ON TABLE catalog_other.other_events TO USER catalog_reader;
""", check=False)
            if seed.returncode:
                raise RuntimeError(clean(seed.stderr))

            endpoint = docker("port", name, "10000/tcp").stdout.splitlines()[0].strip()
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                control = listener.getsockname()[1]
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                          "authToken": "${RM_HIVE_CATALOG_TOKEN}", "dataDirectory": str(home / "data"),
                                          "tasksDirectory": str(home / "tasks")}))
            opener = build_opener(ProxyHandler({}))

            def request(path, body=None):
                req = Request(f"http://127.0.0.1:{control}{path}",
                              headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                              data=None if body is None else json.dumps(body).encode())
                try:
                    response = opener.open(req, timeout=15)
                except HTTPError as rejected:
                    response = rejected
                with response:
                    encoded = response.read()
                    assert not any(secret.encode() in encoded for secret in (owner, reader, wrong, token))
                    return response.status, json.loads(encoded)

            def save(ident, secret, username="catalog_reader"):
                status, stored = request("/api/connections", {
                    "id": ident, "name": ident, "product": "HIVE", "username": username,
                    "endpoint": f"jdbc:hive2://{endpoint}/catalog_native", "credential": secret, "roles": {"SINK": {}}})
                assert status == 201, (status, stored)
                return ("/api/v1/connections/" + ident, {"revision": stored["revision"], "role": "SINK"})

            def read(connection, route, **selection):
                path, bound = connection
                return request(path + "/" + route + "?" + urlencode(bound | selection))

            with (home / "runtime.log").open("w") as logs:
                runtime = subprocess.Popen([args.java, "-Xmx256m", "-jar", str(args.artifact.resolve()), "serve", str(config)],
                                           env=environment, stdin=subprocess.DEVNULL, stdout=logs, stderr=subprocess.STDOUT)
                try:
                    wait_for(lambda: request("/readyz")[0] == 200, "RivoMesh", seconds=20)
                    connection = save("hive-catalog", reader)
                    denied = save("invalid-credentials", wrong)
                    status, page = read(denied, "catalog")
                    assert status == 409 and page["code"] == "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED", (status, page)
                    status, page = read(connection, "catalog")
                    assert status == 200 and [entry["name"] for entry in page["items"]] == ["catalog_native"], page
                    assert read(connection, "catalog", catalog="catalog_other")[0] == 409
                    assert read(connection, "relation", catalog="catalog_other", table="other_events")[0] == 409
                    accepted("HiveServer2 SASL verifies the saved connection credentials and the JDBC database scope")

                    status, page = read(connection, "catalog", catalog="catalog_native", limit=1)
                    assert status == 200 and [row["name"] for row in page["items"]] == ["events"] and page["next"] == "2", page
                    status, page = read(connection, "catalog", catalog="catalog_native", limit=1, after=page["next"])
                    assert status == 200 and [row["name"] for row in page["items"]] == ["events_view"], page
                    status, page = read(connection, "catalog", catalog="catalog_native", limit=1, after=page["next"])
                    assert status == 200 and not page["items"] and page["next"] is None, page
                    assert read(connection, "relation", catalog="catalog_native", table="denied_first")[0] == 409
                    accepted("Native SQL-standard grants hide denied tables from browse pages without leaking names in cursors")

                    status, response = read(connection, "relation", catalog="catalog_native", table="events")
                    assert status == 200, (status, response)
                    relation = response["relation"]
                    assert relation["nativeSchema"] is None and relation["comment"] == "Partitioned events", relation
                    assert [col["name"] for col in relation["columns"]] == ["id", "amount", "tags", "event_day"], relation
                    assert relation["columns"][0]["comment"] == "Event ID"
                    assert relation["constraintsAndIndexes"]["partitionKeys"] == [{"column": "event_day", "position": 4}]
                    assert "nullability" in relation["unavailable"] and "indexes" in relation["unavailable"]
                    assert "file:/tmp" not in json.dumps(relation)
                    status, page = read(connection, "catalog", catalog="catalog_native", table="events", limit=1, after=3)
                    assert status == 200 and page["items"][0]["name"] == "event_day", page
                    accepted("Hive native metadata retains comments and ordered partition columns with explicit unavailable fields")

                    status, projected = read(connection, "relation", catalog="catalog_native", table="events", format="POSTGRESQL")
                    assert status == 200 and projected["relation"]["schema"] == "public", projected
                    mapping = {col["name"]: col["projection"] for col in projected["relation"]["columns"]}
                    assert mapping["amount"]["type"] == "numeric(9,2)" and mapping["tags"]["status"] == "UNMAPPED"
                    status, view = read(connection, "relation", catalog="catalog_native", table="events_view")
                    assert status == 200 and view["relation"]["type"] == "VIRTUAL_VIEW"
                    assert "SELECT id FROM catalog_native.events" in view["relation"]["viewDefinition"]
                    accepted("PostgreSQL projection preserves decimal scale, flags complex types, and retains the granted view definition")
                    status, products = request("/api/connection-products")
                    assert status == 200 and any(p["id"] == "HIVE" and p["nativeSql"] for p in products), products
                    status, databases = read(connection, "sql-databases")
                    assert status == 200 and databases["databases"] == ["catalog_native"], databases

                    def execute(binding, statement, limit=2):
                        path, bound = binding
                        return request(path + "/sql", bound | {
                            "database": "catalog_native", "sql": statement, "limit": limit})

                    status, context = execute(connection, "SELECT current_database() AS db, current_user() AS actor")
                    assert status == 200 and context["results"][0]["rows"] == [["catalog_native", "catalog_reader"]], context
                    status, denied_write = execute(connection, "INSERT INTO events PARTITION(event_day='2026-01-01') SELECT CAST(900 AS BIGINT), CAST(0 AS DECIMAL(9,2)), array('sample')")
                    assert status == 422 and "privilege" in denied_write.get("detail", "").lower(), denied_write
                    accepted("Hive native SQL uses the bound database and denies writes through SQL-standard grants")

                    writer = save("hive-sql-writer", owner, "hive")
                    status, created = execute(writer, "CREATE TABLE workspace_probe (id BIGINT, label STRING) STORED AS ORC")
                    assert status == 200, created
                    status, written = execute(writer, "INSERT INTO workspace_probe VALUES (1, 'one'), (2, 'two'), (3, 'three')")
                    assert status == 200, written
                    status, result = execute(writer, "SELECT id AS item, CAST(NULL AS STRING) AS note FROM workspace_probe")
                    assert status == 200 and len(result["results"]) == 1, result
                    table = result["results"][0]
                    assert table["columns"] == ["item", "note"] and table["truncated"], table
                    assert len(table["rows"]) == 2 and all(row[1] is None for row in table["rows"]), table
                    status, persisted = execute(writer, "SELECT id FROM workspace_probe", limit=4)
                    assert status == 200 and sorted(r[0] for r in persisted["results"][0]["rows"]) == ["1", "2", "3"], persisted
                    accepted("Hive DDL and all three inserted rows persist with a two-row result limit and SQL NULL values")
                    report["status"] = "PASS"
                finally:
                    runtime.terminate()
                    try:
                        runtime.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        runtime.kill()
                        runtime.wait(timeout=5)
                    if report["status"] != "PASS":
                        print(clean((home / "runtime.log").read_text()[-4500:]))
        finally:
            if report["status"] != "PASS":
                feedback = docker("logs", "--tail", "15", name, check=False)
                print(clean(feedback.stdout + feedback.stderr))
            docker("rm", "-f", "-v", name, check=False)
            report["fixtureRemoved"] = docker("inspect", name, check=False).returncode != 0
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
