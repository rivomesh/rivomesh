#!/usr/bin/env python3
"""Verify the saved GBase 8a/8s catalog using real local images and vendor JDBC drivers."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request


GBASE_8A = "strongduanmu/gbase8a-nolicense:9.5.3.28.12-aarch64"
GBASE_8S = "rivomesh-fixtures/gbase8s:e5faf7135"


def wait_for_sqli(args, fixture, driver, directory):
    # The local onstat check can succeed while the first remote SQLI handshake is still slow.
    source = directory / "SqliReady.java"
    source.write_text("""import java.sql.DriverManager;

class SqliReady {
    public static void main(String[] args) throws Exception {
        Class.forName("com.gbasedbt.jdbc.Driver");
        try (var db = DriverManager.getConnection(args[0], "rm_reader", System.getenv("RM_SQLI_READER_PASSWORD"));
             var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT FIRST 1 DBINFO('dbname') FROM systables")) {
            if (!rows.next() || !"rm_catalog".equals(rows.getString(1).strip()))
                throw new IllegalStateException("Unexpected fixture database");
        }
    }
}
""")
    environment = os.environ | {"RM_SQLI_READER_PASSWORD": fixture.reader_password}
    result = subprocess.run([args.java, "-cp", str(driver.resolve()), source, fixture.endpoint()],
                            env=environment, capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise AssertionError(fixture.redact(result.stderr))


class Fixture:
    def __init__(self, engine, image):
        self.engine = engine
        self.image = image
        self.name = f"rivomesh-catalog-{engine}-" + secrets.token_hex(5)
        self.owner_password = "RmOwner8@" + secrets.token_hex(16)
        self.reader_password = "RmUser8@" + secrets.token_hex(16)
        self.port = 5258 if engine == "8a" else 9088
        self.env = os.environ | {"USERPASS": self.owner_password}
        self.created = False

    def redact(self, value):
        return value.replace(self.owner_password, "[REDACTED]").replace(self.reader_password, "[REDACTED]")

    def docker(self, *args, sql=None, check=True):
        result = subprocess.run(["docker", *args], input=sql, text=True, capture_output=True, timeout=65, env=self.env)
        if check and result.returncode:
            raise AssertionError(self.redact(result.stdout + result.stderr))
        return result

    def ready(self, operation, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            result = operation()
            if result:
                return result
            time.sleep(0.75)
        raise AssertionError(f"{self.engine} did not become ready")

    def run(self):
        prefix = ("run", "-d", "--pull", "never", "--name", self.name, "-p", f"127.0.0.1::{self.port}")
        self.created = True
        if self.engine == "8a":
            self.docker(*prefix, "--hostname", self.name, "--network", "bridge", "--memory", "1792m",
                        "--memory-swap", "1792m", "--cpus", "1", "-e", "GBASE_EXTERNAL_PORT_GATE=false",
                        self.image, "init")
            self.ready(lambda: re.search(r"9\.5\.3\.28\.12[0-9a-f]{10}\n[1-9][0-9]*",
                       self.sql("SELECT VERSION(); SELECT COUNT(*) FROM gbase.nodedatamap;", check=False)), 240)
            version = self.sql("SELECT VERSION();").strip()
            self.seed_8a()
        else:
            self.docker(*prefix, "--platform", "linux/arm64", "--memory", "3g", "--cpus", "2", "--shm-size", "768m",
                        "-e", "SERVERNAME=gbase01", "-e", "USERPASS", "-e", "CPUS=1", "-e", "MEMS=2048", self.image)
            self.ready(lambda: "On-Line" in self.docker("exec", self.name, "su", "-", "gbasedbt", "-c", "onstat -",
                       check=False).stdout, 180)
            version = self.docker("exec", self.name, "su", "-", "gbasedbt", "-c", "onstat -V").stdout.strip()
            self.seed_8s()
        self.address = self.docker("port", self.name, f"{self.port}/tcp").stdout.strip()
        self.image_id = self.docker("inspect", "--format", "{{.Image}}", self.name).stdout.strip()
        return version

    def sql(self, sql, check=True, db="rm_catalog"):
        if self.engine == "8a":
            result = self.docker("exec", "-i", "--user", "gbase", self.name, "bash", "-c",
                                 "source ~/.gbase_profile && exec gccli -uroot -N -B --raw",
                                 sql="USE VC vc1;\n" + sql + "\n", check=check)
            failed = "ERROR " in result.stderr
        else:
            result = self.docker("exec", "-i", "-e", "DBLANG=en_us", self.name, "su", "-", "gbasedbt", "-c",
                                 f"dbaccess {db} -", sql=sql + "\n", check=check)
            failed = re.search(r"^\s*-?\d+: ", result.stderr + result.stdout, re.MULTILINE)
        if check and failed:
            raise AssertionError(self.redact(result.stdout + result.stderr))
        return result.stdout

    def seed_8a(self):
        self.sql(f"""
CREATE DATABASE rm_catalog;
CREATE DATABASE rm_hidden;
CREATE USER 'rm_reader'@'%' IDENTIFIED BY '{self.reader_password}';
USE rm_catalog;
CREATE TABLE orders (id BIGINT NOT NULL, amount DECIMAL(9,2) DEFAULT 3.25,
  label VARCHAR(32) COMMENT 'Display label', seen_at DATETIME)
  COMMENT 'GBase 8a orders' DISTRIBUTED BY ('id');
CREATE INDEX label_index ON orders (label);
CREATE TABLE partial_rows (id BIGINT, private_note VARCHAR(32)) DISTRIBUTED BY ('id');
CREATE INDEX private_index ON partial_rows (private_note);
CREATE TABLE private_rows (id BIGINT) DISTRIBUTED BY ('id');
CREATE TABLE rm_hidden.hidden_rows (id BIGINT) DISTRIBUTED BY ('id');
CREATE VIEW order_view AS SELECT id,label FROM orders;
CREATE VIEW select_only_view AS SELECT id FROM private_rows;
GRANT SELECT ON rm_catalog.orders TO 'rm_reader'@'%';
GRANT SELECT ON rm_catalog.order_view TO 'rm_reader'@'%';
GRANT SHOW VIEW ON rm_catalog.order_view TO 'rm_reader'@'%';
GRANT SELECT ON rm_catalog.select_only_view TO 'rm_reader'@'%';
GRANT SELECT (id) ON rm_catalog.partial_rows TO 'rm_reader'@'%';
""")

    def seed_8s(self):
        self.docker("exec", "-i", "--user", "root", self.name, "sh", "-c",
                    "useradd -M -s /bin/sh rm_reader && exec chpasswd",
                    sql="rm_reader:" + self.reader_password + "\n")
        self.sql("CREATE DATABASE rm_catalog WITH LOG;", db="-")
        self.sql("""
CREATE TABLE customers (id BIGINT PRIMARY KEY);
CREATE TABLE hidden_parents (id BIGINT PRIMARY KEY);
CREATE TABLE orders (id BIGINT PRIMARY KEY,
  customer_id BIGINT REFERENCES customers(id) CONSTRAINT public_fk,
  hidden_id BIGINT REFERENCES hidden_parents(id) CONSTRAINT hidden_fk,
  amount DECIMAL(9,2) DEFAULT 3.25 CHECK (amount > 0) CONSTRAINT positive_amount,
  label VARCHAR(32) DEFAULT 'RM Label',
  seen_at DATETIME YEAR TO FRACTION(3),
  active BOOLEAN DEFAULT 't', raw_bytes BLOB, payload CLOB,
  qualified_current DATETIME YEAR TO SECOND DEFAULT CURRENT YEAR TO SECOND);
COMMENT ON TABLE orders IS 'GBase 8s orders';
COMMENT ON COLUMN orders.label IS 'Display label';
CREATE INDEX label_index ON orders (label DESC);
CREATE TABLE partial_rows (id BIGINT, private_note VARCHAR(32));
CREATE INDEX private_index ON partial_rows (private_note);
CREATE TABLE private_rows (id BIGINT);
CREATE TABLE rm_sink_job (id BIGINT);
CREATE TABLE role_rows (id BIGINT);
CREATE ROLE rm_viewer;
CREATE VIEW order_view AS SELECT id,label FROM orders WHERE customer_id IS NOT NULL
  AND amount > 1.25 AND label <> 'A long predicate for a definition split across catalog segments';
REVOKE ALL ON customers FROM PUBLIC;
REVOKE ALL ON hidden_parents FROM PUBLIC;
REVOKE ALL ON orders FROM PUBLIC;
REVOKE ALL ON private_rows FROM PUBLIC;
REVOKE ALL ON partial_rows FROM PUBLIC;
REVOKE ALL ON role_rows FROM PUBLIC;
GRANT CONNECT TO rm_reader;
GRANT SELECT ON customers TO rm_reader;
GRANT SELECT ON orders TO rm_reader;
GRANT SELECT ON order_view TO rm_reader;
GRANT SELECT (id) ON partial_rows TO rm_reader;
GRANT SELECT ON role_rows TO rm_viewer;
GRANT DEFAULT ROLE rm_viewer TO rm_reader;
""")

    def endpoint(self, database="rm_catalog"):
        if self.engine == "8a":
            return ("jdbc:gbase://" + self.address + "/rm_catalog?vcName=vc1"
                    "&useSSL=false&characterEncoding=UTF-8")
        return ("jdbc:gbasedbt-sqli://" + self.address
                + f"/{database}:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y")

    def close(self):
        if self.created:
            self.docker("rm", "-f", "-v", self.name, check=False)
            return self.docker("inspect", self.name, check=False).returncode != 0
        return True


def verify(args, fixture, driver, report):
    token = secrets.token_hex(24)
    env = os.environ | {"RM_GBASE_CATALOG_TOKEN": token}
    checks = report["checks"]

    def accepted(label):
        checks.append(label)
        print(f"PASS GBase {fixture.engine} {label}", flush=True)

    with tempfile.TemporaryDirectory(prefix=f"rivomesh-catalog-{fixture.engine}-") as temporary:
        directory = Path(temporary)
        if fixture.engine == "8s":
            wait_for_sqli(args, fixture, driver, directory)
            accepted("remote SQLI login and catalog query succeed after cold startup")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        config = directory / "platform.json"
        config.write_text(json.dumps({"bind": "127.0.0.1", "port": port, "autoStart": False,
                                      "authToken": "${RM_GBASE_CATALOG_TOKEN}",
                                      "dataDirectory": str(directory / "data"), "tasksDirectory": str(directory / "tasks")}))
        opener = build_opener(ProxyHandler({}))

        def request(path, expected=200, body=None):
            query = Request(f"http://127.0.0.1:{port}{path}",
                            data=None if body is None else json.dumps(body).encode(),
                            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            try:
                result = opener.open(query, timeout=13)
            except HTTPError as failure:
                result = failure
            with result:
                payload = result.read()
                for secret in (token, fixture.owner_password, fixture.reader_password):
                    assert secret.encode() not in payload
                assert result.status == expected, (path, result.status, payload)
                return json.loads(payload)

        def ready():
            try:
                return request("/readyz")
            except (URLError, OSError, AssertionError):
                return None

        classpath = os.pathsep.join((str(args.artifact.resolve()), str(driver.resolve())))
        with (directory / "runtime.log").open("w") as log:
            process = subprocess.Popen([args.java, "-Xmx192m", "-cp", classpath, "io.github.rivomesh.Main", "serve", config],
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env)
            try:
                fixture.ready(ready, 25)
                name = "gbase-fixture"
                body = {"id": name, "name": "GBase catalog fixture", "product": "GBASE_" + fixture.engine.upper(),
                        "endpoint": fixture.endpoint(), "username": "rm_reader", "credential": fixture.reader_password,
                        "roles": {"SINK": {}}}
                saved = request("/api/connections", 201, body)
                pin = {"revision": saved["revision"], "role": "SINK"}

                def read(operation, selection, expected=200, owner=False):
                    path, binding = (owner_name, owner_pin) if owner else (name, pin)
                    return request(f"/api/v1/connections/{path}/{operation}?" + urlencode(binding | selection), expected)

                def relation(table, options=None, owner=False):
                    return read("relation", scope | {"table": table} | (options or {}), owner=owner)["relation"]

                catalog = {"catalog": "rm_catalog"}
                scope = catalog if fixture.engine == "8a" else catalog | {"schema": "gbasedbt"}
                assert [item["name"] for item in read("catalog", {})["items"]] == ["rm_catalog"]
                if fixture.engine == "8s":
                    owners = read("catalog", catalog)
                    assert owners["kind"] == "SCHEMA" and [entry["name"] for entry in owners["items"]] == ["gbasedbt"]
                    read("relation", scope | {"catalog": "sysmaster", "table": "orders"}, 409)
                first = read("catalog", scope | {"limit": 1})
                assert first["next"] and len(first["items"]) == 1
                more = read("catalog", scope | {"after": first["next"]})
                names = {item["name"] for item in first["items"] + more["items"]}
                assert {"order_view", "orders", "partial_rows"} <= names
                assert not names.intersection({"private_rows", "hidden_parents", "rm_sink_job"})
                if fixture.engine == "8s":
                    assert "role_rows" in names, names
                for table in ("private_rows", "ORDERS"):
                    read("relation", scope | {"table": table}, 400)
                read("relation", scope | {"table": "orders", "revision": "00000000-0000-0000-0000-000000000000"}, 409)
                columns = read("catalog", scope | {"table": "partial_rows"})
                assert [item["name"] for item in columns["items"]] == ["id"]
                partial = relation("partial_rows")
                assert [column["name"] for column in partial["columns"]] == ["id"]
                assert not partial["constraintsAndIndexes"]["indexes"]
                assert "private_note" not in json.dumps(partial)
                accepted("catalog pagination, pinned identity and native role/column visibility")

                detail = relation("orders")
                assert detail["format"] == "NATIVE" and detail["comment"] == f"GBase {fixture.engine} orders"
                cols = {column["name"]: column for column in detail["columns"]}
                assert not cols["id"]["nullable"] and cols["amount"]["defaultExpression"] == "3.25"
                assert cols["label"]["comment"] == "Display label" and not cols["label"]["projection"]
                keys = detail["constraintsAndIndexes"]
                label_index = next(index for index in keys["indexes"] if index["name"] == "label_index")
                assert label_index["column"] == "label" and not label_index["unique"]
                if fixture.engine == "8a":
                    assert detail["schema"] is None and label_index["nativeType"] == "GLOBAL HASH"
                    assert {"primaryKeys", "foreignKeys", "constraints", "distributionKeys"} <= set(detail["unavailable"])
                else:
                    assert detail["nativeSchema"] == "gbasedbt" and label_index["direction"] == "DESC"
                    assert cols["label"]["defaultExpression"] == "'RM Label'", cols["label"]
                    assert cols["active"]["defaultExpression"] == "TRUE", cols["active"]
                    assert cols["qualified_current"]["defaultExpression"] == "CURRENT"
                    assert keys["primaryKeys"][0]["column"] == "id"
                    assert [(key["name"], key["referencedTable"]) for key in keys["foreignKeys"]] == [("public_fk", "customers")]
                    assert any(key["name"] == "positive_amount" and "amount" in key["definition"]
                               for key in keys["constraints"])
                    assert "foreignKeyReferences" in detail["unavailable"] and "hidden_parents" not in json.dumps(detail)
                accepted("native columns, comments, defaults and permission-aware indexes and constraints")

                projected = relation("orders", {"format": "POSTGRESQL"})
                mapping = {column["name"]: column for column in projected["columns"]}
                assert mapping["amount"]["projection"]["type"] in ("numeric(9,2)", "decimal(9,2)")
                assert mapping["label"]["projection"]["reason"] == "CHECK_COLLATION"
                assert mapping["seen_at"]["projection"]["status"] == "REVIEW_REQUIRED"
                if fixture.engine == "8a":
                    assert projected["schema"] == "public" and projected["nativeSchema"] is None
                    assert "CREATE " in relation("order_view")["viewDefinition"]
                    assert relation("select_only_view")["viewDefinition"] is None
                else:
                    assert mapping["raw_bytes"]["nativeType"] == "BLOB"
                    assert mapping["raw_bytes"]["projection"]["type"] == "bytea"
                    assert mapping["seen_at"]["nativeType"] == "DATETIME YEAR TO FRACTION(3)"
                    assert relation("order_view")["viewDefinition"] is None
                    owner_name = "gbase-owner"
                    admin = request("/api/connections", 201, body | {"id": owner_name, "username": "gbasedbt",
                                                                     "credential": fixture.owner_password})
                    owner_pin = {"revision": admin["revision"], "role": "SINK"}
                    view = relation("order_view", owner=True)["viewDefinition"]
                    assert "create view" in view and "A long predicate for a definition split across catalog segments" in view
                    read("relation", scope | {"table": "rm_sink_job"}, 400, owner=True)
                accepted("PostgreSQL projection, restricted view definitions and protected internal objects")
            except BaseException:
                print(fixture.redact((directory / "runtime.log").read_text()[-3800:]).replace(token, "[REDACTED]"))
                raise
            finally:
                process.terminate()
                try:
                    process.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--driver-8a", type=Path)
    parser.add_argument("--driver-8s", type=Path)
    parser.add_argument("--image-8a", default=GBASE_8A)
    parser.add_argument("--image-8s", default=GBASE_8S)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--outbox", action="store_true")
    args = parser.parse_args()
    profiles = [("8a", args.image_8a, args.driver_8a), ("8s", args.image_8s, args.driver_8s)]
    report = {"status": "FAIL", "artifactSha256": sha256(args.artifact), "profiles": {}}
    if not any(driver for _, _, driver in profiles):
        parser.error("at least one vendor JDBC driver path is required")
    try:
        for engine, image, driver in profiles:
            if not driver:
                continue
            entry = {"status": "FAIL", "image": image, "driverSha256": sha256(driver), "checks": []}
            report["profiles"][engine] = entry
            fixture = Fixture(engine, image)
            try:
                entry["databaseVersion"] = fixture.run()
                entry["imageId"] = fixture.image_id
                verify(args, fixture, driver, entry)
                if engine == "8a":
                    sys.path.insert(0,str(Path(__file__).parent/"fixtures/workspace"))
                    from analytical_reader import verify as member_read
                    from controller import controller
                    fixture.sql("INSERT INTO orders (id,label) VALUES (1,'one'),(2,'two');")
                    with controller(args.artifact,driver) as (api,_):
                        member_read(api,"GBASE_8A",fixture.endpoint(),"rm_reader",fixture.reader_password,"rm_catalog","SINK")
                if args.outbox and engine == "8s":
                    # The catalog fixture deliberately has an incompatible rm_sink_job sentinel.
                    fixture.sql("CREATE DATABASE rm_delivery WITH LOG;", db="-")
                    for probe, database in (("JdbcTableProbe.java","rm_delivery"),("JdbcConflictProbe.java","rm_delivery"),("OutboxProbe.java","rm_catalog"),("JdbcDeliveryProbe.java","rm_delivery")):
                        subprocess.run([args.java, "-cp", os.pathsep.join(map(str,(args.artifact,driver))),
                                        Path(__file__).parent/"fixtures/workspace"/probe,"GBASE_8S",
                                        fixture.endpoint(database),"gbasedbt"],
                                       env=os.environ|dict(OUTBOX_PASSWORD=fixture.owner_password),check=True,timeout=80)
                    subprocess.run([sys.executable,Path(__file__).parent/"fixtures/workspace/table_approval.py",
                                    args.artifact,driver,"GBASE_8S",fixture.endpoint("rm_delivery")],
                                   env=os.environ|dict(OUTBOX_PASSWORD=fixture.owner_password),check=True,timeout=80)
                entry["status"] = "PASS"
            finally:
                entry["fixtureRemoved"] = fixture.close()
                assert entry["fixtureRemoved"]
        report["status"] = "PASS"
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
