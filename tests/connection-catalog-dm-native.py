#!/usr/bin/env python3
"""Qualify DM8's saved-connection catalog with a supplied vendor JDBC driver and restricted native grants."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--driver", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="dm8:dm8_20250924_rev288894_HWarm_kylin10_64")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(), "checks": []}
    with args.driver.open("rb") as driver:
        report["driverSha256"] = hashlib.file_digest(driver, "sha256").hexdigest()
    name = "rivomesh-catalog-dm-" + secrets.token_hex(4)
    owner, reader = ("Rm8@" + secrets.token_hex(12) for _ in range(2))
    token = secrets.token_hex(24)
    environment = os.environ | {"SYSDBA_PWD": owner, "SYSSSO_PWD": owner, "SYSAUDITOR_PWD": owner,
                                "RM_DM_CATALOG_TOKEN": token}

    def clean(value):
        for secret in (owner, reader, token):
            value = value.replace(secret, "[REDACTED]")
        return value

    def docker(*parameters, sql=None, check=True):
        output = subprocess.run(["docker", *parameters], input=sql, text=True, capture_output=True,
                                env=environment, timeout=65)
        if check and output.returncode:
            raise RuntimeError(clean(output.stdout + output.stderr))
        return output

    def sql(statement):
        result = docker("exec", "-i", name, "bash", "-ec",
                        'exec /opt/dmdbms/bin/disql -S "SYSDBA/\\"$SYSDBA_PWD\\"@127.0.0.1:5236"',
                        sql="SET DEFINE OFF;\nSET HEADING OFF;\n" + statement + "\nEXIT;\n")
        if re.search(r"\[-[0-9]+\]", result.stdout + result.stderr):
            raise RuntimeError(clean(result.stdout + result.stderr))
        return result.stdout

    def wait_for(read, label, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                value = read()
                if value:
                    return value
            except (URLError, OSError):
                pass
            time.sleep(0.4)
        raise AssertionError(label + " did not become ready")

    def accepted(label):
        report["checks"].append(label)
        print("PASS " + label, flush=True)

    files = Path(__file__).resolve().parent / "dm"
    try:
        docker("run", "-d", "--pull", "never", "--name", name, "--memory", "2g", "--cpus", "1",
               "-p", "127.0.0.1::5236", "--entrypoint", "/bin/bash",
               "--health-cmd", "/bin/bash /fixture/health.sh", "--health-interval", "3s",
               "-v", f"{files / 'start.sh'}:/fixture/start.sh:ro", "-v", f"{files / 'health.sh'}:/fixture/health.sh:ro",
               "-e", "SYSDBA_PWD", "-e", "SYSSSO_PWD", "-e", "SYSAUDITOR_PWD", "-e", "UNICODE_FLAG=1",
               "-e", "CASE_SENSITIVE=1", "-e", "BLANK_PAD_MODE=1", "-e", "PAGE_SIZE=32", "-e", "BUFFER=128",
               "-e", "TIME_ZONE=+00:00", args.image, "/fixture/start.sh")
        wait_for(lambda: docker("inspect", "--format", "{{.State.Health.Status}}", name, check=False).stdout.strip()
                 == "healthy", "DM8", 90)
        raw_version = sql("SELECT BANNER FROM V$VERSION WHERE BANNER LIKE 'DM Database Server%';")
        report["databaseVersion"] = next(line.strip().split(maxsplit=1)[1] for line in raw_version.splitlines()
                                         if "DM Database Server" in line)
        report["profile"] = "DM8/UTF8/case-sensitive/native-mode"
        sql(f'''
CREATE USER CATALOG_SALES IDENTIFIED BY "{owner}";
CREATE USER CATALOG_HIDDEN IDENTIFIED BY "{owner}";
CREATE USER CATALOG_READER IDENTIFIED BY "{reader}";
GRANT CREATE SESSION TO CATALOG_READER;
CREATE TABLE CATALOG_SALES.CUSTOMER(ID BIGINT PRIMARY KEY);
INSERT INTO CATALOG_SALES.CUSTOMER VALUES(1);
INSERT INTO CATALOG_SALES.CUSTOMER VALUES(9007199254740993);
COMMIT;
CREATE TABLE CATALOG_HIDDEN.BACKING(ID BIGINT PRIMARY KEY);
CREATE TABLE CATALOG_SALES."Order & mail"(
 ID BIGINT PRIMARY KEY, CUSTOMER_ID BIGINT CONSTRAINT PUBLIC_FK REFERENCES CATALOG_SALES.CUSTOMER(ID),
 PRIVATE_ID BIGINT CONSTRAINT PRIVATE_FK REFERENCES CATALOG_HIDDEN.BACKING(ID),
 AMOUNT DECIMAL(9,2) DEFAULT 3.25 CONSTRAINT POSITIVE_TOTAL CHECK(AMOUNT>0),
 LABEL VARCHAR(32 CHAR), DATA_BYTES BLOB, OPENED TIMESTAMP(3));
COMMENT ON TABLE CATALOG_SALES."Order & mail" IS 'DM8 orders';
COMMENT ON COLUMN CATALOG_SALES."Order & mail".LABEL IS 'Display label';
CREATE INDEX CATALOG_SALES.LABEL_INDEX ON CATALOG_SALES."Order & mail"(LABEL);
CREATE VIEW CATALOG_SALES.PUBLIC_VIEW AS SELECT ID FROM CATALOG_SALES."Order & mail";
CREATE TABLE CATALOG_SALES.HIDDEN_TABLE(ID BIGINT);
GRANT SELECT ON CATALOG_SALES."Order & mail" TO CATALOG_READER;
GRANT SELECT ON CATALOG_SALES.CUSTOMER TO CATALOG_READER;
GRANT SELECT ON CATALOG_SALES.PUBLIC_VIEW TO CATALOG_READER;
''')
        address = docker("port", name, "5236/tcp").stdout.splitlines()[0].strip()
        with tempfile.TemporaryDirectory(prefix="rivomesh-dm-catalog-") as temporary:
            fixture = Path(temporary)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                control = listener.getsockname()[1]
            config = fixture / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                          "authToken": "${RM_DM_CATALOG_TOKEN}", "dataDirectory": str(fixture / "data"),
                                          "tasksDirectory": str(fixture / "tasks")}))
            opener = build_opener(ProxyHandler({}))

            def request(path, body=None):
                query = Request(f"http://127.0.0.1:{control}{path}",
                                data=None if body is None else json.dumps(body).encode(),
                                headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
                try:
                    result = opener.open(query, timeout=15)
                except HTTPError as failure:
                    result = failure
                with result:
                    payload = result.read()
                    assert not any(credential.encode() in payload for credential in (owner, reader, token))
                    return result.status, json.loads(payload)

            classpath = os.pathsep.join((str(args.artifact.resolve()), str(args.driver.resolve())))
            with (fixture / "runtime.log").open("w") as log:
                process = subprocess.Popen([args.java, "-Xmx192m", "-cp", classpath, "io.github.rivomesh.Main", "serve", config],
                                           stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=environment)
                try:
                    wait_for(lambda: request("/readyz")[0] == 200, "RivoMesh", 20)
                    status, saved = request("/api/connections", {
                        "id": "dm-native", "name": "DM catalog fixture", "product": "DM",
                        "endpoint": "jdbc:dm://" + address, "username": "CATALOG_READER", "credential": reader,
                        "roles": {"SINK": {}},
                    })
                    assert status == 201, (status, saved)
                    pin = {"revision": saved["revision"], "role": "SINK"}

                    def read(operation, selection):
                        return request("/api/v1/connections/dm-native/" + operation + "?" + urlencode(pin | selection))

                    status, page = read("catalog", {})
                    assert status == 200 and [database["name"] for database in page["items"]] == ["DAMENG"], page
                    status, page = read("catalog", {"catalog": "DAMENG", "schema": "CATALOG_SALES", "limit": 1})
                    assert status == 200 and page["next"], page
                    status, rest = read("catalog", {"catalog": "DAMENG", "schema": "CATALOG_SALES", "after": page["next"]})
                    assert status == 200 and "HIDDEN_TABLE" not in {table["name"] for table in rest["items"]}, rest
                    scope = {"catalog": "DAMENG", "schema": "CATALOG_SALES", "table": "Order & mail"}
                    assert read("relation", scope | {"table": "ORDER & MAIL"})[0] == 400
                    assert read("relation", scope | {"catalog": "UNBOUND"})[0] == 409
                    assert read("relation", scope | {"schema": "CATALOG_HIDDEN", "table": "BACKING"})[0] == 400
                    accepted("DM8 read-only catalog pagination honors database scope, exact identifiers and native table grants")

                    status, result = read("relation", scope)
                    assert status == 200, (status, result)
                    detail = result["relation"]
                    assert detail["nativeSchema"] == "CATALOG_SALES" and detail["comment"] == "DM8 orders", detail
                    columns = {column["name"]: column for column in detail["columns"]}
                    assert columns["AMOUNT"]["defaultExpression"] == "3.25"
                    assert columns["LABEL"]["nativeType"] == "VARCHAR(32 CHAR)" and columns["LABEL"]["comment"] == "Display label"
                    keys = detail["constraintsAndIndexes"]
                    assert keys["primaryKeys"][0]["column"] == "ID"
                    assert any(index["name"] == "LABEL_INDEX" for index in keys["indexes"]), keys
                    assert any(c["name"] == "POSITIVE_TOTAL" and c["type"] == "CHECK" for c in keys["constraints"])
                    fks = {fk["name"]: fk for fk in keys["foreignKeys"]}
                    assert fks["PUBLIC_FK"]["referencedTable"] == "CUSTOMER"
                    assert "referencedTable" not in fks["PRIVATE_FK"] and "foreignKeyReferences" in detail["unavailable"]
                    accepted("Native DM columns, comments, defaults, indexes and constraints reflect permitted dictionary metadata")

                    status, result = read("relation", scope | {"format": "POSTGRESQL"})
                    assert status == 200, result
                    mapping = {column["name"]: column["projection"] for column in result["relation"]["columns"]}
                    assert mapping["AMOUNT"]["type"] == "numeric(9,2)" and mapping["DATA_BYTES"]["type"] == "bytea"
                    assert mapping["LABEL"]["status"] == "REVIEW_REQUIRED" and mapping["OPENED"]["status"] == "REVIEW_REQUIRED"
                    status, view = read("relation", scope | {"table": "PUBLIC_VIEW"})
                    assert status == 200 and "SELECT ID FROM" in view["relation"]["viewDefinition"], view
                    accepted("PostgreSQL projection preserves decimal scale and treats DM string and temporal semantics conservatively")
                    statement = "SELECT ID FROM CATALOG_SALES.CUSTOMER ORDER BY ID LIMIT 1 OFFSET 1"
                    status, result = request("/api/v1/connections/dm-native/sql",pin | {"sql":statement,"limit":10})
                    assert status == 200, (status, result.get("code"))
                    assert result["results"][0]["rows"] == [["9007199254740993"]]
                    accepted("DM8 saved reader preserves BIGINT values through paginated native SQL")
                    report["status"] = "PASS"
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                    if report["status"] != "PASS":
                        print(clean((fixture / "runtime.log").read_text()[-4200:]))
    finally:
        docker("rm", "-f", "-v", name, check=False)
        report["fixtureRemoved"] = docker("inspect", name, check=False).returncode != 0
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
