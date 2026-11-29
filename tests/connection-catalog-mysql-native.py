#!/usr/bin/env python3
"""Verify the versioned catalog with a fresh MySQL server and a read-only connection."""
import argparse
import hashlib
import json
import os
from pathlib import Path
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
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="mysql:8.4.13")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest()}
    name = "rivomesh-dw-catalog-" + secrets.token_hex(5)
    root, password, token = (secrets.token_hex(24) for _ in range(3))
    env = os.environ | {"MYSQL_ROOT_PASSWORD": root, "MYSQL_PWD": root, "RM_CATALOG_TOKEN": token}

    def docker(*command, data=None, timeout=60):
        return subprocess.run(["docker", *command], env=env, input=data, check=True,
                              timeout=timeout, text=True, capture_output=True).stdout.strip()

    def sql(statement):
        return docker("exec", "-i", "-e", "MYSQL_PWD", name, "mysql", "--user=root",
                      "--batch", "--skip-column-names", data=statement)

    def eventually(operation):
        for _ in range(120):
            try:
                if observed := operation():
                    return observed
            except (OSError, URLError, subprocess.CalledProcessError):
                pass
            time.sleep(.5)
        raise AssertionError("Fixture startup timed out")

    server = None
    try:
        docker("run", "-d", "--rm", "--name", name, "-e", "MYSQL_ROOT_PASSWORD", "-p", "127.0.0.1::3306", args.image)
        report["databaseVersion"] = eventually(lambda: sql("SELECT VERSION();"))
        sql(f"""
CREATE DATABASE workspace_catalog;
CREATE DATABASE hidden_catalog;
CREATE TABLE hidden_catalog.orders(id bigint);
CREATE TABLE workspace_catalog.customer(id bigint unsigned PRIMARY KEY);
CREATE TABLE workspace_catalog.orders(
  id bigint unsigned PRIMARY KEY, parent_id bigint unsigned,
  quantity integer NOT NULL DEFAULT 2 COMMENT 'quantity <raw>',
  calculated integer GENERATED ALWAYS AS (quantity * 2) STORED,
  delta_time TIME, KEY ix_quantity (quantity),
  CONSTRAINT fk_parent FOREIGN KEY(parent_id) REFERENCES workspace_catalog.customer(id),
  CONSTRAINT chk_quantity CHECK(quantity > 0)
) COMMENT 'Order details';
CREATE VIEW workspace_catalog.order_view AS SELECT id,quantity FROM workspace_catalog.orders;
CREATE USER 'catalog_reader'@'%' IDENTIFIED BY '{password}';
GRANT SELECT, SHOW VIEW ON workspace_catalog.* TO 'catalog_reader'@'%';
""")
        mysql_port = docker("port", name, "3306/tcp").splitlines()[0].rsplit(":", 1)[-1]
        with tempfile.TemporaryDirectory(prefix="rivomesh-catalog-api-") as directory:
            home = Path(directory)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": port, "authToken": "${RM_CATALOG_TOKEN}",
                                          "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks")}))
            with (home / "application.log").open("w") as log:
                server = subprocess.Popen([args.java, "-Xmx192m", "-jar", str(args.artifact.resolve()),
                                           "serve", str(config)], env=env, stdout=log, stderr=log)
                try:
                    address = f"http://127.0.0.1:{port}"
                    client = build_opener(ProxyHandler({}))

                    def request(route, document=None, auth=True):
                        headers = {"Authorization": "Bearer " + token} if auth else {}
                        if document is not None:
                            headers["Content-Type"] = "application/json"
                        request = Request(address + route, headers=headers,
                                          data=None if document is None else json.dumps(document).encode())
                        try:
                            result = client.open(request, timeout=12)
                        except HTTPError as error:
                            result = error
                        with result:
                            return result.status, json.load(result)

                    eventually(lambda: request("/readyz", auth=False)[0] == 200)
                    path = "/api/v1/connections/test-mysql"
                    status, connection = request("/api/connections", {
                        "id": "test-mysql", "product": "MYSQL", "name": "Catalog fixture",
                        "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}?sslMode=REQUIRED",
                        "username": "catalog_reader", "credential": password, "roles": {"SOURCE": {"expectedVersion": report["databaseVersion"].split("-")[0]}}})
                    assert status == 201 and password not in json.dumps(connection), status
                    expected = report["databaseVersion"].split("-")[0]
                    assert connection["roles"]["SOURCE"]["expectedVersion"] == expected, connection
                    status, tested = request("/api/connections/test-mysql/test",
                                             {"expectedRevision": connection["revision"], "role": "SOURCE"})
                    assert status == 200 and tested["lastTest"]["serverVersion"] == expected, (status, tested)
                    assert password not in json.dumps(tested), status
                    scope = {"revision": connection["revision"], "role": "SOURCE"}
                    status, tree = request(path + "/catalog?" + urlencode(scope))
                    assert status == 200 and "hidden_catalog" not in [value["name"] for value in tree["items"]], tree
                    scope |= {"catalog": "workspace_catalog", "table": "orders"}
                    status, envelope = request(path + "/relation?" + urlencode(scope | {"format": "POSTGRESQL"}))
                    assert status == 200, envelope
                    detail = envelope["relation"]
                    columns = {column["name"]: column for column in detail["columns"]}
                    assert detail["nativeSchema"] is None and detail["schema"] == "public"
                    assert detail["comment"] == "Order details"
                    native_bigint = "bigint(20) unsigned" if report["databaseVersion"].startswith("5.7.") else "bigint unsigned"
                    assert columns["id"]["nativeType"] == native_bigint, columns["id"]
                    assert columns["id"]["projection"]["type"] == "numeric(20,0)"
                    assert columns["quantity"]["defaultExpression"] == "2" and "<raw>" in columns["quantity"]["comment"]
                    assert columns["calculated"]["generatedExpression"]
                    assert columns["delta_time"]["projection"]["reason"] == "MYSQL_TIME_IS_SIGNED_DURATION"
                    objects = detail["constraintsAndIndexes"]
                    assert objects["primaryKeys"][0]["column"] == "id"
                    assert any(item["name"] == "fk_parent" for item in objects["foreignKeys"])
                    assert any(item["name"] == "ix_quantity" for item in objects["indexes"])
                    status, view = request(path + "/relation?" + urlencode(scope | {"table": "order_view"}))
                    assert status == 200 and "select" in view["relation"]["viewDefinition"].lower(), view
                    assert request(path + "/relation?" + urlencode(scope | {"catalog": "hidden_catalog"}))[0] == 400
                    assert request(path + "/relation?" + urlencode(scope), auth=False)[0] == 401
                    report["status"] = "PASS"
                    report["checks"] = ["catalog grants", "native comments, defaults and expression", "keys and indexes",
                                        "view definition", "PG projection and lossy condition", "authentication", "saved and detected version"]
                finally:
                    server.terminate()
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
    finally:
        subprocess.run(["docker", "stop", "-t", "5", name], env=env, capture_output=True, timeout=30)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print("PASS exact MySQL V1 catalog, native relation details and PostgreSQL projection")


if __name__ == "__main__":
    main()
