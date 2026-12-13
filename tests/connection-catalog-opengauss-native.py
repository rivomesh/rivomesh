#!/usr/bin/env python3
"""Qualify saved-connection relation details against an isolated, locally installed openGauss image."""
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
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="opengauss/opengauss-server:latest")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        evidence = {"status": "FAIL", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(), "checks": []}

    name = "rivomesh-catalog-opengauss-" + secrets.token_hex(4)
    owner, reader, focused, outsider = ("Ri8!" + secrets.token_hex(12) for _ in range(4))
    token = secrets.token_hex(24)
    workspace_member = secrets.token_hex(24)
    env = os.environ | {"GS_PASSWORD": owner, "GS_DB": "sync_test", "GS_USERNAME": "sync_test",
                        "GS_HOST_AUTH_METHOD": "sha256", "OTHER_PG_CONF": "password_encryption_type = 2",
                        "RM_OPENGAUSS_CATALOG_TOKEN": token}
    safe = (owner, reader, focused, outsider, token, workspace_member)

    def accepted(label):
        evidence["checks"].append(label)
        print("PASS " + label, flush=True)

    def docker(*argv, sql=None, check=True):
        return subprocess.run(["docker", *argv], input=sql, text=True, capture_output=True, env=env,
                              timeout=60, check=check)

    def execute(sql, check=True):
        return docker("exec", "-i", name, "su", "-", "omm", "-c",
                      "gsql -X -q -A -t -v ON_ERROR_STOP=1 -d sync_test", sql=sql, check=check)

    def wait_for(read, description):
        deadline = time.monotonic() + 80
        while time.monotonic() < deadline:
            try:
                result = read()
                if result:
                    return result
            except (OSError, URLError):
                pass
            time.sleep(0.5)
        raise AssertionError(description + " timed out")

    try:
        docker("run", "--pull", "never", "-d", "--name", name, "--memory", "2600m", "--shm-size", "512m",
               "-p", "127.0.0.1::5432", "-e", "GS_PASSWORD", "-e", "GS_DB", "-e", "GS_USERNAME",
               "-e", "GS_HOST_AUTH_METHOD", "-e", "OTHER_PG_CONF", args.image)

        def started():
            result = docker("exec", name, "sh", "-c", 'test "$(cat /proc/1/comm)" = gaussdb', check=False)
            if result.returncode:
                return None
            native = execute("SELECT version(), current_setting('sql_compatibility');", check=False)
            return native.stdout.strip() if native.returncode == 0 else None

        evidence["databaseVersion"], evidence["compatibility"] = wait_for(started, "isolated openGauss").split("|")
        execute(f"""
CREATE SCHEMA sales AUTHORIZATION sync_test;
CREATE SCHEMA restricted;
CREATE DOMAIN sales.positive_amount AS integer CHECK(VALUE>0);
CREATE TABLE sales.customer(id integer PRIMARY KEY);
CREATE TABLE restricted.backing(id integer PRIMARY KEY);
CREATE TABLE sales."Order & mail"(
  id bigint PRIMARY KEY, customer_id integer CONSTRAINT customer_ref REFERENCES sales.customer(id),
  backing_id integer CONSTRAINT privacy_check REFERENCES restricted.backing(id),
  amount numeric(9,2) DEFAULT 3.25 CONSTRAINT positive_total CHECK(amount>0),
  units tinyint DEFAULT 2, double_units integer GENERATED ALWAYS AS (units * 2) STORED,
  details jsonb, opened date, label varchar2(12), custom sales.positive_amount
);
CREATE UNIQUE INDEX visible_label ON sales."Order & mail"(label);
CREATE INDEX computed_index ON sales."Order & mail"((units+1));
COMMENT ON TABLE sales."Order & mail" IS 'Business orders';
COMMENT ON COLUMN sales."Order & mail".double_units IS 'Computed units';
CREATE VIEW sales."Order view" AS SELECT id FROM restricted.backing;
ALTER VIEW sales."Order view" OWNER TO sync_test;
CREATE TABLE sales."Hidden table"(id integer);
CREATE USER detail_reader PASSWORD '{reader}';
CREATE USER focused_reader PASSWORD '{focused}';
CREATE USER catalog_bystander PASSWORD '{outsider}';
GRANT USAGE ON SCHEMA sales TO detail_reader, focused_reader, catalog_bystander;
GRANT SELECT ON sales."Order & mail", sales.customer, sales."Order view" TO detail_reader;
GRANT SELECT(id, double_units) ON sales."Order & mail" TO focused_reader;
CREATE TABLE public.workspace_probe(id bigint PRIMARY KEY, title text NOT NULL);
INSERT INTO public.workspace_probe VALUES (42, 'fixture');
CREATE VIEW public.workspace_probe_view AS SELECT * FROM public.workspace_probe;
GRANT SELECT ON public.workspace_probe, public.workspace_probe_view TO detail_reader;
""")
        port = docker("port", name, "5432/tcp").stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        with tempfile.TemporaryDirectory(prefix="rivomesh-open-catalog-") as temporary:
            home = Path(temporary)
            with socket.socket() as reservation:
                reservation.bind(("127.0.0.1", 0))
                control = reservation.getsockname()[1]
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                          "authToken": "${RM_OPENGAUSS_CATALOG_TOKEN}", "dataDirectory": str(home / "state"),
                                          "tasksDirectory": str(home / "tasks")}))
            url = f"http://127.0.0.1:{control}"
            http = build_opener(ProxyHandler({}))

            def request(path, body=None, method=None, actor=token):
                headers = {"Authorization": "Bearer " + actor, "Content-Type": "application/json"}
                if body is not None:
                    headers["X-Request-ID"] = "og_catalog_" + secrets.token_hex(12)
                ordinary = Request(url + path, data=None if body is None else json.dumps(body).encode(),
                                   headers=headers, method=method)
                try:
                    response = http.open(ordinary, timeout=18)
                except HTTPError as rejected:
                    response = rejected
                with response:
                    encoded = response.read()
                    assert not any(value.encode() in encoded for value in safe), "Response exposes a credential"
                    return response.status, json.loads(encoded)

            def register(ident, username, credential, role="SINK"):
                status, response = request("/api/connections", {
                    "id": ident, "name": ident, "product": "OPENGAUSS", "username": username,
                    "endpoint": f"jdbc:postgresql://127.0.0.1:{port}/sync_test?sslmode=disable",
                    "credential": credential, "roles": {role: {}},
                })
                assert status == 201, (status, response)
                return response["revision"]

            def get(ident, revision, table, format="NATIVE", **kwargs):
                selection = {"catalog": "sync_test", "schema": "sales", "table": table, "revision": revision,
                             "format": format, "role": "SINK"} | kwargs
                return request("/api/v1/connections/" + ident + "/relation?" + urlencode(selection))

            with (home / "runtime.log").open("w") as log:
                service = subprocess.Popen([args.java, "-Xmx192m", "-jar", str(args.artifact.resolve()), "serve", str(config)],
                                           stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env)
                try:
                    wait_for(lambda: request("/readyz")[0] == 200, "RivoMesh readiness")
                    revision = register("detail", "detail_reader", reader)
                    column_revision = register("column", "focused_reader", focused)
                    absent_revision = register("absent", "catalog_bystander", outsider)
                    owner_revision = register("view-owner", "sync_test", owner)
                    status, response = get("detail", revision, "Order & mail")
                    assert status == 200, (status, response)
                    relation = response["relation"]
                    assert relation["format"] == "NATIVE" and relation["nativeSchema"] == relation["schema"] == "sales"
                    assert relation["comment"] == "Business orders"
                    columns = {column["name"]: column for column in relation["columns"]}
                    assert columns["amount"]["defaultExpression"] == "3.25", columns["amount"]
                    computed = columns["double_units"]
                    assert computed["attributes"] == "GENERATED" and "units" in computed["generatedExpression"]
                    assert "* 2" in computed["generatedExpression"], computed
                    assert computed["comment"] == "Computed units" and computed["defaultExpression"] is None
                    assert columns["id"]["projection"] is None
                    assert "identityAttributes" in relation["unavailable"]
                    accepted("Native openGauss columns preserve exact names, comments, physical types and generated expressions")

                    dependent = relation["constraintsAndIndexes"]
                    assert dependent["primaryKeys"][0]["column"] == "id"
                    references = {key["name"]: key for key in dependent["foreignKeys"]}
                    assert references["customer_ref"]["referencedTable"] == "customer"
                    assert "referencedTable" not in references["privacy_check"] and "foreignKeyReferences" in relation["unavailable"]
                    assert any(c["name"] == "positive_total" and c["type"] == "CHECK" for c in dependent["constraints"])
                    indexes = {i["name"]: i for i in dependent["indexes"]}
                    expression = indexes["computed_index"]["expression"]
                    assert indexes["visible_label"]["unique"] and "units" in expression and "+ 1" in expression
                    accepted("Native keys, expressions and indexes are visible within relation and foreign-reference grants")

                    status, projected = get("detail", revision, "Order & mail", "POSTGRESQL")
                    assert status == 200, projected
                    columns = {c["name"]: c["projection"] for c in projected["relation"]["columns"]}
                    assert columns["units"]["type"] == "smallint" and columns["amount"]["type"] == "numeric(9,2)"
                    assert columns["details"]["type"] == "jsonb" and columns["details"]["status"] == "REVIEW_REQUIRED"
                    assert columns["opened"]["status"] == "REVIEW_REQUIRED" and columns["custom"]["status"] == "UNMAPPED"
                    assert columns["label"]["status"] == "REVIEW_REQUIRED"
                    accepted("PostgreSQL projection marks compatibility-dependent and user-defined types for review")

                    status, limited = get("column", column_revision, "Order & mail")
                    assert status == 200, limited
                    restricted = limited["relation"]
                    assert [c["name"] for c in restricted["columns"]] == ["id", "double_units"]
                    assert restricted["columns"][1]["generatedExpression"] is None and restricted["comment"] is None
                    assert all(not detail for detail in restricted["constraintsAndIndexes"].values())
                    accepted("Column-only privileges return the allowed columns and suppress relation-wide definitions")

                    status, view = get("detail", revision, "Order view")
                    assert status == 200 and view["relation"]["viewDefinition"] is None
                    assert "viewDefinition" in view["relation"]["unavailable"]
                    status, view = get("view-owner", owner_revision, "Order view")
                    assert status == 200 and "restricted.backing" in view["relation"]["viewDefinition"], view
                    assert get("absent", absent_revision, "Order & mail")[0] == 400
                    assert get("detail", revision, "Hidden table")[0] == 400
                    assert get("detail", revision, "order & mail")[0] == 400
                    assert get("detail", revision, "Order & mail", catalog="postgres")[0] == 409
                    accepted("View ownership, schema and table permissions, case and database scope are enforced")

                    read_revision = register("workspace", "detail_reader", reader, role="SOURCE")
                    status, directory = request("/api/accounts")
                    assert status == 200, directory
                    status, active = request("/api/accounts/activate", {"expectedRevision": directory["revision"]})
                    assert status == 200, active
                    status, created = request("/api/accounts", {"expectedRevision": active["revision"],
                        "id": "workspace-reader", "role": "MEMBER", "enabled": True, "token": workspace_member})
                    assert status == 201, created
                    status, granted = request("/api/accounts/workspace-reader/grants", {"expectedRevision": created["revision"],
                        "grants": [{"permission": "WORKSPACE_READ", "scope": "SELECTED", "resourceIds": ["workspace"]}]}, "PUT")
                    assert status == 200, granted
                    status, visible = request("/api/query-connections", actor=workspace_member)
                    assert status == 200 and [row["id"] for row in visible["connections"]] == ["workspace"], visible
                    base = "/api/connections/workspace"
                    status, catalog = request(base + "/query-catalog?" + urlencode({"revision": read_revision}), actor=workspace_member)
                    assert status == 200, catalog
                    assert "workspace_probe" in {table["name"] for table in catalog["relations"]}
                    assert "workspace_probe_view" not in {table["name"] for table in catalog["relations"]}
                    query = {"expectedRevision": read_revision, "queryId": str(uuid4()), "limit": 10,
                             "sql": "SELECT id, title FROM public.workspace_probe WHERE id = ?", "parameters": [42]}
                    status, result = request(base + "/query", query, actor=workspace_member)
                    assert status == 200 and result["rows"] == [["42", "fixture"]], result
                    status, rejected = request(base + "/query", query | {"queryId": str(uuid4()),
                        "sql": "DELETE FROM public.workspace_probe", "parameters": []}, actor=workspace_member)
                    assert status == 403 and rejected["code"] == "CONNECTION_QUERY_READ_ONLY", rejected
                    status, _ = request("/api/accounts/workspace-reader/grants", {"expectedRevision": granted["revision"],
                        "grants": []}, "PUT")
                    assert status == 200
                    assert request("/api/query-connections", actor=workspace_member)[0] == 403
                    accepted("The shared workspace runs a parameterized read with the saved openGauss source login and rejects writes, views and revoked access")
                    evidence["status"] = "PASS"
                finally:
                    service.terminate()
                    try:
                        service.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        service.kill()
                        service.wait(timeout=5)
                    if evidence["status"] != "PASS":
                        print(sanitize((home / "runtime.log").read_text()[-4000:], safe))
    finally:
        if evidence["status"] != "PASS":
            print(sanitize(docker("logs", "--tail", "15", name, check=False).stderr, safe))
        docker("rm", "-f", "-v", name, check=False)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(evidence, indent=2) + "\n")


def sanitize(text, sensitive):
    for value in sensitive:
        text = text.replace(value, "[REDACTED]")
    return text


if __name__ == "__main__":
    main()
