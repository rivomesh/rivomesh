#!/usr/bin/env python3
"""Qualify a disposable Db2 LUW database through saved connections and the RivoMesh SQL workspace."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--endpoint", required=True, help="JCC URL of the disposable Db2 database")
    parser.add_argument("--tls-mismatch-endpoint", help="TLS URL for the same server with a hostname outside the certificate")
    args = parser.parse_args()
    username = os.environ["RIVOMESH_DB2_TEST_USER"]
    password = os.environ["RIVOMESH_DB2_TEST_PASSWORD"]
    reader = os.environ.get("RIVOMESH_DB2_TEST_READER")
    reader_password = os.environ.get("RIVOMESH_DB2_TEST_READER_PASSWORD")
    if bool(reader) != bool(reader_password) or reader and not reader.isalnum():
        parser.error("Provide both reader variables and use an alphanumeric reader account")
    token, wrong_password = (secrets.token_hex(24) for _ in range(2))
    hidden = tuple(value.encode() for value in (token, password, wrong_password, reader_password) if value)
    schema = "RVM_" + secrets.token_hex(4).upper()
    opener = build_opener(ProxyHandler({}))
    port = reserve_port()

    def request(path, document=None):
        entry = Request(
            f"http://127.0.0.1:{port}" + path,
            headers={
                "Authorization": "Bearer " + token, "Content-Type": "application/json",
                "X-Request-ID": secrets.token_hex(12),
            },
            data=None if document is None else json.dumps(document).encode(),
        )
        try:
            response = opener.open(entry, timeout=20)
        except HTTPError as denied:
            response = denied
        with response:
            body = response.read()
            if any(value in body for value in hidden):
                raise AssertionError("The API returned credentials")
            return response.status, json.loads(body)

    def expect(status, path, doc=None):
        actual, body = request(path, doc)
        assert status == actual, (path, status, actual, body)
        return body

    def save(connection_id, user, credential, endpoint=args.endpoint):
        saved = expect(201, "/api/connections", {
            "id": connection_id, "name": connection_id, "product": "IBM_DB2",
            "endpoint": endpoint, "username": user, "credential": credential, "roles": {"SQL": {}},
        })
        assert set(saved["roles"]) == {"SQL"}, saved
        return saved["revision"]

    def workspace(connection_id, operation, revision, **scope):
        base = f"/api/v1/connections/{connection_id}/{operation}"
        return expect(200, base + "?" + urlencode({"revision": revision, "role": "SQL", **scope}))

    def sql(connection_id, revision, database, statement, status=200):
        return expect(status, f"/api/v1/connections/{connection_id}/sql",
                      {"revision": revision, "role": "SQL", "database": database, "sql": statement, "limit": 200})

    with tempfile.TemporaryDirectory(prefix="rivomesh-db2-workspace-") as directory:
        home = Path(directory)
        config = home / "platform.json"
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": port, "autoStart": False, "authToken": "${RM_DB2_WORKSPACE_TOKEN}",
            "dataDirectory": str(home / "state"), "tasksDirectory": str(home / "tasks"),
        }))
        with (home / "runtime.log").open("w") as log:
            runtime = subprocess.Popen(
                [args.java, "-Xmx256m", "-jar", args.artifact.resolve(), "serve", config],
                env=os.environ | {"RM_DB2_WORKSPACE_TOKEN": token}, stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                await_value(lambda: request("/readyz")[0], lambda status: status == 200, "RivoMesh API")
                products = expect(200, "/api/connection-products")
                product = next(product for product in products if product["id"] == "IBM_DB2")
                assert product["nativeSql"] and product["connectionCatalogFormats"] == ["NATIVE"], product
                assert {role["role"] for role in product["roles"]} == {"SOURCE", "SINK", "SQL"}, product

                writer = save("db2-writer", username, password)
                correct = expect(200, "/api/connections/db2-writer/test", {"expectedRevision": writer, "role": "SQL"})
                assert correct["status"] == "REACHABLE", correct
                wrong = save("db2-wrong", username, wrong_password)
                refused = expect(200, "/api/connections/db2-wrong/test", {"expectedRevision": wrong, "role": "SQL"})
                assert refused["status"] == "FAILED" and refused["lastTest"]["code"] == "CONNECTION_AUTHENTICATION_REJECTED", refused
                print("Db2 connection profile and native authentication passed", flush=True)
                if args.tls_mismatch_endpoint:
                    mismatch = save("db2-wrong-hostname", username, password, args.tls_mismatch_endpoint)
                    invalid_certificate = expect(200, "/api/connections/db2-wrong-hostname/test",
                                                 {"expectedRevision": mismatch, "role": "SQL"})
                    assert invalid_certificate["status"] == "FAILED", invalid_certificate
                    print("Db2 TLS accepted the matching hostname and rejected the mismatched hostname", flush=True)

                database = workspace("db2-writer", "sql-databases", writer)
                catalog = database["currentDatabase"]
                assert database["databases"] == [catalog] and catalog, database
                with ExitStack() as cleanup:
                    def create(statement, drop):
                        sql("db2-writer", writer, catalog, statement)
                        cleanup.callback(sql, "db2-writer", writer, catalog, drop)

                    create(f"CREATE SCHEMA {schema}", f"DROP SCHEMA {schema} RESTRICT")
                    create(f"CREATE TABLE {schema}.PARENT(ID BIGINT NOT NULL PRIMARY KEY)", f"DROP TABLE {schema}.PARENT")
                    create(f"""CREATE TABLE {schema}.EVENTS
                        (ID BIGINT NOT NULL, PARENT_ID BIGINT, NOTE VARCHAR(80) DEFAULT 'test',
                         TOTAL DECIMAL(24,4) NOT NULL CHECK (TOTAL >= 0), PRIMARY KEY(ID),
                         FOREIGN KEY(PARENT_ID) REFERENCES {schema}.PARENT(ID))""", f"DROP TABLE {schema}.EVENTS")
                    create(f"CREATE INDEX {schema}.EVENTS_NOTE ON {schema}.EVENTS(NOTE DESC)",
                           f"DROP INDEX {schema}.EVENTS_NOTE")
                    create(f"CREATE VIEW {schema}.EVENT_VIEW AS SELECT ID, NOTE FROM {schema}.EVENTS",
                           f"DROP VIEW {schema}.EVENT_VIEW")
                    sql("db2-writer", writer, catalog,
                        f"INSERT INTO {schema}.EVENTS(ID, TOTAL) VALUES (1, 12345678901234567890.1250);")
                    selected = workspace("db2-writer", "sql-catalog", writer, catalog=catalog, limit=1)
                    assert selected["items"] and all(not item["name"].startswith("SYS") for item in selected["items"]), selected
                    relations = workspace("db2-writer", "sql-catalog", writer, catalog=catalog, schema=schema)
                    assert {item["name"] for item in relations["items"]} == {"PARENT", "EVENTS", "EVENT_VIEW"}, relations
                    relation = workspace("db2-writer", "sql-relation", writer, catalog=catalog, schema=schema,
                                         table="EVENTS")["relation"]
                    assert [column["nativeType"] for column in relation["columns"]] == [
                        "BIGINT", "BIGINT", "VARCHAR(80)", "DECIMAL(24,4)"], relation
                    details = relation["constraintsAndIndexes"]
                    assert details["primaryKeys"][0]["column"] == "ID", details
                    assert details["foreignKeys"][0]["referencedTable"] == "PARENT", details
                    assert any(index["name"] == "EVENTS_NOTE" for index in details["indexes"]), details
                    assert details["constraints"][0]["expression"], details
                    view = workspace("db2-writer", "sql-relation", writer, catalog=catalog, schema=schema,
                                     table="EVENT_VIEW")["relation"]
                    assert view["viewDefinition"] and view["type"] == "VIEW", view

                    reader_id, reader_revision = "db2-writer", writer
                    if reader:
                        sql("db2-writer", writer, catalog, f"GRANT CONNECT ON DATABASE TO USER {reader}")
                        sql("db2-writer", writer, catalog, f"GRANT SELECT ON TABLE {schema}.EVENTS TO USER {reader}")
                        reader_id, reader_revision = "db2-reader", save("db2-reader", reader, reader_password)
                        sql(reader_id, reader_revision, catalog,
                            f"INSERT INTO {schema}.EVENTS(ID, TOTAL) VALUES (2, 1)", 422)
                    query = sql(reader_id, reader_revision, catalog,
                                f"SELECT ID, NOTE, TOTAL FROM {schema}.EVENTS ORDER BY ID; -- typed in the editor")
                    assert query["automaticLimit"] == 100, query
                    assert query["results"][0]["rows"] == [["1", "test", "12345678901234567890.1250"]], query
                    explicit = sql(reader_id, reader_revision, catalog,
                                   f"SELECT ID FROM {schema}.EVENTS FETCH FIRST 1 ROW ONLY")
                    assert explicit.get("automaticLimit") is None, explicit
                    print("Db2 native catalog, SQL row limit, committed write and role permissions passed", flush=True)
            finally:
                runtime.terminate()
                try:
                    runtime.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    runtime.kill()
                    runtime.wait(timeout=5)


if __name__ == "__main__":
    main()
