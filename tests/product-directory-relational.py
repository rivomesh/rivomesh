#!/usr/bin/env python3
"""Check all roles of a new relational product using one frozen core and an optional JAR."""

import argparse
from contextlib import ExitStack
import copy
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
from urllib.error import HTTPError
from urllib.parse import urlencode


HELPERS = runpy.run_path(str(Path(__file__).with_name("message-connector-external.py")))
command, wait_for, launch, stop, free_origin, request, check_logo = (
    HELPERS[key] for key in ("command", "wait_for", "launch", "stop", "free_origin", "auth_request", "check_logo")
)

def digest(path):
    with path.open("rb") as content:
        return hashlib.file_digest(content, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("java", "core", "plugin", "output"):
        parser.add_argument("--" + key, required=True, type=Path)
    parser.add_argument("--product", required=True)
    args = parser.parse_args()
    product = args.product
    core, plugin, output = (path.resolve() for path in (args.core, args.plugin, args.output))
    output.mkdir(parents=True, mode=0o700)
    original = digest(core)
    data = output / "database"
    data.mkdir()
    token, password = secrets.token_hex(24), secrets.token_hex(24)
    origin = free_origin()
    h2_port = free_origin().rsplit(":", 1)[-1]
    platform = output / "platform.json"
    platform.touch(mode=0o600)
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[-1]),
        "authToken": token, "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller"),
        "pollMillis": 500, "sessions": {"secureCookie": False}}))

    def api(path, body=None):
        try:
            return request(origin, token, path, body)
        except HTTPError as failure:
            raise RuntimeError(f"{path}: {failure.code}: {failure.read().decode()}") from failure

    def controller(label, module=None):
        process = launch(args.java, core, platform, output / (label + ".log"), module)
        try:
            wait_for("Controller readiness", lambda: api("/readyz"))
        except BaseException:
            stop(process)
            raise
        return process

    def endpoint(database):
        return f"jdbc:h2:tcp://127.0.0.1:{h2_port}/{database}"

    def sql(database, query):
        return command(str(args.java), "-cp", str(core), "org.h2.tools.Shell", "-url", endpoint(database),
                       "-user", "sa", "-password", password, "-sql", query, "-list", check=False).stdout

    def save(database, roles):
        return api("/api/connections", {"id": database, "name": database, "endpoint": endpoint(database),
            "product": product, "username": "sa", "credential": password, "roles": {role: {} for role in roles}})

    def reference(connection, role):
        return {key: connection[key] for key in ("id", "revision")} | {"role": role}

    with ExitStack() as check:
        check.callback(stop, controller("without-plugin"))
        assert product not in {item["id"] for item in api("/api/connection-products")}

    task = {"formatVersion": 1, "nodeId": "directory-test", "pipelineId": "directory-relational-snapshot",
        "source": {"type": product, "connectorKind": "DATABASE_SOURCE", "clusterId": "directory-source",
                   "database": "SOURCE", "topology": "SINGLE"},
        "databases": ["PUBLIC"], "sourceTables": {"PUBLIC": ["ORDERS"]},
        "journal": {"mode": "EXTERNAL", "product": product, "namespace": "journal"},
        "targets": [{"id": "target", "product": product, "connectorKind": "JDBC", "metadataSchema": "sync_meta",
                     "syncMode": "SNAPSHOT_ONLY", "mappings": {"PUBLIC": "snapshot_copy"}}]}
    with ExitStack() as check:
        server_log = check.enter_context((output / "h2.log").open("w"))
        check.callback(stop, subprocess.Popen([args.java, "-Dh2.bindAddress=127.0.0.1", "-cp", core,
            "org.h2.tools.Server", "-tcp", "-tcpPort", h2_port, "-baseDir", data, "-ifNotExists"],
            stdout=server_log, stderr=subprocess.STDOUT))
        wait_for("H2 server", lambda: "H2_OK" in sql("source", "SELECT 'H2_OK'"))
        assert "Error" not in sql("source", "CREATE TABLE PUBLIC.ORDERS (ID BIGINT PRIMARY KEY, NOTE VARCHAR(64));"
                                  "INSERT INTO PUBLIC.ORDERS VALUES (1, 'directory snapshot');")
        for database in ("target", "journal"):
            assert "H2_OK" in sql(database, "SELECT 'H2_OK'")

        cli_task = copy.deepcopy(task)
        cli_task["source"].update(jdbc={"url": endpoint("source")}, username="sa", password=password)
        cli_task["targets"][0].update(url=endpoint("target"), username="sa", password=password)
        cli_task["journal"].update(url=endpoint("journal"), username="sa", password=password)
        cli_file = output / "check.json"
        cli_file.touch(mode=0o600)
        check.callback(cli_file.unlink)
        application = [str(args.java), "-cp", os.pathsep.join((str(core), str(plugin))), "io.github.rivomesh.Main"]
        cli_file.write_text(json.dumps(cli_task))
        cli_result = command(*application, "check", str(cli_file), check=False)
        assert cli_result.returncode == 0, cli_result.stderr
        cli_task["journal"]["product"] = "H2_DATABASE"
        cli_file.write_text(json.dumps(cli_task))
        rejected = command(*application, "check", str(cli_file), check=False)
        assert rejected.returncode != 0 and "JDBC_TARGET_PROFILE_UNSUPPORTED" in rejected.stderr, rejected.stderr

        check.callback(stop, controller("with-plugin", plugin))
        catalog = next(item for item in api("/api/connection-products") if item["id"] == product)
        assert {row["role"] for row in catalog["roles"]} == {"SOURCE", "SINK", "SQL"}, catalog
        assert catalog["journalConnection"] and catalog["journalConnector"]
        assert catalog["jdbcConnector"]["taskPairing"] == {"sourceProducts": [product], "modes": ["SNAPSHOT_ONLY"],
                                                           "externalJournalProducts": [product]}
        check_logo(origin, catalog["jdbcConnector"]["logo"])
        assert any(row["id"] == product and row["role"] == "JOURNAL" for row in api("/api/capabilities"))
        source, target, journal = save("source", ["SOURCE", "SQL"]), save("target", ["SINK"]), save("journal", ["SINK"])
        workspace = {"revision": source["revision"], "role": "SQL"}
        rows = api("/api/v1/connections/source/catalog?" + urlencode(workspace))["items"]
        assert rows and rows[0]["name"] == "SOURCE", rows
        sql_reply = api("/api/v1/connections/source/sql", workspace | {"sql": "SELECT NOTE FROM PUBLIC.ORDERS", "limit": 1})
        assert sql_reply["results"][0]["rows"] == [["directory snapshot"]]
        bindings = {"source": reference(source, "SOURCE"), "targets": {"target": reference(target, "SINK")},
                    "journal": reference(journal, "SINK")}
        api("/api/v1/tasks", {"config": task, "bindings": bindings})
        location = "/api/tasks/" + task["pipelineId"]
        revision = api(location)["revision"]
        api(location + "/actions", {"action": "START", "expectedRevision": revision})
        wait_for("New relational product snapshot", lambda: "directory snapshot" in
                 sql("target", 'SELECT "NOTE" FROM "snapshot_copy"."ORDERS" WHERE "ID"=1'))
        journal_rows = sql("journal", 'SELECT PIPELINE_ID FROM "journal"."rm_job"')
        assert task["pipelineId"] in journal_rows, journal_rows

    assert digest(core) == original
    (output / "evidence.json").write_text(json.dumps({"product": product, "coreSha256": original,
        "verified": ["absent without JAR", "all roles", "workspace", "product logo", "CLI pairing",
                     "managed snapshot", "external journal"]}))
    platform.unlink()
    print("PRODUCT_DIRECTORY_RELATIONAL_ACCEPTED", flush=True)


if __name__ == "__main__":
    main()
