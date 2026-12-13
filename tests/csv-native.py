#!/usr/bin/env python3
"""Verify the external CSV provider with real PostgreSQL and disposable worker data."""

import argparse
from contextlib import contextmanager
import copy
import csv
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (helpers[name] for name in ("command", "wait_for", "stop", "port"))
PRODUCT = "CSV"
FILE_ENDPOINT = "csv://local/fixture"
POSTGRES_IMAGE = "postgres:17.12"
DATA = [["1", '中文, "quote"', "line one\nline two"], ["2", "", None], ["3", r"\N", "literal"]]
CSV_INPUT = 'id,label,detail\r\n1,"中文, ""quote""","line one\nline two"\r\n2,,\\N\r\n3,"\\N",literal\r\n'


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def fingerprint_file(path):
    return {"sha256": digest(path), "inode": path.stat().st_ino}


def config(job, mode, source, namespace, tables, target):
    return {"formatVersion": 1, "pipelineId": job, "nodeId": "csv-fixture", "chunkSize": 1,
            "source": {"clusterId": job, "topology": "SINGLE", **source},
            "databases": [namespace], "sourceTables": {namespace: tables},
            "targets": [{"id": "target-1", "syncMode": "SNAPSHOT_ONLY", **target}],
            "journal": {"mode": mode, "namespace": job.replace("-", "_") + "_journal"}}


def resolved(spec, endpoints, password, output):
    task = copy.deepcopy(spec)
    source = task["source"]
    if source["type"] == PRODUCT:
        source.setdefault("jdbc", {})["url"] = FILE_ENDPOINT
    else:
        source["postgresql"]["url"] = endpoints["source"]
        source.update(username="postgres", password=password)
    target = task["targets"][0]
    if target["product"] == PRODUCT:
        target["url"] = FILE_ENDPOINT
    else:
        target.update(url=endpoints["destination"], username="postgres", password=password)
    journal = task["journal"]
    if journal["mode"] == "LOCAL":
        journal["path"] = str(output / (task["pipelineId"] + "-journal"))
    else:
        journal.update(product="POSTGRESQL", url=endpoints["journal"], username="postgres", password=password)
    return task


@contextmanager
def controller(java, classpath, configuration, env, label, output, token, address):
    with (output / (label + ".log")).open("w") as log:
        process = subprocess.Popen([java, "-Xmx256m", "-cp", classpath,
                                    "io.github.rivomesh.Main", "serve", configuration],
                                   cwd=ROOT, env=env | {"RM_CSV_FIXTURE_TOKEN": token},
                                   stdout=log, stderr=subprocess.STDOUT)

        def request(path, body=None, expected=200, *, actor=None, method=None):
            headers = {"Authorization": "Bearer " + (actor or token)}
            if body is not None:
                headers.update({"Content-Type": "application/json", "X-Request-ID": "csv_" + secrets.token_hex(8)})
            req = Request(f"http://127.0.0.1:{address}" + path, headers=headers,
                          data=None if body is None else json.dumps(body).encode(), method=method)
            try:
                response = urlopen(req, timeout=15)
            except HTTPError as failure:
                response = failure
            with response:
                payload = json.load(response)
                allowed = (expected,) if isinstance(expected, int) else expected
                assert response.status in allowed, (path, response.status, payload)
                return payload

        try:
            wait_for("Controller failed to start", lambda: request("/readyz")["status"] == "UP")
            yield request
        finally:
            stop(process)


def save(request, identifier, product, endpoint, roles, password=None):
    body = {"id": identifier, "name": identifier, "product": product, "endpoint": endpoint,
            "roles": {role: {} for role in roles}}
    if password:
        body.update(username="postgres", credential=password)
    return request("/api/connections", body, expected=201)


def lock(connection, role):
    return {"id": connection["id"], "revision": connection["revision"], "role": role}


def managed_run(request, config, source, target, journal_connection):
    job = config["pipelineId"]
    bindings = {"source": lock(source, "SOURCE"), "targets": {"target-1": lock(target, "SINK")}}
    if config["journal"]["mode"] == "EXTERNAL":
        bindings["journal"] = lock(journal_connection, "SINK")
    request("/api/v1/tasks", {"config": config, "bindings": bindings}, expected=(200, 201, 202))
    task = request("/api/tasks/" + job)
    request("/api/tasks/" + job + "/actions", {"action": "START", "expectedRevision": task["revision"]},
            expected=(200, 202))

    def completed():
        task = request("/api/tasks/" + job)
        status = task.get("status") or {}
        return status if status.get("phase") == "SNAPSHOT_DONE" else None

    status = wait_for(job + " did not finish its snapshot", completed, seconds=90)
    assert status.get("pending_transactions") == 0, status
    retained = request("/api/tasks/" + job + "/configuration")["config"]["connectionBindings"]
    assert retained == bindings, retained
    return {"phase": status["phase"], "rows": int(status["snapshot_rows"]), "boundRoles": sorted(bindings)}


def workspace(request, connection, files):
    root = f"/api/v1/connections/{connection['id']}"
    scope = {"role": "SOURCE", "revision": connection["revision"]}
    catalog = request(root + "/catalog?" + urlencode(scope | {"catalog": "csv"}))
    assert set(files) <= {item["name"] for item in catalog["items"]}, catalog
    for name in files:
        result, = request(root + "/sql", scope | {"sql": f"SELECT * FROM {name}", "limit": 10})["results"]
        assert result["columns"] == ["id", "label", "detail"], result
        assert sorted(result["rows"], key=lambda row: row[0]) == DATA, result
    request(root + "/sql", scope | {"sql": "SELECT * FROM unavailable.outside", "limit": 10}, expected=(400, 403, 409, 422))


def verify_logo(address, path, installed):
    assert not urlsplit(path).netloc and path.startswith("/connector-logo/"), path
    url = f"http://127.0.0.1:{address}" + path
    if installed:
        with urlopen(url, timeout=10) as response:
            assert response.headers.get_content_type() == "image/png"
            assert response.read(8) == b"\x89PNG\r\n\x1a\n"
    else:
        try:
            with urlopen(url, timeout=10):
                raise AssertionError("CSV logo remained available after removing its provider")
        except HTTPError as failure:
            assert failure.code == 404, failure


def native_pg(container, database, statement):
    return command("docker", "exec", container, "psql", "-XqtA", "-U", "postgres", "-d", database,
                   "-v", "ON_ERROR_STOP=1", "-c", statement).stdout.strip()


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--provider", required=True, type=Path)
    parser.add_argument("--support-provider", action="append", type=Path, default=[],
                        help="Provider needed by both launches, for example PostgreSQL on an external core")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--browser", type=Path, help="Chrome binary for connection and wizard checks")
    parser.add_argument("--require-verified", action="store_true", help="Require verified role and workspace capability badges")
    args = parser.parse_args()
    java, artifact, plugin, output = (path.resolve() for path in (args.java, args.artifact, args.provider, args.output))
    hashes = {"artifactSha256": digest(artifact), "providerSha256": digest(plugin)}
    output.mkdir(parents=True)
    root = output / "csv"
    files = root / "fixture"
    files.mkdir(parents=True)
    (files / "manual.csv").write_bytes(CSV_INPUT.encode("utf-8"))
    (files / "duplicate.csv").write_bytes(b"id,label,detail\r\n1,first,one\r\n1,duplicate,two\r\n")
    (output / "tasks").mkdir()
    env = os.environ | {"RIVOMESH_CSV_ROOT": str(root)}
    password = secrets.token_hex(18)
    token = secrets.token_hex(32)
    container = "rivomesh-csv-" + secrets.token_hex(5)
    support = [path.resolve(strict=True) for path in args.support_provider]
    base_classpath = os.pathsep.join(map(str, (artifact, *support)))
    classpath = os.pathsep.join((base_classpath, str(plugin)))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": address,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "accessMode": "MANAGED", "autoStart": False, "sessions": {"secureCookie": False},
        "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller")}))
    cli_file = output / "preflight.json"
    fault_file = output / "publication-fault.json"
    pg = {"type": "POSTGRESQL", "database": "source",
          "postgresql": {"publication": "fixture_pub", "slotPrefix": "fixture_csv"}}
    csv_source = {"type": PRODUCT, "connectorKind": "FILE_SNAPSHOT", "jdbc": {}}
    all_tasks = []
    reports = {}
    published = {}
    missing = {}
    browser = None
    native_receipts = {}
    try:
        command("docker", "run", "-d", "--name", container, "-p", "127.0.0.1::5432", "-e",
                f"POSTGRES_PASSWORD={password}", POSTGRES_IMAGE, "-c", "wal_level=logical")
        wait_for("PostgreSQL did not become reachable", lambda: command("docker", "exec", container,
                 "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0)
        databases = ("source", "destination", "journal")
        for database in databases:
            command("docker", "exec", container, "createdb", "-U", "postgres", database)
        endpoints = {database: f"jdbc:postgresql://127.0.0.1:{port(container, 5432)}/{database}"
                     for database in databases}
        native_pg(container, "source", r"""
            CREATE SCHEMA fixture;
            CREATE TABLE fixture.orders(id int PRIMARY KEY,label text NOT NULL,detail text);
            ALTER TABLE fixture.orders REPLICA IDENTITY FULL;
            INSERT INTO fixture.orders VALUES
                (1,$v$中文, "quote"$v$,$v$line one
line two$v$),(2,'',NULL),(3,$v$\N$v$,'literal');
            CREATE PUBLICATION fixture_pub FOR TABLE fixture.orders;
        """)

        def pg_snapshot_receipts(label):
            return json.loads(native_pg(container, "destination", f"""
                SELECT json_agg(json_build_array(table_id, snapshot_id, snapshot_state, next_part, row_count)
                                ORDER BY table_id)
                  FROM csv_{label}_meta.rm_sink_table
                 WHERE pipeline_id = 'csv-in-{label}' AND subscription_id = 'target-1'
            """))

        def cli(action, configuration, include_plugin=True, timeout=60):
            cli_file.write_text(json.dumps(configuration))
            packages = classpath if include_plugin else base_classpath
            return subprocess.run([java, "-Xmx256m", "-cp", packages,
                                   "io.github.rivomesh.Main", action, cli_file], cwd=ROOT, env=env,
                                  capture_output=True, text=True, timeout=timeout)

        for label, mode in (("local", "LOCAL"), ("external", "EXTERNAL")):
            export = config(f"csv-out-{label}", mode, pg, "fixture", ["orders"], {
                "product": PRODUCT, "connectorKind": "FILE_SNAPSHOT", "mappings": {"fixture": label}})
            imported = config(f"csv-in-{label}", mode, csv_source, "csv", ["manual", f"{label}__orders"], {
                "product": "POSTGRESQL", "metadataSchema": f"csv_{label}_meta", "mappings": {"csv": f"csv_{label}"}})
            all_tasks.append((label, export, imported))
        assert not (files / "local__orders.csv").exists()
        first_export = resolved(all_tasks[0][1], endpoints, password, output)
        preview = cli("check", first_export)
        assert preview.returncode == 0, preview.stderr
        assert not (files / "local__orders.csv").exists()
        rejected = copy.deepcopy(all_tasks[0][2])
        rejected["sourceTables"]["csv"] = ["duplicate"]
        invalid = cli("check", resolved(rejected, endpoints, password, output))
        assert "CSV_DUPLICATE_KEY" in invalid.stderr + invalid.stdout and invalid.returncode != 0
        assert native_pg(container, "destination", "SELECT to_regnamespace('csv_local') IS NULL") == "t"
        for direction, spec in zip(("export", "import"), all_tasks[0][1:]):
            result = cli("check", resolved(spec, endpoints, password, output), include_plugin=False)
            diagnostic = result.stdout + result.stderr
            error_code = "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED"
            assert result.returncode != 0 and error_code in diagnostic, diagnostic
            missing[direction] = error_code

        with controller(java, classpath, platform, env, "with-provider", output, token, address) as request:
            products = {item["id"]: item for item in request("/api/connection-products")}
            descriptor = products[PRODUCT]["fileConnector"]
            assert descriptor["available"] and descriptor["external"] and descriptor["namespace"] == "csv", descriptor
            accepted_badges = {"VERIFIED"} if args.require_verified else {"AVAILABLE", "VERIFIED"}
            badges = {row["role"]: row for row in request("/api/capabilities") if row["id"] == PRODUCT}
            assert set(badges) == {"SOURCE", "SINK"}, badges
            for row in badges.values():
                assert all(row[key] in accepted_badges for key in ("status", "connectionSetup", "sqlWorkspace",
                                                                  "taskJournal", "journalConnection")), row
            logo = descriptor["logo"]
            verify_logo(address, logo, installed=True)
            saved = save(request, "fixture-csv", PRODUCT, FILE_ENDPOINT, ("SOURCE", "SINK", "SQL"))
            source = save(request, "fixture-pg-source", "POSTGRESQL", endpoints["source"], ("SOURCE",), password)
            destination = save(request, "fixture-pg-sink", "POSTGRESQL", endpoints["destination"], ("SINK",), password)
            journal = save(request, "fixture-pg-journal", "POSTGRESQL", endpoints["journal"], ("SINK",), password)
            member = secrets.token_hex(32)
            accounts = request("/api/accounts")
            accounts = request("/api/accounts", {"expectedRevision": accounts["revision"], "id": "file-reviewer",
                                                 "role": "MEMBER", "enabled": True, "token": member}, expected=201)
            request("/api/accounts/file-reviewer/grants", {
                "expectedRevision": accounts["revision"],
                "grants": [{"permission": "WORKSPACE_READ", "scope": "SELECTED", "resourceIds": ["fixture-csv"]}],
            }, method="PUT")
            scoped = request("/api/query-connections", actor=member)["connections"]
            assert [(row["id"], row["filePreview"]) for row in scoped] == [("fixture-csv", True)], scoped
            file_preview = "/api/connections/fixture-csv/file-preview"
            listed = request(file_preview + "?" + urlencode({"revision": saved["revision"]}), actor=member)
            assert ["manual"] in listed["rows"], listed
            result = request(file_preview, {"revision": saved["revision"],
                                           "sql": "SELECT * FROM manual LIMIT 2"}, actor=member)
            assert len(result["rows"]) == 2, result
            request(file_preview, {"revision": saved["revision"], "sql": "DELETE FROM manual"}, expected=(400, 409), actor=member)
            request("/api/connections/fixture-pg-source/file-preview?" + urlencode({"revision": source["revision"]}),
                    expected=403, actor=member)
            for role in ("SOURCE", "SINK"):
                probe = request("/api/connections/fixture-csv/test", {"role": role, "expectedRevision": saved["revision"]})
                assert "CONNECTION_REACHABLE" in json.dumps(probe), probe
            for label, export, imported in all_tasks:
                filename = f"{label}__orders"
                assert not (files / (filename + ".csv")).exists()
                reports[label] = {"export": managed_run(request, export, source, saved, journal)}
                published[filename] = fingerprint_file(files / (filename + ".csv"))
                preview = cli("check", resolved(imported, endpoints, password, output))
                assert preview.returncode == 0, preview.stderr
                reports[label]["import"] = managed_run(request, imported, saved, destination, journal)
                for tablename in ("manual", filename):
                    rows = native_pg(container, "destination", "SELECT json_agg(json_build_array(id,label,detail) ORDER BY id)"
                                     f" FROM csv_{label}.{tablename}")
                    assert json.loads(rows) == DATA, rows
                assert reports[label]["export"]["rows"] == len(DATA), reports[label]
                assert reports[label]["import"]["rows"] == len(DATA) * 2, reports[label]
                native_receipts[label] = pg_snapshot_receipts(label)
                assert len(native_receipts[label]) == 2
                assert all(row[1] and row[2:] == ["COMPLETE", len(DATA), len(DATA)] for row in native_receipts[label])
            workspace(request, saved, ["manual", *published])
            path = files / "local__orders.csv"
            with path.open(encoding="utf-8", newline="") as result:
                rows = list(csv.DictReader(result))
            assert len(rows) == len(DATA) and {row["id"]: row["label"] for row in rows}["1"] == DATA[0][1], rows
            if args.browser:
                browser_run = subprocess.run(["node", ROOT / "tests/ui/browser-file-provider.mjs", args.browser.resolve(),
                                              f"http://127.0.0.1:{address}", output / "browser"], cwd=ROOT,
                                             env=env | {"RM_FILE_BROWSER_TOKEN": token,
                                                 "RM_FILE_BROWSER_PG_SOURCE": source["id"],
                                                 "RM_FILE_BROWSER_PG_SINK": destination["id"],
                                                 "RM_FILE_BROWSER_CSV_ENDPOINT": FILE_ENDPOINT},
                                             capture_output=True, text=True, timeout=120)
                (output / "browser.log").write_text(browser_run.stdout + browser_run.stderr)
                browser_run.check_returncode()
                assert "BROWSER_FILE_PROVIDER_BIDIRECTIONAL_SAVED" in browser_run.stdout
                assert "BROWSER_FILE_WORKSPACE_PREVIEW" in browser_run.stdout
                browser = {"bidirectionalWizard": True, "workspacePreview": True}

        with controller(java, base_classpath, platform, env, "without-provider", output, token, address) as request:
            verify_logo(address, logo, installed=False)
            current = request("/api/tasks")
            invalid = json.dumps(current.get("invalidConfigs"))
            assert "NOT_INSTALLED" in invalid and "csv-out-local" in invalid and "csv-in-local" in invalid, current
        assert all(fingerprint_file(files / (filename + ".csv")) == proof for filename, proof in published.items())
        with controller(java, classpath, platform, env, "restored-provider", output, token, address) as request:
            for label, export, imported in all_tasks:
                for task in (export, imported):
                    state = request("/api/tasks/" + task["pipelineId"])["status"]
                    assert state["phase"] == "SNAPSHOT_DONE" and state["pending_transactions"] == 0, state
                assert pg_snapshot_receipts(label) == native_receipts[label]
                reports[label]["nativeReceiptsRetained"] = True
        assert all(fingerprint_file(files / (filename + ".csv")) == proof for filename, proof in published.items())
        classes = output / "classes"
        classes.mkdir()
        command(java.with_name("javac"), "--release", "21", "-cp", classpath, "-d", classes,
                ROOT / "tests/csv/CsvPublicationNative.java")
        fault_classpath = os.pathsep.join((str(classes), classpath))
        for label, export, _ in all_tasks:
            fault = copy.deepcopy(export)
            fault["pipelineId"] = f"csv-fault-{label}"
            fault["journal"]["namespace"] = f"csv_fault_{label}_journal"
            fault["targets"][0]["mappings"]["fixture"] = f"fault_{label}"
            fault_file.write_text(json.dumps(resolved(fault, endpoints, password, output)))
            proof = output / f"publication-{label}.json"
            published_file = files / f"fault_{label}__orders.csv"
            for step in ("interrupt", "resume"):
                run = subprocess.run([java, "-Xmx256m", "-cp", fault_classpath,
                                      "io.github.rivomesh.CsvPublicationNative", step, fault_file, proof],
                                     cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
                (output / f"publication-{label}-{step}.log").write_text(run.stdout + run.stderr)
                run.check_returncode()
                if step == "interrupt":
                    before = fingerprint_file(published_file)
                else:
                    assert fingerprint_file(published_file) == before
                    assert "CSV_PUBLICATION_RECEIPT_RECOVERED" in run.stdout
            reports[label]["publicationRecovery"] = json.loads(proof.read_text()) | {"sameFile": True}
        assert hashes == {"artifactSha256": digest(artifact), "providerSha256": digest(plugin)}
        (output / "manifest.json").write_text(json.dumps({"status": "PASS", **hashes,
            "postgresImage": POSTGRES_IMAGE, "journals": reports, "workspace": True,
            "missingProvider": missing, "verifiedFiles": published,
            "sameOriginLogo": True, "duplicateKeyRejected": True, "browser": browser,
            "roleBadges": {role: row["status"] for role, row in badges.items()}}, indent=2) + "\n")
        print("CSV_NATIVE_SNAPSHOTS_ACCEPTED " + hashes["artifactSha256"], flush=True)
    finally:
        cli_file.unlink(missing_ok=True)
        fault_file.unlink(missing_ok=True)
        command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
