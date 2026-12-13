#!/usr/bin/env python3
"""Rehearse a governance release, cold restore and rollback with disposable Docker state."""

import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
CSV = runpy.run_path(str(ROOT / "tests/csv-native.py"))
verify = runpy.run_path(str(ROOT / "deploy/development/verify.py"))["verify"]


def docker(*args, env=None, check=True):
    return subprocess.run(["docker", *map(str, args)], env=os.environ | (env or {}), check=check,
                          capture_output=True, text=True, timeout=90)


def rehearsal(args, scratch, report):
    tag = "rivomesh-governance-" + secrets.token_hex(6)
    app, pg, source_volume, restored_volume = (tag + suffix for suffix in ("-ctl", "-pg", "-state", "-restore"))
    admin, member, password = (secrets.token_hex(24) for _ in range(3))
    image = docker("image", "inspect", "--format", "{{.Id}}", args.runtime_image).stdout.strip()
    config = scratch / "platform.json"
    config.write_text(json.dumps({"bind": "0.0.0.0", "port": 8080, "accessMode": "MANAGED",
        "authToken": "${RIVOMESH_TOKEN}", "sessions": {"rememberBrowser": True, "secureCookie": False},
        "tasksDirectory": "/app/data/tasks", "dataDirectory": "/app/data/controller", "autoStart": False}))
    files = scratch / "csv/fixture"
    files.mkdir(parents=True)
    sample = files / "manual.csv"
    sample.write_bytes(CSV["CSV_INPUT"].encode("utf-8"))
    sample_hash = CSV["digest"](sample)
    token_file = scratch / "controller.env"
    token_file.write_text("RIVOMESH_TOKEN=" + admin + "\n")
    opener = build_opener(ProxyHandler({}))
    origin = None

    def request(path, body=None, expected=200, *, actor=None, method=None, cookie=None, include_headers=False):
        headers = {"Cookie": cookie} if cookie else {"Authorization": "Bearer " + (actor or admin)}
        if body is not None:
            headers.update({"Origin": origin, "Content-Type": "application/json",
                            "X-Request-ID": "release_" + secrets.token_hex(10)})
        req = Request(origin + path, data=json.dumps(body).encode() if body is not None else None,
                      method=method, headers=headers)
        try:
            response = opener.open(req, timeout=15)
        except HTTPError as failure:
            response = failure
        with response:
            result = json.load(response)
            allowed = (expected,) if isinstance(expected, int) else expected
            assert response.status in allowed, (path, response.status, result.get("code"))
            return (result, response.headers) if include_headers else result

    def start(artifact, volume):
        nonlocal origin
        mounts = []
        for path, dest in ((config, "/etc/fixture-platform.json"), (artifact, "/app/rivomesh.jar"),
                           (args.csv_provider, "/app/csv.jar"), (files.parent, "/fixture")):
            mounts.extend(("--mount", f"type=bind,source={path},target={dest},readonly"))
        docker("run", "-d", "--pull=never", "--name", app, "--network", tag, "-p", "127.0.0.1::8080",
               "-e", "RIVOMESH_TOKEN", "-e", "RIVOMESH_CSV_ROOT=/fixture",
               "--mount", f"type=volume,source={volume},target=/app/data", *mounts,
               "--entrypoint", "java", image, "-cp", "/app/rivomesh.jar:/app/csv.jar",
               "io.github.rivomesh.Main", "serve", "/etc/fixture-platform.json", env={"RIVOMESH_TOKEN": admin})
        address = docker("port", app, "8080/tcp").stdout.strip()
        origin = "http://" + address
        CSV["wait_for"]("Docker fixture controller failed to start", lambda: request("/readyz")["status"] == "UP", seconds=60)
        attached = docker("inspect", "--format",
                          '{{range .Mounts}}{{if eq .Destination "/app/data"}}{{.Name}}{{end}}{{end}}', app)
        assert attached.stdout.strip() == volume

    def stop():
        docker("stop", "-t", "10", app)
        docker("rm", app)

    checks = report["checks"]
    baseline = scratch / "before.json"

    def compare(artifact, path=baseline):
        evidence = scratch / "comparison.json"
        verify(baseline=path, expected_artifact=CSV["digest"](artifact), strict_checkpoints=True,
               origin=origin, container=app, token_file=token_file, output=evidence)
        result = json.loads(evidence.read_text())
        assert result["comparedTaskCount"] == result["comparedBoundTaskCount"] == 1
        assert not result["changedTasksSkipped"]

    try:
        docker("network", "create", tag)
        docker("volume", "create", source_volume)
        docker("run", "-d", "--pull=never", "--name", pg, "--network", tag, "-e", "POSTGRES_PASSWORD",
               CSV["POSTGRES_IMAGE"], env={"POSTGRES_PASSWORD": password})
        CSV["wait_for"]("PostgreSQL fixture is unavailable", lambda: docker("exec", pg, "pg_isready", "-h",
                       "127.0.0.1", "-U", "postgres", check=False).returncode == 0, seconds=40)
        start(args.previous_artifact, source_volume)
        source = CSV["save"](request, "fixture-csv", "CSV", "csv://local/fixture", ("SOURCE",))
        target = CSV["save"](request, "fixture-pg", "POSTGRESQL", f"jdbc:postgresql://{pg}:5432/postgres",
                             ("SINK",), password)
        task = CSV["config"]("release-csv-copy", "LOCAL", {"type": "CSV", "connectorKind": "FILE_SNAPSHOT", "jdbc": {}},
                             "csv", ["manual"], {"product": "POSTGRESQL", "metadataSchema": "release_meta",
                                                 "mappings": {"csv": "release_data"}})
        assert CSV["managed_run"](request, task, source, target, None)["rows"] == len(CSV["DATA"])
        task_path = "/api/tasks/" + task["pipelineId"]
        CSV["wait_for"]("CSV fixture worker did not settle after the snapshot",
                        lambda: request(task_path)["workerState"] == "SNAPSHOT_DONE", seconds=45)
        actor = "release-reader"
        account = request("/api/accounts")
        account = request("/api/accounts", {"expectedRevision": account["revision"], "id": actor,
            "role": "MEMBER", "token": member, "enabled": True}, expected=201)
        account = request("/api/accounts/roles/csv-read", {"expectedRevision": account["revision"], "name": "CSV reader",
            "members": [actor], "grants": [{"permission": "WORKSPACE_READ", "scope": "SELECTED",
                                           "resourceIds": [source["id"]]}]}, method="PUT")
        request("/api/accounts/" + actor + "/grants", {"expectedRevision": account["revision"], "grants": [
            {"permission": "CONNECTION_READ", "scope": "SELECTED", "resourceIds": [target["id"]]},
        ]}, method="PUT")
        session, headers = request("/api/session", {}, actor=member, include_headers=True)
        cookie = headers["Set-Cookie"].split(";", 1)[0]
        csv_path = "/api/connections/fixture-csv/file-preview"
        preview = {"revision": source["revision"], "sql": "SELECT * FROM manual LIMIT 10"}

        def inspect():
            current = request("/api/session", cookie=cookie)
            assert current["id"] == session["id"] and current["expiresAt"] == session["expiresAt"]
            assert [row["id"] for row in request("/api/query-connections", actor=member)["connections"]] == [source["id"]]
            assert [row["id"] for row in request("/api/connection-status", actor=member)["connections"]] == [target["id"]]
            rows = request(csv_path, preview, actor=member)["rows"]
            assert sorted(rows, key=lambda row: row[0]) == CSV["DATA"]
            request("/api/connections/fixture-pg/file-preview?" + urlencode({"revision": target["revision"]}),
                    expected=403, actor=member)
            db_rows = CSV["native_pg"](pg, "postgres", "SELECT json_agg(json_build_array(id,label,detail) ORDER BY id)"
                                       " FROM release_data.manual")
            assert json.loads(db_rows) == CSV["DATA"] and CSV["digest"](sample) == sample_hash

        inspect()
        verify(capture=baseline, origin=origin, container=app, token_file=token_file)
        stop()
        start(args.artifact, source_volume)
        compare(args.artifact)
        inspect()
        checks.append("Upgrade preserves separate role and direct grants, browser session, task receipts and CSV content")

        connection = "/api/connections/fixture-csv"
        archived = request(connection + "/archive", {"expectedRevision": source["revision"]})
        assert archived["archivedAt"] and archived["revision"] == source["revision"]
        assert request(csv_path, preview, actor=member, expected=409)["code"] == "CONNECTION_QUERY_PROFILE_UNAVAILABLE"
        assert not request("/api/query-connections", actor=member)["connections"]
        restored = request(connection + "/restore", {"expectedRevision": source["revision"]})
        assert "archivedAt" not in restored and restored["revision"] == source["revision"]
        inspect()
        checks.append("Archiving and restoring the original CSV binding preserves its revision and rechecks workspace visibility")

        invalid = json.loads(baseline.read_text())
        invalid[task["pipelineId"]]["revision"] = "different-revision"
        drift = scratch / "drift.json"
        drift.write_text(json.dumps(invalid))
        try:
            compare(args.artifact, drift)
        except RuntimeError as failure:
            assert "revision or desired state changed" in str(failure)
        else:
            raise AssertionError("Strict verification accepted task drift")
        checks.append("The live strict deployment gate rejects task revision drift")

        stop()
        docker("volume", "create", restored_volume)
        docker("run", "--rm", "--pull=never", "--user", "0:0", "--network", "none", "--entrypoint", "sh",
               "--mount", f"type=volume,source={source_volume},target=/source,readonly",
               "--mount", f"type=volume,source={restored_volume},target=/restore", image,
               "-ec", "cp -a /source/. /restore/")
        start(args.artifact, restored_volume)
        compare(args.artifact)
        inspect()
        checks.append("A cold backup restored to a new volume passes the original grant and checkpoint baseline")
        stop()
        start(args.previous_artifact, restored_volume)
        compare(args.previous_artifact)
        inspect()
        checks.append("The original artifact can reopen and verify that restored volume")
        stop()
    finally:
        docker("rm", "-f", "-v", app, pg, check=False)
        docker("network", "rm", tag, check=False)
        docker("volume", "rm", source_volume, restored_volume, check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("previous-artifact", "artifact", "csv-provider"):
        parser.add_argument("--" + name, required=True, type=lambda path: Path(path).resolve(strict=True))
    parser.add_argument("--runtime-image", required=True, help="Existing local RivoMesh development image")
    parser.add_argument("--output", required=True, type=Path, help="New evidence JSON file")
    args = parser.parse_args()
    report = {"status": "FAIL", "artifactSha256": CSV["digest"](args.artifact),
              "previousArtifactSha256": CSV["digest"](args.previous_artifact),
              "providerSha256": CSV["digest"](args.csv_provider), "checks": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as file:
        try:
            with tempfile.TemporaryDirectory(prefix="rivomesh-governance-") as directory:
                rehearsal(args, Path(directory), report)
            report["status"] = "PASS"
            print("WORKSPACE_GOVERNANCE_DEPLOYMENT_PASSED")
        finally:
            json.dump(report, file, indent=2)
            file.write("\n")


if __name__ == "__main__":
    main()
