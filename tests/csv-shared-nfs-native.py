#!/usr/bin/env python3
"""Verify shared CSV previews using independent Docker nodes and real NFS mounts."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from uuid import uuid4

NETWORK = runpy.run_path(str(Path(__file__).with_name("ratis-network.py")))
NODES = NETWORK["NODES"]
PORT = NETWORK["PORT"]
INGRESS, PRIMARY, ALTERNATE = "mesh-c", "mesh-b", "mesh-a"
NFS_IMAGE = "ghcr.io/kubernetes-sigs/nfs-ganesha:v6.5"
SEED_IMAGE = "alpine:3.21.2"
ORIGIN = "http://127.0.0.1:8080"
CSV_ROOT = "/fixture-dataset"
NFS_CONFIG = """
NFS_CORE_PARAM {
    Protocols = 4;
    Enable_UDP = false;
    Enable_NLM = false;
    Enable_RQUOTA = false;
    Allow_Set_Io_Flusher_Fail = true;
}
NFSv4 { Graceless = true; }
EXPORT {
    Export_Id = 1; Path = /export; Pseudo = /; Access_Type = RO;
    Transports = TCP; Protocols = 4; Squash = Root_Squash; SecType = sys;
    FSAL { Name = VFS; }
}
LOG { Default_Log_Level = WARN; }
"""
NFS_START = """
mkdir -p /usr/local/var/run/ganesha /usr/local/var/lib/nfs/ganesha /var/run/ganesha /var/lib/nfs/ganesha
exec /usr/local/bin/ganesha.nfsd -F -L STDOUT -f /config/ganesha.conf
"""


def docker(*args, input=None, env=None, timeout=45, check=True):
    return subprocess.run(["docker", *map(str, args)], input=input, text=True, env=os.environ | (env or {}),
                          timeout=timeout, check=check, capture_output=True)


def await_result(description, read, accepted, seconds=50):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        last = read()
        if accepted(last):
            return last
        time.sleep(1)
    status, response, _ = last
    raise AssertionError((description, status, response.get("code"), response.get("executorNodeId"),
                          len(response.get("rows", []))))


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def exercise(args, scratch, report):
    tag = "rivo-csv-nfs-" + secrets.token_hex(6)
    server = tag + "-nfs"
    seed = tag + "-seed"
    export = tag + "-export"
    containers = {node: tag + "-" + node for node in NODES}
    state = {node: containers[node] + "-state" for node in NODES}
    mounts = {node: containers[node] + "-nfs" for node in (PRIMARY, ALTERNATE)}
    wrong = tag + "-other-nfs"
    bootstrap, password = (secrets.token_urlsafe(32) for _ in range(2))
    command_key = base64.b64encode(secrets.token_bytes(32)).decode()
    dataset, other_dataset = str(uuid4()), str(uuid4())
    correct_csv = "id,description\n1,shared-storage\n2,matching-dataset\n"
    expected = [["1", "shared-storage"], ["2", "matching-dataset"]]
    credentials = [bootstrap, password, command_key]
    admin = None
    config = scratch / "ganesha.conf"
    config.write_text(NFS_CONFIG)
    NETWORK["certificates"](scratch, NODES)

    def record(description):
        report["checks"].append(description)
        print("PASS", description, flush=True)

    def request(node, path, body=None, method=None, token=None, anonymous=False):
        # Curl reads its configuration on stdin so credentials stay out of process arguments.
        config = [("url", ORIGIN + path), ("request", method or ("GET" if body is None else "POST"))]
        if token:
            config.append(("header", "Authorization: Bearer " + token))
        elif admin and not anonymous:
            cookie, csrf = admin
            config.extend([("header", "Cookie: " + cookie), ("header", "X-CSRF-Token: " + csrf)])
        if body is not None:
            config.extend([("header", "Origin: " + ORIGIN), ("header", "Content-Type: application/json"),
                           ("header", "X-Request-ID: nfs_fixture_" + secrets.token_hex(9)),
                           ("data-raw", json.dumps(body))])
        options = "\n".join(key + " = " + json.dumps(value) for key, value in config) + "\n"
        result = docker("exec", "-i", containers[node], "curl", "--max-time", "24", "-sS", "-i", "--config", "-",
                        input=options, timeout=29, check=False)
        if result.returncode:
            return 0, {"code": "FIXTURE_ENDPOINT_UNREACHABLE"}, {}
        headers, content = result.stdout.split("\n\n", 1)
        lines = headers.splitlines()
        return int(lines[0].split()[1]), json.loads(content), {
            key.lower(): value.strip() for key, value in (line.split(":", 1) for line in lines[1:])}

    def check(node, path, body=None, method=None, token=None, anonymous=False, status=200):
        actual, data, headers = request(node, path, body, method, token, anonymous)
        assert actual == status, (node, path, status, actual, data.get("code"))
        return data, headers

    def ready(node):
        await_result("Ratis fixture control plane did not start", lambda: request(node, "/readyz", anonymous=True),
                     lambda reply: reply[0] == 200 and reply[1].get("status") == "UP")

    def administrators_login():
        nonlocal admin
        session, headers = check(INGRESS, "/api/session/password", {"id": "fixture-admin", "password": password},
                                 anonymous=True)
        admin = (headers["set-cookie"].split(";", 1)[0], session["csrfToken"])
        credentials.extend(admin)

    def reader(name, nodes, connection_id):
        token = secrets.token_hex(24)
        credentials.append(token)
        directory, _ = check(INGRESS, "/api/accounts")
        check(INGRESS, "/api/accounts", {"expectedRevision": directory["revision"], "id": name,
                                        "role": "MEMBER", "enabled": True, "nodeIds": nodes, "token": token}, status=201)
        administrators_login()
        directory, _ = check(INGRESS, "/api/accounts")
        check(INGRESS, "/api/accounts/" + name + "/grants", {"expectedRevision": directory["revision"],
              "grants": [{"permission": "WORKSPACE_READ", "scope": "SELECTED", "resourceIds": [connection_id]}]},
              method="PUT")
        administrators_login()
        return token

    def start(node, volume=None):
        settings = scratch / node / "platform.json"
        if not settings.exists():
            settings.write_text(json.dumps({
                "bind": "127.0.0.1", "port": 8080, "accessMode": "MANAGED", "autoStart": False,
                "tasksDirectory": "/app/data/tasks", "dataDirectory": "/app/data/controller",
                "sessions": {"secureCookie": False},
                "cluster": {"id": tag, "nodeId": node, "heartbeatMillis": 300, "leaseMillis": 5000, "ratis": {
                    "peerAddresses": {peer: f"{peer}:{PORT}" for peer in NODES},
                    "commandKey": "${RIVOMESH_NFS_FIXTURE_KEY}", "managedAccess": True,
                    "bootstrapCodeSha256": hashlib.sha256(bootstrap.encode()).hexdigest(),
                    "tls": {"certificate": "peer.pem", "privateKey": "peer.key", "caCertificate": "ca.pem"}}}}))
        options = ["--mount", f"type=bind,source={args.artifact},target=/app/fixture-runtime.jar,readonly",
                   "--mount", f"type=bind,source={args.csv_provider},target=/app/fixture-csv.jar,readonly",
                   "--mount", f"type=bind,source={settings.parent},target=/fixture,readonly",
                   "--mount", f"type=volume,source={state[node]},target=/app/data",
                   "-e", "RIVOMESH_NFS_FIXTURE_KEY", "-e", "RIVOMESH_CSV_ROOT=" + CSV_ROOT]
        if volume:
            options += ["--mount", f"type=volume,source={volume},target={CSV_ROOT},readonly,volume-nocopy"]
        docker("run", "-d", "--pull=never", "--name", containers[node], "--network", tag, "--network-alias", node,
               "--no-healthcheck", "--memory", "512m", *options, "--entrypoint", "java", args.runtime_image,
               "-Xmx192m", "-XX:ActiveProcessorCount=2", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
               "-cp", "/app/fixture-runtime.jar:/app/fixture-csv.jar", "io.github.rivomesh.Main",
               "serve", "/fixture/platform.json", env={"RIVOMESH_NFS_FIXTURE_KEY": command_key})

    def nfs_mount(volume, address, directory):
        docker("volume", "create", "--driver", "local", "--opt", "type=nfs",
               "--opt", f"o=addr={address},nfsvers=4.0,proto=tcp,ro,nosharecache", "--opt", "device=:/" + directory, volume)

    def inspect_mount(node, volume, directory):
        mounts_info = json.loads(docker("inspect", "--format", "{{json .Mounts}}", containers[node]).stdout)
        attached = next(mount for mount in mounts_info if mount["Destination"] == CSV_ROOT)
        controller_data = next(mount for mount in mounts_info if mount["Destination"] == "/app/data")
        assert attached["Name"] == volume and not attached["RW"] and controller_data["Name"] == state[node]
        lines = docker("exec", containers[node], "cat", "/proc/self/mountinfo").stdout.splitlines()
        entry = next(line for line in lines if line.split()[4] == CSV_ROOT)
        assert " - nfs4 :/" + directory + " " in entry and "vers=4.0" in entry
        namespace = docker("exec", containers[node], "readlink", "/proc/self/ns/mnt").stdout.strip()
        address = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                         containers[node]).stdout.strip()
        return {"device": entry.split()[2], "type": "nfs4", "mount": volume, "export": directory,
                "controllerVolume": controller_data["Name"], "mountNamespace": namespace, "address": address,
                "readOnly": True}

    try:
        docker("network", "create", "--internal", tag)
        docker("volume", "create", export)
        seed_script = """
mkdir -p /export/shared/reports /export/other/reports
printf '%s\n' "$1" >/export/shared/reports/.rivomesh-dataset-id
printf '%s\n' "$2" >/export/other/reports/.rivomesh-dataset-id
cat >/export/shared/reports/orders.csv
printf 'id,description\n1,wrong-dataset\n' >/export/other/reports/orders.csv
"""
        docker("run", "--rm", "-i", "--pull=never", "--name", seed, "--network", "none",
               "--mount", f"type=volume,source={export},target=/export", SEED_IMAGE,
               "sh", "-ec", seed_script, "seed", dataset, other_dataset, input=correct_csv)
        docker("run", "-d", "--pull=never", "--name", server, "--network", tag, "--cap-add", "DAC_READ_SEARCH",
               "--mount", f"type=volume,source={export},target=/export,readonly",
               "--mount", f"type=bind,source={config},target=/config/ganesha.conf,readonly",
               "--entrypoint", "/bin/sh", NFS_IMAGE, "-ec", NFS_START)
        address = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", server).stdout.strip()
        for mount in mounts.values():
            nfs_mount(mount, address, "shared")
        nfs_mount(wrong, address, "other")
        for node in NODES:
            docker("volume", "create", state[node])
            start(node, mounts.get(node))
        for node in NODES:
            ready(node)
        details = {node: inspect_mount(node, mounts[node], "shared") for node in (PRIMARY, ALTERNATE)}
        for field in ("device", "controllerVolume", "mountNamespace", "address"):
            values = {row[field] for row in details.values()}
            assert len(values) == 2 and "" not in values, (field, details)
        report["mounts"] = details
        record("Independent Docker control volumes and read-only NFSv4 mounts expose the same export")

        check(INGRESS, "/api/setup", {"id": "fixture-admin", "code": bootstrap, "password": password},
              anonymous=True, status=201)
        administrators_login()
        connection_id = "network-shared-csv"
        connection, _ = check(INGRESS, "/api/connections", {"id": connection_id, "name": "Network shared reports",
            "product": "CSV", "roles": {"SOURCE": {}},
            "endpoint": f"csv://local/reports?datasetId={dataset}&preferredNode={PRIMARY}"}, status=201)
        member = reader("shared-reader", [PRIMARY, ALTERNATE], connection_id)
        pinned = reader("primary-only-reader", [PRIMARY], connection_id)
        base = f"/api/connections/{connection_id}/file-preview"
        revision = connection["revision"]
        query = "?" + urlencode({"revision": revision})
        preview = {"revision": revision, "sql": "SELECT * FROM orders LIMIT 10"}

        def routed(token=member, body=preview):
            return request(INGRESS, base, body, token=token)

        def returns(node):
            return lambda reply: reply[0] == 200 and reply[1].get("executorNodeId") == node and reply[1]["rows"] == expected

        directory, _ = check(INGRESS, "/api/query-connections", token=member)
        assert directory["filePreviewRouting"] and [item["id"] for item in directory["connections"]] == [connection_id]
        options, _ = check(INGRESS, base + "/executors" + query, token=member)
        assert options["automatic"] and {node["id"] for node in options["executors"]} == {PRIMARY, ALTERNATE}, options
        for node in (PRIMARY, ALTERNATE):
            _, explicit, _ = await_result("Executor did not read the common export",
                                          lambda: routed(body=preview | {"executor": node}),
                                          lambda reply: reply[0] == 200)
            assert explicit["rows"] == expected, node
        await_result("Automatic routing did not choose the preferred host", routed, returns(PRIMARY))
        report["datasetSha256"] = hashlib.sha256(correct_csv.encode()).hexdigest()
        record("Both hosts return identical CSV rows and automatic routing prefers the configured node")

        docker("pause", containers[PRIMARY])
        try:
            await_result("A paused preferred host did not fail over", routed, returns(ALTERNATE))
        finally:
            docker("unpause", containers[PRIMARY])
        await_result("The resumed preferred host was not selected", routed, returns(PRIMARY))
        record("An unresponsive preferred node fails over and resumes preference after recovery")

        docker("stop", "-t", "8", containers[PRIMARY])
        await_result("The alternate did not serve with the preferred host offline", routed, returns(ALTERNATE))
        denial = lambda reply: reply[0] == 409 and reply[1].get("code") == "FILE_PREVIEW_EXECUTOR_UNAVAILABLE"
        _, denied, _ = await_result("The restricted user reached an unauthorized host", lambda: routed(pinned), denial)
        assert "rows" not in denied
        record("An offline preferred node retains shared reads only for accounts authorized on the other host")

        docker("rm", "-f", containers[ALTERNATE])
        start(ALTERNATE, wrong)
        ready(ALTERNATE)
        inspect_mount(ALTERNATE, wrong, "other")
        mount_file = docker("exec", containers[ALTERNATE], "cat", CSV_ROOT + "/reports/orders.csv").stdout
        assert "wrong-dataset" in mount_file
        mismatch = lambda reply: reply[0] == 409 and reply[1].get("code") == "SNAPSHOT_FILE_DATASET_ID_MISMATCH"
        _, denied, _ = await_result("An explicitly selected wrong dataset was not rejected",
                                    lambda: routed(body=preview | {"executor": ALTERNATE}), mismatch)
        assert "rows" not in denied
        missing = lambda reply: reply[0] == 409 and reply[1].get("code") == "FILE_PREVIEW_SHARED_DATASET_UNAVAILABLE"
        _, denied, _ = await_result("Automatic failover accepted a different dataset", routed, missing)
        assert "rows" not in denied
        record("An independently mounted export with the same filename and a different dataset ID returns no rows")

        docker("rm", "-f", containers[ALTERNATE])
        start(ALTERNATE, mounts[ALTERNATE])
        ready(ALTERNATE)
        await_result("Preview did not recover after remount", routed, returns(ALTERNATE))
        docker("start", containers[PRIMARY])
        ready(PRIMARY)
        await_result("The restarted host did not regain routing preference", routed, returns(PRIMARY))
        record("Restoring the correct NFS mount and restarting the preferred node preserves the CSV and routing policy")

        root = f"/api/connections/{connection_id}"
        archived, _ = check(INGRESS, root + "/archive", {"expectedRevision": revision})
        assert archived["revision"] == revision and archived["archivedAt"]
        data, _ = check(INGRESS, "/api/query-connections", token=member)
        assert not data["connections"]
        unavailable, _ = check(INGRESS, base, preview, token=member, status=409)
        assert unavailable["code"] == "CONNECTION_QUERY_PROFILE_UNAVAILABLE" and "rows" not in unavailable
        restored, _ = check(INGRESS, root + "/restore", {"expectedRevision": revision})
        assert restored["revision"] == revision and not restored.get("archivedAt")
        await_result("The restored fixture connection did not expose the original rows", routed, returns(PRIMARY))
        record("Archive and restore across NFS preserve the original connection revision, grants and CSV rows")
    except BaseException:
        for name in [server, *containers.values()]:
            result = docker("logs", "--tail", "20", name, check=False)
            if result.returncode == 0:
                log = result.stdout + result.stderr
                for value in credentials:
                    log = log.replace(value, "[redacted]")
                print(name, log, flush=True)
        raise
    finally:
        docker("rm", "-f", seed, *containers.values(), server, check=False)
        docker("volume", "rm", *state.values(), *mounts.values(), wrong, export, check=False)
        docker("network", "rm", tag, check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("--artifact", "--csv-provider"):
        parser.add_argument(option, type=lambda path: Path(path).resolve(strict=True), required=True)
    parser.add_argument("--runtime-image", default="rivomesh:dev-latest")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    report = {"status": "FAIL", "scope": "One Docker engine, isolated nodes and separately mounted NFSv4 volumes",
              "artifactSha256": sha256(args.artifact), "providerSha256": sha256(args.csv_provider), "checks": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as output:
        try:
            with tempfile.TemporaryDirectory(prefix="rivo-csv-nfs-") as directory:
                exercise(args, Path(directory), report)
            report["status"] = "PASS"
        finally:
            json.dump(report, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
