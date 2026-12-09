#!/usr/bin/env python3
"""Check V1 connection records, task identities and independent JetStream assembly."""

import argparse
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
boundary = runpy.run_path(str(ROOT / "tests/product-bundle-isolation.py"))
native = boundary["native"]
controller, digest = (boundary[name] for name in ("controller", "digest"))
PRODUCT = "NATS_JETSTREAM"
SOURCE_GROUP = "natsJetStream"


def rebuild_provider(java, core, provider, dependencies, output, module, implementations):
    package = "io/github/rivomesh/cdc/"
    category = "nosql" if module == "redis" else "messaging"
    product = ROOT / "connectors/products" / category / module / "src/main/java" / package
    sources = []
    for name in implementations:
        path = output / (name + "Replacement.java")
        path.write_text((product / (name + ".java")).read_text()
                        .replace("class " + name + " ", "class " + name + "Replacement "))
        sources.append(path)
    classes = output / "classes"
    subprocess.run([java.with_name("javac"), "--release", "21", "-cp",
                    os.pathsep.join(map(str, (core, provider, *dependencies))), "-d", classes, *sources], check=True)
    replacement = output / (module + "-replacement.jar")
    with ZipFile(provider) as original, ZipFile(replacement, "w") as copy:
        excluded = {package + name + ".class" for name in implementations}
        for item in original.infolist():
            if item.filename in excluded:
                continue
            content = original.read(item)
            if item.filename.startswith("META-INF/services/"):
                for name in implementations:
                    content = content.replace(name.encode(), (name + "Replacement").encode())
            copy.writestr(item, content)
        for source in classes.rglob("*.class"):
            copy.write(source, source.relative_to(classes))
    assert boundary["declarations"](provider)[0] != boundary["declarations"](replacement)[0]
    return replacement


def destination_task():
    return {
        "formatVersion": 1, "pipelineId": "jetstream-v1-destination", "databases": ["orders"],
        "source": {"type": "MYSQL", "host": "mysql", "clusterId": "orders-v1", "username": "reader"},
        "targets": [{"id": "bus", "product": PRODUCT, "url": "tls://broker:4222",
                     "mappings": {"orders": "sales"}, "messaging": {"stream": "ORDERS", "replicas": 3,
                     "gapNotice": True, "endpoints": ["tls://backup:4222"]}}],
        "journal": {"mode": "LOCAL", "path": "destination-journal"}
    }



def check_task_options(java, classpath, output, environment):
    original = destination_task()
    rotated = deepcopy(original)
    rotated["targets"][0]["messaging"].update(token="fixture", requestTimeoutMillis=12000,
                                              endpoints=["tls://other.example:4222"], gapNotice=False)
    changed = deepcopy(original)
    changed["targets"][0]["messaging"]["stream"] = "OTHER"

    def write(config, variant=None):
        path = output / ((variant or config["pipelineId"]) + "-options.json")
        path.write_text(json.dumps(config))
        return path

    def fingerprint(config, variant):
        identities = native["identities"](java, classpath, [write(config, variant)], environment)
        return identities[config["pipelineId"]]["fingerprint"]

    assert fingerprint(original, "original") == fingerprint(rotated, "rotated") != fingerprint(changed, "changed")
    mixed_tls = deepcopy(original)
    mixed_tls["pipelineId"] = "mixed-tls"
    mixed_tls["targets"][0]["messaging"]["endpoints"] = ["nats://other.example:4222"]
    embedded_login = deepcopy(original)
    embedded_login["pipelineId"] = "embedded-login"
    embedded_login["targets"][0]["url"] = "tls://name:fixture@broker:4222"
    invalid_namespace = deepcopy(original)
    invalid_namespace["pipelineId"] = "invalid-namespace"
    invalid_namespace["targets"][0]["mappings"]["orders"] = "wild.card"
    errors = native["identities"](java, classpath, [write(row) for row in (mixed_tls, embedded_login, invalid_namespace)],
                                  environment, mode="--check-errors")
    assert [error["configCode"] for error in errors] == [
        "JETSTREAM_ENDPOINT_TLS_MISMATCH", "MESSAGE_ENDPOINT_INVALID", "MESSAGE_NAMESPACE_INVALID"
    ], errors


def logo_digest(port, path):
    try:
        with urlopen(f"http://127.0.0.1:{port}" + path, timeout=10) as response:
            data = response.read()
            assert response.headers.get_content_type() == "image/png" and data.startswith(b"\x89PNG\r\n\x1a\n")
            return sha256(data).hexdigest()
    except HTTPError as missing:
        assert missing.code == 404, (path, missing.code)
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java", "core", "previous", "provider", "postgres-provider", "driver", "output"):
        parser.add_argument("--" + name, type=lambda p: Path(p).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    core_sha = digest(args.core)
    tree_sha = boundary["core_tree_digest"]()
    alternate = rebuild_provider(args.java, args.core, args.provider, [args.driver], args.output,
                                 "nats-jetstream", ("JetStreamProvider", "JetStreamSourceProvider"))
    logo_resource = "META-INF/rivomesh/nats/logo.png"
    without_logo = args.output / "jetstream-no-logo.jar"
    with ZipFile(args.provider) as original, ZipFile(without_logo, "w") as copy:
        assert logo_resource in original.namelist()
        for item in original.infolist():
            if item.filename != logo_resource:
                copy.writestr(item, original.read(item))
    source = runpy.run_path(str(ROOT / "tests/nats-ingress-run.py"))["task"](False)
    paths = []
    for config in (source, destination_task()):
        file = args.output / (config["pipelineId"] + ".json")
        file.write_text(json.dumps(config))
        paths.append(file)

    environment = dict(os.environ)
    installed = lambda provider: os.pathsep.join(map(str, (args.core, provider, args.driver, args.postgres_provider)))
    previous = native["identities"](args.java, str(args.previous), paths, environment)
    absent = os.pathsep.join(map(str, (args.core, args.postgres_provider)))
    failures = native["identities"](args.java, absent, paths, environment, mode="--check-errors")
    assert [row["configCode"] for row in failures] == [
        "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED", "MESSAGE_CONNECTOR_NOT_INSTALLED"
    ], failures

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    platform = args.output / "platform.json"
    platform.write_text(json.dumps({
        "bind": "127.0.0.1", "port": port, "autoStart": False, "authToken": "${RM_CSV_FIXTURE_TOKEN}",
        "dataDirectory": str(args.output / "state"), "tasksDirectory": str(args.output / "tasks")
    }))
    token = secrets.token_hex(24)
    endpoint = "tls://primary.example:4222"
    fallback = ["tls://backup.example:4222"]
    url = "/api/connections/jetstream-legacy"
    body = {"id": "jetstream-legacy", "product": PRODUCT, "name": "Saved V1 settings", "endpoint": endpoint,
            "roles": {"SOURCE": {SOURCE_GROUP: {"endpoints": fallback}}, "SINK": {}}}
    with controller(args.java, str(args.previous), platform, environment, "seed", args.output, token, port) as api:
        saved = api("/api/connections", body, expected=201)
    with controller(args.java, absent, platform, environment, "without-provider", args.output, token, port) as api:
        assert api(url)["roles"]["SOURCE"][SOURCE_GROUP]["endpoints"] == fallback
        rows = [row for row in api("/api/capabilities") if row["id"] == PRODUCT]
        assert {row["role"] for row in rows} == {"SOURCE", "SINK"}
        assert all(row["status"] == "PLANNED" and row.get("providerProblem") for row in rows), rows
        assert all("logo" not in row for row in rows), rows
        assert logo_digest(port, "/brand/connections/nats.png") is None
    summaries = {}
    revised = None
    check_task_options(args.java, installed(args.provider), args.output, environment)
    for provider, label in ((args.provider, "original"), (alternate, "replacement")):
        classpath = installed(provider)
        assert native["identities"](args.java, classpath, paths, environment) == previous
        with controller(args.java, classpath, platform, environment, label, args.output, token, port) as api:
            current = api(url)
            assert current["roles"]["SOURCE"][SOURCE_GROUP]["endpoints"] == fallback
            assert current["revision"] == (saved if revised is None else revised)["revision"]
            rows = [row for row in api("/api/capabilities") if row["id"] == PRODUCT]
            assert {row["role"] for row in rows} == {"SOURCE", "SINK"}
            assert all(row["status"] == "VERIFIED" for row in rows), rows
            summaries[label] = {row["role"]: row["status"] for row in rows}
            logo = logo_digest(port, "/brand/connections/nats.png")
            assert logo and all(row["logo"] == f"/connector-logo/{PRODUCT}/{logo}.png" for row in rows), rows
            assert logo_digest(port, rows[0]["logo"]) == logo
            if label == "original":
                fallback = ["tls://new-backup.example:4222"]
                update = {"name": body["name"], "endpoint": endpoint, "expectedRevision": saved["revision"],
                                 "roles": {"SOURCE": {SOURCE_GROUP: {"endpoints": fallback}}, "SINK": {}}}
                request = Request(f"http://127.0.0.1:{port}" + url, method="PUT", data=json.dumps(update).encode(),
                                  headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                                           "X-Request-ID": "jetstream_" + secrets.token_hex(8)})
                with urlopen(request, timeout=15) as response:
                    revised = json.load(response)
                assert revised["revision"] != saved["revision"]
    with controller(args.java, str(args.previous), platform, environment, "previous-restored", args.output, token, port) as api:
        restored = api(url)
        assert restored["revision"] == revised["revision"]
        assert restored["roles"]["SOURCE"][SOURCE_GROUP]["endpoints"] == fallback
    with controller(args.java, installed(without_logo), platform, environment, "missing-logo", args.output, token, port) as api:
        rows = [row for row in api("/api/capabilities") if row["id"] == PRODUCT]
        assert len(rows) == 2 and all(row["status"] == "VERIFIED" and "logo" not in row for row in rows), rows
        assert logo_digest(port, "/brand/connections/nats.png") is None
        assert logo_digest(port, f"/connector-logo/{PRODUCT}/{logo}.png") is None
    assert digest(args.core) == core_sha and boundary["core_tree_digest"]() == tree_sha
    (args.output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "coreSha256": core_sha, "sourceSha256": tree_sha, "installedRoles": summaries,
        "missingProvider": failures, "v1TaskIdentities": previous, "v1ConnectionRollback": True, "logoSha256": logo
    }, indent=2) + "\n")
    print("JETSTREAM_FROZEN_CORE_REPLACEMENT_PASSED", core_sha)


if __name__ == "__main__":
    main()
