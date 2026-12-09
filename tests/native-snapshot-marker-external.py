#!/usr/bin/env python3
"""Verify that new native snapshot products keep their role when the JAR is removed."""

import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = runpy.run_path(str(ROOT / "tests/native-snapshot-providers.py"))
controller, digest, identities, legacy_task = (
    FIXTURE[key] for key in ("controller", "digest", "identities", "legacy_task"))
lock = FIXTURE["csv_fixture"]["lock"]
PRODUCT = "RIVOMESH_NATIVE_FIXTURE"
KIND = "NATIVE_SNAPSHOT"
MISSING = "NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED"
READ_KINDS = "--include-connector-kinds"


def build_provider(javac, classpath, output):
    original = ROOT / "connectors/products/search/opensearch/src/main/java/io/github/rivomesh/cdc/OpenSearchSnapshotProvider.java"
    source = output / "ExternalNativeSnapshotFixture.java"
    declaration = original.read_text().replace("class OpenSearchSnapshotProvider", "class ExternalNativeSnapshotFixture")
    declaration = declaration.replace('new Profile("OPENSEARCH", "opensearch-snapshot",',
                                      f'new Profile("{PRODUCT}", "external-native-fixture",')
    source.write_text(declaration)
    classes = output / "classes"
    subprocess.run([javac, "--release", "21", "-cp", classpath, "-d", classes, source], check=True)
    module = output / "native-snapshot-fixture.jar"
    with ZipFile(module, "w") as jar:
        for file in classes.rglob("*.class"):
            jar.write(file, file.relative_to(classes).as_posix())
        jar.writestr(FIXTURE["SERVICE"], "io.github.rivomesh.cdc.ExternalNativeSnapshotFixture\n")
    return module


def binding_payload(role, native, postgres):
    source = {"type": PRODUCT, "jdbc": {}} if role == "SOURCE" else {
        "type": "POSTGRESQL", "database": "source",
        "postgresql": {"publication": "proof_pub", "slotPrefix": "proof_slot"},
    }
    namespace, table, mapped = ("indices", "orders", "fixture_target") if role == "SOURCE" else (
        "sales", "documents", "fixture")
    return {"config": {
        "formatVersion": 1, "pipelineId": "fresh-native-" + role.lower(), "nodeId": "native-fixture",
        "source": {"topology": "SINGLE", "clusterId": "fresh-native", **source},
        "databases": [namespace], "sourceTables": {namespace: [table]},
        "targets": [{"id": "target-1", "product": "POSTGRESQL" if role == "SOURCE" else PRODUCT,
                     "syncMode": "SNAPSHOT_ONLY", "mappings": {namespace: mapped}}],
        "journal": {"mode": "LOCAL", "namespace": "sync_log"},
    }, "bindings": {
        "source": lock(native if role == "SOURCE" else postgres, "SOURCE"),
        "targets": {"target-1": lock(postgres if role == "SOURCE" else native, "SINK")},
    }}


def verify_cli(java, installed, baseline, output, env):
    for role in ("SOURCE", "SINK"):
        _, document = legacy_task("OPENSEARCH", role)
        previous = output / f"legacy-{role}.yml"
        previous.write_text(document)
        path = output / f"fresh-{role}.yml"
        path.write_text(document.replace("OPENSEARCH", PRODUCT).replace("legacy-opensearch", "fresh-native"))
        expected = (KIND, [None]) if role == "SOURCE" else (None, [KIND])
        records = identities(java, installed, [path], env, mode=READ_KINDS)
        normalized, = records.values()
        assert (normalized["sourceConnectorKind"], normalized["targetConnectorKinds"]) == expected, normalized
        legacy = identities(java, baseline, [previous], env, mode=READ_KINDS)
        assert legacy == identities(java, installed, [previous], env, mode=READ_KINDS)
        original, = legacy.values()
        assert original["sourceConnectorKind"] is None and original["targetConnectorKinds"] == [None], original


def verify_bindings(java, installed, baseline, output, env):
    token = secrets.token_hex(32)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    platform = output / "platform.json"
    platform.write_text(json.dumps({
        "bind": "127.0.0.1", "port": address, "autoStart": False, "authToken": "${RM_CSV_FIXTURE_TOKEN}",
        "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "state"),
    }))
    revisions = {}
    connections = {}
    with controller(java, installed, platform, env, "installed", output, token, address) as request:
        for product, endpoint in ((PRODUCT, FIXTURE["PROFILES"]["OPENSEARCH"]["endpoint"]),
                                  ("POSTGRESQL", FIXTURE["PG_URL"])):
            identifier = product.lower().replace("_", "-")
            body = {"id": identifier, "name": identifier, "product": product, "endpoint": endpoint,
                    "roles": {"SOURCE": {}, "SINK": {}}}
            if product == "POSTGRESQL":
                body.update(username="pg_fixture", credential=env["RM_NATIVE_FIXTURE_PASSWORD"])
            connections[product] = request("/api/connections", body, expected=201)
        for role in ("SOURCE", "SINK"):
            native, postgres = connections[PRODUCT], connections["POSTGRESQL"]
            payload = binding_payload(role, native, postgres)
            request("/api/v1/tasks", payload, expected=(200, 201, 202))
            task = "/api/tasks/" + payload["config"]["pipelineId"]
            stored = request(task + "/configuration")
            section = stored["config"]["source"] if role == "SOURCE" else stored["config"]["targets"][0]
            assert section["connectorKind"] == KIND, stored
            revisions[task] = stored["revision"]

    with controller(java, baseline, platform, env, "absent", output, token, address) as request:
        for task, revision in revisions.items():
            blocked = request(task)
            assert blocked["workerState"] == "START_BLOCKED" and blocked["problem"] == MISSING, blocked
            stored = request(task + "/configuration")
            assert stored["readOnly"] and stored["revision"] == revision, stored
        inferred = binding_payload("SINK", connections[PRODUCT], connections["POSTGRESQL"])
        inferred["config"]["pipelineId"] = "missing-inferred-native"
        target = inferred["config"]["targets"][0]
        target.pop("product")
        target["connectorKind"] = KIND
        conflict = request("/api/v1/tasks", inferred, expected=(400, 409, 422))
        assert conflict["code"] == MISSING, conflict

    with controller(java, installed, platform, env, "restored", output, token, address) as request:
        for task, revision in revisions.items():
            restored = request(task)
            assert restored["workerState"] == "STOPPED" and restored["revision"] == revision, restored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java", "core", "postgresql", "opensearch", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    java = args.java.resolve(strict=True)
    core = args.core.resolve(strict=True)
    paths = (core, args.postgresql.resolve(strict=True), args.opensearch.resolve(strict=True))
    core_hash = digest(core)
    baseline = os.pathsep.join(map(str, paths))
    module = build_provider(java.with_name("javac"), baseline, output)
    installed = os.pathsep.join((baseline, str(module)))
    env = os.environ | {"RM_NATIVE_FIXTURE_PASSWORD": "native-assembly-fixture"}
    verify_cli(str(java), installed, baseline, output, env)
    verify_bindings(str(java), installed, baseline, output, env)
    assert digest(core) == core_hash
    print("NATIVE_SNAPSHOT_CONNECTOR_KIND_PRESERVED " + core_hash)


if __name__ == "__main__":
    main()
