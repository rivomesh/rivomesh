#!/usr/bin/env python3
"""Check four old Redis task roles on an unchanged external core and a rebuilt Provider."""
import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import socket

ROOT = Path(__file__).resolve().parents[1]
shared = runpy.run_path(str(ROOT / "tests/jetstream-provider-boundary.py"))
controller, digest, native, rebuild_provider, logo_digest = (
    shared[key] for key in ("controller", "digest", "native", "rebuild_provider", "logo_digest"))
inventory = shared["boundary"]


def tasks():
    postgres = {"clusterId": "sales", "type": "POSTGRESQL", "database": "source",
                "postgresql": {"url": "jdbc:postgresql://source:5432/source",
                               "publication": "proof_source", "slotPrefix": "proof_source"},
                "username": "fixture", "password": "fixture"}
    destination = {"id": "sink", "product": "POSTGRESQL", "url": "jdbc:postgresql://target:5432/target",
                   "username": "fixture", "password": "fixture", "syncMode": "SNAPSHOT_ONLY",
                   "mappings": {"redis": "proof_redis"}}
    return [
        {"formatVersion": 1, "pipelineId": "redis-old-kv-source", "databases": ["redis"],
         "source": {"clusterId": "redis", "type": "REDIS", "topology": "SINGLE",
                    "jdbc": {"url": "redis://cache:6379/3"}}, "targets": [destination]},
        {"formatVersion": 1, "pipelineId": "redis-old-kv-sink", "databases": ["orders"],
         "source": postgres,
         "targets": [{"id": "sink", "product": "REDIS", "url": "rediss://cache:6379/4", "username": "fixture",
                      "mappings": {"orders": "proof_orders"}}]},
        runpy.run_path(str(ROOT / "tests/redis-ingress-run.py"))["task"](),
        {"formatVersion": 1, "pipelineId": "redis-old-stream-sink", "databases": ["orders"],
         "source": {"type": "MYSQL", "clusterId": "sales", "username": "fixture", "password": "fixture"},
         "targets": [{"id": "sink", "product": "REDIS_STREAMS", "url": "redis://cache:6379/0",
                      "messaging": {"stream": "sales.events", "replicas": 2, "gapNotice": True},
                      "mappings": {"orders": "orders"}}]},
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java", "core", "previous", "provider", "postgres-provider", "output"):
        parser.add_argument("--" + name, type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument("--dependency", type=lambda p: Path(p).resolve(strict=True), action="append", default=[])
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    core_sha, tree_sha = digest(args.core), inventory["core_tree_digest"]()
    alternate = rebuild_provider(args.java, args.core, args.provider, args.dependency, args.output, "redis",
                                 ("RedisSourceProvider", "RedisTargetProvider", "RedisStreamsSourceProvider",
                                  "RedisStreamsTargetProvider"))
    core_services, core_classes = inventory["declarations"](args.core)
    for module in (args.provider, alternate):
        services, classes = inventory["declarations"](module)
        assert core_classes.isdisjoint(classes)
        assert all(implementations.isdisjoint(core_services.get(service, set()))
                   for service, implementations in services.items())
    files = []
    for task in tasks():
        file = args.output / (task["pipelineId"] + ".json")
        file.write_text(json.dumps(task))
        files.append(file)
    environment = dict(os.environ)
    base = [args.core, args.postgres_provider]
    build = lambda *jars: os.pathsep.join(map(str, jars))
    absent = build(*base)
    installed = lambda provider: build(*base, provider, *args.dependency)
    expected = native["identities"](args.java, str(args.previous), files, environment)
    missing = native["identities"](args.java, absent, files, environment, mode="--check-errors")
    assert [row["configCode"] for row in missing] == [
        "DATABASE_SOURCE_PROVIDER_NOT_INSTALLED", "STATEFUL_TARGET_PROVIDER_NOT_INSTALLED",
        "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED", "MESSAGE_CONNECTOR_NOT_INSTALLED"
    ], missing

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    platform = args.output / "platform.json"
    platform.write_text(json.dumps({
        "bind": "127.0.0.1", "port": port, "autoStart": False, "authToken": "$" + "{RM_CSV_FIXTURE_TOKEN}",
        "dataDirectory": str(args.output / "state"), "tasksDirectory": str(args.output / "tasks")
    }))
    token = secrets.token_hex(24)
    roles = {}
    products = {"REDIS", "REDIS_STREAMS"}
    alias = "/brand/connections/redis.png"
    for label, classpath in (("missing", absent), ("original", installed(args.provider)), ("alternate", installed(alternate))):
        if label != "missing":
            assert native["identities"](args.java, classpath, files, environment) == expected
        with controller(args.java, classpath, platform, environment, label, args.output, token, port) as request:
            entries = [row for row in request("/api/capabilities") if row["id"] in products]
            assert {(row["id"], row["role"]) for row in entries} == {(p, r) for p in products for r in ("SOURCE", "SINK")}
            logo = logo_digest(port, alias)
            if label == "missing":
                assert all(row["status"] == "PLANNED" and row.get("providerProblem") and "logo" not in row for row in entries)
                assert logo is None
            else:
                assert all(row["status"] == "VERIFIED" and not row.get("providerProblem") for row in entries)
                assert logo
                for product in products:
                    path = f"/connector-logo/{product}/{logo}.png"
                    assert all(row["logo"] == path for row in entries if row["id"] == product)
                    assert logo_digest(port, path) == logo
            roles[label] = {row["id"] + "/" + row["role"]: row["status"] for row in entries}
    assert digest(args.core) == core_sha and inventory["core_tree_digest"]() == tree_sha
    (args.output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "coreSha256": core_sha, "coreSourceSha256": tree_sha,
        "unchangedTaskIdentities": expected, "roles": roles, "missingProviderCodes": missing, "logoSha256": logo,
    }, indent=2) + "\n")
    print("REDIS_FROZEN_CORE_REPLACEMENT_PASSED", core_sha)


if __name__ == "__main__":
    main()
