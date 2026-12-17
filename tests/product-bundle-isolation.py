#!/usr/bin/env python3
"""Verify one frozen runtime with no product JARs, stock JARs and independent replacement builds."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import socket
import subprocess
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
common = runpy.run_path(str(ROOT / "tests/csv-native.py"))
controller, digest = (common[key] for key in ("controller", "digest"))
native = runpy.run_path(str(ROOT / "tests/native-snapshot-providers.py"))
SERVICE_PREFIX = "META-INF/services/io.github.rivomesh.api."
PRODUCTS = {
    "apache-age": "APACHE_AGE", "clickhouse": "CLICKHOUSE", "csv": "CSV", "doris": "DORIS",
    "mongodb": "MONGODB", "nats-jetstream": "NATS_JETSTREAM", "opensearch": "OPENSEARCH",
    "parquet": "PARQUET", "postgresql": "POSTGRESQL", "qdrant": "QDRANT", "redis": ("REDIS", "REDIS_STREAMS"),
    "starrocks": "STARROCKS",
}

INVENTORY = """
import java.util.ServiceLoader;

class ProductInventory {
    public static void main(String[] names) throws Exception {
        for (String service : names) {
            for (var provider : ServiceLoader.load(Class.forName(service))) {
                System.out.println(service + "=" + provider.getClass().getName());
            }
        }
    }
}
"""


def declarations(path):
    with ZipFile(path) as jar:
        groups = {}
        for entry in sorted(jar.namelist()):
            if not entry.startswith(SERVICE_PREFIX):
                continue
            groups[entry.removeprefix("META-INF/services/")] = {
                name for line in jar.read(entry).decode().splitlines()
                if (name := line.partition("#")[0].strip())
            }
        return groups, {name for name in jar.namelist() if name.endswith(".class")}


def core_tree_digest():
    # Hash the current source tree, including new source files and ignoring generated targets.
    content = hashlib.sha256()
    products = ROOT / "connectors/products"
    compatibility = sorted(path.relative_to(ROOT) for subtree in ("compatibility",)
                           for path in products.glob(f"*/*/{subtree}"))
    for location in ("runtime/src", "runtime/pom.xml", "connector-api/src", "connector-api/pom.xml",
                     "build/connector-resources", "build/AssembleConnectorCatalog.java", *compatibility,
                     "pom.xml", "build/ProductReactor.java", "build/maven",
                     *(Path("connectors/jdbc") / module / path
                       for module in ("pg-sql-compat", "pg-jdbc-client")
                       for path in ("src", "pom.xml")),
                     "connectors/products/relational/h2-database/local/src",
                     "connectors/products/relational/h2-database/local/pom.xml"):
        base = ROOT / location
        paths = sorted(base.rglob("*")) if base.is_dir() else [base]
        for path in paths:
            if path.is_file():
                content.update(str(path.relative_to(ROOT)).encode() + b"\0")
                content.update(bytes.fromhex(digest(path)))
    return content.hexdigest()


def validate_inventory(java, classpath, source, expected, stock):
    result = subprocess.run([java, "-Xmx256m", "-cp", classpath, source, *stock], cwd=ROOT,
                            capture_output=True, text=True, check=True, timeout=45)
    observed = {tuple(line.split("=", 1)) for line in result.stdout.splitlines()}
    for service, implementations in expected.items():
        assert all((service, provider) in observed for provider in implementations), observed
    for service, implementations in stock.items():
        assert all((service, provider) not in observed for provider in implementations - expected.get(service, set())), observed


def read_modules(args, parser):
    modules = {}
    for item in args:
        product, separator, path = item.partition("=")
        if not separator or product not in PRODUCTS or product in modules:
            parser.error("Supply each connector as directory-name=JAR")
        modules[product] = Path(path).resolve(strict=True)
    if set(modules) != set(PRODUCTS):
        parser.error("Missing connector modules: " + ", ".join(sorted(set(PRODUCTS) - set(modules))))
    return modules


def validate_console(java, classpath, output, name, installed):
    directory = output / name
    directory.mkdir()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config = directory / "controller.json"
    config.write_text(json.dumps({
        "bind": "127.0.0.1", "port": port, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(directory / "state"),
        "tasksDirectory": str(directory / "tasks"),
    }))
    with controller(java, classpath, config, os.environ, "controller", directory, secrets.token_hex(24), port) as request:
        # The session must remain available when an optional JDBC writer is absent.
        assert isinstance(request("/api/session")["managedCaParameters"], dict)
        entries = request("/api/capabilities")
        evidence = {}
        for directory_name, declared in PRODUCTS.items():
            for product in (declared,) if isinstance(declared, str) else declared:
                rows = [row for row in entries if row["id"] == product and row["role"] in ("SOURCE", "SINK")]
                if directory_name == "csv" and not installed:
                    assert not rows, rows
                    continue
                assert {row["role"] for row in rows} == {"SOURCE", "SINK"}, rows
                if installed:
                    assert all(row["status"] in ("AVAILABLE", "VERIFIED") and not row.get("providerProblem")
                               for row in rows), rows
                else:
                    assert all(row["status"] == "PLANNED" and row.get("providerProblem") for row in rows), rows
                evidence[product] = {row["role"]: row["status"] for row in rows}
        return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--bundled", required=True, type=Path)
    parser.add_argument("--module", action="append", required=True)
    parser.add_argument("--replacement", action="append", required=True)
    parser.add_argument("--dependency", action="append", default=[], type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without Python optimization so fixture assertions remain active")
    stock = read_modules(args.module, parser)
    alternate = read_modules(args.replacement, parser)
    core, previous, bundled, output = (path.resolve() for path in (args.core, args.previous, args.bundled, args.output))
    output.mkdir(parents=True)
    core_hash, source_hash = digest(core), core_tree_digest()
    expected, replacements = {}, {}
    core_declarations, core_classes = declarations(core)
    for name in PRODUCTS:
        stock_services, classes = declarations(stock[name])
        replacement_services, replacement_classes = declarations(alternate[name])
        assert stock_services and stock_services.keys() == replacement_services.keys(), name
        assert core_classes.isdisjoint(classes | replacement_classes), name
        assert digest(stock[name]) != digest(alternate[name]), name
        for service, implementations in stock_services.items():
            assert implementations.isdisjoint(replacement_services[service]), (name, service)
            assert implementations.isdisjoint(core_declarations.get(service, set())), (name, service)
            expected.setdefault(service, set()).update(implementations)
            replacements.setdefault(service, set()).update(replacement_services[service])

    dependencies = [str(path.resolve(strict=True)) for path in args.dependency]
    stock_path = os.pathsep.join([str(core), *(str(jar) for jar in stock.values()), *dependencies])
    alternate_path = os.pathsep.join([str(core), *(str(jar) for jar in alternate.values()), *dependencies])
    inventory = output / "ProductInventory.java"
    inventory.write_text(INVENTORY)
    validate_inventory(args.java, str(core), inventory, {}, expected)
    validate_inventory(args.java, stock_path, inventory, expected, replacements)
    validate_inventory(args.java, alternate_path, inventory, replacements, expected)
    for name, jar in alternate.items():
        only_product = os.pathsep.join([str(core), str(jar), *dependencies])
        services, _ = declarations(jar)
        validate_inventory(args.java, only_product, inventory, services, replacements)

    paths = [path for _, _, path in native["write_legacy_tasks"](output / "tasks").values()]
    paths.extend(ROOT / "config" / f"{name}-v1.yml"
                 for name in ("clickhouse", "doris", "opengauss-source", "postgresql-source"))
    redis = runpy.run_path(str(ROOT / "tests/redis-ingress-run.py"))["task"]()
    redis_sources = output / "tasks/redis-streams-source.yml"
    redis_sources.write_text(json.dumps(redis))
    paths.append(redis_sources)
    redis_sink = {
        "formatVersion": 1, "pipelineId": "redis-stream-publication-fixture", "databases": ["orders"],
        "source": {"type": "MYSQL", "clusterId": "orders", "host": "127.0.0.1", "port": 3306,
                   "username": "fixture", "password": "fixture"},
        "targets": [{"id": "stream", "product": "REDIS_STREAMS", "url": "redis://127.0.0.1:6379/3",
                     "mappings": {"orders": "publications"}, "messaging": {"stream": "orders", "replicas": 1}}],
    }
    redis_targets = output / "tasks/redis-streams-sink.yml"
    redis_targets.write_text(json.dumps(redis_sink))
    paths.append(redis_targets)
    env = dict(os.environ, MYSQL_PASSWORD="fixture", DORIS_PASSWORD="fixture", CLICKHOUSE_PASSWORD="fixture",
               POSTGRESQL_PASSWORD="fixture", OPENGAUSS_PASSWORD="fixture", TARGET_PASSWORD="fixture",
               RM_NATIVE_FIXTURE_PASSWORD="fixture")
    # Sample-only placeholders must never pick up real credentials from the working environment.
    for path in paths:
        env.update(dict.fromkeys(re.findall(r"\$\{([A-Z_][A-Z0-9_]*)\}", path.read_text()), "fixture"))
    missing_profiles = {}
    for role, task, code in (
            ("SOURCE", redis_sources, "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED"),
            ("SINK", redis_targets, "MESSAGE_CONNECTOR_NOT_INSTALLED")):
        missing = native["program"](args.java, str(core), "io.github.rivomesh.Main", ["check", task], env)
        assert missing.returncode != 0 and code in missing.stderr, (missing.stdout, missing.stderr)
        missing_profiles[role] = code
    identity = native["identities"](args.java, str(previous), paths, env)
    for classpath in (str(bundled), stock_path, alternate_path):
        assert native["identities"](args.java, classpath, paths, env) == identity, classpath

    console = {
        "without": validate_console(args.java, str(core), output, "without", False),
        "stock": validate_console(args.java, stock_path, output, "stock", True),
        "replacement": validate_console(args.java, alternate_path, output, "replacement", True),
    }
    assert console["stock"] == console["replacement"]
    assert core_hash == digest(core) and source_hash == core_tree_digest()
    (output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "coreSha256": core_hash, "coreSourceSha256": source_hash,
        "previousSha256": digest(previous), "bundledSha256": digest(bundled),
        "modules": {name: {"stock": digest(stock[name]), "replacement": digest(alternate[name])}
                    for name in PRODUCTS},
        "individuallyLoaded": list(PRODUCTS), "console": console, "unchangedTaskIdentities": identity,
        "missingRedisStreamsProvider": missing_profiles,
    }, indent=2) + "\n")
    print("FROZEN_CORE_PRODUCT_REPLACEMENT_PASSED", core_hash)


if __name__ == "__main__":
    main()
