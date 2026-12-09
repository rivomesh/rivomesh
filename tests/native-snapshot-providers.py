#!/usr/bin/env python3
"""Verify legacy identity and selective assembly on one native snapshot runtime JAR."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
csv_fixture = runpy.run_path(str(ROOT / "tests/csv-native.py"))
controller, digest = (csv_fixture[key] for key in ("controller", "digest"))

FIXTURE_KEY = "assembly-fixture-key"

PROFILES = {
    "OPENSEARCH": {"endpoint": "http://127.0.0.1:1", "namespace": "indices", "table": "orders", "prefix": "proof",
                   "pg_table": "documents", "logo": "opensearch.png", "credentials": "", "options": ""},
    "QDRANT": {"endpoint": "http://127.0.0.1:2", "namespace": "collections", "table": "orders", "prefix": "proof",
               "pg_table": "vectors", "logo": "qdrant.png", "credentials": f'password: "{FIXTURE_KEY}"\n',
               "options": "qdrant:\n  dimensions: 3\n"},
    "APACHE_AGE": {"endpoint": "jdbc:postgresql://127.0.0.1:3/age", "namespace": "orders", "table": "graph_entities",
                   "prefix": "proof_graph", "pg_table": "graph_entities", "logo": "apache-age.png",
                   "credentials": 'username: pg_fixture\npassword: "${RM_NATIVE_FIXTURE_PASSWORD}"\n', "options": ""},
}
ROLE_KEYS = ("connectionSetup", "sqlWorkspace", "taskJournal", "journalConnection")
SERVICE = "META-INF/services/io.github.rivomesh.api.NativeSnapshotProvider"
MISSING = "NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED"
PG_URL = "jdbc:postgresql://127.0.0.1:4/source"
TARGET_URL = "jdbc:postgresql://127.0.0.1:5/target"


def indent(text, spaces):
    margin = " " * spaces
    return "".join(margin + line for line in text.splitlines(keepends=True))


def legacy_task(product, role):
    profile = PROFILES[product]
    identity = f"legacy-{product.lower().replace('_', '-')}-{role.lower()}"
    pg_credentials = 'username: pg_fixture\npassword: "${RM_NATIVE_FIXTURE_PASSWORD}"\n'
    if role == "SOURCE":
        scope, table = profile["namespace"], profile["table"]
        source = f'type: {product}\njdbc:\n  url: "{profile["endpoint"]}"\n' + profile["credentials"]
        target = f'product: POSTGRESQL\nurl: "{TARGET_URL}"\n' + pg_credentials
        prefix = "proof_target_" + product.lower()
    else:
        scope, table = "sales", profile["pg_table"]
        source = f'type: POSTGRESQL\ndatabase: source\npostgresql:\n  url: "{PG_URL}"\n'
        source += "  publication: proof_pub\n  slotPrefix: proof_slot\n" + pg_credentials
        target = (f'product: {product}\nurl: "{profile["endpoint"]}"\n'
                  + profile["credentials"] + profile["options"])
        prefix = profile["prefix"]
    text = f"""formatVersion: 1
pipelineId: {identity}
nodeId: native-fixture
source:
  topology: SINGLE
  clusterId: {identity}
{indent(source, 2)}databases: [{scope}]
sourceTables:
  {scope}: [{table}]
targets:
  - id: target-1
    syncMode: SNAPSHOT_ONLY
{indent(target, 4)}    mappings:
      {scope}: {prefix}
journal:
  mode: LOCAL
  namespace: sync_log
"""
    return identity, text


def write_legacy_tasks(directory):
    directory.mkdir()
    configs = {}
    for product in PROFILES:
        for role in ("SOURCE", "SINK"):
            identity, yaml = legacy_task(product, role)
            path = directory / (identity + ".yml")
            path.write_text(yaml)
            configs[identity] = (product, role, path)
    return configs


def program(java, classpath, command, args, env):
    return subprocess.run([java, "-Xmx256m", "-cp", classpath, command, *args], cwd=ROOT,
                          env=env, capture_output=True, text=True, timeout=45)


def identities(java, classpath, paths, env, *, mode=None):
    # Java's source launcher requires the package path to match on current JDKs.
    with TemporaryDirectory(prefix="rivomesh-legacy-identity-") as directory:
        source = Path(directory) / "io/github/rivomesh/NativeSnapshotLegacyIdentity.java"
        source.parent.mkdir(parents=True)
        shutil.copyfile(ROOT / "tests" / source.name, source)
        args = [mode, *paths] if mode else paths
        result = program(java, classpath, source, args, env)
    if result.returncode:
        raise AssertionError(result.stdout + result.stderr)
    return json.loads(result.stdout)


def service_providers(file):
    with ZipFile(file) as artifact:
        try:
            declarations = artifact.read(SERVICE).decode("utf-8").splitlines()
        except KeyError:
            return []
        names = set(artifact.namelist())
        implementations = [line.partition("#")[0].strip() for line in declarations]
        result = [name for name in implementations if name]
        assert len(result) == len(set(result)), result
        assert all(name.replace(".", "/") + ".class" in names for name in result), result
        return result


def asset_digests(address, expected, directory):
    def png(path):
        try:
            with urlopen(f"http://127.0.0.1:{address}" + path, timeout=10) as response:
                assert response.headers.get_content_type() == "image/png", path
                data = response.read()
                assert data.startswith(b"\x89PNG\r\n\x1a\n"), path
                return hashlib.sha256(data).hexdigest()
        except HTTPError as missing:
            assert missing.code == 404, (path, missing.code)
            return None

    logos = {}
    for product, fixture in PROFILES.items():
        alias = "/brand/connections/" + fixture["logo"]
        data = png(alias)
        if product not in expected:
            assert data is None and "logo" not in directory[product], (product, data)
            continue
        assert data is not None, product
        logos[product] = data
        if product in directory:
            url = directory[product]["logo"]
            assert url == f"/connector-logo/{product}/{data}.png" and png(url) == data, (product, url)
    return logos


def saved_connection_identity(request, product, create, env):
    connection_id = "proof-" + product.lower().replace("_", "-")
    profile = PROFILES[product]
    if create:
        payload = {"id": connection_id, "name": connection_id, "product": product,
                   "endpoint": profile["endpoint"], "roles": {role: {} for role in ("SOURCE", "SINK", "SQL")}}
        if product == "QDRANT":
            payload["credential"] = env["RM_NATIVE_FIXTURE_KEY"]
        elif product == "APACHE_AGE":
            payload.update(username="pg_fixture", credential=env["RM_NATIVE_FIXTURE_PASSWORD"])
        request("/api/connections", payload, expected=201)
    saved = request("/api/connections/" + connection_id)
    assert saved["id"] == connection_id and saved["product"] == product, saved
    assert saved["endpoint"] == profile["endpoint"] and saved["revision"], saved
    return {"id": connection_id, "revision": saved["revision"], "endpoint": saved["endpoint"]}


def task_identity(request, identity, product, role, missing, env):
    base = "/api/tasks/" + identity
    task = request(base)
    assert task["id"] == identity, task
    if missing:
        assert task["workerState"] == "START_BLOCKED" and task["problem"] == MISSING, task
        assert task["workerErrorCode"] == MISSING, task
        assert not task["workerSlotOccupied"] and not task["statusAvailable"], task
        denied = request(base + "/actions", {"action": "START", "expectedRevision": task["revision"]}, expected=409)
        assert MISSING in json.dumps(denied), denied
    else:
        assert task["workerState"] == "STOPPED" and task.get("problem") != MISSING, task
    stored = request(base + "/configuration")
    if missing:
        assert stored["readOnly"] and stored["problem"] == MISSING, stored
    document = stored["config"]
    assert document["formatVersion"] == 1 and document["pipelineId"] == identity, stored
    assert stored["revision"] == task["revision"], stored
    for secret in (env["RM_NATIVE_FIXTURE_PASSWORD"], env["RM_NATIVE_FIXTURE_KEY"]):
        assert secret not in json.dumps(stored), "Stored configuration disclosed fixture credentials"
    source, target = document["source"], document["targets"][0]
    assert source["type"] == (product if role == "SOURCE" else "POSTGRESQL"), stored
    assert target["product"] == (product if role == "SINK" else "POSTGRESQL"), stored
    result = {"revision": task["revision"], "source": source["type"], "target": target["product"],
              "mode": target["syncMode"], "scope": document["databases"], "tables": document["sourceTables"],
              "mappings": target["mappings"]}
    if product == "QDRANT" and role == "SINK":
        assert target["qdrant"]["dimensions"] == 3, stored
        result["vectorDimensions"] = 3
    return result


def app_mode(java, classpath, mode, output, tasks, configs, enabled, env, *, absent_logos=()):
    enabled = set(enabled)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    token = secrets.token_hex(32)
    platform = output / (mode + ".json")
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": address, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "tasksDirectory": str(tasks),
        "dataDirectory": str(output / "controller"), "sessions": {"secureCookie": False}}))
    with controller(java, classpath, platform, env, mode, output, token, address) as request:
        task_list = request("/api/tasks")
        loaded = {item["id"]: item for item in task_list["tasks"]}
        missing = {identity for identity, (product, _, _) in configs.items() if product not in enabled}
        assert set(loaded) == set(configs), task_list
        assert {identity for identity, row in loaded.items() if row["workerState"] == "START_BLOCKED"} == missing, task_list
        for error in task_list["invalidConfigs"]:
            assert error["code"] == MISSING and Path(error["file"]).stem in missing, error
        task_configs = {identity: task_identity(request, identity, product, role, identity in missing, env)
                        for identity, (product, role, _) in configs.items()}
        capabilities = {(row["id"], row["role"]): row for row in request("/api/capabilities") if row["id"] in PROFILES}
        assert set(capabilities) == {(product, role) for product in PROFILES for role in ("SOURCE", "SINK")}, capabilities
        evidence, console_hints, directory = {}, {}, {}
        for (product, role), row in capabilities.items():
            if mode != "previous":
                assert row["snapshotPeer"] == "POSTGRESQL", row
            if mode != "previous" and role == "SOURCE":
                native = row["nativeSnapshot"]
                assert native["name"] and native["category"] and native["legacy"] is True, row
                if product == "QDRANT" and product in enabled:
                    assert native["legacyOption"]["group"] == "qdrant", native
                    assert [option["key"] for option in native["integerOptions"]] == ["vectorDimensions"], native
                directory[product] = native
            if mode != "previous":
                if role == "SOURCE" and product in enabled:
                    ui = row["nativeSnapshotUi"]
                    hints = ui["hints"]
                    assert hints["endpointExample"] and hints["endpointPrefixes"] and hints["mappingPattern"], ui
                    assert {"sourceRequirements", "sourceSelection", "targetMapping", "targetHelp"} <= hints["labels"].keys(), ui
                    assert hints["mappingError"] in hints["errors"], ui
                    assert all(code.startswith(ui["errorPrefix"] + "_") for code in hints["errors"]), ui
                    for text in (*hints["labels"].values(), *hints["errors"].values()):
                        assert text["zh"] and text["en"], ui
                    console_hints[product] = ui
                else:
                    assert "nativeSnapshotUi" not in row, row
            evidence.setdefault(product, {})[role] = {
                key: row.get(key) for key in ("status", "note", "noteZh", "nativeProfiles", "providerProblem")}
            if product in enabled:
                assert row["status"] in {"VERIFIED", "AVAILABLE"}, row
                assert all(row[field] in {"VERIFIED", "AVAILABLE"} for field in ROLE_KEYS), row
                assert row.get("nativeProfiles"), row
            else:
                assert row["status"] in {"PLANNED", "UNAVAILABLE"}, row
                assert "nativeProfiles" not in row and row["providerProblem"] == MISSING, row
        products = {row["id"]: row for row in request("/api/connection-products") if row["id"] in PROFILES}
        assert set(products) == PROFILES.keys(), products
        for product in PROFILES.keys() - enabled:
            row = products[product]
            assert row["providerProblem"] == MISSING and not row["nativeSql"], row
            assert row["connectionProbe"] == row["connectionExplorer"] == "UNAVAILABLE", row
            assert {role["role"]: role["status"] for role in row["roles"]} == {
                role: "PLANNED" for role in ("SOURCE", "SINK", "SQL")}, row
        connections = {product: saved_connection_identity(request, product, mode == "previous", env)
                       for product in sorted(enabled)}
        return {"loadedTasks": sorted(loaded), "missingTasks": sorted(missing), "storedTaskConfigurations": task_configs,
                "roleBadges": {product: {role: row["status"] for role, row in roles.items()} for product, roles in evidence.items()},
                "catalogEvidence": evidence, "consoleHints": console_hints, "nativeDirectory": directory,
                "logos": asset_digests(address, enabled - set(absent_logos), directory), "connectionProducts": products,
                "savedConnections": connections}


def legacy_connection_contract(products):
    features = ("connectionExplorer", "connectionExplorerPreview", "connectionQuery", "connectionProbe",
                "connectionProbeRoles", "nativeData", "nativeSql")
    role_attributes = (*ROLE_KEYS, "status", "note", "noteZh", "nativeProfiles", "sourcePositionVersion", "targetReceiptVersion",
                       "connectorSpiVersion", "externalJournal")
    return {product: {"features": {key: present.get(key) for key in features},
                      "roles": {role["role"]: {key: role.get(key) for key in role_attributes}
                                for role in present["roles"]}}
            for product, present in products.items()}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--bundled", required=True, type=Path)
    parser.add_argument("--thin", required=True, type=Path)
    parser.add_argument("--provider", required=True, action="append", metavar="PRODUCT=JAR")
    parser.add_argument("--dependency", action="append", type=Path, default=[],
                        help="Product JAR needed by every configuration, such as the PostgreSQL provider")
    parser.add_argument("--open-search-ui-replacement", type=Path,
                        help="optional alternate OpenSearch module with changed console hints")
    parser.add_argument("--open-search-without-logo", type=Path,
                        help="optional OpenSearch module with the logo resource removed")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    java, previous, bundled, thin, output = (path.resolve() for path in
            (args.java, args.previous, args.bundled, args.thin, args.output))
    pairings = [argument.split("=", 1) for argument in args.provider]
    if any(len(pair) != 2 for pair in pairings) or {pair[0] for pair in pairings} != PROFILES.keys() \
            or len(pairings) != len(PROFILES):
        parser.error("supply exactly one --provider PRODUCT=JAR for OPENSEARCH, QDRANT and APACHE_AGE")
    providers = {product: Path(path).resolve() for product, path in pairings}
    dependencies = [str(path.resolve(strict=True)) for path in args.dependency]
    output.mkdir(parents=True)
    configs = write_legacy_tasks(output / "tasks")
    paths = [path for _, _, path in configs.values()]
    input_hashes = {path.name: digest(path) for path in paths}
    env = os.environ | {"RM_NATIVE_FIXTURE_PASSWORD": "readonly-assembly-fixture",
                        "RM_NATIVE_FIXTURE_KEY": FIXTURE_KEY}

    def classpath(enabled, modules=providers):
        return os.pathsep.join([str(thin), *dependencies, *(str(modules[product]) for product in PROFILES if product in enabled)])

    def artifact_hashes():
        return {"previousSha256": digest(previous), "bundledSha256": digest(bundled), "thinSha256": digest(thin),
                "providerSha256": {product: digest(file) for product, file in providers.items()}}

    hashes = artifact_hashes()
    bundle = service_providers(bundled)
    external = {product: service_providers(file) for product, file in providers.items()}
    assert not service_providers(thin), "The provider-free core unexpectedly ships native snapshot service implementations"
    assert all(len(names) == 1 for names in external.values()), external
    # HBase is source-only and uses the separate HBase lifecycle fixture.
    source_only = {"io.github.rivomesh.hbase.HBaseSnapshotProvider"}
    assert set(bundle) == {names[0] for names in external.values()} | source_only, (bundle, external)
    with ZipFile(thin) as artifact:
        thin_classes = set(artifact.namelist())
        assert all(name.replace(".", "/") + ".class" not in thin_classes for name in bundle), bundle
    for product, module in providers.items():
        bundled_path = "META-INF/rivomesh/" + PROFILES[product]["logo"]
        old_path = "console/brand/connections/" + PROFILES[product]["logo"]
        with ZipFile(module) as artifact, ZipFile(bundled) as application:
            assert "io/github/rivomesh/api/NativeSnapshotProvider.class" not in artifact.namelist(), module
            assert artifact.read(bundled_path) == application.read(bundled_path), product
            assert {bundled_path, old_path}.isdisjoint(thin_classes), product
            assert old_path not in application.namelist(), product

    old = identities(java, str(previous), paths, env)
    selected = PROFILES.keys() - {"QDRANT"}
    assert set(old) == set(configs)
    assert old == identities(java, str(bundled), paths, env)
    assert old == identities(java, classpath(PROFILES), paths, env)
    assert {name: record for name, record in old.items() if configs[name][0] in selected} == identities(java,
        classpath(selected), [path for product, _, path in configs.values() if product in selected], env)
    for _, _, path in configs.values():
        result = program(java, classpath(set()), "io.github.rivomesh.Main", ["check", path], env)
        assert result.returncode != 0 and MISSING in result.stdout + result.stderr, (path.name, result.stdout, result.stderr)
    missing_qdrant = next(path for product, role, path in configs.values() if product == "QDRANT" and role == "SINK")
    edited = missing_qdrant.with_name("qdrant-dimension.identity-proof")
    original_yaml = missing_qdrant.read_text()
    assert original_yaml.count("dimensions: 3") == 1
    edited.write_text(original_yaml.replace("dimensions: 3", "dimensions: 4"))
    original = identities(java, str(previous), [missing_qdrant], env)
    edited_old = identities(java, str(previous), [edited], env)
    assert original != edited_old == identities(java, classpath(PROFILES), [edited], env)

    age_target = next(path for product, role, path in configs.values() if product == "APACHE_AGE" and role == "SINK")
    invalid_age = output / "age-missing-user.yml"
    age_config = age_target.read_text()
    assert age_config.count("    username: pg_fixture\n") == 1
    invalid_age.write_text(age_config.replace("    username: pg_fixture\n", ""))
    invalid_search = output / "search-invalid-index-prefix.yml"
    _, search = legacy_task("OPENSEARCH", "SINK")
    invalid_search.write_text(search.replace("sales: proof", "sales: '-invalid'"))
    expected_codes = [
        {"configCode": "TARGET_CONFIG_INVALID", "publicCode": "CONFIG_INVALID"},
        {"configCode": "OPENSEARCH_TARGET_PREFIX_REQUIRED", "publicCode": "OPENSEARCH_TARGET_PREFIX_REQUIRED"},
    ]
    for packages in (str(previous), str(bundled), classpath(PROFILES)):
        actual_codes = identities(java, packages, [invalid_age, invalid_search], env, mode="--check-errors")
        assert actual_codes == expected_codes, actual_codes

    modes = {}
    saved_hashes = None
    for name, packages, enabled in (("previous", str(previous), PROFILES),
            ("bundled", str(bundled), PROFILES), ("external-all", classpath(PROFILES), PROFILES),
            ("external-missing-qdrant", classpath(selected), selected), ("external-none", classpath(set()), set()),
            ("external-restored", classpath(PROFILES), PROFILES)):
        modes[name] = app_mode(java, packages, name, output, output / "tasks", configs, enabled, env)
        assert modes[name]["logos"] == {product: modes["previous"]["logos"][product] for product in enabled}, modes[name]["logos"]
        assert modes[name]["storedTaskConfigurations"] == modes["previous"]["storedTaskConfigurations"]
        assert input_hashes == {path.name: digest(path) for path in paths}
        registry = output / "controller" / "connections"
        persisted = {file.name: digest(file) for file in registry.glob("*.connection")}
        if name == "previous":
            assert len(persisted) == len(PROFILES), persisted
            saved_hashes = persisted
        else:
            assert persisted == saved_hashes, persisted
    assert modes["bundled"] == modes["external-all"] == modes["external-restored"]
    assert modes["previous"]["catalogEvidence"] == modes["bundled"]["catalogEvidence"]
    before_contract = legacy_connection_contract(modes["previous"]["connectionProducts"])
    after_contract = legacy_connection_contract(modes["bundled"]["connectionProducts"])
    assert before_contract == after_contract, (before_contract, after_contract)
    assert modes["previous"]["savedConnections"] == modes["external-restored"]["savedConnections"]
    if args.open_search_ui_replacement:
        replacement = args.open_search_ui_replacement.resolve(strict=True)
        assert digest(replacement) != hashes["providerSha256"]["OPENSEARCH"]
        modules = providers | {"OPENSEARCH": replacement}
        modes["external-ui-replacement"] = app_mode(java, classpath(PROFILES, modules), "external-ui-replacement",
                                                    output, output / "tasks", configs, PROFILES, env)
        original, altered = modes["external-all"], modes["external-ui-replacement"]
        assert original["consoleHints"]["OPENSEARCH"] != altered["consoleHints"]["OPENSEARCH"], altered["consoleHints"]
        assert altered["consoleHints"]["OPENSEARCH"]["hints"]["endpointExample"] != original["consoleHints"]["OPENSEARCH"]["hints"]["endpointExample"]
        metadata = {"consoleHints", "nativeDirectory", "logos"}
        assert {key: value for key, value in original.items() if key not in metadata} == {
            key: value for key, value in altered.items() if key not in metadata}
        for product in PROFILES.keys() - {"OPENSEARCH"}:
            assert original["logos"][product] == altered["logos"][product]
        assert altered["logos"]["OPENSEARCH"] != original["logos"]["OPENSEARCH"]
        assert altered["nativeDirectory"]["OPENSEARCH"]["name"] != original["nativeDirectory"]["OPENSEARCH"]["name"]
        assert old == identities(java, classpath(PROFILES, modules), paths, env)
    if args.open_search_without_logo:
        modules = providers | {"OPENSEARCH": args.open_search_without_logo.resolve(strict=True)}
        modes["external-logo-missing"] = app_mode(java, classpath(PROFILES, modules), "external-logo-missing",
            output, output / "tasks", configs, PROFILES, env, absent_logos={"OPENSEARCH"})
        assert modes["external-logo-missing"]["roleBadges"] == modes["external-all"]["roleBadges"]
        assert old == identities(java, classpath(PROFILES, modules), paths, env)
    assert hashes == artifact_hashes()
    (output / "manifest.json").write_text(json.dumps({"status": "PASS", **hashes,
        "v1ConfigSha256": input_hashes, "legacyIdentity": old, "missingProvider": MISSING,
        "serviceProviders": external, "modes": modes}, indent=2) + "\n")
    print("NATIVE_SNAPSHOT_ASSEMBLY_COMPATIBLE " + hashes["thinSha256"], flush=True)


if __name__ == "__main__":
    main()
