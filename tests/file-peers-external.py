#!/usr/bin/env python3
"""Qualify an external mounted file and both declared database peers against one frozen core."""

import argparse
import copy
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.parse import urlencode
from zipfile import ZIP_DEFLATED, ZipFile


ROOT = Path(__file__).resolve().parents[1]
CSV = runpy.run_path(str(ROOT / "tests/csv-native.py"))
command, config, controller, digest, fingerprint_file, managed_run, native_pg, port, save, verify_logo, wait_for = (
    CSV[key] for key in ("command", "config", "controller", "digest", "fingerprint_file", "managed_run", "native_pg",
                         "port", "save", "verify_logo", "wait_for"))
identities = runpy.run_path(str(ROOT / "tests/native-snapshot-providers.py"))["identities"]
source_digest = runpy.run_path(str(ROOT / "tests/product-bundle-isolation.py"))["core_tree_digest"]
POSTGRES_IMAGE = "postgres:17.12"
FILE_PRODUCT = "FILE_PAIR_FIXTURE"
DATABASE_PRODUCT = "DB_FILE_FIXTURE"
JDBC_PRODUCT = "JDBC_FILE_FIXTURE"
FILE_NAMESPACE = "pair_files"
ENDPOINT = "paircsv://local/fixture"
FILE_KIND = "FILE_SNAPSHOT"
FILE_MISSING = "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED"
DATABASE_MISSING = "DATABASE_SOURCE_PROVIDER_NOT_INSTALLED"
JDBC_MISSING = "JDBC_TARGET_PROVIDER_NOT_INSTALLED"
WRONG_PEER = "SNAPSHOT_FILE_PEER_UNSUPPORTED"
CSV_PRODUCT = ROOT / "connectors/products/lakehouse/csv"


def build(javac, classpath, output, implementations, sources, assets=()):
    output.mkdir()
    classes = output / "classes"
    command(javac, "--release", "21", "-cp", classpath, "-d", classes, *sources)
    artifact = output / "module.jar"
    with ZipFile(artifact, "w", compression=ZIP_DEFLATED) as jar:
        for file in sorted(classes.rglob("*.class")):
            jar.write(file, file.relative_to(classes).as_posix())
        for contract, implementation in implementations.items():
            jar.writestr("META-INF/services/io.github.rivomesh.api." + contract, implementation + "\n")
        for file, resource in assets:
            jar.write(file, resource)
    return artifact


def build_file(javac, classpath, directory, variant, logo=True):
    """Rebuild the CSV transport with its own package, product identity, mount and peer descriptor."""
    old_package = "io.github.rivomesh.example.csv"
    package = f"io.github.rivomesh.fixture.file{variant}"
    generated = directory / (variant + "-sources")
    generated.mkdir()
    sources = []
    logo_resource = "META-INF/rivomesh/file-pair-fixture/logo.png"
    asset = CSV_PRODUCT / "src/main/resources/META-INF/rivomesh/csv/logo.png"
    for source in sorted((CSV_PRODUCT / "src/main/java").rglob("*.java")):
        contents = source.read_text().replace(old_package, package)
        contents = contents.replace("csv://local/", "paircsv://local/")
        if source.name == "CsvSnapshotProvider.java":
            contents = contents.replace('PRODUCT = "CSV"', f'PRODUCT = "{FILE_PRODUCT}"')
            contents = contents.replace('NAMESPACE = "csv"', f'NAMESPACE = "{FILE_NAMESPACE}"')
            contents = contents.replace('"CSV_UTF8_V1"', '"FILE_PAIR_UTF8_V1"')
            contents = contents.replace('"RIVOMESH_CSV_ROOT"', '"RIVOMESH_FILE_PAIR_ROOT"')
            contents = contents.replace('new Profile(PRODUCT, "CSV",', 'new Profile(PRODUCT, "Mounted file peer fixture",')
            logo_setting = f'"{logo_resource}"' if logo else "null"
            contents = contents.replace('"META-INF/rivomesh/csv/logo.png"', logo_setting)
            override = f"""
    @Override public java.util.Set<String> snapshotPeers(Role role) {{
        return switch (role) {{
            case SOURCE -> java.util.Set.of("{JDBC_PRODUCT}");
            case SINK -> java.util.Set.of("{DATABASE_PRODUCT}");
        }};
    }}
"""
            marker = "    @Override public boolean verified"
            assert marker in contents
            contents = contents.replace(marker, override + "\n" + marker)
        path = generated / source.name
        path.write_text(contents)
        sources.append(path)
    return build(javac, classpath, directory / variant,
                 {"SnapshotFileProvider": package + ".CsvSnapshotProvider"}, sources,
                 [(asset, logo_resource)] if logo else [])


def build_jdbc(javac, classpath, directory):
    original = (ROOT / "connectors/products/relational/postgresql/profiles/text/src/main/java"
                / "io/github/rivomesh/example/postgrestext/PostgresTextProvider.java")
    source = directory / original.name
    contents = original.read_text().replace("io.github.rivomesh.example.postgrestext", "io.github.rivomesh.fixture.files")
    contents = contents.replace('"RIVOMESH_PG_TEXT"', f'"{JDBC_PRODUCT}"')
    contents = contents.replace('"PG17_TEXT_V1"', '"PG17_FILE_PEER_V1"')
    contents = contents.replace('"META-INF/rivomesh/postgres-text/logo.png"', "null")
    source.write_text(contents)
    return build(javac, classpath, directory / "jdbc",
                 {"JdbcTargetProvider": "io.github.rivomesh.fixture.files.PostgresTextProvider"}, [source])


def classpath(*entries):
    return os.pathsep.join(str(entry) for entry in entries)


def compare_legacy(java, previous, installed, csv_plugin, directory, env, endpoint):
    documents = []
    postgres = {"type": "POSTGRESQL", "database": "source", "username": "postgres", "password": "fingerprint-fixture",
                "postgresql": {"url": endpoint + "/source", "publication": "fixture_pub", "slotPrefix": "fixture_file"}}
    fixture_target = {"product": "POSTGRESQL", "url": endpoint + "/destination", "username": "postgres",
                      "password": "fingerprint-fixture"}
    for product, scheme, kind in (("CSV", "csv", FILE_KIND), ("PARQUET", "parquet", None)):
        address = f"{scheme}://local/fixture"
        alias = {"connectorKind": kind} if kind else {}
        export = config(f"{scheme}-v1-out", "LOCAL", postgres, "fixture", ["orders"],
                        {"product": product, "url": address, "mappings": {"fixture": "legacy"}, **alias})
        imported = config(f"{scheme}-v1-in", "LOCAL", {"type": product, "jdbc": {"url": address}, **alias},
                          scheme, ["manual"], fixture_target | {"mappings": {scheme: "legacy"}})
        for task in (export, imported):
            path = directory / (task["pipelineId"] + ".json")
            path.write_text(json.dumps(task))
            documents.append(path)
    flag = {"mode": "--include-connector-kinds"}
    old = identities(java, classpath(previous, csv_plugin), documents, env, **flag)
    new = identities(java, classpath(installed, csv_plugin), documents, env, **flag)
    assert old == new and len(new) == 4, (old, new)
    return new


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java", "core", "postgresql", "parquet", "csv", "previous", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Fixture assertions require Python without optimization")
    support = [args.postgresql.resolve(strict=True), args.parquet.resolve(strict=True)]
    core, previous, csv_plugin, java = (path.resolve(strict=True) for path in (args.core, args.previous, args.csv, args.java))
    output = args.output.resolve()
    os.umask(0o077)
    output.mkdir(parents=True)
    core_sources_before = source_digest()
    inputs = (core, previous, *support, csv_plugin)
    hashes = {str(path): digest(path) for path in inputs}
    base = classpath(core, *support)
    javac = java.with_name("javac")
    provider = build_file(javac, base, output, "installed")
    replacement = build_file(javac, base, output, "replacement", logo=False)
    jdbc = build_jdbc(javac, base, output)
    database_class = "io.github.rivomesh.fixture.files.ExternalFileDatabaseSource"
    database = build(javac, base, output / "database",
                     {role: database_class for role in ("DatabaseSourceProvider", "DataWorkspaceProvider")},
                     [ROOT / "tests/file-peers/ExternalFileDatabaseSource.java"])
    installed = classpath(base, provider, jdbc, database)
    restored = classpath(base, replacement, jdbc, database)
    recovery_classes = output / "recovery-classes"
    command(javac, "--release", "21", "-cp", base, "-d", recovery_classes,
            ROOT / "tests/csv/CsvPublicationNative.java", ROOT / "tests/database-source/ExternalDatabaseSourceCut.java")

    mount = output / "mount"
    files = mount / "fixture"
    files.mkdir(parents=True)
    (files / "manual.csv").write_bytes(CSV["CSV_INPUT"].encode("utf-8"))
    (files / "recovery.csv").write_bytes(b"id,label,detail\r\n1,checkpoint,retained\r\n")
    secret, token, suffix = secrets.token_hex(24), secrets.token_hex(32), secrets.token_hex(5)
    postgres = f"rivomesh-file-pairs-{suffix}"
    env = os.environ | {"RIVOMESH_FILE_PAIR_ROOT": str(mount), "RIVOMESH_CSV_ROOT": str(mount), "POSTGRES_PASSWORD": secret}
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    platform = output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": address, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(output / "state"),
        "tasksDirectory": str(output / "tasks")}))
    cli_file = output / "active.json"

    def docker(*arguments, check=True):
        return subprocess.run(("docker", *arguments), env=env, capture_output=True, text=True, check=check, timeout=60)

    def serve(label, packages):
        return controller(str(java), packages, str(platform), env, label, output, token, address)

    def sql(statement, database_name="destination"):
        return native_pg(postgres, database_name, statement)

    def run(label, packages, document, main="io.github.rivomesh.Main", commands=("check",), trailing=()):
        cli_file.write_text(json.dumps(document))
        try:
            result = subprocess.run([str(java), "-Xmx256m", "-cp", packages, main, *commands, cli_file, *trailing],
                                    cwd=ROOT, env=env, capture_output=True, text=True, timeout=100)
            (output / (label + ".log")).write_text(result.stdout + result.stderr)
            return result
        finally:
            cli_file.unlink()

    def reject(label, packages, document, reason):
        result = run(label, packages, document)
        diagnostic = result.stderr + result.stdout
        assert result.returncode != 0 and reason in diagnostic, diagnostic

    docker("run", "-d", "--pull=never", "--name", postgres, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
           POSTGRES_IMAGE, "-c", "wal_level=logical")
    try:
        wait_for("PostgreSQL readiness", lambda: docker("exec", postgres, "pg_isready", "-h", "127.0.0.1",
                 "-U", "postgres", check=False).returncode == 0)
        for database_name in ("source", "destination"):
            docker("exec", postgres, "createdb", "-U", "postgres", database_name)
        sql(r"""
            CREATE SCHEMA fixture;
            CREATE TABLE fixture.orders(id integer PRIMARY KEY, label text NOT NULL, detail text);
            ALTER TABLE fixture.orders REPLICA IDENTITY FULL;
            INSERT INTO fixture.orders VALUES
              (1,$v$中文, "quote"$v$,$v$line one
line two$v$),(2,'',NULL),(3,$v$\N$v$,'literal');
            CREATE PUBLICATION fixture_pub FOR TABLE fixture.orders;
        """, "source")
        endpoint = f"jdbc:postgresql://127.0.0.1:{port(postgres, 5432)}"
        passwords = {"username": "postgres", "password": secret}
        exported = config("file-peer-out", "LOCAL", {"type": DATABASE_PRODUCT, "jdbc": {}}, "fixture", ["orders"],
                          {"product": FILE_PRODUCT, "mappings": {"fixture": "peer"}})
        imported = config("file-peer-in", "LOCAL", {"type": FILE_PRODUCT, "jdbc": {}}, FILE_NAMESPACE, ["manual"],
                          {"product": JDBC_PRODUCT, "connectorOptions": {"textStorage": "VARCHAR"},
                           "metadataSchema": "peer_meta", "mappings": {FILE_NAMESPACE: "peer_rows"}})

        def resolved(spec):
            resolved_spec = copy.deepcopy(spec)
            source, target = resolved_spec["source"], resolved_spec["targets"][0]
            if source["type"] == FILE_PRODUCT:
                source.update(connectorKind=FILE_KIND, jdbc={"url": ENDPOINT})
                target.update(connectorKind="JDBC", url=endpoint + "/destination", **passwords)
            else:
                source.update(connectorKind="DATABASE_SOURCE", jdbc={"url": endpoint + "/source"}, **passwords)
                target.update(connectorKind=FILE_KIND, url=ENDPOINT)
            resolved_spec["journal"]["path"] = str(output / (spec["pipelineId"] + "-journal"))
            return resolved_spec

        full_export, full_import = (resolved(spec) for spec in (exported, imported))
        before = compare_legacy(java, previous, installed, csv_plugin, output, env, endpoint)
        reject("import-no-file", classpath(base, jdbc), full_import, FILE_MISSING)
        reject("export-no-file", classpath(base, database), full_export, FILE_MISSING)
        reject("export-no-source", classpath(base, provider), full_export, DATABASE_MISSING)
        reject("import-no-target", classpath(base, provider), full_import, JDBC_MISSING)
        wrong_target = copy.deepcopy(full_import)
        wrong_target["targets"][0].update(product="POSTGRESQL", connectorKind=None, connectorOptions=None)
        wrong_source = copy.deepcopy(full_export)
        wrong_source["source"] = {"type": "POSTGRESQL", "clusterId": "wrong-peer", "topology": "SINGLE",
            "database": "source", "postgresql": {"url": endpoint + "/source", "publication": "fixture_pub",
            "slotPrefix": "fixture_file"}, **passwords}
        wrong_mode = copy.deepcopy(full_import)
        wrong_mode["targets"][0]["syncMode"] = "SNAPSHOT_AND_INCREMENTAL"
        for name, problem in (("wrong-target", wrong_target), ("wrong-source", wrong_source), ("wrong-mode", wrong_mode)):
            reject(name, installed, problem, WRONG_PEER)
        for label, spec in (("check-import", full_import), ("check-export", full_export)):
            run(label, installed, spec).check_returncode()
        published = files / "peer__orders.csv"
        assert not published.exists() and sql("SELECT to_regnamespace('peer_rows') IS NULL") == "t"

        with serve("installed", installed) as request:
            products = {product["id"]: product for product in request("/api/connection-products")}
            descriptor = products[FILE_PRODUCT]["fileConnector"]
            assert descriptor["sourcePeers"] == [JDBC_PRODUCT] and descriptor["sinkPeers"] == [DATABASE_PRODUCT], descriptor
            logo = descriptor["logo"]
            verify_logo(address, logo, installed=True)
            assert products[DATABASE_PRODUCT]["databaseSource"]["available"], products[DATABASE_PRODUCT]
            assert products[JDBC_PRODUCT]["jdbcConnector"]["available"], products[JDBC_PRODUCT]
            mount_connection = save(request, "file-pair", FILE_PRODUCT, ENDPOINT, ("SOURCE", "SINK", "SQL"))
            source_connection = save(request, "database-peer", DATABASE_PRODUCT, endpoint + "/source", ("SOURCE",), secret)
            target_connection = save(request, "jdbc-peer", JDBC_PRODUCT, endpoint + "/destination", ("SINK",), secret)
            for connection, role in ((mount_connection, "SOURCE"), (mount_connection, "SINK"),
                                     (source_connection, "SOURCE"), (target_connection, "SINK")):
                probe = request(f"/api/connections/{connection['id']}/test", {"role": role,
                    "expectedRevision": connection["revision"]})
                assert "CONNECTION_REACHABLE" in json.dumps(probe), probe
            catalog = request("/api/v1/connections/database-peer/catalog?" + urlencode({"role": "SOURCE",
                "revision": source_connection["revision"], "catalog": "fixture"}))
            assert [item["name"] for item in catalog["items"]] == ["orders"], catalog
            assert managed_run(request, exported, source_connection, mount_connection, None)["rows"] == len(CSV["DATA"])
            assert published.is_file()
            imported["sourceTables"][FILE_NAMESPACE] = ["peer__orders"]
            assert managed_run(request, imported, mount_connection, target_connection, None)["rows"] == len(CSV["DATA"])
            for job, expected in (("file-peer-out", ("DATABASE_SOURCE", FILE_KIND)),
                                  ("file-peer-in", (FILE_KIND, "JDBC"))):
                stored = request(f"/api/tasks/{job}/configuration")["config"]
                assert (stored["source"]["connectorKind"], stored["targets"][0]["connectorKind"]) == expected, stored

        def receipt():
            return json.loads(sql("""SELECT json_build_array(snapshot_id,snapshot_state,next_part,row_count)
                FROM peer_meta.rm_sink_table WHERE pipeline_id='file-peer-in' AND subscription_id='target-1'"""))

        def rows():
            return json.loads(sql("SELECT json_agg(json_build_array(id,label,detail) ORDER BY id) "
                                  "FROM peer_rows.peer__orders"))

        file_identity = fingerprint_file(published)
        original_receipt = receipt()
        assert original_receipt[0] and original_receipt[1:] == ["COMPLETE", len(CSV["DATA"]), len(CSV["DATA"])], original_receipt
        assert rows() == CSV["DATA"]
        def check_blocked(request, job, reason):
            task = request(f"/api/tasks/{job}")
            assert task["workerState"] == "START_BLOCKED" and task["problem"] == reason, task
            rejected = request(f"/api/tasks/{job}/actions", {"action": "START",
                "expectedRevision": task["revision"]}, expected=409)
            assert rejected["code"] == reason, rejected

        with serve("removed-file", classpath(base, jdbc, database)) as request:
            verify_logo(address, logo, installed=False)
            for job in ("file-peer-in", "file-peer-out"):
                check_blocked(request, job, FILE_MISSING)
        with serve("removed-peers", classpath(base, provider)) as request:
            check_blocked(request, "file-peer-in", JDBC_MISSING)
            check_blocked(request, "file-peer-out", DATABASE_MISSING)
        with serve("replacement-no-logo", restored) as request:
            descriptor = next(row["fileConnector"] for row in request("/api/connection-products") if row["id"] == FILE_PRODUCT)
            assert descriptor["available"] and not descriptor.get("logo"), descriptor
            verify_logo(address, logo, installed=False)
            for job in ("file-peer-in", "file-peer-out"):
                snapshot = request(f"/api/tasks/{job}")["status"]
                assert snapshot["phase"] == "SNAPSHOT_DONE" and snapshot["pending_transactions"] == 0, snapshot
        assert file_identity == fingerprint_file(published) and original_receipt == receipt() and rows() == CSV["DATA"]

        file_fault = copy.deepcopy(full_export)
        file_fault.update(pipelineId="file-peer-out-cut")
        file_fault["targets"][0]["mappings"]["fixture"] = "peer_cut"
        file_fault["journal"].update(path=str(output / "file-cut-journal"), namespace="file_peer_out_cut")
        file_proof = output / "file-receipt.json"
        file_state = files / "peer_cut__orders.csv"
        publication_probe = "io.github.rivomesh.CsvPublicationNative"
        run("export-interrupted", classpath(installed, recovery_classes), file_fault, publication_probe,
            ("interrupt",), [file_proof]).check_returncode()
        published_before_restart = fingerprint_file(file_state)
        resumed = run("export-resumed", classpath(restored, recovery_classes), file_fault, publication_probe,
                      ("resume",), [file_proof])
        resumed.check_returncode()
        assert "CSV_PUBLICATION_RECEIPT_RECOVERED" in resumed.stdout and fingerprint_file(file_state) == published_before_restart

        read_fault = copy.deepcopy(full_import)
        read_fault.update(pipelineId="file-peer-in-cut")
        read_fault["sourceTables"][FILE_NAMESPACE] = ["recovery"]
        read_fault["targets"][0].update(metadataSchema="peer_cut_meta", mappings={FILE_NAMESPACE: "peer_cut_rows"})
        read_fault["journal"].update(path=str(output / "read-cut-journal"), namespace="file_peer_in_cut")
        read_proof = output / "source-checkpoint.json"
        cut_probe = "io.github.rivomesh.ExternalDatabaseSourceCut"
        run("import-interrupted", classpath(installed, recovery_classes), read_fault,
            cut_probe, ("interrupt",), [read_proof]).check_returncode()
        run("import-resumed", restored, read_fault, commands=("run",)).check_returncode()
        run("import-verified", classpath(restored, recovery_classes), read_fault,
            cut_probe, ("verify",), [read_proof]).check_returncode()
        assert sql("SELECT label FROM peer_cut_rows.recovery") == "checkpoint"
        assert sql("SELECT snapshot_id FROM peer_cut_meta.rm_sink_table") == json.loads(read_proof.read_text())["snapshotId"]
    finally:
        docker("rm", "-fv", postgres, check=False)

    assert hashes == {str(path): digest(path) for path in inputs}
    assert core_sources_before == source_digest()
    (output / "manifest.json").write_text(json.dumps({"status": "PASS", "coreSha256": hashes[str(core)],
        "sourceSha256": core_sources_before, "postgresImage": POSTGRES_IMAGE,
        "providerSha256": {name: digest(path) for name, path in (("file", provider), ("database", database),
            ("jdbc", jdbc), ("replacementWithoutLogo", replacement))},
        "fileProduct": FILE_PRODUCT, "sourcePeer": JDBC_PRODUCT, "sinkPeer": DATABASE_PRODUCT,
        "legacyIdentities": before, "receipt": original_receipt, "publishedFile": file_identity,
        "workerReception": {"rows": len(CSV["DATA"]), "boundConnectionRevisions": True, "checkpointResumed": True},
        "filePublication": {"sameFileAfterRestart": True, "publicationReceiptResumed": True},
        "noProvider": {"file": FILE_MISSING, "sourcePeer": DATABASE_MISSING, "jdbcPeer": JDBC_MISSING},
        "sameOriginLogo": True}, ensure_ascii=False, indent=2) + "\n")
    print("EXTERNAL_FILE_PEERS_ACCEPTED " + hashes[str(core)])


if __name__ == "__main__":
    main()
