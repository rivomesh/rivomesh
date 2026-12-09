#!/usr/bin/env python3
"""Compare V1 analytical tasks on bundled and independently assembled runtimes."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


ENDPOINTS = {
    "CLICKHOUSE": "http://analytical.example:8123",
    "DORIS": "jdbc:mysql://analytical.example:9030/warehouse",
    "STARROCKS": "jdbc:mysql://analytical.example:9030/warehouse",
    "HIVE": "jdbc:hive2://analytical.example:10000/warehouse",
    "GBASE_8A": "jdbc:gbase://analytical.example:5258/warehouse",
    "GREENPLUM": "jdbc:postgresql://analytical.example:5432/warehouse",
    "CLOUDBERRY": "jdbc:postgresql://analytical.example:5432/warehouse",
}
MPP = {"GREENPLUM", "CLOUDBERRY"}


PROBE = """
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.platform.AdapterCatalog;
import java.nio.file.Path;
import java.util.Set;

class AnalyticalProductWire {
    public static void main(String[] paths) throws Exception {
        var products = Set.of("CLICKHOUSE", "DORIS", "STARROCKS", "HIVE", "GBASE_8A", "GREENPLUM", "CLOUDBERRY");
        var capabilities = AdapterCatalog.entries().stream()
                .filter(row -> products.contains(row.get("id"))).toList();
        System.out.println(Codec.encode(capabilities));
        for (String path : paths) {
            try {
                var config = PipelineConfig.load(Path.of(path));
                var options = new java.util.TreeMap<String, Object>();
                for (var target : Codec.JSON.valueToTree(config).path("targets")) {
                    for (var group : java.util.List.of("clickhouse", "doris", "hive", "gbase8a"))
                        if (target.hasNonNull(group)) options.put(group, target.get(group));
                }
                System.out.println(Codec.encode(java.util.Map.of("fingerprint", config.fingerprint(), "v1Options", options)));
            } catch (IllegalArgumentException | IllegalStateException blocked) {
                System.out.println(Codec.encode(blocked.getMessage()));
            }
        }
    }
}
"""


def fixtures(directory):
    def target(product, endpoint, mode):
        return {"id": "warehouse", "product": product, "url": endpoint, "username": "writer",
                "password": "fixture", "syncMode": mode, "mappings": {"warehouse": "landing"}}

    base = {"formatVersion": 1, "pipelineId": "analytical-compatibility", "nodeId": "fixture",
            "databases": ["warehouse"], "sourceTables": {"warehouse": ["orders"]},
            "journal": {"mode": "LOCAL", "path": str(directory / "journal")}}
    mysql = {"type": "MYSQL", "clusterId": "fixture", "database": "warehouse", "host": "upstream.example",
             "username": "reader", "serverId": 191101}
    postgres = {"type": "POSTGRESQL", "clusterId": "fixture", "database": "source", "username": "reader",
                "postgresql": {"url": "jdbc:postgresql://upstream.example:5432/source",
                               "publication": "fixture_pub", "slotPrefix": "fixture"}}

    files = []
    for product, endpoint in ENDPOINTS.items():
        source = {"type": product, "clusterId": "fixture", "database": "warehouse", "username": "reader",
                  "jdbc": {"url": endpoint}}
        incoming = base | {"source": source, "targets": [
            target("POSTGRESQL", "jdbc:postgresql://destination.example:5432/copy", "SNAPSHOT_ONLY")]}
        destination = target(product, endpoint, "SNAPSHOT_ONLY" if product == "STARROCKS" else "SNAPSHOT_AND_INCREMENTAL")
        if product in {"CLICKHOUSE", "STARROCKS"}:
            destination["uniquePolicy"] = "DOWNGRADE_BUSINESS"
        if product == "HIVE":
            destination["hive"] = {}
        if product == "DORIS":
            destination["doris"] = {"loadUrl": "http://analytical.example:8040"}
        outgoing = base | {"source": postgres if product in MPP or product == "STARROCKS" else mysql, "targets": [destination]}
        variants = {"source": incoming, "target": outgoing}
        if product in MPP:
            variants["journal"] = base | {"source": mysql, "journal": {
                "mode": "EXTERNAL", "product": product, "url": endpoint, "username": "journal",
                "namespace": "sync_log"}, "targets": [target("POSTGRESQL", "jdbc:postgresql://destination.example/copy",
                                                            "SNAPSHOT_AND_INCREMENTAL")]}
        if product in {"HIVE", "GBASE_8A"}:
            baseline = copy.deepcopy(outgoing)
            selected = baseline["targets"][0]
            selected.update({"syncMode": "INCREMENTAL_ONLY", "explicitTablesOnly": True,
                             "tableRoutes": [{"sourceDatabase": "warehouse", "sourceTable": "orders",
                                              "targetNamespace": "landing", "targetTable": "orders"}]})
            if product == "HIVE":
                selected["hive"]["hdfsBaseline"] = {
                    "table": "seed_orders", "database": "seed", "snapshotId": 42, "reader": "seedreader",
                    "namenodeCertificateSha256": "a" * 64, "webHdfsOrigin": "https://namenode.example:9871",
                    "location": "hdfs://namenode.example:9000/seed/.snapshot/original/data"}
            else:
                selected["gbase8a"] = {"exportBaseline": {"sha256": "a" * 64, "file": "seed.psv"}}
            variants["baseline"] = baseline
        for role, config in variants.items():
            file = directory / f"{product}-{role}.json"
            file.write_text(json.dumps(config))
            files.append(file)
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    for name in ("previous", "bundled", "core", "postgres"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--module", type=Path, action="append", required=True)
    args = parser.parse_args()
    original = hashlib.file_digest(args.core.open("rb"), "sha256").hexdigest()
    with tempfile.TemporaryDirectory(prefix="rivomesh-analytical-v1-") as temporary:
        directory = Path(temporary)
        probe = directory / "AnalyticalProductWire.java"
        probe.write_text(PROBE)
        files = fixtures(directory)

        def run(classpath):
            result = subprocess.check_output([args.java, "-Xmx256m", "-cp",
                os.pathsep.join(map(str, classpath)), probe, *files], timeout=45, text=True)
            caps, *fingerprints = map(json.loads, result.splitlines())
            return {(row["id"], row["role"]): row for row in caps}, dict(zip((file.stem for file in files), fingerprints))

        old_caps, expected = run([args.previous])
        assert all(isinstance(value, dict) and len(value["fingerprint"]) == 64 for value in expected.values()), expected
        bundled_caps, bundled = run([args.bundled])
        installed_caps, installed = run([args.core, args.postgres, *args.module])
        absent_caps, absent = run([args.core, args.postgres])
        assert set(old_caps) == set(bundled_caps) == set(installed_caps) == set(absent_caps)
        assert installed == bundled, (installed, bundled)
        assert bundled == expected, {case: (before, bundled[case]) for case, before in expected.items() if before != bundled[case]}
        assert all(value.endswith("_NOT_INSTALLED") for value in absent.values()), absent
        assert {key: (row["status"], row.get("nativeProfiles")) for key, row in old_caps.items()} == {
            key: (row["status"], row.get("nativeProfiles")) for key, row in installed_caps.items()}
        assert installed_caps == bundled_caps
        assert all(row["status"] == "PLANNED" for row in absent_caps.values()), absent_caps

    assert hashlib.file_digest(args.core.open("rb"), "sha256").hexdigest() == original
    print(f"ANALYTICAL_V1_ISOLATED: {len(expected)} fingerprints, {len(old_caps)} roles, missing providers, core {original}")


if __name__ == "__main__":
    main()
