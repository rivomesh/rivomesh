#!/usr/bin/env python3
"""Compare persisted relational V1 task identities and JDBC bindings across two releases."""

import argparse
import base64
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

RUNNER = """
package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;

public final class RelationalV1Evidence {
    public static void main(String[] args) throws Exception {
        var result = new LinkedHashMap<String,Object>();
        for (var argument : args) {
            var file = Path.of(argument);
            var task = PipelineConfig.parse(Files.readString(file), file.getParent());
            var target = task.targets.getFirst();
            var journal = task.journalSettings();
            var evidence = new LinkedHashMap<String,Object>();
            evidence.put("fingerprint", task.fingerprint());
            evidence.put("source", task.effectiveSourceType());
            evidence.put("target", target.productId());
            var targetOptions = Codec.JSON.valueToTree(target);
            if (targetOptions.has("postgresExistingForeignKeys"))
                evidence.put("targetForeignKeys", targetOptions.path("postgresExistingForeignKeys"));
            if (!target.product.messaging()) {
                var settings = task.targetSettings(target, "fixture-epoch");
                evidence.put("targetDriver", settings.driver);
                if (settings.jdbcPolicy == null)
                    evidence.put("persistedTarget", Codec.JSON.valueToTree(settings).path("product").asText());
            }
            if ("SQLSERVER".equals(task.effectiveSourceType()) || "ORACLE".equals(task.effectiveSourceType()))
                evidence.put("sourceSettings", Codec.JSON.valueToTree(task.source).path(task.effectiveSourceType().toLowerCase(java.util.Locale.ROOT)));
            if (java.util.Set.of("POSTGRESQL", "OPENGAUSS", "GAUSSDB").contains(task.effectiveSourceType())) {
                var sourceOptions = Codec.JSON.valueToTree(task.source);
                evidence.put("sourceSettings", sourceOptions.path("postgresql"));
                if (sourceOptions.has("gaussdbCdc")) {
                    evidence.put("slotSettings", sourceOptions.path("gaussdbCdc"));
                    var policy = Codec.JSON.valueToTree(task).get("gaussDdlPolicy");
                    if (Files.readString(file).contains("\\"gaussDdlPolicy\\"")) evidence.put("ddlPolicy", policy);
                }
            }
            evidence.put("journal", journal.legacyProductId());
            evidence.put("journalDriver", journal.driver);
            result.put(file.getFileName().toString(), evidence);
        }
        System.out.println(Codec.encode(result));
    }
}
"""

GROUP_RUNNER = """
package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.Path;

public final class RelationalV1SavedConnection {
    public static void main(String[] args) throws Exception {
        try (var registry = new ConnectionRegistry(Path.of(args[1]), null, null, () -> {})) {
            if ("write".equals(args[0])) {
                var request = Model.JSON.createObjectNode()
                        .put("id", "source-group").put("product", "MYSQL").put("name", "Legacy source group")
                        .put("endpoint", "jdbc:mysql://source-a:3306/?sslMode=VERIFY_IDENTITY")
                        .put("username", "reader").put("credential", "fixture-secret");
                request.putObject("roles").putObject("SOURCE")
                        .putObject("mysqlGroup").putArray("additionalMembers").add("source-b:3306").add("source-c:3306");
                System.out.println(registry.save(null, request).get("revision"));
                return;
            }
            var definition = registry.binding("source-group", args[2]);
            var value = Model.JSON.valueToTree(definition.view());
            var source = value.path("roles").path("SOURCE");
            var members = source.path("mysqlGroup").path("additionalMembers");
            if (members.size() != 2 || !"source-b:3306".equals(members.get(0).asText())
                    || !"source-c:3306".equals(members.get(1).asText()))
                throw new IllegalStateException("V1 group members were lost");
            System.out.println(Model.JSON.writeValueAsString(source));
        }
    }
}
"""


JDBC = {
    "KINGBASE": ("jdbc:kingbase8://fixture:54321/test", "test"),
    "GBASE_8C": ("jdbc:gbase8c://fixture:5432/postgres", "postgres"),
    "GBASE_8S": ("jdbc:gbasedbt-sqli://fixture:9088/test:GBASEDBTSERVER=gbase01;DELIMIDENT=Y", "test"),
    "DM": ("jdbc:dm://fixture:5236", "DAMENG"),
    "IBM_DB2": ("jdbc:db2://fixture:50000/APPDB", "APPDB"),
}


def target(product, namespace, endpoint):
    return {"id": "target", "product": product, "metadataSchema": "sync_meta",
            "mappings": {"business": namespace}, "syncMode": "SNAPSHOT_ONLY", "url": endpoint,
            "username": "fixture"}


def source(product, topology):
    endpoint, database = JDBC[product]
    return {"type": product, "clusterId": "fixture", "database": database, "topology": topology,
            "username": "fixture", "db2" if product == "IBM_DB2" else "jdbc": {"url": endpoint}}


def configurations():
    common = {"formatVersion": 1, "nodeId": "local", "databases": ["business"]}
    for product in JDBC:
        name = product.lower().replace("_", "-")
        # Db2 V1 accepts an arbitrary topology label when no additional nodes are configured.
        topology = "GROUP_REPLICATION" if product == "IBM_DB2" else "SINGLE"
        yield name + "-source", {
            **common, "pipelineId": name + "-source", "source": source(product, topology),
            "sourceTables": {"business": ["ORDERS"]},
            "targets": [target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target")],
        }
        destination = target(product, "copy", JDBC[product][0])
        if product == "GBASE_8S":
            destination.update(metadataSchema="test", mappings={"business": "test"})
        if product in ("DM", "IBM_DB2"):
            destination.update(metadataSchema="SYNC_META", mappings={"business": "COPY"})
        task = {**common, "pipelineId": name + "-target", "source": {
            "type": "MYSQL", "clusterId": "fixture", "host": "fixture", "username": "reader",
            "expectedVersion": "8.4", "serverId": 12901,
        }, "targets": [destination]}
        if product in ("KINGBASE", "GBASE_8C", "DM", "IBM_DB2"):
            task["journal"] = {"mode": "EXTERNAL", "product": product, "url": JDBC[product][0],
                               "username": "fixture", "namespace": "sync_log"}
        yield name + "-target", task

    for product in ("POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE"):
        name = product.lower().replace("_", "-")
        port = {"TIDB": 4000, "OCEANBASE": 2881}.get(product, 3306)
        catalog_source = {"type": product, "clusterId": "fixture", "topology": "SINGLE",
                          "username": "reader", "serverId": 12902,
                          "jdbc": {"url": f"jdbc:mysql://source:{port}/?sslMode=VERIFY_IDENTITY"}}
        name += "-snapshot"
        yield name, {
            **common, "pipelineId": name, "source": catalog_source,
            "sourceTables": {"business": ["orders"]},
            "targets": [target(product, "copy", f"jdbc:mysql://fixture:{port}/")],
            "journal": {"mode": "EXTERNAL", "product": product, "url": f"jdbc:mysql://journal:{port}/",
                        "username": "fixture", "namespace": "pipeline_log"},
        }
        if product == "PERCONA_SERVER":
            yield "percona-incremental", {
                **common, "pipelineId": "percona-incremental", "source": catalog_source,
                "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                             "syncMode": "SNAPSHOT_AND_INCREMENTAL"}],
            }

    yield "mysql-historical-source", {
        **common, "pipelineId": "mysql-historical-source",
        "source": {"type": "MYSQL", "clusterId": "fixture", "host": "fixture",
                   "username": "reader", "expectedVersion": "8.4", "serverId": 12901},
        "mysqlStartGtidSet": "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA:1-4",
        "targets": [{"id": "target", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                     "url": "kafka://fixture:9092", "messaging": {"topic": "history"},
                     "mappings": {"business": "out"}}],
    }

    yield "mysql-implicit-source", {
        **common, "pipelineId": "mysql-implicit-source",
        "source": {"clusterId": "fixture", "host": "fixture", "username": "reader", "serverId": 12901},
        "targets": [target("MYSQL", "copy", "jdbc:mysql://fixture:3306/")],
        "journal": {"mode": "EXTERNAL", "product": "MYSQL", "url": "jdbc:mysql://fixture:3306/",
                    "namespace": "sync_log", "username": "fixture"},
    }

    for product in ("GAUSS", "OPENGAUSS", "GAUSSDB", "GAUSSDB_DEVELOPER"):
        name = product.lower().replace("_", "-") + "-target"
        yield name, {
            **common, "pipelineId": name, "source": {
                "type": "MYSQL", "clusterId": "fixture", "host": "fixture",
                "username": "reader", "expectedVersion": "8.4", "serverId": 12901,
            },
            "targets": [target(product, "copy", "jdbc:postgresql://fixture:5432/target")],
        }

    yield "postgres-foreign-key-reuse", {
        **common, "pipelineId": "postgres-foreign-key-reuse",
        "source": {"type": "POSTGRESQL", "database": "fixture", "clusterId": "fixture",
                   "topology": "SINGLE", "expectedVersion": "17.12", "username": "reader",
                   "postgresql": {"url": "jdbc:postgresql://source:5432/fixture",
                                  "publication": "business", "slotPrefix": "rv"}},
        "sourceTables": {"business": ["orders", "customers"]},
        "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                     "postgresExistingForeignKeys": True}],
    }

    yield "opengauss-source", {
        **common, "pipelineId": "opengauss-source",
        "source": {"type": "OPENGAUSS", "database": "fixture", "clusterId": "fixture",
                   "topology": "SINGLE", "expectedVersion": "7.0.0-RC3", "username": "reader",
                   "postgresql": {"url": "jdbc:postgresql://source:5432/fixture",
                                  "publication": "business", "slotPrefix": "rv"}},
        "sourceTables": {"business": ["orders"]},
        "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                     "syncMode": "SNAPSHOT_AND_INCREMENTAL"}],
    }

    for name, profile, start in (
        ("gauss-centralized", "CENTRALIZED_B_SQL_LSN_EXPERIMENTAL",
         {"startLsn": "0/10", "captureQueryTimeoutSeconds": 20, "captureSocketTimeoutSeconds": 45}),
        ("gauss-coordinator", "DISTRIBUTED_CN_CSN_EXPERIMENTAL", {"startCsn": "123456", "replicationPort": 8001}),
        ("gauss-datanode", "DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL", {"startLsn": "0/10", "nodeName": "dn_6001"}),
    ):
        yield name, {
            **common, "pipelineId": name,
            **({"gaussDdlPolicy": "REVIEW"} if name == "gauss-centralized" else {}),
            "source": {"type": "GAUSSDB", "database": "fixture", "clusterId": "fixture",
                       "topology": "SINGLE", "expectedVersion": "505.2.1.SPC0800", "username": "reader",
                       "postgresql": {"url": "jdbc:postgresql://source:8000/fixture"},
                       "gaussdbCdc": {"slot": "rm_fixture", "profile": profile, **start}},
            "sourceTables": {"business": ["orders"]},
            "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                         "syncMode": "INCREMENTAL_ONLY", "businessStructurePolicy": "USE_EXISTING"}],
        }

    sqlserver_source = {
        "type": "SQLSERVER", "clusterId": "fixture", "database": "sales", "topology": "SINGLE",
        "username": "reader", "expectedVersion": "16",
        "sqlserver": {"url": "jdbc:sqlserver://source:1433;databaseName=sales;encrypt=true",
                      "tables": ["dbo.orders", "dbo.order_items"]},
    }
    yield "sqlserver-source", {
        **common, "pipelineId": "sqlserver-source", "source": sqlserver_source, "databases": ["dbo"],
        "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                     "mappings": {"dbo": "copy"}}],
    }
    yield "sqlserver-historical-source", {
        **common, "pipelineId": "sqlserver-historical-source", "databases": ["dbo"],
        "source": {**sqlserver_source, "sqlserver": {**sqlserver_source["sqlserver"],
                   "startLsn": "0X00000001000000FF0001", "startDatabaseGuid": "AACCDD20-1122-3344-5566-778899AABBCC"}},
        "targets": [{"id": "target", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                     "url": "kafka://fixture:9092", "messaging": {"topic": "history"}, "mappings": {"dbo": "out"}}],
    }

    oracle_options = {
        "root": {"url": "jdbc:oracle:thin:@//fixture:1521/FREE", "username": "C##CAPTURE"},
        "pdb": {"url": "jdbc:oracle:thin:@//fixture:1521/FREEPDB1", "username": "C##CAPTURE"},
        "tables": ["BUSINESS.ORDERS", "BUSINESS.ORDER_ITEMS"],
    }
    oracle = {"type": "ORACLE", "database": "FREEPDB1", "clusterId": "fixture", "topology": "SINGLE",
              "expectedVersion": "23.26", "oracle": oracle_options}
    yield "oracle-source", {
        **common, "pipelineId": "oracle-source", "databases": ["BUSINESS"],
        "source": {**oracle, "oracle": {**oracle_options, "allowVirtualNumericColumns": True}},
        "targets": [{**target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target"),
                     "mappings": {"BUSINESS": "copy"}}],
    }
    yield "oracle-to-dm", {
        **common, "pipelineId": "oracle-to-dm", "source": oracle, "databases": ["BUSINESS"],
        "targets": [{**target("DM", "COPY", "jdbc:dm://fixture:5236"),
                     "metadataSchema": "SYNC_META", "mappings": {"BUSINESS": "COPY"}}],
    }
    anchor = {"position": {"formatVersion": 1, "sourceType": "ORACLE", "sourceId": "fixture", "payload": {"scn": "100"}},
              "schemasSha256": "a" * 64}
    token = base64.urlsafe_b64encode(json.dumps(anchor).encode()).decode().rstrip("=")
    cutoff = token + "." + hashlib.sha256(token.encode()).hexdigest()
    yield "oracle-historical-source", {
        **common, "pipelineId": "oracle-historical-source", "databases": ["BUSINESS"],
        "source": {**oracle, "oracle": {**oracle_options, "startCut": cutoff, "startScn": "100"}},
        "targets": [{"id": "target", "product": "KAFKA", "syncMode": "INCREMENTAL_ONLY",
                     "url": "kafka://fixture:9092", "messaging": {"topic": "history"}, "mappings": {"BUSINESS": "out"}}],
    }

    yield "oracle-journal", {
        **common, "pipelineId": "oracle-journal",
        "source": {"type": "MYSQL", "clusterId": "fixture", "host": "fixture", "username": "reader",
                   "expectedVersion": "8.4", "serverId": 12901},
        "targets": [target("POSTGRESQL", "copy", "jdbc:postgresql://fixture:5432/target")],
        "journal": {"mode": "EXTERNAL", "product": "ORACLE", "url": "jdbc:oracle:thin:@//fixture:1521/FREEPDB1",
                    "username": "RVM_JOURNAL", "namespace": "RVM_JOURNAL"},
    }


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java-home", "baseline", "candidate", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rivomesh-relational-v1-") as directory:
        work = Path(directory)
        runner = work / "RelationalV1Evidence.java"
        runner.write_text(RUNNER)
        group_runner = work / "RelationalV1SavedConnection.java"
        group_runner.write_text(GROUP_RUNNER)
        documents = []
        for name, task in configurations():
            path = work / (name + ".json")
            path.write_text(json.dumps(task))
            documents.append(path)
        subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", args.baseline,
                        "-d", work, runner, group_runner], check=True)

        def observe(jar):
            return json.loads(subprocess.check_output([args.java_home / "bin/java", "-cp",
                             os.pathsep.join((str(jar.resolve()), directory)),
                             "io.github.rivomesh.RelationalV1Evidence", *documents], text=True))

        previous = observe(args.baseline)
        candidate = observe(args.candidate)
        if previous != candidate:
            raise AssertionError([key for key in previous if previous[key] != candidate.get(key)])

        def run_group(jar, mode, registry, *arguments):
            command = [args.java_home / "bin/java", "-cp", os.pathsep.join((str(jar.resolve()), directory)),
                       "io.github.rivomesh.platform.RelationalV1SavedConnection", mode, registry, *arguments]
            return subprocess.check_output(command, text=True).strip()

        for label, writer, reader in (("old-to-new", args.baseline, args.candidate),
                                       ("new-to-old", args.candidate, args.baseline)):
            registry = work / label
            revision = run_group(writer, "write", registry)
            assert json.loads(run_group(writer, "read", registry, revision)) == json.loads(
                run_group(reader, "read", registry, revision)), label
    args.output.write_text(json.dumps({"status": "PASS", "baselineSha256": digest(args.baseline),
                                      "candidateSha256": digest(args.candidate), "tasks": candidate,
                                      "savedSourceGroup": ["old-to-new", "new-to-old"]}, indent=2) + "\n")
    print("RELATIONAL_PROVIDER_V1_ACCEPTED", len(candidate), args.output)


if __name__ == "__main__":
    main()
