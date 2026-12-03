#!/usr/bin/env python3
"""Check the distributable, not just Maven's intermediate class directories."""
import argparse
import io
import hashlib
import json
import os
import re
import struct
import zipfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("artifact", nargs="?", type=Path, default=root / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
parser.add_argument("--jdbc-profile", choices=("bundled", "external-mysql-jdbc", "external-vendor-jdbc"), default="bundled")
args = parser.parse_args()
artifact = args.artifact
class_major = 65  # Java 21
embedded_mysql = args.jdbc_profile == "bundled"
embedded_vendor = args.jdbc_profile != "external-vendor-jdbc"
snapshot_sources = None
if os.environ.get('RIVOMESH_RELEASE_MANIFEST'):
    manifest_path=(root/os.environ['RIVOMESH_RELEASE_MANIFEST']).resolve();manifest_path.relative_to(root)
    manifest=json.loads(manifest_path.read_text());assert artifact.resolve()==(root/manifest['artifact']).resolve(), 'Frozen artifact path differs'
    assert hashlib.sha256(artifact.read_bytes()).hexdigest()==manifest['artifactSha256'], 'Frozen artifact hash differs'
    source_path=(root/manifest['sourceManifest']).resolve();source_path.relative_to(root)
    assert hashlib.sha256(source_path.read_bytes()).hexdigest()==manifest['sourceManifestSha256'], 'Frozen source manifest differs'
    snapshot_sources=json.loads(source_path.read_text())
with zipfile.ZipFile(artifact) as jar:
    names = jar.namelist()
    assert "io/github/rivomesh/example/clickhouse/AtomicClickHouseProvider.class" not in names, (
        "The independent ClickHouse profile must remain outside the core artifact"
    )
    providers = jar.read("META-INF/services/io.github.rivomesh.api.ConnectorProvider").decode().splitlines()
    assert providers.count("io.github.rivomesh.cdc.JetStreamProvider") == 1, "Built-in JetStream Provider registration differs"
    assert "io/github/rivomesh/cdc/JetStreamProvider.class" in names, "Built-in JetStream Provider missing"
    assert jar.read("META-INF/rivomesh/nats/logo.png").startswith(b"\x89PNG\r\n\x1a\n"), "Provider logo missing or malformed"
    for interface, implementation in (
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.DorisTargetProvider"),
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.ClickHouseTargetProvider"),
            ("StatefulTargetProvider", "io.github.rivomesh.cdc.RedisTargetProvider"),
            ("StatefulTargetProvider", "io.github.rivomesh.cdc.MongoTargetProvider"),
            ("HistoricalStartProvider", "io.github.rivomesh.PostgresHistoricalStartProvider"),
            ("JournalStoreProvider", "io.github.rivomesh.PostgresqlJournalProvider"),
            ("JdbcTargetProvider", "io.github.rivomesh.PostgresqlTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.JetStreamSourceProvider"),
    ):
        services = jar.read(f"META-INF/services/io.github.rivomesh.api.{interface}").decode().splitlines()
        assert services.count(implementation) == 1, f"Missing or duplicate provider for {interface}"
        assert implementation.replace(".", "/") + ".class" in names, f"Missing provider class for {interface}"
    namespace = 'io/github/rivomesh/'
    legacy_namespace = 'io/' + 'rivomesh/'
    assert len(names) == len(set(names)), "Duplicate ZIP entries"
    assert not any("/cscec/" in name for name in names), "Old application package present"
    assert not any(name.startswith(legacy_namespace) for name in names), "Previous application namespace present"
    assert not any(name.startswith(namespace) and "/internal/" not in name
                   and re.search(r"(?:Test|Acceptance)(?:\$[^/]*)?\.class$", name)
                   for name in names), "Test class included in release"
    resources = ["index.html", "app.js", "app.css", "configuration-editor.js", "audit.js", "accounts.js", "validation.js"]
    resources.append('recovery.js')
    for resource in resources:
        if snapshot_sources is None:
            assert jar.read("console/" + resource) == (root / "runtime/src/main/resources/console" / resource).read_bytes(), "Stale console asset: " + resource
        else:
            expected=snapshot_sources.get('runtime/src/main/resources/console/'+resource)
            assert expected and hashlib.sha256(jar.read('console/'+resource)).hexdigest()==expected, 'Frozen console asset differs: '+resource
    for document in ("LICENSE", "NOTICE"):
        entry = "META-INF/rivomesh-licenses/project/" + document
        if snapshot_sources is None:
            assert jar.read(entry) == (root / document).read_bytes(), "Project license document differs: " + document
        elif document in snapshot_sources:
            assert hashlib.sha256(jar.read(entry)).hexdigest() == snapshot_sources[document], "Frozen project document differs: " + document
    for name in names:
        if name.endswith(".class") and not name.startswith("META-INF/versions/"):
            with jar.open(name) as entry:
                major = struct.unpack(">H", entry.read(8)[6:8])[0]
            assert major <= class_major, f"Base class exceeds Java 21: {name}"
    assert struct.unpack(">H", jar.read(namespace+"Main.class")[6:8])[0] == class_major, "Build must target Java 21"
    for name in (
        "io/github/rivomesh/Main.class",
        "io/github/rivomesh/cdc/RowValues.class",
        "io/github/rivomesh/validation/ValidationStore.class",
        "io/github/rivomesh/PipelineReconciliation.class",
        "io/github/rivomesh/PipelineRepair.class",
        "io/github/rivomesh/repair/RepairPlan.class",
        "io/github/rivomesh/repair/RepairPlans.class",
        "io/github/rivomesh/repair/RepairProbe.class",
        "io/github/rivomesh/cdc/PausedRepairFence.class",
        "io/github/rivomesh/platform/ValidationRequest.class",
        "io/github/rivomesh/platform/RepairRequest.class",
        "io/github/rivomesh/cdc/RepairDependencies.class",
        "io/github/rivomesh/cdc/RepairConnectionGuard.class",
        "io/github/rivomesh/cdc/TargetRead.class",
        "io/github/rivomesh/cdc/JdbcTargetRead.class",
        "io/github/rivomesh/MysqlConsistentRead.class",
        "io/github/rivomesh/PipelineValidationBarrier.class",
        "io/github/rivomesh/cdc/SourceAdapter$ConsistentRead.class",
        "io/github/rivomesh/cdc/KingbaseProfile.class",
        "io/github/rivomesh/cdc/Gbase8cProfile.class",
        "io/github/rivomesh/cdc/DmProfile.class",
        "io/github/rivomesh/cdc/DmStorage.class",
        "io/github/rivomesh/platform/AccountDirectory.class",
        "io/github/rivomesh/transport/hive/HiveTransport.class",
        "io/github/rivomesh/cdc/HiveSink.class",
        "io/github/rivomesh/transport/pulsar/PulsarTransport.class",
        "io/github/rivomesh/transport/rocketmq/RocketTransport.class",
        "io/github/rivomesh/transport/artemis/ArtemisTransport.class",
        "io/github/rivomesh/cdc/ClassicMessagePublisher.class",
        "io/github/rivomesh/transport/classic/ClassicTransport.class",
        "io/github/rivomesh/classic/internal/jms/Message.class",
        "io/github/rivomesh/cdc/ClickHouseSink.class",
        "io/github/rivomesh/cdc/ClickHouseMaterializer.class",
        "io/github/rivomesh/cdc/ClickHouseHttpClient.class",
        "io/github/rivomesh/cdc/ClickHouseRowBinary.class",
        "io/github/rivomesh/cdc/ClickHouseIndexPlan.class",
        "io/github/rivomesh/artemis/internal/netty/channel/Channel.class",
        "io/github/rivomesh/artemis/internal/json/Json.class",
        "io/github/rivomesh/pulsar/internal/slf4j/Logger.class",
        "io/github/rivomesh/rocketmq/internal/netty/channel/Channel.class",
        "io/github/rivomesh/rocketmq/internal/fastjson2/JSON.class",
    ):
        assert name in names, "Missing runtime class: " + name
    mysql_driver = "com.mysql.cj.jdbc.Driver"
    vendor_drivers = ("io.github.rivomesh.gaussdb.jdbc.Driver", "com.kingbase8.Driver",
                      "com.gbase8c.Driver", "dm.jdbc.driver.DmDriver")
    for driver in ("org.postgresql.Driver", "org.h2.Driver"):
        assert driver.replace(".", "/") + ".class" in names, "Missing core JDBC runtime: " + driver
    assert "com/github/shyiko/mysql/binlog/BinaryLogClient.class" in names, "Missing binlog reader"
    assert (mysql_driver.replace(".", "/") + ".class" in names) == embedded_mysql
    for driver in vendor_drivers:
        assert (driver.replace(".", "/") + ".class" in names) == embedded_vendor, "Wrong vendor JDBC runtime: " + driver
    for file in ("gaussdb-jdbc.txt", "gbase8c-jdbc.txt"):
        assert ("META-INF/rivomesh-licenses/" + file in names) == embedded_vendor, "Wrong JDBC notice: " + file
    if embedded_vendor:
        gbase_vendor=root / "connectors/jdbc/gbase8c-driver/target/vendor/gbase8c-jdbc-3.0.0B02.jar"
        assert hashlib.sha256(gbase_vendor.read_bytes()).hexdigest()=="fe115f05124f6b9f37e49c829a0def28f7d09a6d871dd62a0c9f856b0aaa7e91", "Wrong GBase 8c SDK"
        with zipfile.ZipFile(gbase_vendor) as vendor:
            for entry in vendor.namelist():
                if entry.startswith("com/gbase8c/") and entry.endswith(".class"):
                    assert jar.read(entry)==vendor.read(entry), "Changed GBase vendor class: "+entry
            assert jar.read("META-INF/rivomesh-licenses/gbase8c-jdbc.txt")==vendor.read("META-INF/LICENSE"), "Lost GBase license"
    sdk=jar.read("rivomesh-sdk/hive-jdbc-4.0.1-standalone.jar")
    assert hashlib.sha256(sdk).hexdigest()=="5d74bb0130aae6a8a2fad9cf5ffa1608974a55f1013464334490f7e06311959e", "Wrong private Hive SDK"
    assert "org/apache/hive/jdbc/HiveDriver.class" not in names, "Hive SDK leaked into the core loader"
    with zipfile.ZipFile(io.BytesIO(sdk)) as private:
        assert struct.unpack(">H", private.read("org/apache/hive/jdbc/HiveDriver.class")[6:8])[0]<=class_major, "Hive driver exceeds Java 21"
    notice_source = "kafka-notice-transport/src/main/java/io/github/rivomesh/kafka/notice/TopicIdTransactions.java"
    if snapshot_sources is None or any(path == notice_source or path.endswith("/" + notice_source)
                                       for path in snapshot_sources):
        kafka_clients = {
            "org/apache/kafka/": ("kafka/kafka-version.properties", "3.9.2"),
            namespace + "kafka/notice/internal/": ("rivomesh-kafka-notice/kafka-version.properties", "4.1.2"),
        }
        for prefix, (version_resource, version) in kafka_clients.items():
            assert prefix + "clients/producer/KafkaProducer.class" in names, "Missing Kafka SDK: " + version
            assert "version=" + version in jar.read(version_resource).decode().splitlines(), "Kafka version resource collision"
        for filename in ("LICENSE", "NOTICE"):
            assert "META-INF/rivomesh-licenses/kafka-clients-4.1.2-" + filename in names, "Missing Kafka " + filename
    assert b"atDebug" not in jar.read("org/slf4j/Logger.class"), "Core SLF4J 1.7 API replaced"
    assert "Main-Class: io.github.rivomesh.Main" in jar.read("META-INF/MANIFEST.MF").decode(), "Wrong executable entry point"
    drivers = jar.read("META-INF/services/java.sql.Driver").decode().splitlines()
    for driver in ("org.postgresql.Driver", "org.h2.Driver"):
        assert driver in drivers, "Missing core JDBC service: " + driver
    assert (mysql_driver in drivers) == embedded_mysql, "Wrong Connector/J service provider"
    for driver in vendor_drivers:
        assert (driver in drivers) == embedded_vendor, "Wrong vendor JDBC service provider: " + driver
print("ARTIFACT_ACCEPTED:", artifact.name, artifact.stat().st_size, "bytes; SHA-256", hashlib.sha256(artifact.read_bytes()).hexdigest())
