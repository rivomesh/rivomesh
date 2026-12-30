#!/usr/bin/env python3
"""Check the distributable, not just Maven's intermediate class directories."""
import argparse
import io
import hashlib
import json
import os
import struct
import zipfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("artifact", nargs="?", type=Path, default=root / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
parser.add_argument("--jdbc-profile", choices=("bundled", "external-mysql-jdbc", "external-vendor-jdbc"), default="bundled")
parser.add_argument("--product-profile", choices=("bundled", "external", "minimal"), default="bundled")
args = parser.parse_args()
embedded_products = args.product_profile == "bundled"
# products.include=none with local storage, Kafka recovery and the control driver external.
minimal = args.product_profile == "minimal"
if minimal and args.jdbc_profile != "external-vendor-jdbc":
    parser.error("minimal requires --jdbc-profile external-vendor-jdbc")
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
    for implementation in ("ControlStoreJdbcDialect", "ControlStoreJdbcSession"):
        assert f"io/github/rivomesh/platform/{implementation}.class" in names, implementation
    jdbc_sessions = jar.read("META-INF/services/io.github.rivomesh.api.JdbcSessionProvider").decode().splitlines()
    assert jdbc_sessions.count("io.github.rivomesh.platform.ControlStoreJdbcSession") == 1, jdbc_sessions
    assert "io.github.rivomesh.ControlStoreJdbcSession" not in jdbc_sessions, jdbc_sessions
    legacy_products = {
        "stateful-v1.json": ("product", {"MONGODB", "REDIS"}),
        "message-connector-v1.json": ("id", {"REDIS_STREAMS"}),
        "native-snapshot-v1.json": ("product", {"HBASE"}),
    }
    for file, (product_key, expected) in legacy_products.items():
        name = "META-INF/rivomesh/" + file
        assert names.count(name) == 1, name
        entries = json.loads(jar.read(name))
        if isinstance(entries, dict):
            entries = entries["products"]
        for product in expected:
            assert sum(entry[product_key] == product for entry in entries) == 1, product
    analytical_connections = json.loads(jar.read("META-INF/rivomesh/analytical-connections-v1.json"))
    assert {profile["product"] for profile in analytical_connections} == {"HIVE", "GBASE_8A", "GREENPLUM", "CLOUDBERRY"}
    assert next(profile for profile in analytical_connections if profile["product"] == "GBASE_8A")["defaultPort"] == 5258
    for profile in analytical_connections:
        if "logoPath" in profile:
            assert "console" + profile["logoPath"] in names, profile["logoPath"]
        if "operatorManual" in profile:
            for locale in ("en", "zh-CN"):
                name = f"console/operations/{locale}/{profile['operatorManual']}.md"
                assert name in names, name
    analytical_console = jar.read("console/analytical-profiles.js")
    for product in (b"HIVE", b"GBASE_8A", b"GREENPLUM", b"CLOUDBERRY"):
        assert analytical_console.count(b"profiles." + product + b"=") == 1, product
    profiles = jar.read("console/message-profiles.js")
    assert profiles.count(b'"REDIS_STREAMS":') == 1 and profiles.count(b'"REDIS":') == 1
    for native_class in (
            "com/mongodb/client/MongoClients.class",
            "io/nats/client/Nats.class",
            "redis/clients/jedis/Jedis.class",
            "io/github/rivomesh/cdc/RedisConnections.class",
            "io/github/rivomesh/cdc/RedisMessagePublisher.class",
            "io/github/rivomesh/cdc/RedisStreamsCdcSource.class",
            "io/github/rivomesh/cdc/RedisStreamPosition.class",
            "io/github/rivomesh/platform/RedisStreamCatalog.class"):
        assert (native_class in names) == embedded_products, native_class
    assert "io/github/rivomesh/example/clickhouse/AtomicClickHouseProvider.class" not in names, (
        "The independent ClickHouse profile must remain outside the core artifact"
    )
    logo = "META-INF/rivomesh/nats/logo.png"
    assert (logo in names) == embedded_products, "Unexpected JetStream logo placement"
    if embedded_products:
        assert jar.read(logo).startswith(b"\x89PNG\r\n\x1a\n"), "Provider logo is malformed"
    for interface, implementation in (
            ("MessageSourceProvider", "io.github.rivomesh.cdc.KafkaSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.KafkaTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.RabbitQueueSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.RabbitQueueTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.RabbitStreamSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.RabbitStreamTargetProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.JetStreamProvider"),
            ("CatalogSnapshotProvider", "io.github.rivomesh.cdc.StarRocksSnapshotProvider"),
            ("DataWorkspaceProvider", "io.github.rivomesh.MongoSourceProvider"),
            ("DataWorkspaceProvider", "io.github.rivomesh.cdc.RedisSourceProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.RedisStreamsSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.RedisStreamsTargetProvider"),
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.DorisTargetProvider"),
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.ClickHouseTargetProvider"),
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.HiveTargetProvider"),
            ("AnalyticalTargetProvider", "io.github.rivomesh.cdc.Gbase8aTargetProvider"),
            ("DatabaseSourceProvider", "io.github.rivomesh.HiveSourceProvider"),
            ("DatabaseSourceProvider", "io.github.rivomesh.cdc.Gbase8aSourceProvider"),
            ("JdbcAnalyticalProfile", "io.github.rivomesh.greenplum.GreenplumProfile"),
            ("JdbcAnalyticalProfile", "io.github.rivomesh.cloudberry.CloudberryProfile"),
            ("StatefulTargetProvider", "io.github.rivomesh.cdc.RedisTargetProvider"),
            ("StatefulTargetProvider", "io.github.rivomesh.cdc.MongoTargetProvider"),
            ("HistoricalStartProvider", "io.github.rivomesh.PostgresHistoricalStartProvider"),
            ("JournalStoreProvider", "io.github.rivomesh.PostgresqlJournalProvider"),
            ("JdbcTargetProvider", "io.github.rivomesh.PostgresqlTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.JetStreamSourceProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.IbmMqSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.IbmMqTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.EmqxSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.EmqxTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.RocketSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.RocketTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.PulsarSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.PulsarTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.ArtemisSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.ArtemisTargetProvider"),
            ("MessageSourceProvider", "io.github.rivomesh.cdc.ClassicSourceProvider"),
            ("ConnectorProvider", "io.github.rivomesh.cdc.ClassicTargetProvider"),
    ):
        service = f"META-INF/services/io.github.rivomesh.api.{interface}"
        services = jar.read(service).decode().splitlines() if service in names else []
        assert services.count(implementation) == int(embedded_products), f"Wrong registration for {interface}"
        assert (implementation.replace(".", "/") + ".class" in names) == embedded_products, f"Wrong class placement for {interface}"
    namespace = 'io/github/rivomesh/'
    legacy_namespace = 'io/' + 'rivomesh/'
    assert len(names) == len(set(names)), "Duplicate ZIP entries"
    assert not any("/cscec/" in name for name in names), "Old application package present"
    assert not any(name.startswith(legacy_namespace) for name in names), "Previous application namespace present"
    assert not any(name.startswith(namespace) and "/internal/" not in name
                   and name.rsplit("/", 1)[-1].removesuffix(".class").split("$", 1)[0].endswith(("Test", "Acceptance"))
                   and name.endswith(".class")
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
        "io/github/rivomesh/PipelineValidationBarrier.class",
        "io/github/rivomesh/cdc/SourceAdapter$ConsistentRead.class",
        "io/github/rivomesh/cdc/PublicationReceiptProtocol.class",
        "io/github/rivomesh/platform/AccountDirectory.class",
        "io/github/rivomesh/cdc/MessageSink.class",
        "io/github/rivomesh/cdc/MessageSourceTasks.class",
    ):
        assert name in names, "Missing runtime class: " + name
    for name in (
        "io/github/rivomesh/MysqlConsistentRead.class",
        "io/github/rivomesh/cdc/JdbcKafkaNoticeLedger.class",
        "io/github/rivomesh/cdc/JdbcPublicationEvidence.class",
        "io/github/rivomesh/cdc/JdbcPublicationHistoryOrigin.class",
        "io/github/rivomesh/cdc/KafkaPublicationReceiptProtocol.class",
        "io/github/rivomesh/h2/H2JdbcTargetProvider.class",
        "io/github/rivomesh/h2/H2JournalProvider.class",
        "io/github/rivomesh/h2/H2SnapshotProvider.class",
        "io/github/rivomesh/h2/H2WorkspaceProvider.class",
        "META-INF/rivomesh/h2/logo.png",
    ):
        assert (name in names) == (not minimal), "Wrong platform support placement: " + name
    receipt_spi = "META-INF/services/io.github.rivomesh.cdc.PublicationReceiptProtocol"
    if minimal:
        assert receipt_spi not in names, "External receipt provider must not be registered"
    else:
        assert jar.read(receipt_spi).decode().split() == ["io.github.rivomesh.cdc.KafkaPublicationReceiptProtocol"]
    for predecessor in ("LegacyAnalyticalSink", "LegacyMessageSources", "ProvidedMessageSources"):
        assert f"io/github/rivomesh/cdc/{predecessor}.class" not in names
    assert "io/github/rivomesh/platform/OpenAiAdviceProvider.class" not in names
    assert "console/workspace-advice.js" not in names
    for name in ("io/github/rivomesh/cdc/DmProfile.class", "io/github/rivomesh/cdc/DmStorage.class"):
        assert (name in names) == embedded_products, "Wrong bundled DM product class: " + name
    for name in (
        "io/github/rivomesh/transport/pulsar/PulsarTransport.class",
        "io/github/rivomesh/transport/rocketmq/RocketTransport.class",
        "io/github/rivomesh/transport/artemis/ArtemisTransport.class",
        "io/github/rivomesh/cdc/ClassicMessagePublisher.class",
        "io/github/rivomesh/transport/classic/ClassicTransport.class",
        "io/github/rivomesh/classic/internal/jms/Message.class",
        "io/github/rivomesh/artemis/internal/netty/channel/Channel.class",
        "io/github/rivomesh/artemis/internal/json/Json.class",
        "io/github/rivomesh/pulsar/internal/slf4j/Logger.class",
        "io/github/rivomesh/rocketmq/internal/netty/channel/Channel.class",
        "io/github/rivomesh/rocketmq/internal/fastjson2/JSON.class",
    ):
        assert (name in names) == embedded_products, "Wrong bundled message product class: " + name
    for simple in ("ClickHouseMaterializer", "ClickHouseHttpClient", "ClickHouseRowBinary", "ClickHouseIndexPlan",
                   "DorisMaterializer", "StarRocksSnapshotSink"):
        assert (namespace + "cdc/" + simple + ".class" in names) == embedded_products, "Wrong product class: " + simple
    mysql_driver = "com.mysql.cj.jdbc.Driver"
    vendor_drivers = ("io.github.rivomesh.gaussdb.jdbc.Driver",)
    for driver in ("org.postgresql.Driver", "org.h2.Driver"):
        assert (driver.replace(".", "/") + ".class" in names) == (not minimal), "Wrong core JDBC runtime: " + driver
    assert ("com/github/shyiko/mysql/binlog/BinaryLogClient.class" in names) == (not minimal), "Wrong binlog reader placement"
    assert (mysql_driver.replace(".", "/") + ".class" in names) == embedded_mysql
    for driver in vendor_drivers:
        assert (driver.replace(".", "/") + ".class" in names) == embedded_vendor, "Wrong vendor JDBC runtime: " + driver
    for driver in ("dm.jdbc.driver.DmDriver", "com.ibm.db2.jcc.DB2Driver"):
        assert (driver.replace(".", "/") + ".class" in names) == (embedded_products and embedded_vendor), \
            "Wrong product JDBC runtime: " + driver
    for name in ("Gbase8sCatalog", "SqlIJdbcSession", "DmCatalog", "DmJournalDialect",
                 "Db2Catalog", "Db2JournalDialect", "Db2JdbcSession", "Db2TargetDialect",
                 "cdc/Gbase8sProfile", "cdc/Gbase8sExistingBaseline", "cdc/DmTargetDialect",
                 "cdc/DmStorage", "cdc/DmProfile", "oracle/OracleJournalDialect", "oracle/OracleConnection",
                 "oracle/OracleVendorProfile", "oracle/OracleTargetDialect", "oracle/OracleTargetObjectMigration", "OracleJdbcSession",
                 "OracleJdbcAddress", "OracleTcpsAddress", "OracleCdcSource", "OracleArchiveRead", "OracleSourceProvider",
                 "OracleDdlEvidence", "oracle/OracleWorkspaceProvider", "oracle/OracleColumnApproval", "sqlserver/SqlServerVendorProfile",
                 "sqlserver/SqlServerTargetDialect", "sqlserver/SqlServerJdbcSession", "sqlserver/SqlServerCdcSource",
                 "sqlserver/SqlServerSourceProvider", "sqlserver/SqlServerRestrictedQueryProvider",
                 "sqlserver/SqlServerTargetObjectMigration", "sqlserver/SqlServerWorkspaceProvider"):
        assert (namespace + name + ".class" in names) == embedded_products, "Wrong product class: " + name
    for name in ("MysqlSourceProvider", "MysqlTableRows", "MysqlEventDeserializer", "GaussDbSourceProvider",
                 "GaussDbSnapshotSource", "GaussDbCnSlots", "GaussDbCdcSlot", "cdc/H2JournalObjects"):
        assert (namespace + name + ".class" in names) == (not minimal), "Wrong built-in product placement: " + name
    for name in ("KingbaseSourceProvider", "KingbaseJournalProvider", "KingbaseWorkspaceProvider",
                 "KingbaseJdbcProfile", "cdc/KingbaseProfile"):
        assert ("io/github/rivomesh/" + name + ".class" in names) == embedded_products, "Wrong product class: " + name
    assert ("com/kingbase8/Driver.class" in names) == (embedded_products and embedded_vendor), "Wrong Kingbase driver assembly"
    for name in ("Gbase8cSourceProvider", "Gbase8cJournalProvider", "Gbase8cWorkspaceProvider",
                 "Gbase8cJdbcProfile", "cdc/Gbase8cProfile"):
        assert ("io/github/rivomesh/" + name + ".class" in names) == embedded_products, "Wrong product class: " + name
    assert ("com/gbase8c/Driver.class" in names) == (embedded_products and embedded_vendor), "Wrong GBase 8c driver assembly"
    assert ("META-INF/rivomesh-licenses/gaussdb-jdbc.txt" in names) == embedded_vendor
    assert ("META-INF/rivomesh-licenses/gbase8c-jdbc.txt" in names) == (embedded_products and embedded_vendor)
    if embedded_products and embedded_vendor:
        gbase_vendor=root / "connectors/products/relational/gbase8c/driver/target/vendor/gbase8c-jdbc-3.0.0B02.jar"
        assert hashlib.sha256(gbase_vendor.read_bytes()).hexdigest()=="fe115f05124f6b9f37e49c829a0def28f7d09a6d871dd62a0c9f856b0aaa7e91", "Wrong GBase 8c SDK"
        with zipfile.ZipFile(gbase_vendor) as vendor:
            for entry in vendor.namelist():
                if entry.startswith("com/gbase8c/") and entry.endswith(".class"):
                    assert jar.read(entry)==vendor.read(entry), "Changed GBase vendor class: "+entry
            assert jar.read("META-INF/rivomesh-licenses/gbase8c-jdbc.txt")==vendor.read("META-INF/LICENSE"), "Lost GBase license"
    for name in ("io/github/rivomesh/transport/hive/HiveTransport.class",
                 "io/github/rivomesh/cdc/HiveMaterializer.class", "io/github/rivomesh/cdc/Gbase8aMaterializer.class",
                 "io/github/rivomesh/greenplum/GreenplumProfile.class", "io/github/rivomesh/cloudberry/CloudberryProfile.class",
                 "rivomesh-sdk/hive-jdbc-4.0.1-standalone.jar"):
        assert (name in names) == embedded_products, "Wrong bundled analytical product: " + name
    assert "org/apache/hive/jdbc/HiveDriver.class" not in names, "Hive SDK leaked into the core loader"
    if embedded_products:
        sdk=jar.read("rivomesh-sdk/hive-jdbc-4.0.1-standalone.jar")
        assert hashlib.sha256(sdk).hexdigest()=="5d74bb0130aae6a8a2fad9cf5ffa1608974a55f1013464334490f7e06311959e", "Wrong private Hive SDK"
        with zipfile.ZipFile(io.BytesIO(sdk)) as private:
            assert struct.unpack(">H", private.read("org/apache/hive/jdbc/HiveDriver.class")[6:8])[0]<=class_major, "Hive driver exceeds Java 21"
    notice_source = "connectors/products/messaging/kafka/src/main/java/io/github/rivomesh/kafka/notice/TopicIdTransactions.java"
    # External products keep the recovery module and its wire client. Only the
    # bundled Kafka connector also carries the isolated Topic ID client.
    bundled_notice = embedded_products and (snapshot_sources is None or any(
        path.endswith(notice_source) or path.endswith("kafka-notice-transport/src/main/java/io/github/rivomesh/kafka/notice/TopicIdTransactions.java")
        for path in snapshot_sources))
    kafka_clients = {}
    if bundled_notice or (args.product_profile == "external" and snapshot_sources is None):
        kafka_clients["org/apache/kafka/"] = ("kafka/kafka-version.properties", "3.9.2")
    if bundled_notice:
        kafka_clients[namespace + "kafka/notice/internal/"] = ("rivomesh-kafka-notice/kafka-version.properties", "4.1.2")
        for filename in ("LICENSE", "NOTICE"):
            assert "META-INF/rivomesh-licenses/kafka-clients-4.1.2-" + filename in names, "Missing Kafka " + filename
    for prefix, (version_resource, version) in kafka_clients.items():
        assert prefix + "clients/producer/KafkaProducer.class" in names, "Missing Kafka SDK: " + version
        assert "version=" + version in jar.read(version_resource).decode().splitlines(), "Kafka version resource collision"
    if not embedded_products and snapshot_sources is None:
        for prefix in ("org/apache/kafka/", namespace + "kafka/notice/internal/", "com/rabbitmq/client/",
                       namespace + "rabbitstream/internal/"):
            if prefix not in kafka_clients:
                assert not any(name.startswith(prefix) for name in names), "Unexpected bundled message SDK: " + prefix

    assert b"atDebug" not in jar.read("org/slf4j/Logger.class"), "Core SLF4J 1.7 API replaced"
    assert "Main-Class: io.github.rivomesh.Main" in jar.read("META-INF/MANIFEST.MF").decode(), "Wrong executable entry point"
    driver_spi = "META-INF/services/java.sql.Driver"
    if minimal:
        assert driver_spi not in names, "Minimal core unexpectedly registers a JDBC driver"
    drivers = [] if minimal else jar.read(driver_spi).decode().splitlines()
    for driver in ("org.postgresql.Driver", "org.h2.Driver"):
        assert (driver in drivers) == (not minimal), "Wrong core JDBC service: " + driver
    assert (mysql_driver in drivers) == embedded_mysql, "Wrong Connector/J service provider"
    for driver in vendor_drivers:
        assert (driver in drivers) == embedded_vendor, "Wrong vendor JDBC service provider: " + driver
print("ARTIFACT_ACCEPTED:", artifact.name, artifact.stat().st_size, "bytes; SHA-256", hashlib.sha256(artifact.read_bytes()).hexdigest())
