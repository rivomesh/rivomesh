package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PipelineConfigTest {
    @Test void localTaskWithoutAnExplicitJournalNamespaceUsesSyncLog() throws Exception {
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(config());
        var journal = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("journal");
        journal.remove("namespace");
        var path = java.nio.file.Path.of(".");
        assertEquals("sync_log", PipelineConfig.parse(document.toString(), path).journalSettings().namespace);

        journal.put("namespace", "rivomesh_v3");
        assertEquals("rivomesh_v3", PipelineConfig.parse(document.toString(), path).journalSettings().namespace);
    }

    @Test void externalDefaultAndExplicitJournalNamespacesRemainDistinct() throws Exception {
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(config());
        var journal = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("journal");
        journal.put("mode", "EXTERNAL");
        journal.put("url", "jdbc:postgresql://journal/test");
        journal.put("username", "writer");
        journal.remove("namespace");
        var target = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("targets").get(0);
        target.remove("metadataSchema");
        var path = java.nio.file.Path.of(".");
        var defaults = PipelineConfig.parse(document.toString(), path);
        assertTrue(defaults.journalSettings().implicitExternalNamespace);
        assertEquals("sync_log", defaults.journalSettings().namespace);
        assertEquals("sync_meta", defaults.targets.getFirst().metadataSchema);
        journal.put("namespace", "rivomesh_v3");
        target.put("metadataSchema", "rivomesh_v3");
        var explicit = PipelineConfig.parse(document.toString(), path);
        assertFalse(explicit.journalSettings().implicitExternalNamespace);
        assertEquals("rivomesh_v3", explicit.journalSettings().namespace);
        assertNotEquals(defaults.fingerprint(), explicit.fingerprint());
    }

    @Test void onlyExplicitNumericVersionOneCanLoadTaskYaml()throws Exception {
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(config());
        var path = java.nio.file.Path.of(".");
        assertEquals(1, PipelineConfig.parse(document.toString(), path).formatVersion);
        for (int invalid : List.of(2, 3, -1)) {
            document.put("formatVersion", invalid);
            assertEquals("PIPELINE_FORMAT_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class, () -> PipelineConfig.parse(document.toString(), path)).getMessage());
        }
        document.put("formatVersion", "1");
        assertThrows(IllegalArgumentException.class, () -> PipelineConfig.parse(document.toString(), path));
        document.remove("formatVersion");
        assertThrows(IllegalArgumentException.class, () -> PipelineConfig.parse(document.toString(), path));
    }

    @Test void snapshotModeIsPerTargetAndPreservesTheDefaultFingerprint() {
        PipelineConfig config=config();
        var target=config.targets.getFirst();
        String defaultFingerprint=config.fingerprint();
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        assertEquals(defaultFingerprint,config.fingerprint());
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        assertNotEquals(defaultFingerprint,config.fingerprint());
        assertEquals(Set.of("pg"),config.journalSettings().snapshotOnlyTargets);
        assertTrue(config.onlySnapshots());
    }

    @Test void statefulTargetSettingsPreserveLegacyProductAndFingerprintInTaskDocuments() throws Exception {
        for (TargetProduct product : List.of(TargetProduct.REDIS, TargetProduct.MONGODB)) {
            var task = config();
            task.source.type = "POSTGRESQL";
            task.source.database = "business";
            task.source.topology = "SINGLE";
            task.source.postgresql = new Config.PostgresqlSource();
            task.source.postgresql.url = "jdbc:postgresql://source.example:5432/business";
            task.source.postgresql.publication = "feed";
            task.databases = List.of("orders");
            task.chunkSize = 100;

            var target = task.targets.getFirst();
            target.product = product;
            target.url = product == TargetProduct.REDIS ? "redis://redis.example:6379/0"
                    : "mongodb://mongo.example:27017/catalog?replicaSet=fixture";
            target.mappings.clear();
            target.mappings.put("orders", "catalog");
            task.validate();

            var settings = task.statefulSettings(target, "generation");
            assertEquals(target.url, settings.login().endpoint());
            assertEquals(task.fingerprint(), settings.fingerprint());
            var document = Model.JSON.valueToTree(task);
            var serializedTarget = document.path("targets").get(0);
            assertEquals(product.name(), serializedTarget.path("product").asText());
            assertFalse(serializedTarget.has("statefulSettings"));
            var restored = PipelineConfig.parse(document.toString(), java.nio.file.Path.of("."));
            assertEquals(task.fingerprint(), restored.fingerprint());
        }
    }

    @Test void parquetTargetPreservesLegacyPrefixValidationForImmutableMappings() {
        org.junit.jupiter.api.Assumptions.assumeTrue(SnapshotFiles.supports("PARQUET"));
        var task = config();
        task.source.type = "POSTGRESQL";
        var target = task.targets.getFirst();
        target.product = TargetProduct.PARQUET;
        target.url = "parquet://local/exports";
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        target.mappings = Map.of("orders", "export");
        assertDoesNotThrow(() -> PipelineFileSnapshots.validateLegacyTarget(task, target));

        target.mappings = new HashMap<>();
        target.mappings.put("orders", null);
        assertEquals("PARQUET_TARGET_PREFIX_REQUIRED", assertThrows(IllegalArgumentException.class,
                () -> PipelineFileSnapshots.validateLegacyTarget(task, target)).getMessage());
    }

    @Test void mppWritersSupportPostgresTasksAndNativeExternalJournals() {
        for (TargetProduct product : List.of(TargetProduct.GREENPLUM, TargetProduct.CLOUDBERRY)) {
            var task = config();
            task.source.type = "POSTGRESQL";
            task.source.database = "business";
            task.source.topology = "SINGLE";
            task.source.postgresql = new Config.PostgresqlSource();
            task.source.postgresql.url = "jdbc:postgresql://source.example:5432/business";
            task.source.postgresql.publication = "feed";
            var target = task.targets.getFirst();
            target.product = product;
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            task.journal.mode = "EXTERNAL";
            task.journal.product = product;
            task.journal.url = "jdbc:postgresql://journal.example:5432/history";
            task.journal.username = "journal_writer";

            assertDoesNotThrow(task::validate);
            assertEquals(product, task.targetSettings(target, "generation").product);
            assertEquals(product, task.journalSettings().product);
            target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
            assertEquals("MPP_TARGET_PROFILE_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class, task::validate).getMessage());
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            target.uniquePolicy = JdbcSink.UniquePolicy.PRESERVE;
            assertEquals("MPP_TARGET_PROFILE_UNSUPPORTED",
                    assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        }
    }

    @Test void catalogSnapshotProductsKeepTheirIdentityAndRejectUnsupportedCapture() {
        for (var product : List.of(TargetProduct.POLARDB, TargetProduct.MARIADB, TargetProduct.PERCONA_SERVER,
                TargetProduct.TIDB, TargetProduct.OCEANBASE, TargetProduct.DORIS, TargetProduct.CLICKHOUSE)) {
            var task = config();
            task.source.type = product.name();
            task.source.topology = "SINGLE";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = product == TargetProduct.CLICKHOUSE
                    ? "https://clickhouse:8443/" : "jdbc:mysql://source:3306/?sslMode=VERIFY_IDENTITY";
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            var target = task.targets.getFirst();
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, product::name);
            assertEquals(product.name(), task.effectiveSourceType());
            assertEquals(product.mysqlVariant() || product == TargetProduct.OCEANBASE,
                    PipelineConfig.externalJournalProduct(product));
            String snapshot = task.fingerprint();
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            if (product == TargetProduct.PERCONA_SERVER) {
                assertDoesNotThrow(task::validate);
                var capture = task.perconaCaptureSource();
                assertEquals("VERIFY_IDENTITY", capture.sslMode);
                assertEquals("source", capture.host);
                assertNotEquals(snapshot, task.fingerprint());
            } else {
                assertEquals("CATALOG_SOURCE_SNAPSHOT_ONLY",
                        assertThrows(IllegalArgumentException.class, task::validate).getMessage(), product::name);
            }
        }
    }

    @Test void gbaseAndHiveSourcesAcceptExplicitTablesAndRequireSnapshots() {
        for (var product : List.of(TargetProduct.GBASE_8C, TargetProduct.GBASE_8S, TargetProduct.GBASE_8A, TargetProduct.HIVE)) {
            var task = config();
            task.source.type = product.name();
            task.source.topology = "SINGLE";
            task.source.database = "app";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = switch (product) {
                case GBASE_8C -> "jdbc:gbase8c://source:5432/app";
                case GBASE_8S -> "jdbc:gbasedbt-sqli://source:9088/app:GBASEDBTSERVER=gbase01";
                case GBASE_8A -> "jdbc:gbase://source:5258/app?vcName=vc1";
                case HIVE -> "jdbc:hive2://source:10000/app;auth=noSasl";
                default -> throw new AssertionError(product);
            };
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, product::name);
            assertEquals(product.name(), task.effectiveSourceType());
            String original = task.fingerprint();
            task.source.jdbc.url = task.source.jdbc.url.replace("source:", "other:");
            assertNotEquals(original, task.fingerprint());
            assertEquals(product == TargetProduct.GBASE_8C, PipelineConfig.externalJournalProduct(product));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            assertThrows(IllegalArgumentException.class, task::validate, product::name);
        }
    }

    @Test void clickHouseChangesOnlyUsesThePublicationCutForNewStandaloneMaterializations() {
        var task = config();
        var target = task.targets.getFirst();
        target.product = TargetProduct.CLICKHOUSE;
        target.url = "http://clickhouse:8123";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        task.validate();

        assertTrue(target.usesPublicationStart());
        assertEquals(Set.of(target.id), task.journalSettings().incrementalOnlyTargets);
        target.clickhouse.autoCreate = false;
        assertEquals("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        target.clickhouse.autoCreate = true;
        target.clickhouse.keeperReplicas = 3;
        assertEquals("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void clickHouseReadOnlyBackupKeepsTheOriginalSnapshotForAnExplicitRoute() {
        var task = config();
        var target = task.targets.getFirst();
        target.product = TargetProduct.CLICKHOUSE;
        target.url = "http://clickhouse:8123";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.clickhouse = new PipelineConfig.ClickHouse();
        target.clickhouse.backupBaseline = new ClickHouseMaterializer.BackupBaseline("seed_backup", "orders");
        target.tableRoutes.add(new TableRouting.Rule("orders", "orders", "analytics", "orders_live"));
        assertEquals("CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());

        target.explicitTablesOnly = true;
        task.validate();
        assertFalse(target.usesPublicationStart());
        assertFalse(task.journalSettings().incrementalOnlyTargets.contains(target.id));
        var original = task.fingerprint();
        target.clickhouse.backupBaseline = new ClickHouseMaterializer.BackupBaseline("other_backup", "orders");
        assertNotEquals(original, task.fingerprint());
    }

    @Test void explicitGaussEngineIdsPreserveTheirRespectiveLegacyPhysicalIdentities() throws Exception {
        PipelineConfig config = config();
        var target = config.targets.getFirst();
        target.product = TargetProduct.GAUSS;
        target.tableRoutes.add(new TableRouting.Rule("orders", "items", "curated", "current_items"));
        config.validate();
        String legacyFingerprint = config.fingerprint();
        var routeNamespaces = target.routing().namespaces();

        for (var product : List.of(TargetProduct.OPENGAUSS, TargetProduct.GAUSSDB)) {
            target.product = product;
            String document = Model.JSON.writeValueAsString(config);
            var loaded = PipelineConfig.parse(document, java.nio.file.Path.of("."));
            var loadedTarget = loaded.targets.getFirst();
            if (product == TargetProduct.OPENGAUSS) {
                assertEquals(legacyFingerprint, loaded.fingerprint());
            } else {
                var developerEdition = PipelineConfig.parse(document.replace("\"GAUSSDB\"", "\"GAUSSDB_DEVELOPER\""),
                        java.nio.file.Path.of("."));
                assertNotEquals(legacyFingerprint, loaded.fingerprint());
                assertEquals(TargetProduct.GAUSSDB, developerEdition.targets.getFirst().product);
                assertEquals(loaded.fingerprint(), developerEdition.fingerprint());
            }
            assertEquals(loaded.fingerprint(), loaded.targetSettings(loadedTarget, "generation").fingerprint);
            assertEquals(product, loadedTarget.product);
            assertEquals(routeNamespaces, loadedTarget.routing().namespaces());
            assertEquals(PipelineConfig.driver(TargetProduct.GAUSS), PipelineConfig.driver(product));
        }

        String beforeUrlChange = config.fingerprint();
        target.url = "jdbc:postgresql://another/target";
        assertNotEquals(beforeUrlChange, config.fingerprint());
    }

    @Test void tableRoutesBindPhysicalNamesWithoutChangingTheSourceIdentity() {
        PipelineConfig config=config();
        var target=config.targets.getFirst();
        String legacy=config.fingerprint();
        var items=new TableSchema();
        items.id="original-items";
        items.database="orders";
        items.name="items";
        var ledger=new TableSchema();
        ledger.database="orders";
        ledger.name="ledger";
        target.tableRoutes.add(new TableRouting.Rule("orders","items","curated","current_items"));
        target.tableRoutes.add(new TableRouting.Rule("orders","ledger","archive","old_ledger"));
        config.validate();
        String routed=config.fingerprint();
        assertNotEquals(legacy,routed);
        Collections.reverse(target.tableRoutes);
        assertEquals(routed,config.fingerprint());
        var routing=config.targetSettings(target,"generation").routing();
        assertEquals(new TableRouting.Destination("curated","current_items"),routing.resolve(items));
        assertEquals("original-items",items.id);
        assertEquals("items",items.name);
        assertEquals(Set.of("orders","inventory","archive","curated"),routing.namespaces());
        routing.verify(List.of(items,ledger));
        assertEquals("TABLE_ROUTE_SOURCE_NOT_FOUND",assertThrows(IllegalArgumentException.class,
                ()->routing.verify(List.of(items))).getMessage());
        target.explicitTablesOnly=true;
        var selected=target.routing();
        assertEquals(Set.of("archive","curated"),selected.namespaces());
        var omitted=new TableSchema();
        omitted.database="orders";
        omitted.name="ignored";
        assertFalse(selected.includes(omitted));
        assertNotEquals(routed,config.fingerprint());
    }

    @Test void sqlServerVersionsAndFenceArePartOfExplicitSourceAdmission() {
        PipelineConfig c = config();
        c.source.type = "SQLSERVER";
        c.source.topology = "SINGLE";
        c.source.database = "sales";
        c.source.sqlserver = new Config.SqlServerSource();
        c.source.sqlserver.url = "jdbc:sqlserver://source:1433;databaseName=sales;encrypt=true";
        c.source.sqlserver.tables = List.of("orders.items", "inventory.items");
        c.targets.getFirst().product = TargetProduct.SQLSERVER;
        c.targets.getFirst().url = "jdbc:sqlserver://target:1433;databaseName=warehouse;encrypt=true";
        for (String version : List.of("14", "15", "16", "17", "17.0.1000.7")) {
            c.source.expectedVersion = version;
            assertDoesNotThrow(c::validate);
        }
        String fingerprint = c.fingerprint();
        c.source.expectedVersion = "13";
        assertEquals("SQLSERVER_EXPECTED_VERSION_INVALID", assertThrows(IllegalStateException.class, c::validate).getMessage());
        c.source.expectedVersion = "16";
        c.source.sqlserver.fenceTable = "orders.fence";
        assertNotEquals(fingerprint, c.fingerprint());
        c.source.sqlserver.fenceTable = "orders.ITEMS";
        assertEquals("SQLSERVER_SOURCE_DUPLICATE_TABLE", assertThrows(IllegalStateException.class, c::validate).getMessage());
    }

    @Test void gbase8cUsesItsVendorDriverForTheTargetAndExternalJournal(){
        PipelineConfig c=config();PipelineConfig.Target target=c.targets.get(0);target.product=TargetProduct.GBASE_8C;target.url="jdbc:gbase8c://gbase8c:5432/postgres?connectTimeout=10";c.validate();
        assertEquals("com.gbase8c.Driver",c.targetSettings(target,"generation").driver);String fingerprint=c.fingerprint();target.password="rotated";assertEquals(fingerprint,c.fingerprint());
        target.url="jdbc:postgresql://gbase8c/postgres";assertThrows(IllegalArgumentException.class,c::validate);target.url="jdbc:gbase8c://gbase8c/postgres";
        c.journal.mode="EXTERNAL";c.journal.product=TargetProduct.GBASE_8C;c.journal.url=target.url;c.journal.username="user";c.validate();
        assertEquals("com.gbase8c.Driver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://gbase8c/postgres";assertThrows(IllegalArgumentException.class,c::validate);
        assertThrows(IllegalArgumentException.class,()->TargetProduct.valueOf("GBASE"));
    }
    @Test void dmUsesItsVendorDriverForTheJournalAndRequiresExplicitTextReview(){
        PipelineConfig c=config();PipelineConfig.Target target=c.targets.get(0);target.product=TargetProduct.DM;target.url="jdbc:dm://dm:5236?connectTimeout=5000";c.validate();assertNotNull(target.dm);assertFalse(target.dm.acknowledgeTextConversions);
        String fingerprint=c.fingerprint();target.dm.acknowledgeTextConversions=true;assertEquals(fingerprint,c.fingerprint());assertTrue(c.targetSettings(target,"generation").acknowledgeTextConversions);assertEquals("dm.jdbc.driver.DmDriver",c.targetSettings(target,"generation").driver);
        target.url="jdbc:postgresql://dm/test";assertThrows(IllegalArgumentException.class,c::validate);target.url="jdbc:dm://dm:5236";
        c.journal.mode="EXTERNAL";c.journal.product=TargetProduct.DM;c.journal.url=target.url;c.journal.username="user";c.validate();
        assertEquals("dm.jdbc.driver.DmDriver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://dm/test";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void kingbaseUsesVendorDriverForTheTargetAndExternalJournal(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.KINGBASE;t.url="jdbc:kingbase8://kingbase:54321/test?connectTimeout=10&socketTimeout=30";c.validate();
        assertEquals("com.kingbase8.Driver",c.targetSettings(t,"generation").driver);String fingerprint=c.fingerprint();t.password="rotated";assertEquals(fingerprint,c.fingerprint());
        t.url="jdbc:postgresql://kingbase:54321/test";assertThrows(IllegalArgumentException.class,c::validate);t.url="jdbc:kingbase8://kingbase:54321/test";
        c.journal.mode="EXTERNAL";c.journal.product=TargetProduct.KINGBASE;c.journal.url=t.url;c.journal.username="system";c.validate();
        assertEquals("com.kingbase8.Driver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://kingbase:54321/test";assertThrows(IllegalArgumentException.class,c::validate);
    }
    PipelineConfig config(){PipelineConfig c=new PipelineConfig();c.pipelineId="pipeline";c.source.username="reader";c.source.clusterId="source";c.databases=Arrays.asList("orders","inventory");PipelineConfig.Target t=new PipelineConfig.Target();t.id="pg";t.product=TargetProduct.POSTGRESQL;t.url="jdbc:postgresql://target/db";t.username="writer";t.mappings.put("orders","orders");t.mappings.put("inventory","inventory");c.targets.add(t);return c;}
    @Test void sourceProtocolAndVersionHaveExplicitValidationWithoutChangingOldMySqlLineage() throws Exception {
        PipelineConfig config=config();
        String original=config.fingerprint();
        config.source.type="MYSQL";
        config.source.expectedVersion="8.2.0";
        config.validate();
        assertEquals("MYSQL",config.effectiveSourceType());
        assertEquals(original,config.fingerprint());
        config.source.expectedVersion="8";
        assertEquals("SOURCE_VERSION_PROFILE_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        config.source.expectedVersion=null;
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(config);
        document.put("sourceType", "MYSQL");
        assertThrows(com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException.class,
                () -> PipelineConfig.parse(document.toString(), java.nio.file.Path.of(".")));
        config.source.type="ORACLE";
        assertEquals("ORACLE_SOURCE_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
    }
    @Test void sourceEngineRejectsOptionsForAnotherProtocol(){
        PipelineConfig c=config();
        c.source.oracle=new Config.OracleSource();
        assertEquals("ORACLE_OPTIONS_REQUIRE_ORACLE_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        c.source.type="POSTGRESQL";
        assertEquals("ORACLE_OPTIONS_REQUIRE_ORACLE_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        c.source.type="ORACLE";
        c.source.postgresql=new Config.PostgresqlSource();
        assertEquals("POSTGRESQL_OPTIONS_REQUIRE_POSTGRESQL_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
    }
    @Test void passwordsAndTuningCanRotateWhileSemanticChangesRequireAMigration(){PipelineConfig c=config();c.validate();String fingerprint=c.fingerprint();c.source.password="rotated";c.targets.get(0).password="rotated-too";c.chunkSize=200;c.nodeId="another-node";c.journal.maxBytes*=2;assertEquals(fingerprint,c.fingerprint());c.targets.get(0).mappings.put("orders","renamed");assertNotEquals(fingerprint,c.fingerprint());}
    @Test void sourceMappingsCannotCollideOrDisappear(){PipelineConfig c=config();c.targets.get(0).mappings.put("inventory","orders");assertThrows(IllegalArgumentException.class,c::validate);c.targets.get(0).mappings.remove("inventory");assertThrows(IllegalArgumentException.class,c::validate);}
    @Test void embeddedSqlDriverAndUrlOptionsCannotBeImportedAsTargetsOrLocalPaths(){PipelineConfig c=config();c.journal.path="data/journal;INIT=RUNSCRIPT FROM 'remote'";assertThrows(IllegalArgumentException.class,c::validate);c=config();c.targets.get(0).product=TargetProduct.H2;assertThrows(IllegalArgumentException.class,c::validate);c=config();c.targets.get(0).url="jdbc:h2:mem:danger";assertThrows(IllegalArgumentException.class,c::validate);}
    @Test void messageSettingsSeparateSecretsFromStreamIdentity(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.NATS_JETSTREAM;t.url="nats://broker:4222";t.username=null;t.messaging=new PipelineConfig.Messaging();t.messaging.stream="SALES";c.validate();String original=c.fingerprint();
        t.messaging.token="rotated";t.messaging.requestTimeoutMillis=12000;t.messaging.endpoints.add("nats://standby:4222");assertEquals(original,c.fingerprint());t.messaging.stream="DIFFERENT";assertNotEquals(original,c.fingerprint());
        t.url="nats://user:secret@broker:4222";assertThrows(IllegalArgumentException.class,c::validate);t.url="nats://broker:4222";t.mappings.put("orders","wild.card");assertThrows(IllegalArgumentException.class,c::validate);
        t.mappings.put("orders","orders");t.product=TargetProduct.RABBITMQ;t.url="amqp://broker:5672/";t.messaging.endpoints.clear();assertThrows(IllegalArgumentException.class,c::validate);t.username="publisher";c.validate();
    }

    @Test void destinationGapNoticePreservesTheBusinessIdentityAndRequiresNativeReceipts(){
        PipelineConfig c=config();
        PipelineConfig.Target target=c.targets.getFirst();
        target.product=TargetProduct.NATS_JETSTREAM;
        target.url="nats://broker:4222";
        target.messaging=new PipelineConfig.Messaging();
        target.messaging.stream="ORDERS";
        c.validate();
        String businessIdentity=c.fingerprint();
        target.messaging.gapNotice=true;
        c.validate();
        assertEquals(businessIdentity,c.fingerprint());

        target.product=TargetProduct.RABBITMQ;
        target.url="amqp://broker:5672";
        assertEquals("DESTINATION_GAP_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        target.password="fixture";
        target.messaging.rabbitReceiptStream=true;
        target.messaging.adminUrl="http://broker:15672";
        c.validate();

        target.product=TargetProduct.KAFKA;
        target.url="kafka://broker:9092";
        target.messaging.topic="business";
        assertEquals("DESTINATION_GAP_TARGET_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class,c::validate).getMessage());
    }

    @Test void jetStreamFailoverRequiresMatchingTransportSecurity(){
        PipelineConfig c=config();PipelineConfig.Target target=c.targets.get(0);
        target.product=TargetProduct.NATS_JETSTREAM;target.url="tls://primary:4222";
        target.messaging=new PipelineConfig.Messaging();target.messaging.stream="ORDERS";
        target.messaging.endpoints.add("nats://alternate:4222");
        assertEquals("JETSTREAM_ENDPOINT_TLS_MISMATCH",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        target.messaging.endpoints.set(0,"tls://alternate:4222");c.validate();
    }

    @Test void kafkaTopicAndSecurityProfilesRequireExplicitValidPlans(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.KAFKA;t.url="kafka://broker:9092";t.messaging=new PipelineConfig.Messaging();assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="sales.events";c.validate();String fingerprint=c.fingerprint();t.messaging.securityProtocol="SASL_SSL";t.messaging.saslMechanism="SCRAM-SHA-512";assertThrows(IllegalArgumentException.class,c::validate);t.password="rotated-secret";c.validate();assertEquals(fingerprint,c.fingerprint());t.messaging.topic="other.events";assertNotEquals(fingerprint,c.fingerprint());
        t.messaging.saslMechanism="arbitrary-login-class";assertThrows(IllegalArgumentException.class,c::validate);
    }

    @Test void fixedKafkaAppendRequiresAnExternalJournalAndAnExplicitProfile() {
        var task = config();
        var target = task.targets.getFirst();
        target.product = TargetProduct.KAFKA;
        target.url = "kafka://broker:9092";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = "changes";
        target.messaging.securityProtocol = "SASL_SSL";
        target.messaging.saslMechanism = "SCRAM-SHA-512";
        target.messaging.autoCreate = false;
        target.messaging.physicalTopic = new KafkaPhysicalReceipt.Topic("a".repeat(64),
                org.apache.kafka.common.Uuid.randomUuid().toString());
        target.messaging.kafkaAppend = true;

        assertEquals("KAFKA_PHYSICAL_ROUTE_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        task.journal.mode = "EXTERNAL";
        task.journal.url = "jdbc:postgresql://journal:5432/fixture";
        task.journal.username = "fixture";
        task.validate();
        assertTrue(target.fixedKafkaAppend());

        target.messaging.kafkaAppend = false;
        assertEquals("KAFKA_PHYSICAL_ROUTE_CONFIG_INVALID",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void redisRequiresAnExplicitStreamAndDirectEndpoint(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.REDIS_STREAMS;t.url="redis://redis:6379/0";t.username=null;t.messaging=new PipelineConfig.Messaging();assertThrows(IllegalArgumentException.class,c::validate);t.messaging.stream="sales.events";c.validate();String fingerprint=c.fingerprint();t.password="rotated";assertEquals(fingerprint,c.fingerprint());t.messaging.replicas=2;assertNotEquals(fingerprint,c.fingerprint());t.messaging.replicas=1;t.messaging.stream="other.events";assertNotEquals(fingerprint,c.fingerprint());t.messaging.endpoints.add("redis://independent:6379/0");assertThrows(IllegalArgumentException.class,c::validate);t.messaging.endpoints.clear();t.url="redis://redis:6379/not-a-database";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void pulsarRequiresPersistentTopicClusterAdminAndStableDurability(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.PULSAR;t.username=null;t.url="pulsar://broker:6650";t.messaging=new PipelineConfig.Messaging();assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="persistent://public/default/sales";t.messaging.cluster="standalone";t.messaging.adminUrl="http://broker:8080";c.validate();String fingerprint=c.fingerprint();t.messaging.token="rotated";t.messaging.adminUrl="http://other-broker:8080";assertEquals(fingerprint,c.fingerprint());t.messaging.replicas=2;assertNotEquals(fingerprint,c.fingerprint());t.messaging.replicas=1;t.messaging.cluster="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.cluster="standalone";
        t.messaging.topic="non-persistent://public/default/sales";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.topic="persistent://public/default/sales";t.url="pulsar+ssl://broker:6651";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.adminUrl="https://broker:8443";c.validate();t.messaging.adminUrl="https://user:secret@broker:8443";assertThrows(IllegalArgumentException.class,c::validate);t.messaging.adminUrl="https://broker:8443";t.username="unused";assertThrows(IllegalArgumentException.class,c::validate);
    }

    @Test void pulsarPrivateCaRequiresTlsAndDoesNotReassignTheTopic(){
        PipelineConfig config=config();
        PipelineConfig.Target target=config.targets.get(0);
        target.product=TargetProduct.PULSAR;
        target.username=null;
        target.url="pulsar+ssl://broker:6651";
        target.messaging=new PipelineConfig.Messaging();
        target.messaging.adminUrl="https://broker:8443";
        target.messaging.cluster="standalone";
        target.messaging.topic="persistent://public/default/sales";
        config.validate();
        String original=config.fingerprint();
        target.messaging.tlsTrustCertsFilePath="/run/secrets/pulsar-ca.pem";
        config.validate();
        assertEquals(original,config.fingerprint());
        target.messaging.tlsTrustCertsFilePath="pulsar-ca.pem";
        assertEquals("PULSAR_TLS_TRUST_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        target.messaging.tlsTrustCertsFilePath="/run/secrets/pulsar-ca.pem";
        target.url="pulsar://broker:6650";
        target.messaging.adminUrl="http://broker:8080";
        assertEquals("PULSAR_TLS_TRUST_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
    }

    @Test void rocketControllerIsOptInAndItsDurabilityClassCannotBeEditedIntoAnEstablishedTask()throws Exception{
        PipelineConfig config=config();
        PipelineConfig.Target rocket=config.targets.get(0);
        rocket.product=TargetProduct.ROCKETMQ;
        rocket.url="rocketmq://nameserver:9876";
        rocket.username=null;
        rocket.messaging=new PipelineConfig.Messaging();
        rocket.messaging.topic="sales";
        rocket.messaging.cluster="business";
        rocket.messaging.broker="broker-a";
        config.validate();
        String standalone=config.fingerprint();
        rocket.messaging.rocketmqControllerEndpoints=java.util.List.of("rocketmq://controller-1:9877");
        assertEquals("ROCKETMQ_PROFILE_REQUIRES_PLAN",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        rocket.messaging.replicas=2;
        config.validate();
        String controller=config.fingerprint();
        assertNotEquals(standalone,controller);
        rocket.messaging.rocketmqControllerEndpoints=java.util.List.of("rocketmq://controller-2:9877","rocketmq://controller-3:9877");
        config.validate();
        assertEquals(controller,config.fingerprint(),"Endpoint rotation retains the same attested durability class");
        for(String endpoint:java.util.List.of("http://controller-1:9877","rocketmq://user@controller:9877",
                "rocketmq://controller","rocketmq://controller:0","rocketmq://controller:9877/path",
                "rocketmq://controller:9877?redirect=other","rocketmq://controller:9877#fragment")){
            rocket.messaging.rocketmqControllerEndpoints=java.util.List.of(endpoint);
            assertEquals("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        }
        rocket.messaging.rocketmqControllerEndpoints=java.util.List.of("rocketmq://controller:9877","rocketmq://controller:9877");
        assertEquals("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        rocket.messaging.rocketmqControllerEndpoints=null;
        rocket.messaging.replicas=1;
        config.validate();
        assertEquals(standalone,config.fingerprint());
    }

    @Test void rocketUsesGenerationBoundNamesAndRejectsUnverifiedDurabilityAndCredentials(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.ROCKETMQ;t.url="rocketmq://nameserver:9876";t.username=null;t.messaging=new PipelineConfig.Messaging();t.messaging.topic="sales";t.messaging.cluster="business";t.messaging.broker="broker-a";c.validate();String original=c.fingerprint();t.messaging.endpoints.add("rocketmq://standby:9876");t.messaging.connectTimeoutMillis=8000;assertEquals(original,c.fingerprint());t.messaging.minimumRetentionHours++;assertNotEquals(original,c.fingerprint());t.messaging.minimumRetentionHours--;t.messaging.broker="broker-b";assertNotEquals(original,c.fingerprint());t.messaging.replicas=2;assertThrows(IllegalArgumentException.class,c::validate);t.messaging.replicas=1;t.password="unsupported-secret";assertThrows(IllegalArgumentException.class,c::validate);t.password=null;t.url="rocketmq://nameserver:9876/path";assertThrows(IllegalArgumentException.class,c::validate);
        String first=MessagePublishers.binding(c.pipelineId,t.id,"first"),second=MessagePublishers.binding(c.pipelineId,t.id,"second");assertNotEquals(io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first),io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",second));assertEquals(io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first),io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic("sales",first));
    }
    @Test void artemisRequiresRetainedQueuePrefixCredentialsAndOneLocalCopy(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.ACTIVEMQ_ARTEMIS;t.url="artemis://broker:61616";t.password="secret";t.messaging=new PipelineConfig.Messaging();t.messaging.stream="rivomesh";c.validate();String fingerprint=c.fingerprint();t.password="rotated";assertEquals(fingerprint,c.fingerprint());t.messaging.stream="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.stream="rivomesh";t.messaging.replicas=2;assertThrows(IllegalArgumentException.class,c::validate);t.messaging.replicas=1;t.messaging.endpoints.add("artemis://other:61616");assertThrows(IllegalArgumentException.class,c::validate);t.messaging.endpoints.clear();t.url="artemis://user:password@broker:61616";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void classicRequiresFixedAuthenticatedBrokerAndSeparateManagementEndpoint(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.ACTIVEMQ_CLASSIC;t.url="activemq://classic:61616";t.password="secret";t.messaging=new PipelineConfig.Messaging();t.messaging.stream="rivomesh";t.messaging.broker="rivomesh-core";t.messaging.adminUrl="http://classic:8161/api/jolokia/";c.validate();String fingerprint=c.fingerprint();t.password="rotated";t.messaging.adminUrl="https://classic:8162/api/jolokia/";assertEquals(fingerprint,c.fingerprint());t.messaging.stream="other";assertNotEquals(fingerprint,c.fingerprint());t.messaging.stream="rivomesh";t.messaging.endpoints.add("activemq://other:61616");assertThrows(IllegalArgumentException.class,c::validate);t.messaging.endpoints.clear();t.url="activemq://user:password@classic:61616";assertThrows(IllegalArgumentException.class,c::validate);t.url="activemq://classic:61616";t.messaging.adminUrl="http://classic:8161/api/jolokia/?operation=delete";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void clickhouseUsesHttpVersionedRowsWithExplicitLimitsAndStableTuning(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.product=TargetProduct.CLICKHOUSE;t.url="http://clickhouse:8123";t.password="secret";c.validate();assertNotNull(t.clickhouse);assertEquals(ClickHouseIndexPlan.Mode.NONE,t.clickhouse.secondaryIndexes);String legacy=c.fingerprint();t.clickhouse=null;assertEquals(legacy,c.fingerprint());c.validate();t.clickhouse.secondaryIndexes=ClickHouseIndexPlan.Mode.DATA_SKIPPING;c.validate();String original=c.fingerprint();assertNotEquals(legacy,original);t.clickhouse.secondaryIndexes=null;assertThrows(IllegalArgumentException.class,c::validate);t.clickhouse.secondaryIndexes=ClickHouseIndexPlan.Mode.NONE;assertEquals(legacy,c.fingerprint());t.clickhouse.secondaryIndexes=ClickHouseIndexPlan.Mode.DATA_SKIPPING;assertEquals(original,c.fingerprint());t.password="rotated";t.clickhouse.requestTimeoutMillis=12000;t.clickhouse.maximumRequestBytes=8*1024*1024;c.validate();assertEquals(original,c.fingerprint());
        t.url="http://user:secret@clickhouse:8123";assertThrows(IllegalArgumentException.class,c::validate);t.url="http://clickhouse:8123?query=DROP";assertThrows(IllegalArgumentException.class,c::validate);t.url="jdbc:clickhouse://clickhouse/default";assertThrows(IllegalArgumentException.class,c::validate);t.url="http://clickhouse:8123";t.uniquePolicy=JdbcSink.UniquePolicy.PRESERVE;assertThrows(IllegalArgumentException.class,c::validate);t.uniquePolicy=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;t.clickhouse.maximumResponseBytes=1;assertThrows(IllegalArgumentException.class,c::validate);t.clickhouse.maximumResponseBytes=1024;t.product=TargetProduct.POSTGRESQL;t.url="jdbc:postgresql://target/db";assertThrows(IllegalArgumentException.class,c::validate);
    }

}
