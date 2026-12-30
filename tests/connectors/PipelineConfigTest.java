package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PipelineConfigTest {
    @Test void db2PositionOnlyStartRequiresExplicitLogRoute() throws Exception {
        var document = """
            {"formatVersion":1,"pipelineId":"db2log","nodeId":"test","databases":["DB2INST1"],
             "sourceTables":{"DB2INST1":["EVENTS"]},
             "source":{"type":"IBM_DB2","clusterId":"lab","topology":"SINGLE","database":"FDSRC",
                       "username":"db2inst1","password":"${FD_DB_PASSWORD}","db2":{"url":"jdbc:db2://127.0.0.1:50000/FDSRC"},
                       "captureRouteId":"DB2_READ_LOG_V1"},
             "targets":[{"product":"IBM_DB2","id":"dst","url":"jdbc:db2://127.0.0.1:50001/FDDEST",
                         "username":"db2inst1","password":"${FD_DB_PASSWORD}","metadataSchema":"META",
                         "syncMode":"INCREMENTAL_ONLY","mappings":{"DB2INST1":"MIRROR"}}],
             "journal":{"mode":"LOCAL","path":"local"}}
            """;
        var dir = java.nio.file.Path.of(".");
        PipelineConfig.parse(document, dir, key -> "fixture").validate();
        assertThrows(IllegalArgumentException.class, () -> PipelineConfig.parse(
                document.replace("DB2_READ_LOG_V1", "TRANSACTIONAL_OUTBOX"), dir, key -> "fixture").validate());
    }

    @Test void nativeTypePreservationIsOptInAndRequiresACompatiblePair() throws Exception {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("POSTGRESQL");
        String original = task.fingerprint();
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(task);
        var targetDocument = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("targets").get(0);
        assertFalse(targetDocument.has("preserveNativeTypes"));
        targetDocument.put("preserveNativeTypes", false);
        assertEquals(original, PipelineConfig.parse(document.toString(), java.nio.file.Path.of(".")).fingerprint());

        target.preserveNativeTypes = true;
        assertEquals("TARGET_NATIVE_TYPE_PROFILE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        task.source.type = "POSTGRESQL";
        task.source.database = "business";
        task.source.topology = "SINGLE";
        task.source.initializeStructuredSourceOptions("postgresql");
        task.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://source.example:5432/business");
        task.source.structuredSourceOptions("postgresql").put("publication", "feed");
        target.preserveNativeTypes = false;
        String standard = task.fingerprint();
        target.preserveNativeTypes = true;
        assertNotEquals(standard, task.fingerprint());
        assertTrue(task.targetSettings(target, "generation").preserveNativeTypes);
        String integers = task.fingerprint();

        target.nativeTypeProfile = "postgresql-scalar-v2";
        assertEquals("TARGET_NATIVE_TYPE_PROFILE_CONFLICT",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        target.preserveNativeTypes = false;
        var roundTrip = PipelineConfig.parse(Model.JSON.writeValueAsString(task), java.nio.file.Path.of("."));
        assertEquals(task.fingerprint(), roundTrip.fingerprint());
        assertNotEquals(standard, roundTrip.fingerprint());
        assertNotEquals(integers, roundTrip.fingerprint());
        assertEquals(target.nativeTypeProfile, task.targetSettings(target, "generation").nativeTypeProfile);
        target.nativeTypeProfile = "unknown-v9";
        assertEquals("TARGET_NATIVE_TYPE_PROFILE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        target.nativeTypeProfile = "postgresql-scalar-v2";
        var wrongSource = config();
        var wrongTarget = wrongSource.targets.getFirst();
        wrongTarget.setProductId("POSTGRESQL");
        wrongTarget.nativeTypeProfile = target.nativeTypeProfile;
        assertEquals("TARGET_NATIVE_TYPE_PROFILE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, wrongSource::validate).getMessage());
    }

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

    @Test void externalJournalProductRoundTripsAndKeepsLegacyFingerprints() throws Exception {
        var path = java.nio.file.Path.of(".");
        var task = config();
        String expectedFingerprint = task.fingerprint();
        task.journal.mode = "EXTERNAL";
        task.journal.url = "jdbc:postgresql://journal/test";
        task.journal.username = "writer";
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(task);
        var journal = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("journal");
        assertEquals("POSTGRESQL", journal.path("product").asText());
        assertEquals(expectedFingerprint, PipelineConfig.parse(document.toString(), path).fingerprint());
        journal.remove("product");
        var legacy = PipelineConfig.parse(document.toString(), path);
        assertEquals("POSTGRESQL", legacy.journalSettings().productId());
        assertEquals(expectedFingerprint, legacy.fingerprint());

        journal.put("product", "EXT_MISSING_JOURNAL");
        var stored = Model.JSON.treeToValue(journal, PipelineConfig.Storage.class);
        assertNull(stored.product);
        assertEquals("EXT_MISSING_JOURNAL", stored.productId());
        assertEquals(stored.productId(), Model.JSON.valueToTree(stored).path("product").asText());
        assertFalse(PipelineConfig.externalJournalProduct(stored.productId()));
        assertEquals("JOURNAL_STORE_PROVIDER_NOT_INSTALLED",
                assertThrows(IllegalArgumentException.class, () -> PipelineConfig.parse(document.toString(), path)).getMessage());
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

    @Test void missingExternalStatefulTargetDoesNotFallThroughToMessageConnectors() {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("MISSING_STATEFUL_TARGET");
        target.connectorKind = io.github.rivomesh.api.StatefulTargetProvider.KIND;
        assertEquals("STATEFUL_TARGET_PROVIDER_NOT_INSTALLED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void missingExternalNativeDatabaseSourceRetainsItsRoleAndIdentity() throws Exception {
        var task = config();
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.valueToTree(task);
        var source = (com.fasterxml.jackson.databind.node.ObjectNode) document.path("source");
        source.put("type", "MISSING_NATIVE_DATABASE_SOURCE");
        source.put("connectorKind", io.github.rivomesh.api.DatabaseSourceProvider.KIND);
        source.putObject("jdbc").put("url", "native://source/one");
        document.putObject("sourceTables").putArray("orders").add("events");
        ((com.fasterxml.jackson.databind.node.ObjectNode) document.path("sourceTables")).putArray("inventory").add("stock");
        var stored = Model.JSON.treeToValue(document, PipelineConfig.class);
        assertEquals("DATABASE_SOURCE", Model.JSON.valueToTree(stored).path("source").path("connectorKind").asText());
        assertEquals("DATABASE_SOURCE_PROVIDER_NOT_INSTALLED",
                assertThrows(IllegalStateException.class, stored::validate).getMessage());

        String fingerprint = stored.fingerprint();
        stored.source.jdbc.url = "native://source/two";
        assertNotEquals(fingerprint, stored.fingerprint());
        stored.source.jdbc.url = "native://source/one";
        stored.source.password = "rotated";
        assertEquals(fingerprint, stored.fingerprint());
        stored.source.type = "OTHER_NATIVE_DATABASE_SOURCE";
        assertNotEquals(fingerprint, stored.fingerprint());
    }

    @Test void missingExternalCatalogSourceRetainsItsRoleWithTableSelection() {
        var task = config();
        task.source.type = "MISSING_CATALOG_SOURCE";
        task.source.connectorKind = io.github.rivomesh.api.CatalogSnapshotProvider.KIND;
        task.source.jdbc = new Config.JdbcSource();
        task.source.jdbc.url = "jdbc:mysql://unused/sales";
        task.databases = List.of("sales");
        task.sourceTables.put("sales", List.of("items"));
        assertEquals("CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED",
                assertThrows(IllegalStateException.class, task::validate).getMessage());
    }

    @Test void missingExternalCatalogTargetRetainsItsRole() {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("MISSING_CATALOG_TARGET");
        target.connectorKind = io.github.rivomesh.api.CatalogSnapshotProvider.KIND;
        assertEquals("CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED",
                assertThrows(IllegalStateException.class, task::validate).getMessage());
    }

    @Test void statefulTargetSettingsPreserveLegacyProductAndFingerprintInTaskDocuments() throws Exception {
        for (String product : StatefulTargets.entries()) {
            var task = config();
            task.source.type = "POSTGRESQL";
            task.source.database = "business";
            task.source.topology = "SINGLE";
            task.source.initializeStructuredSourceOptions("postgresql");
            task.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://source.example:5432/business");
            task.source.structuredSourceOptions("postgresql").put("publication", "feed");
            task.databases = List.of("orders");
            task.chunkSize = 100;

            var target = task.targets.getFirst();
            target.setProductId(product);
            var workspace = io.github.rivomesh.cdc.DataWorkspaces.require(product).consoleProfile();
            target.url = workspace.hints().endpointExample();
            var kind = StatefulTargets.require(product).profile().kind();
            target.mappings.clear();
            target.mappings.put("orders", kind == io.github.rivomesh.api.StatefulTargetProvider.Kind.KEY_VALUE
                    ? "catalog" : java.net.URI.create(target.url).getPath().substring(1));
            task.validate();

            var settings = task.statefulSettings(target, "generation");
            assertEquals(target.url, settings.login().endpoint());
            assertEquals(task.fingerprint(), settings.fingerprint());
            var document = Model.JSON.valueToTree(task);
            var serializedTarget = document.path("targets").get(0);
            assertEquals(product, serializedTarget.path("product").asText());
            assertFalse(serializedTarget.has("statefulSettings"));
            var restored = PipelineConfig.parse(document.toString(), java.nio.file.Path.of("."));
            assertEquals(task.fingerprint(), restored.fingerprint());
        }
    }

    @Test void mppWritersSupportPostgresTasksAndNativeExternalJournals() {
        for (String product : io.github.rivomesh.cdc.AnalyticalConnectionV1.profiles().stream()
                .filter(profile -> profile.transport() == io.github.rivomesh.cdc.AnalyticalConnectionV1.Transport.PG_MPP)
                .map(io.github.rivomesh.cdc.AnalyticalConnectionV1.Profile::product).sorted().toList()) {
            var task = config();
            task.source.type = "POSTGRESQL";
            task.source.database = "business";
            task.source.topology = "SINGLE";
            task.source.initializeStructuredSourceOptions("postgresql");
            task.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://source.example:5432/business");
            task.source.structuredSourceOptions("postgresql").put("publication", "feed");
            var target = task.targets.getFirst();
            target.setProductId(product);
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            task.journal.mode = "EXTERNAL";
            task.journal.setProductId(product);
            task.journal.url = "jdbc:postgresql://journal.example:5432/history";
            task.journal.username = "journal_writer";

            assertDoesNotThrow(task::validate);
            assertEquals(product, task.targetSettings(target, "generation").productId());
            assertEquals(product, task.journalSettings().productId());
            var settings = io.github.rivomesh.cdc.Codec.JSON.valueToTree(task.journalSettings());
            assertEquals(product, settings.path("product").asText());
            assertEquals(product, io.github.rivomesh.cdc.Codec.JSON.convertValue(settings,
                    io.github.rivomesh.cdc.JdbcJournal.Settings.class).productId());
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
        for (String productId : List.of("POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE")) {
            var product = TargetProduct.fromName(productId);
            var task = config();
            task.source.type = productId;
            task.source.topology = "SINGLE";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = "jdbc:mysql://source:3306/?sslMode=VERIFY_IDENTITY";
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            var target = task.targets.getFirst();
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, () -> productId);
            assertEquals(productId, task.effectiveSourceType());
            assertEquals(product.legacyCatalogVariant() || product.usesProductSessionWriter(),
                    PipelineConfig.externalJournalProduct(product));
            String snapshot = task.fingerprint();
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            if (List.of("PERCONA_SERVER","POLARDB").contains(productId)) {
                assertDoesNotThrow(task::validate);
                var capture = task.compatibleCaptureSource(task.compatibleCapture());
                assertEquals("VERIFY_IDENTITY", capture.sslMode);
                assertEquals("source", capture.host);
                assertEquals("POLARDB".equals(productId) ? "8.0" : "8.4", capture.expectedVersion);
                assertNotEquals(snapshot, task.fingerprint());
            } else {
                assertEquals("CATALOG_CHANGE_TABLE_REQUIRED",
                        assertThrows(IllegalArgumentException.class, task::validate).getMessage(), () -> productId);
                task.databases = List.of("orders");
                task.sourceTables.remove("inventory");
                target.mappings.remove("inventory");
                assertDoesNotThrow(task::validate, () -> productId);
                assertNotEquals(snapshot, task.fingerprint());
            }
        }
    }

    @Test void vendorJdbcSourcesRequireOneTableForTransactionCapture() {
        for (var product : List.of("GBASE_8C", "GBASE_8S")) {
            var task = config();
            task.source.type = product;
            task.source.topology = "SINGLE";
            task.source.database = "app";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = switch (product) {
                case "GBASE_8C" -> "jdbc:gbase8c://source:5432/app";
                case "GBASE_8S" -> "jdbc:gbasedbt-sqli://source:9088/app:GBASEDBTSERVER=gbase01";
                default -> throw new AssertionError(product);
            };
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, () -> product);
            assertEquals(product, task.effectiveSourceType());
            String original = task.fingerprint();
            task.source.jdbc.url = task.source.jdbc.url.replace("source:", "other:");
            assertNotEquals(original, task.fingerprint());
            assertEquals("GBASE_8C".equals(product), PipelineConfig.externalJournalProduct(product));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            assertThrows(IllegalArgumentException.class, task::validate, () -> product);
            task.databases = List.of("orders");
            task.sourceTables.remove("inventory");
            task.targets.getFirst().mappings.remove("inventory");
            assertDoesNotThrow(task::validate, () -> product);
        }
    }

    @Test void explicitGaussEngineIdsPreserveTheirRespectiveLegacyPhysicalIdentities() throws Exception {
        PipelineConfig config = config();
        var target = config.targets.getFirst();
        target.product = TargetProduct.fromName("GAUSS");
        target.tableRoutes.add(new TableRouting.Rule("orders", "items", "curated", "current_items"));
        config.validate();
        String legacyFingerprint = config.fingerprint();
        var routeNamespaces = target.routing().namespaces();

        for (var product : List.of(TargetProduct.fromName("OPENGAUSS"), TargetProduct.fromName("GAUSSDB"))) {
            target.product = product;
            String document = Model.JSON.writeValueAsString(config);
            var loaded = PipelineConfig.parse(document, java.nio.file.Path.of("."));
            var loadedTarget = loaded.targets.getFirst();
            if (product == TargetProduct.fromName("OPENGAUSS")) {
                assertEquals(legacyFingerprint, loaded.fingerprint());
            } else {
                var developerEdition = PipelineConfig.parse(document.replace("\"GAUSSDB\"", "\"GAUSSDB_DEVELOPER\""),
                        java.nio.file.Path.of("."));
                assertNotEquals(legacyFingerprint, loaded.fingerprint());
                assertEquals(TargetProduct.fromName("GAUSSDB"), developerEdition.targets.getFirst().product);
                assertEquals(loaded.fingerprint(), developerEdition.fingerprint());
            }
            assertEquals(loaded.fingerprint(), loaded.targetSettings(loadedTarget, "generation").fingerprint);
            assertEquals(product, loadedTarget.product);
            assertEquals(routeNamespaces, loadedTarget.routing().namespaces());
            assertEquals(PipelineConfig.driver(TargetProduct.fromName("GAUSS")), PipelineConfig.driver(product));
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

    @Test void sqlServerVersionsAndFenceArePartOfExplicitSourceAdmission() throws Exception {
        PipelineConfig c = config();
        c.source.type = "SQLSERVER";
        c.source.topology = "SINGLE";
        c.source.database = "sales";
        var options = Model.JSON.createObjectNode()
                .put("url", "jdbc:sqlserver://source:1433;databaseName=sales;encrypt=true");
        options.putArray("tables").add("orders.items").add("inventory.items");
        c.source.legacySourceOption("sqlserver", options);
        c.targets.getFirst().setProductId("SQLSERVER");
        c.targets.getFirst().url = "jdbc:sqlserver://target:1433;databaseName=warehouse;encrypt=true";
        for (String version : List.of("14", "15", "16", "17", "17.0.1000.7")) {
            c.source.expectedVersion = version;
            assertDoesNotThrow(c::validate);
        }
        String fingerprint = c.fingerprint();
        c.source.expectedVersion = "13";
        assertEquals("SQLSERVER_EXPECTED_VERSION_INVALID", assertThrows(IllegalStateException.class, c::validate).getMessage());
        c.source.expectedVersion = "16";
        c.source.structuredSourceOptions("sqlserver").put("fenceTable", "orders.fence");
        assertNotEquals(fingerprint, c.fingerprint());
        c.source.structuredSourceOptions("sqlserver").put("fenceTable", "orders.ITEMS");
        assertEquals("SQLSERVER_SOURCE_DUPLICATE_TABLE", assertThrows(IllegalStateException.class, c::validate).getMessage());
    }

    @Test void gbase8cUsesItsVendorDriverForTheTargetAndExternalJournal(){
        PipelineConfig c=config();PipelineConfig.Target target=c.targets.get(0);target.setProductId("GBASE_8C");target.url="jdbc:gbase8c://gbase8c:5432/postgres?connectTimeout=10";c.validate();
        assertEquals("com.gbase8c.Driver",c.targetSettings(target,"generation").driver);String fingerprint=c.fingerprint();target.password="rotated";assertEquals(fingerprint,c.fingerprint());
        target.url="jdbc:postgresql://gbase8c/postgres";assertThrows(IllegalArgumentException.class,c::validate);target.url="jdbc:gbase8c://gbase8c/postgres";
        c.journal.mode="EXTERNAL";c.journal.setProductId("GBASE_8C");c.journal.url=target.url;c.journal.username="user";c.validate();
        assertEquals("com.gbase8c.Driver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://gbase8c/postgres";assertThrows(IllegalArgumentException.class,c::validate);
        assertThrows(IllegalArgumentException.class,()->TargetProduct.valueOf("GBASE"));
    }
    @Test void dmUsesItsVendorDriverForTheJournalAndRequiresExplicitTextReview(){
        PipelineConfig c=config();PipelineConfig.Target target=c.targets.get(0);target.setProductId("DM");target.url="jdbc:dm://dm:5236?connectTimeout=5000";c.validate();assertTrue(target.legacyNativeOptions().containsKey("dm"));assertFalse(target.acknowledgesTextConversions());
        String fingerprint=c.fingerprint();target.setLegacyNativeOption("dm", io.github.rivomesh.cdc.Codec.JSON.createObjectNode().put("acknowledgeTextConversions",true));assertEquals(fingerprint,c.fingerprint());assertTrue(c.targetSettings(target,"generation").acknowledgeTextConversions);assertEquals("dm.jdbc.driver.DmDriver",c.targetSettings(target,"generation").driver);
        target.url="jdbc:postgresql://dm/test";assertThrows(IllegalArgumentException.class,c::validate);target.url="jdbc:dm://dm:5236";
        c.journal.mode="EXTERNAL";c.journal.setProductId("DM");c.journal.url=target.url;c.journal.username="user";c.validate();
        assertEquals("dm.jdbc.driver.DmDriver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://dm/test";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void legacyVendorSettingsKeepTheWireProductAcrossARoundTrip() {
        for (var product : List.of("KINGBASE", "GBASE_8C")) {
            var config = config();
            var target = config.targets.getFirst();
            target.setProductId(product);
            target.url = JdbcVendorProfiles.require(product).endpointPrefix() + "fixture/test";
            var settings = config.targetSettings(target, "fixture");
            String encoded = Codec.encode(settings);
            assertTrue(encoded.contains("\"product\":\"" + product + "\""));
            var restored = Codec.decode(encoded, JdbcSink.Settings.class);
            assertEquals(product, restored.productId());
            assertEquals(settings.fingerprint, restored.fingerprint);
        }
    }

    @Test void kingbaseUsesVendorDriverForTheTargetAndExternalJournal(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("KINGBASE");t.url="jdbc:kingbase8://kingbase:54321/test?connectTimeout=10&socketTimeout=30";c.validate();
        assertEquals("com.kingbase8.Driver",c.targetSettings(t,"generation").driver);String fingerprint=c.fingerprint();t.password="rotated";assertEquals(fingerprint,c.fingerprint());
        t.url="jdbc:postgresql://kingbase:54321/test";assertThrows(IllegalArgumentException.class,c::validate);t.url="jdbc:kingbase8://kingbase:54321/test";
        c.journal.mode="EXTERNAL";c.journal.setProductId("KINGBASE");c.journal.url=t.url;c.journal.username="system";c.validate();
        assertEquals("com.kingbase8.Driver",c.journalSettings().driver);
        c.journal.url="jdbc:postgresql://kingbase:54321/test";assertThrows(IllegalArgumentException.class,c::validate);
    }
    @Test void rocketQueueLayoutIsOptInAndPartOfThePublicationFingerprint() throws Exception {
        var pipeline = config();
        var target = pipeline.targets.getFirst();
        target.setProductId("ROCKETMQ");
        target.username = null;
        target.url = "rocketmq://broker.example:9876";
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = "events";
        target.messaging.cluster = "primary";
        target.messaging.broker = "broker-a";
        var json = Model.JSON.getNodeFactory();
        String single = pipeline.fingerprint();

        target.messaging.setLegacyBrokerOption("rocketmqQueues", json.numberNode(2));
        assertDoesNotThrow(pipeline::validate);
        String partitioned = pipeline.fingerprint();
        assertNotEquals(single, partitioned);
        assertEquals(partitioned, PipelineConfig.parse(Model.JSON.writeValueAsString(pipeline),
                java.nio.file.Path.of(".")).fingerprint());

        target.messaging.setLegacyBrokerOption("rocketmqQueues", json.numberNode(25));
        assertEquals("ROCKETMQ_QUEUE_PROFILE_INVALID",
                assertThrows(IllegalArgumentException.class, pipeline::validate).getMessage());
        target.messaging.setLegacyBrokerOption("rocketmqQueues", json.numberNode(0));
        assertDoesNotThrow(pipeline::validate);
        assertEquals(single, pipeline.fingerprint());

        target.messaging.replicas = 2;
        target.messaging.setLegacyBrokerOption("rocketmqControllerEndpoints",
                json.arrayNode().add("rocketmq://controller:9877"));
        target.messaging.setLegacyBrokerOption("rocketmqQueues", json.numberNode(2));
        target.messaging.routeByKey = true;
        assertDoesNotThrow(pipeline::validate);
        assertNotEquals(partitioned, pipeline.fingerprint());
    }

    @Test void kafkaPartitionLayoutIsOptInAndPartOfThePublicationFingerprint() throws Exception {
        var pipeline = config();
        var target = pipeline.targets.getFirst();
        target.setProductId("KAFKA");
        target.url = "kafka://broker.example:9092";
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = "events";
        var json = Model.JSON.getNodeFactory();
        String single = pipeline.fingerprint();

        target.messaging.setLegacyBrokerOption("kafkaPartitions", json.numberNode(2));
        assertDoesNotThrow(pipeline::validate);
        String partitioned = pipeline.fingerprint();
        assertNotEquals(single, partitioned);
        target.messaging.routeByKey = true;
        assertDoesNotThrow(pipeline::validate);
        assertNotEquals(partitioned, pipeline.fingerprint());
        target.messaging.routeByKey = false;
        assertEquals(partitioned, PipelineConfig.parse(Model.JSON.writeValueAsString(pipeline),
                java.nio.file.Path.of(".")).fingerprint());

        target.messaging.setLegacyBrokerOption("kafkaPartitions", json.numberNode(33));
        assertEquals("KAFKA_PARTITION_COUNT_INVALID",
                assertThrows(IllegalArgumentException.class, pipeline::validate).getMessage());
        target.messaging.setLegacyBrokerOption("kafkaPartitions", json.numberNode(0));
        assertDoesNotThrow(pipeline::validate);
        assertEquals(single, pipeline.fingerprint());
    }

    @Test void pulsarPartitionLayoutIsOptInAndCannotUseOfflineRecoveryProfiles() throws Exception {
        var pipeline = config();
        var target = pipeline.targets.getFirst();
        target.setProductId("PULSAR");
        target.url = "pulsar://broker.example:6650";
        target.username = null;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.topic = "persistent://public/default/events";
        var json = Model.JSON.getNodeFactory();
        target.messaging.adminUrl = "http://broker.example:8080";
        target.messaging.cluster = "standalone";
        assertDoesNotThrow(pipeline::validate);
        String single = pipeline.fingerprint();

        target.messaging.setLegacyBrokerOption("pulsarPartitions", json.numberNode(30));
        assertDoesNotThrow(pipeline::validate);
        String partitioned = pipeline.fingerprint();
        assertNotEquals(single, partitioned);
        target.messaging.routeByKey = true;
        assertDoesNotThrow(pipeline::validate);
        assertNotEquals(partitioned, pipeline.fingerprint());
        target.messaging.routeByKey = false;
        assertEquals(partitioned, PipelineConfig.parse(Model.JSON.writeValueAsString(pipeline),
                java.nio.file.Path.of(".")).fingerprint());

        target.messaging.gapNotice = true;
        assertEquals("PULSAR_PARTITION_PROFILE_INCOMPATIBLE",
                assertThrows(IllegalArgumentException.class, pipeline::validate).getMessage());
        target.messaging.gapNotice = false;
        target.messaging.setLegacyBrokerOption("pulsarPartitions", json.numberNode(31));
        assertEquals("PULSAR_PARTITION_COUNT_INVALID",
                assertThrows(IllegalArgumentException.class, pipeline::validate).getMessage());
        target.messaging.setLegacyBrokerOption("pulsarPartitions", json.numberNode(0));
        assertDoesNotThrow(pipeline::validate);
        assertEquals(single, pipeline.fingerprint());
    }

    @Test void namedBrokerTargetsUsePhysicalPublicationClaims() {
        var pipeline = config();
        for (String exchange : List.of("sales.one", "sales.two")) {
            var target = new PipelineConfig.Target();
            target.id = exchange.replace('.', '-');
            target.setProductId("RABBITMQ");
            target.url = "amqp://rabbit.example";
            target.username = "writer";
            target.password = "fixture";
            target.mappings.put("orders", "sales");
            target.messaging = new PipelineConfig.Messaging();
            target.messaging.adminUrl = "http://rabbit.example:15672";
            var json = Model.JSON.getNodeFactory();
            target.messaging.setLegacyBrokerOption("rabbitExchange", json.textNode(exchange));
            target.messaging.setLegacyBrokerOption("rabbitReceiptStream", json.booleanNode(true));
            pipeline.targets.add(target);
        }
        assertDoesNotThrow(pipeline::validate);
        var last = pipeline.targets.getLast();
        assertEquals("RABBITMQ:publication:sales.two", BrokerMessageBindings.namespaceClaim(last, pipeline.pipelineId));
        last.messaging.setLegacyBrokerOption("rabbitExchange", Model.JSON.getNodeFactory().textNode("sales.one"));
        assertEquals("TARGET_MAPPING_COLLISION",
                assertThrows(IllegalArgumentException.class, pipeline::validate).getMessage());
    }

    PipelineConfig config(){PipelineConfig c=new PipelineConfig();c.pipelineId="pipeline";c.source.username="reader";c.source.clusterId="source";c.databases=Arrays.asList("orders","inventory");PipelineConfig.Target t=new PipelineConfig.Target();t.id="pg";t.product=TargetProduct.PROVIDED_JDBC;t.url="jdbc:postgresql://target/db";t.username="writer";t.mappings.put("orders","orders");t.mappings.put("inventory","inventory");c.targets.add(t);return c;}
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
    @Test void sourceEngineRejectsOptionsForAnotherProtocol() throws Exception {
        PipelineConfig c=config();
        c.source.legacySourceOption("oracle", Model.JSON.createObjectNode());
        assertEquals("ORACLE_OPTIONS_REQUIRE_ORACLE_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        c.source.type="POSTGRESQL";
        assertEquals("ORACLE_OPTIONS_REQUIRE_ORACLE_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
        c.source.type="ORACLE";
        c.source.initializeStructuredSourceOptions("postgresql");
        assertEquals("POSTGRESQL_OPTIONS_REQUIRE_POSTGRESQL_SOURCE",assertThrows(IllegalArgumentException.class,c::validate).getMessage());
    }
    @Test void passwordsAndTuningCanRotateWhileSemanticChangesRequireAMigration(){PipelineConfig c=config();c.validate();String fingerprint=c.fingerprint();c.source.password="rotated";c.targets.get(0).password="rotated-too";c.chunkSize=200;c.nodeId="another-node";c.journal.maxBytes*=2;assertEquals(fingerprint,c.fingerprint());c.targets.get(0).mappings.put("orders","renamed");assertNotEquals(fingerprint,c.fingerprint());}
    @Test void sourceMappingsCannotCollideOrDisappear(){PipelineConfig c=config();c.targets.get(0).mappings.put("inventory","orders");assertThrows(IllegalArgumentException.class,c::validate);c.targets.get(0).mappings.remove("inventory");assertThrows(IllegalArgumentException.class,c::validate);}
    @Test void embeddedSqlDriverAndUrlOptionsCannotBeImportedAsTargetsOrLocalPaths(){PipelineConfig c=config();c.journal.path="data/journal;INIT=RUNSCRIPT FROM 'remote'";assertThrows(IllegalArgumentException.class,c::validate);c=config();c.targets.get(0).product=TargetProduct.fromName("H2");assertThrows(IllegalArgumentException.class,c::validate);c=config();c.targets.get(0).url="jdbc:h2:mem:danger";assertThrows(IllegalArgumentException.class,c::validate);}
}
