package io.github.rivomesh.cdc;

import com.sun.net.httpserver.HttpServer;
import io.github.rivomesh.PipelineConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.rivomesh.cdc.AnalyticalReceipts.DataLayout.CURRENT;
import static io.github.rivomesh.cdc.AnalyticalReceipts.DataLayout.NAME_COLLISION;
import static io.github.rivomesh.cdc.AnalyticalReceipts.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED;
import static io.github.rivomesh.cdc.ClickHouseDataLayoutRecovery.State.*;
import static org.junit.jupiter.api.Assertions.*;

class ClickHouseDataLayoutReviewTest {
    private static final String TARGET = "analytics", GENERATION = "generation";
    private static final String ROOT_UUID = "3e7c599b-5028-4305-b195-92d53f55a0c3";
    private static final String DATA_UUID = "3e7c599b-5028-4305-b195-92d53f55a0c4";
    private static final String VIEW_UUID = "3e7c599b-5028-4305-b195-92d53f55a0c5";
    private static final String REPLACEMENT_UUID = "3e7c599b-5028-4305-b195-92d53f55a0c6";
    private static final String RECEIPT_HASH = Codec.sha256("last batch");

    @TempDir Path directory;

    private static ClickHouseLayoutMaintenance layout() {
        var provider = (ClickHouseRecoveryProvider) AnalyticalTargets.require("CLICKHOUSE").provider();
        return new ClickHouseLayoutMaintenance(provider);
    }

    private static io.github.rivomesh.api.AnalyticalMaintenanceProvider.Context context(PipelineConfig config) {
        return AnalyticalReceiptMigration.context(config, TARGET, "CLICKHOUSE");
    }


    @Test void legacyReceiptReviewRemainsScopedToItsTargetProduct() {
        var review = TargetRecoveryCompatibility.receiptReview("review-clickhouse-recovery");
        assertNotNull(review);
        assertNull(TargetRecoveryCompatibility.receiptReview("review-destination-receipt"));
        var config = new PipelineConfig();
        var other = new PipelineConfig.Target();
        other.id = "postgres";
        other.setProductId("POSTGRESQL");
        config.targets.add(other);
        assertEquals("CLICKHOUSE_RECOVERY_TARGET_UNKNOWN", assertThrows(IllegalArgumentException.class,
                () -> review.inspectReceipt(config, "missing", 1)).getMessage());
        assertEquals("CLICKHOUSE_RECOVERY_TARGET_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                () -> review.inspectReceipt(config, other.id, 1)).getMessage());
    }

    @Test void verifiesRegisteredLegacyAndCurrentNamesWithoutChangingTargetOrJournal() throws Exception {
        try (var fixture = new Fixture(directory)) {
            String progress = fixture.progress();
            var review = fixture.review();
            var legacy = review.relations().getFirst();
            assertEquals(VIEW_AND_METADATA_PLAN_REQUIRED, legacy.status());
            assertEquals(fixture.legacyData, legacy.dataName());
            assertEquals(fixture.currentData, legacy.currentDataName());
            assertEquals(DATA_UUID, legacy.dataIdentity());
            assertEquals(VIEW_UUID, legacy.viewIdentity());
            assertEquals(fixture.schemaId, legacy.schemaRecordId());
            assertEquals(fixture.schema.dataDefinitionHash, legacy.dataDefinitionSha256());
            assertEquals(fixture.schema.viewDefinitionHash, legacy.viewDefinitionSha256());
            assertEquals(Codec.sha256(fixture.plannedView()), legacy.plannedViewQuerySha256());
            assertEquals(ROOT_UUID, review.receiptTableIdentity());
            assertEquals(0, review.acknowledged());
            assertEquals("CLICKHOUSE_ATOMIC_DATA_LAYOUT_V1", review.planFormat());
            assertTrue(review.planSha256().matches("[a-f0-9]{64}"));
            assertEquals(review, fixture.review());

            fixture.collision = true;
            assertEquals(NAME_COLLISION, fixture.review().relations().getFirst().status());
            fixture.collision = false;
            fixture.current = true;
            assertEquals(CURRENT, fixture.review().relations().getFirst().status());
            fixture.collision = true;
            assertEquals(NAME_COLLISION, fixture.review().relations().getFirst().status());
            assertEquals(progress, fixture.progress());
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
        }
    }

    @Test void recoveryDistinguishesEveryStoppedCatalogStateAndAnUnfinishedSchemaMutation() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var saved = fixture.intent();
            Path input = directory.resolve("recovery.json");
            Files.writeString(input, Codec.encode(saved));
            var intent = ClickHouseDataLayoutRecovery.readIntent(input);
            assertEquals(ORIGINAL, fixture.recover(intent).state());
            fixture.recoveryRenamed = true;
            assertEquals(BACKING_RENAMED, fixture.recover(intent).state());
            fixture.recoveryShadow = true;
            assertEquals(SHADOW_CREATED, fixture.recover(intent).state());
            fixture.recoveryExchanged = true;
            assertEquals(VIEW_EXCHANGED, fixture.recover(intent).state());
            fixture.pendingMutation = true;
            assertEquals(MUTATION_PENDING, fixture.recover(intent).state());
            fixture.schemaCopies = 2;
            assertEquals(MUTATION_PENDING, fixture.recover(intent).state());
            fixture.pendingMutation = false;
            assertEquals(INCOMPATIBLE, fixture.recover(intent).state());
            fixture.schemaCopies = 1;
            fixture.schemaReplaced = true;
            fixture.pendingMutation = true;
            assertEquals(MUTATION_PENDING, fixture.recover(intent).state());
            fixture.pendingMutation = false;
            assertEquals(SCHEMA_UPDATED, fixture.recover(intent).state());
            fixture.recoveryShadow = false;
            assertEquals(SHADOW_REMOVED, fixture.recover(intent).state());
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
        }
    }

    @Test void sealsOnlyAnExplicitlyApprovedOriginalIntentAndNeverReplacesAnExistingSeal() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var intent = fixture.intent();
            var review = fixture.recover(intent);
            Path seal = directory.resolve("approved-intent.json");
            assertNotEquals(review.planSha256(), review.intentSha256());
            int requestsBeforeApproval = fixture.queries.size();
            var wrongDigest = assertThrows(IllegalArgumentException.class, () ->
                    layout().seal(context(fixture.config), intent, review.planSha256(), seal));
            assertEquals("CLICKHOUSE_DATA_RECOVERY_APPROVAL_MISMATCH", wrongDigest.getMessage());
            assertEquals(requestsBeforeApproval, fixture.queries.size());
            assertFalse(Files.exists(seal));

            var confirmation = layout().seal(context(fixture.config), intent, review.intentSha256(), seal);
            assertEquals(review, confirmation);
            assertEquals(intent, ClickHouseDataLayoutRecovery.readIntent(seal));
            String sealedContent = Files.readString(seal);
            var alreadyExists = assertThrows(java.io.IOException.class, () ->
                    layout().seal(context(fixture.config), intent, review.intentSha256(), seal));
            assertEquals("CLICKHOUSE_DATA_RECOVERY_SEAL_ALREADY_EXISTS", alreadyExists.getMessage());
            assertEquals(sealedContent, Files.readString(seal));

            Path tampered = directory.resolve("tampered-intent.json");
            Files.writeString(tampered, sealedContent.replace("recovery_shadow", "other_shadow"));
            assertThrows(IllegalArgumentException.class, () -> ClickHouseDataLayoutRecovery.readIntent(tampered));
            fixture.recoveryRenamed = true;
            assertEquals(BACKING_RENAMED, fixture.recover(ClickHouseDataLayoutRecovery.readIntent(seal)).state());
            Path tooLate = directory.resolve("too-late.json");
            var changed = assertThrows(IllegalStateException.class, () ->
                    layout().seal(context(fixture.config), intent, review.intentSha256(), tooLate));
            assertEquals("CLICKHOUSE_DATA_RECOVERY_SEAL_REQUIRES_ORIGINAL_STATE", changed.getMessage());
            assertFalse(Files.exists(tooLate));
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
        }
    }

    @Test void maintenanceSurvivesReopeningTheJournalAndRequiresTheSameOriginalCatalogToRelease() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var stale = fixture.journal.claim("stopping-worker", 15000);
            fixture.journal.release(stale);
            var intent = fixture.intent();
            String digest = ClickHouseDataLayoutRecovery.intentDigest(intent);
            Path draft = directory.resolve("draft.json");
            Files.writeString(draft, Codec.encode(intent));
            var missingSeal = assertThrows(IllegalArgumentException.class, () ->
                    maintenance(fixture, draft, digest, true));
            assertEquals("CLICKHOUSE_DATA_RECOVERY_SEAL_REQUIRED", missingSeal.getMessage());

            Path seal = directory.resolve("sealed.json");
            layout().seal(context(fixture.config), intent, digest, seal);
            var otherIntent = Codec.decode(Codec.encode(intent).replace("recovery_shadow", "other_shadow"),
                    ClickHouseDataLayoutRecovery.Intent.class);
            String otherDigest = ClickHouseDataLayoutRecovery.intentDigest(otherIntent);
            Path otherSeal = directory.resolve("other-sealed.json");
            layout().seal(context(fixture.config), otherIntent, otherDigest, otherSeal);

            assertTrue(maintenance(fixture, seal, digest, true).maintenanceReserved());
            fixture.journal.close();
            try (var reopened = new JdbcJournal(fixture.config.existingJournalSettings())) {
                var status = reopened.status();
                assertEquals("MAINTENANCE", status.get("run_state"));
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_" + digest, status.get("errorCode"));
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_ACTIVE",
                        TargetDataMaintenance.activeError(status.get("run_state"), status.get("errorCode")));
                assertEquals("UNCLAIMED", status.get("captureLeaseState"));
                assertThrows(JdbcJournal.PipelinePaused.class, () -> reopened.claim("restarting-worker", 15000));
                assertThrows(JdbcJournal.Fenced.class, () -> reopened.heartbeat(stale, 15000));
                var rejectedResume = assertThrows(IllegalStateException.class, () ->
                        reopened.resumePipeline((long) status.get("errorGeneration")));
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_ACTIVE", rejectedResume.getMessage());
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_ACTIVE",
                        assertThrows(IllegalStateException.class, () -> reopened.resume(TARGET, 0)).getMessage());
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_ACTIVE",
                        assertThrows(IllegalStateException.class, reopened::pausePipeline).getMessage());
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_ACTIVE",
                        assertThrows(IllegalStateException.class, fixture::review).getMessage());
                assertTrue(maintenance(fixture, seal, digest, true).maintenanceReserved());
                assertEquals(status.get("errorGeneration"), reopened.status().get("errorGeneration"));
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_INTENT_MISMATCH",
                        assertThrows(IllegalStateException.class, () -> maintenance(fixture, otherSeal, otherDigest, false)).getMessage());

                fixture.recoveryRenamed = true;
                var recovered = fixture.recover(ClickHouseDataLayoutRecovery.readIntent(seal));
                assertEquals(BACKING_RENAMED, recovered.state());
                assertTrue(recovered.maintenanceReserved());
                assertEquals("CLICKHOUSE_DATA_MAINTENANCE_REQUIRES_ORIGINAL_STATE",
                        assertThrows(IllegalStateException.class, () -> maintenance(fixture, seal, digest, false)).getMessage());
                assertEquals("MAINTENANCE", reopened.status().get("run_state"));

                fixture.recoveryRenamed = false;
                assertFalse(maintenance(fixture, seal, digest, false).maintenanceReserved());
                assertEquals("RUNNING", reopened.status().get("run_state"));
                assertEquals(status.get("epoch"), reopened.status().get("epoch"));
                assertEquals(status.get("errorGeneration"), reopened.status().get("errorGeneration"));
                assertEquals("CHECKPOINT_CHANGED", fixture.recover(intent).reason());
                var lease = reopened.claim("released-worker", 15000);
                reopened.release(lease);
            }
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
        }
    }

    @Test void maintenanceAndAWorkerClaimCannotBothAcquireTheSameJournalCut() throws Exception {
        try (var fixture = new Fixture(directory); var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var intent = fixture.intent();
            String digest = ClickHouseDataLayoutRecovery.intentDigest(intent);
            Path seal = directory.resolve("race-seal.json");
            layout().seal(context(fixture.config), intent, digest, seal);
            var ready = new java.util.concurrent.CyclicBarrier(2);
            var reservation = executor.submit(() -> {
                ready.await();
                try {
                    return maintenance(fixture, seal, digest, true).maintenanceReserved();
                } catch (IllegalStateException busy) {
                    assertEquals("CLICKHOUSE_DATA_LAYOUT_REVIEW_STOP_WORKER_REQUIRED", busy.getMessage());
                    return false;
                }
            });
            var worker = executor.submit(() -> {
                ready.await();
                try {
                    return fixture.journal.claim("racing-worker", 15000);
                } catch (JdbcJournal.PipelinePaused fenced) {
                    return null;
                }
            });
            var lease = worker.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(lease == null, reservation.get(10, java.util.concurrent.TimeUnit.SECONDS));
            if (lease == null) assertFalse(maintenance(fixture, seal, digest, false).maintenanceReserved());
            else fixture.journal.release(lease);
        }
    }

    private static ClickHouseDataLayoutRecovery.Report maintenance(Fixture fixture, Path seal, String digest, boolean reserve)
            throws Exception {
        return layout().updateMaintenance(context(fixture.config), seal, digest, reserve);
    }

    @Test void quiescenceRequiresTheReservedCutAndRejectsTrafficOrBackgroundWork() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var intent = fixture.intent();
            String digest = ClickHouseDataLayoutRecovery.intentDigest(intent);
            Path seal = directory.resolve("quiescence-seal.json");
            layout().seal(context(fixture.config), intent, digest, seal);
            assertEquals("CLICKHOUSE_DATA_QUIESCENCE_MAINTENANCE_REQUIRED",
                    assertThrows(IllegalStateException.class, () -> fixture.quiescence(seal)).getMessage());
            maintenance(fixture, seal, digest, true);

            var observed = fixture.quiescence(seal);
            assertEquals(ClickHouseQuiescenceEvidence.Status.OBSERVED_CLEAR, observed.status());
            assertEquals(ORIGINAL, observed.recovery().state());
            assertTrue(observed.recovery().maintenanceReserved());
            fixture.quiescencePublisherOpen = true;
            assertEquals(ClickHouseQuiescenceEvidence.Status.PUBLISHER_LOGIN_OPEN, fixture.quiescence(seal).status());
            fixture.quiescencePublisherOpen = false;
            fixture.quiescenceHttpConnections = 2;
            var waitingBody = fixture.quiescence(seal);
            assertEquals(0, waitingBody.last().publisherQueries());
            assertEquals(ClickHouseQuiescenceEvidence.Status.CLIENT_ACTIVITY_PRESENT, waitingBody.status());
            fixture.quiescenceHttpConnections = 1;
            fixture.quiescenceTcpConnections = 1;
            assertEquals(ClickHouseQuiescenceEvidence.Status.CLIENT_ACTIVITY_PRESENT, fixture.quiescence(seal).status());
            fixture.quiescenceTcpConnections = 0;
            fixture.quiescencePendingAsync = 1;
            assertEquals(ClickHouseQuiescenceEvidence.Status.BACKGROUND_WORK_PRESENT, fixture.quiescence(seal).status());
            fixture.quiescencePendingAsync = 0;
            fixture.quiescenceUnsupportedListener = true;
            assertEquals("CLICKHOUSE_DATA_QUIESCENCE_LISTENER_UNSUPPORTED",
                    assertThrows(IllegalStateException.class, () -> fixture.quiescence(seal)).getMessage());
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
            assertFalse(maintenance(fixture, seal, digest, false).maintenanceReserved());
        }
    }

    @Test void draftsEveryRecoveryDigestFromTheOriginalCatalogBeforeSealing() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.useDraftCatalog();
            var intent = layout().draft(context(fixture.config));
            var relation = intent.review().relations().getFirst();
            assertEquals(intent, layout().draft(context(fixture.config)));
            assertEquals(Codec.sha256(fixture.draftData.replace(fixture.legacyData, fixture.currentData)),
                    intent.renamedDataDefinitionSha256());
            String oldView = ClickHouseMaterializer.q(relation.viewName());
            String shadow = ClickHouseMaterializer.q(intent.shadowViewName());
            String publishedReplacement = fixture.draftView.replace(fixture.legacyData, fixture.currentData);
            assertEquals(Codec.sha256(publishedReplacement), intent.publishedReplacementDefinitionSha256());
            assertEquals(Codec.sha256(publishedReplacement.replace(oldView, shadow)), intent.stagedViewDefinitionSha256());
            assertEquals(Codec.sha256(fixture.draftView.replace(oldView, shadow)), intent.retainedViewDefinitionSha256());
            var registered = Codec.decode(Codec.encode(fixture.schema), ClickHouseMaterializer.SchemaRecord.class);
            registered.dataName = relation.currentDataName();
            registered.dataDefinitionHash = intent.renamedDataDefinitionSha256();
            registered.viewDefinitionHash = intent.publishedReplacementDefinitionSha256();
            registered.viewUuid = intent.replacementViewUuid();
            assertEquals(Codec.sha256(Codec.encode(registered)), intent.replacementSchemaSha256());
            Path sealed = directory.resolve("draft-derived-seal.json");
            var report = layout().seal(context(fixture.config), intent,
                    ClickHouseDataLayoutRecovery.intentDigest(intent), sealed);
            assertEquals(ORIGINAL, report.state());
            assertEquals(intent, ClickHouseDataLayoutRecovery.readIntent(sealed));

            fixture.draftUuidCollision = true;
            assertEquals("CLICKHOUSE_DATA_RECOVERY_DRAFT_SHADOW_COLLISION", assertThrows(IllegalStateException.class,
                    () -> layout().draft(context(fixture.config))).getMessage());
            fixture.draftUuidCollision = false;
            fixture.draftShowUuid = true;
            assertEquals("CLICKHOUSE_DATA_RECOVERY_DRAFT_PROFILE_UNSUPPORTED", assertThrows(IllegalStateException.class,
                    () -> layout().draft(context(fixture.config))).getMessage());
            assertTrue(fixture.queries.stream().allMatch(query -> query.startsWith("SELECT ")));
        }
    }

    @Test void recoveryRejectsUnstableReadsMismatchedObjectsAndAChangedCheckpoint() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var intent = fixture.intent();
            fixture.recoveryRenamed = true;
            fixture.wrongBackingDefinition = true;
            assertEquals(INCOMPATIBLE, fixture.recover(intent).state());
            fixture.wrongBackingDefinition = false;
            fixture.recoveryShadow = true;
            fixture.recoveryExchanged = true;
            fixture.schemaReplaced = true;
            fixture.mutationReads.set(0);
            fixture.mutationChangesDuringScan = true;
            assertEquals("CATALOG_CHANGED_DURING_REVIEW", fixture.recover(intent).reason());
            fixture.mutationChangesDuringScan = false;
            var lease = fixture.journal.claim("any-restart-invalidates-the-review", 15000);
            fixture.journal.release(lease);
            assertEquals("CHECKPOINT_CHANGED", fixture.recover(intent).reason());
        }
    }

    @Test void planBindsMetadataCollisionIdentityAndTheDurableCut() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var initial = fixture.review();
            fixture.newSchemaVersion = true;
            var newMetadata = fixture.review();
            assertEquals(initial.checkpointSha256(), newMetadata.checkpointSha256());
            assertNotEquals(initial.relations().getFirst().schemaRecordSha256(),
                    newMetadata.relations().getFirst().schemaRecordSha256());
            assertNotEquals(initial.planSha256(), newMetadata.planSha256());
            fixture.newSchemaVersion = false;

            fixture.collision = true;
            var occupied = fixture.review();
            assertEquals(fixture.currentData, occupied.relations().getFirst().collision().name());
            fixture.collisionIdentity = "recreated";
            var replaced = fixture.review();
            assertEquals(occupied.checkpointSha256(), replaced.checkpointSha256());
            assertEquals(NAME_COLLISION, replaced.relations().getFirst().status());
            assertNotEquals(occupied.planSha256(), replaced.planSha256());
            fixture.collision = false;

            var lease = fixture.journal.claim("next-epoch", 15000);
            fixture.journal.release(lease);
            var later = fixture.review();
            assertEquals(initial.relations(), later.relations());
            assertNotEquals(initial.checkpointSha256(), later.checkpointSha256());
            assertNotEquals(initial.planSha256(), later.planSha256());
        }
    }

    @Test void refusesUnprovedReceiptsDamagedViewsAndUnboundedInventories() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var active = fixture.journal.claim("temporary", 15000);
            try {
                assertCode("CLICKHOUSE_DATA_LAYOUT_REVIEW_STOP_WORKER_REQUIRED", fixture);
                assertTrue(fixture.queries.isEmpty());
            } finally {
                fixture.journal.release(active);
            }
            fixture.receiptMissing = true;
            assertCode("CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED", fixture);
            fixture.receiptMissing = false;
            fixture.outdatedView = true;
            assertCode("CLICKHOUSE_TABLE_DEFINITION_CHANGED", fixture);
            fixture.outdatedView = false;
            fixture.inventoryCount = 25;
            assertCode("CLICKHOUSE_DATA_LAYOUT_REVIEW_LIMIT", fixture);
            fixture.inventoryCount = 0;
            assertCode("CLICKHOUSE_SCHEMA_MISSING_REBUILD_REQUIRED", fixture);
            fixture.inventoryCount = 1;
            fixture.replaceRootDuringReview = true;
            assertCode("CLICKHOUSE_RESOURCE_ID_CHANGED", fixture);
            fixture.replaceRootDuringReview = false;
            fixture.rootReplaced = false;
            assertEquals(VIEW_AND_METADATA_PLAN_REQUIRED, fixture.review().relations().getFirst().status());
        }
    }

    private static void assertCode(String code, Fixture fixture) {
        assertEquals(code, assertThrows(IllegalStateException.class, fixture::review).getMessage());
    }

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final PipelineConfig config;
        private final JdbcJournal journal;
        private final ClickHouseMaterializer.SchemaRecord schema = new ClickHouseMaterializer.SchemaRecord();
        private final String binding, root, schemaId, legacyData, currentData;
        private final List<String> queries = new CopyOnWriteArrayList<>();
        private volatile boolean collision, current, receiptMissing, outdatedView, newSchemaVersion;
        private volatile boolean replaceRootDuringReview, rootReplaced;
        private volatile String collisionIdentity = "other";
        private volatile int inventoryCount = 1;
        private volatile boolean recoveryRenamed, recoveryShadow, recoveryExchanged, schemaReplaced, pendingMutation;
        private volatile boolean wrongBackingDefinition, mutationChangesDuringScan;
        private volatile int schemaCopies = 1;
        private final AtomicInteger mutationReads = new AtomicInteger();
        private volatile boolean quiescencePublisherOpen, quiescenceUnsupportedListener;
        private volatile int quiescenceHttpConnections = 1, quiescenceTcpConnections, quiescencePendingAsync;
        private volatile boolean draftUuidCollision, draftShowUuid;
        private volatile String draftData, draftView;

        Fixture(Path directory) throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
            config = PipelineConfig.parse("""
                    formatVersion: 1
                    pipelineId: layout-review
                    nodeId: fixture
                    databases: [sales]
                    source: {type: MYSQL, username: fixture, serverId: 978011}
                    journal: {mode: LOCAL, path: state}
                    targets:
                      - id: analytics
                        product: CLICKHOUSE
                        url: http://127.0.0.1:%d
                        username: fixture
                        password: fixture-only
                        metadataSchema: warehouse_meta
                        mappings: {sales: warehouse}
                    """.formatted(server.getAddress().getPort()), directory);
            binding = "rivomesh:" + Codec.sha256(config.pipelineId + ":" + TARGET + ":" + GENERATION);
            root = "rm_ch_" + Codec.sha256(config.pipelineId + ":" + TARGET);
            schema.schema = ClickHouseMaterializerAcceptance.table("items", false);
            schema.namespace = "warehouse";
            schema.channel = MessageSink.channel(schema.namespace, schema.schema, "items");
            schemaId = Codec.sha256(schema.channel);
            currentData = "rm_data_" + Codec.sha256(binding + ":" + schema.schema.id);
            legacyData = AnalyticalReceiptTable.legacyDataName(currentData);
            schema.dataUuid = DATA_UUID;
            schema.viewUuid = VIEW_UUID;
            schema.dataDefinitionHash = Codec.sha256("original data definition");
            schema.viewDefinitionHash = Codec.sha256("original view definition");

            config.prepareLocalDirectory();
            journal = new JdbcJournal(config.journalSettings());
            journal.initialize(config.fingerprint(), GENERATION, config.subscribers());
            var lease = journal.claim("seed", 15000);
            var receipt = new JdbcPublicationStore(journal, TARGET, lease);
            try {
                receipt.activate(lease.epoch);
                receipt.identity(lease.epoch, "CLICKHOUSE_TABLE_V1:" + ROOT_UUID);
                String id = Base64.getUrlEncoder().withoutPadding().encodeToString("receipt-0".getBytes(StandardCharsets.UTF_8));
                receipt.progress(lease.epoch, null, "CLICKHOUSE_RECEIPT_V1:" + id + ":" + RECEIPT_HASH);
            } finally {
                journal.release(lease);
            }

            server.createContext("/", exchange -> {
                try {
                    String query = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    queries.add(query);
                    if (query.startsWith("SELECT getServerPort(") && !quiescenceUnsupportedListener) {
                        exchange.getResponseHeaders().set("X-ClickHouse-Exception-Code", "701");
                        exchange.sendResponseHeaders(404, -1);
                        return;
                    }
                    byte[] response = response(query).getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                } finally {
                    exchange.close();
                }
            });
            server.start();
        }

        private String response(String query) {
            if (query.startsWith("SELECT version(),toUInt8(getSetting('show_table_uuid_in_table_create_query_if_not_nil'))"))
                return rows(2, List.of(List.of("25.8.33.6", draftShowUuid ? 1 : 0)));
            if (query.startsWith("SELECT name FROM system.tables WHERE uuid=toUUID("))
                return rows(1, draftUuidCollision ? List.of(List.of("existing-object")) : List.of());
            String formatterCall = "SELECT formatQuerySingleLine('";
            if (draftView != null && query.startsWith(formatterCall)) {
                String definition = query.substring(formatterCall.length(), query.length() - "') FORMAT JSONCompact".length());
                return rows(1, List.of(List.of(definition.replace("\\'", "'"))));
            }
            if (query.startsWith("SELECT currentUser(), version()"))
                return rows(5, List.of(List.of("observer-probe", "25.8.33.6", ROOT_UUID, 0, 1)));
            if (query.startsWith("SELECT getServerPort(")) return rows(1, List.of(List.of(8443)));
            if (query.startsWith("SELECT count() FROM system.row_policies")) return rows(1, List.of(List.of(0)));
            if (query.startsWith("SELECT toString(serverUUID()), toString(id), storage"))
                return rows(7, List.of(List.of(ROOT_UUID, VIEW_UUID, "local_directory",
                        quiescencePublisherOpen ? List.of("::/0") : List.of(), List.of(), List.of(), List.of())));
            if (query.startsWith("SELECT count() FROM system.processes") || query.startsWith("SELECT count() FROM system.mutations"))
                return rows(1, List.of(List.of(0)));
            if (query.startsWith("SELECT metric,value FROM system.metrics"))
                return rows(2, List.of(List.of("HTTPConnection", quiescenceHttpConnections), List.of("TCPConnection", quiescenceTcpConnections),
                        List.of("MySQLConnection", 0), List.of("PostgreSQLConnection", 0), List.of("InterserverConnection", 0),
                        List.of("PendingAsyncInsert", quiescencePendingAsync), List.of("PartMutation", 0)));
            if (query.startsWith("SELECT engine FROM system.databases")) return rows(1, List.of(List.of("Atomic")));
            if (query.startsWith("SELECT engine,toString(uuid),comment,create_table_query FROM system.tables")) {
                if (query.contains("name='" + root + "'")) return rows(4, List.of(List.of("MergeTree", rootReplaced ? "replaced-root" : ROOT_UUID,
                        binding + ":" + config.fingerprint(), "ORDER BY (kind, id) fsync_after_insert = 1 "
                                + "fsync_part_directory = 1 min_rows_to_fsync_after_merge = 1")));
                if (query.contains("name='items'")) return rows(4, List.of(List.of("View",
                        recoveryExchanged ? REPLACEMENT_UUID : schema.viewUuid, draftView == null ? "" : "fixture-draft-owner",
                        recoveryExchanged ? "replacement published definition" : outdatedView ? "changed view definition"
                                : draftView == null ? "original view definition" : draftView)));
                if (recoveryShadow && query.contains("name='recovery_shadow'")) return rows(4, List.of(List.of("View",
                        recoveryExchanged ? schema.viewUuid : REPLACEMENT_UUID, "",
                        recoveryExchanged ? "retained original definition" : "replacement shadow definition")));
                if (recoveryRenamed) {
                    if (query.contains("name='" + currentData + "'")) return rows(4, List.of(List.of("ReplacingMergeTree",
                            DATA_UUID, "", wrongBackingDefinition ? "unrecognized data definition" : "renamed data definition")));
                    return rows(4, List.of());
                }
                String chosen = current ? currentData : legacyData;
                String alternate = current ? legacyData : currentData;
                if (query.contains("name='" + chosen + "'")) return rows(4, List.of(List.of("ReplacingMergeTree",
                        schema.dataUuid, "", draftData == null ? "original data definition" : draftData)));
                if (collision && query.contains("name='" + alternate + "'")) return rows(4,
                        List.of(List.of("Memory", collisionIdentity, "", "collision")));
                return rows(4, List.of());
            }
            if (query.startsWith("SELECT name,type FROM system.columns"))
                return rows(2, List.of(List.of("kind", "String"), List.of("id", "String"),
                        List.of("hash", "FixedString(64)"), List.of("payload", "String")));
            if (query.startsWith("SELECT id FROM ") && query.contains("WHERE kind='SCHEMA'")) {
                if (replaceRootDuringReview) rootReplaced = true;
                return rows(1, Collections.nCopies(inventoryCount, List.of(schemaId)));
            }
            if (query.startsWith("SELECT formatQuerySingleLine('") && query.contains(plannedView()))
                return rows(1, List.of(List.of(plannedView())));
            if (query.startsWith("SELECT mutation_id FROM system.mutations"))
                return pendingMutation || mutationChangesDuringScan && mutationReads.getAndIncrement() > 0
                        ? rows(1, List.of(List.of("mutation_1.txt"))) : rows(1, List.of());
            if (query.startsWith("SELECT hash,payload FROM ") && query.contains("id='" + schemaId + "'")) {
                String old = Codec.encode(schema);
                String replacement = replacementPayload();
                var original = List.of(Codec.sha256(old), old);
                var replaced = List.of(Codec.sha256(replacement), replacement);
                return rows(2, schemaCopies == 2 ? List.of(original, replaced)
                        : schemaReplaced ? List.of(replaced) : List.of(original));
            }
            if (query.startsWith("SELECT uniqExact(hash),any(hash),uniqExact(payload),any(payload) FROM ")) {
                if (query.contains("kind='RECEIPT'")) return rows(4, List.of(receiptMissing
                        ? List.of(0, "", 0, "") : List.of(1, RECEIPT_HASH, 1, "confirmed batch")));
                if (query.contains("kind='SCHEMA' AND id='" + schemaId + "'")) {
                    schema.dataName = current ? currentData : legacyData;
                    schema.schema.version = newSchemaVersion ? 2 : 1;
                    String payload = Codec.encode(schema);
                    return rows(4, List.of(List.of(1, Codec.sha256(payload), 1, payload)));
                }
            }
            throw new IllegalArgumentException("Unexpected SQL in ClickHouse data review fixture");
        }

        private static String rows(int columns, List<?> rows) {
            return Codec.encode(Map.of("meta", Collections.nCopies(columns, Map.of()), "data", rows, "rows", rows.size()));
        }

        private String plannedView() {
            return "SELECT `id`,`value` FROM `warehouse_meta`.`" + currentData + "` FINAL WHERE `_rivomesh_deleted`=0";
        }

        void useDraftCatalog() {
            draftData = "CREATE TABLE `warehouse_meta`.`" + legacyData + "` (`id` Int64) ENGINE = ReplacingMergeTree ORDER BY `id`";
            String types = schema.schema.columns.stream().map(column -> ClickHouseMaterializer.q(column.name) + " "
                    + ClickHouseRowBinary.type(column)).collect(java.util.stream.Collectors.joining(","));
            draftView = "CREATE VIEW `warehouse`.`items` (" + types + ") SQL SECURITY INVOKER COMMENT 'fixture-draft-owner' AS "
                    + plannedView().replace(currentData, legacyData);
            schema.dataDefinitionHash = Codec.sha256(draftData);
            schema.viewDefinitionHash = Codec.sha256(draftView);
        }

        private String replacementPayload() {
            var replacement = Codec.decode(Codec.encode(schema), ClickHouseMaterializer.SchemaRecord.class);
            replacement.dataName = currentData;
            replacement.viewUuid = REPLACEMENT_UUID;
            replacement.dataDefinitionHash = Codec.sha256("renamed data definition");
            replacement.viewDefinitionHash = Codec.sha256("replacement published definition");
            return Codec.encode(replacement);
        }

        ClickHouseDataLayoutRecovery.Intent intent() throws Exception {
            var baseline = review();
            return new ClickHouseDataLayoutRecovery.Intent(ClickHouseDataLayoutRecovery.FORMAT, baseline,
                    "recovery_shadow", REPLACEMENT_UUID, Codec.sha256("renamed data definition"),
                    Codec.sha256("replacement shadow definition"), Codec.sha256("replacement published definition"),
                    Codec.sha256("retained original definition"), Codec.sha256(replacementPayload()));
        }

        ClickHouseDataLayoutRecovery.Report recover(ClickHouseDataLayoutRecovery.Intent intent) throws Exception {
            return layout().review(context(config), intent);
        }

        ClickHouseQuiescenceEvidence.Report quiescence(Path sealed) throws Exception {
            return layout().observeQuiescence(context(config), sealed,
                    "observer-probe", "fixture-only");
        }

        AnalyticalReceipts.DataReview review() throws Exception {
            String command = "review-clickhouse-data-layout";
            var maintainer = TargetRecoveryCompatibility.maintenanceCommand(command);
            return (AnalyticalReceipts.DataReview) maintainer.execute(config,
                    new String[]{command, "fixture.yml", TARGET, "--confirm-offline"});
        }

        String progress() throws Exception {
            return new JdbcPublicationStore(journal, TARGET, null).progress();
        }

        @Override public void close() throws Exception {
            server.stop(0);
            journal.close();
        }
    }
}
