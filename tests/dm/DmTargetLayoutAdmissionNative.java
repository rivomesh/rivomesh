package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.DmTargetLayoutReviewNative.*;

public final class DmTargetLayoutAdmissionNative {
    private static final String RECEIPT_LAYOUT = "DM_TARGET_LAYOUT_REVIEW_REQUIRED";
    private static final String PEER = "DM_LAYOUT_PEER";
    private static final String HIDDEN = "DM_LAYOUT_HIDDEN";
    private static final String LOOKUP = "DM_ADMISSION_LOOKUP";
    private static final String OWNED_CONTROL = "DM_ADMISSION_CONTROL";
    private static final String OWNED_BUSINESS = "DM_ADMISSION_BUSINESS";

    private DmTargetLayoutAdmissionNative() {}

    public static void main(String[] args) throws Exception {
        require(args.length == 1, "Expected isolated fixture state directory");
        String url = System.getenv("DM_LAYOUT_URL");
        require(url != null && url.matches("jdbc:dm://127\\.0\\.0\\.1:[0-9]{1,5}"), "Disposable loopback DB required");
        Path state = Path.of(args[0]);
        var task = config(state.resolve("first").toString());
        var settings = task.targetSettings(task.targets.getFirst(), GENERATION);
        String snapshot = initializeLegacy(task);
        var peer = config(state.resolve("peer").toString());
        peer.pipelineId = "dm-target-layout-native-peer";
        peer.targets.getFirst().mappings.put("origin", PEER);
        initializeLegacy(peer);
        execute(settings, "INSERT INTO " + BUSINESS + ".\"_rivomesh_owner_v3\" "
                + "VALUES ('unrelated_table','unrelated_pipeline','unrelated_sink','unrelated_generation')");
        assertWritableLegacy(task, 1);
        assertWritableLegacy(peer, 1);

        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm3_sink_table\" RENAME TO \"rm_sink_table\"");
        refusesBeforeDdl(task);
        requireTables(settings, CONTROL, "rm3_sink_table", "rm_sink_table");
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner_v3\" RENAME TO \"_rivomesh_owner\"");
        execute(settings, "ALTER TABLE " + RECEIPT + " RENAME TO \"rm_sink_job\"");
        refusesBeforeDdl(task);
        requireTables(settings, CONTROL, "rm3_sink_job", "rm_sink_job");
        requireTables(settings, CONTROL, "rm3_sink_table", "rm_sink_table");
        requireTables(settings, BUSINESS, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_job\" RENAME TO \"rm3_sink_job\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_table\" RENAME TO \"rm3_sink_table\"");
        refusesBeforeDdl(task);
        requireTables(settings, BUSINESS, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner\" RENAME TO \"_rivomesh_owner_v3\"");
        resume(task, snapshot);
        assertWritableLegacy(task, 2);
        assertWritableLegacy(peer, 1);

        execute(settings, "CREATE SCHEMA " + HIDDEN);
        execute(settings, "CREATE VIEW " + HIDDEN + ".\"rm_sink_job\" AS SELECT 1 AS ID");
        var empty = config(state.resolve("no-journal").toString());
        empty.targets.getFirst().metadataSchema = HIDDEN;
        refusesBeforeDdl(empty);
        try (var db = connect(settings)) {
            require(!DmProfile.tableExists(db, HIDDEN, "rm3_sink_job") && !DmProfile.tableExists(db, HIDDEN, "rm3_sink_table"),
                    "Refusal initialized metadata beside an occupied reserved name");
        }
        verifyOrdinaryCatalogBoundaries(settings, state);
        System.out.println(Codec.encode(Map.of("status", "PASS", "sharedManagementReceipts", List.of(2, 1),
                "freshLegacyBootstrap", true, "refusedBeforeDdl", List.of("mixed receipts", "current layout",
                        "current ownership only", "reserved current name occupied by a view"),
                "restoredRetainedSnapshotAndSourcePosition", true, "ordinaryOwnedSchemasWithoutCatalogGrant", true,
                "filteredForeignScopeRemainedUnverified", true, "visibleDelegatedCurrentNameRefused", true,
                "delegatedExistingLegacyReceipt", 2)));
    }

    private static void verifyOrdinaryCatalogBoundaries(JdbcSink.Settings settings, Path state) throws Exception {
        String secret = System.getenv("DM_LAYOUT_PASSWORD");
        require(secret != null && secret.matches("RmT9@[a-f0-9]{16}"), "Disposable account password required");
        execute(settings, "CREATE USER " + LOOKUP + " IDENTIFIED BY \"" + secret + "\"");
        execute(settings, "GRANT CREATE SESSION TO " + LOOKUP);
        try (var db = JdbcConnections.open(settings.driver, settings.url, LOOKUP, secret);
             var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT COUNT(*) FROM ALL_OBJECTS WHERE OWNER='" + HIDDEN
                     + "' AND OBJECT_NAME='rm_sink_job'")) {
            require(rows.next() && rows.getInt(1) == 0, "The restricted catalog should hide the fixture view");
            // The delegated user's filtered query is inconclusive. Legacy runtime behavior is preserved.
            DmTargetLayoutAdmission.requireWriterLayout(db, HIDDEN, List.of());
        }
        execute(settings, "GRANT SELECT ON " + HIDDEN + ".\"rm_sink_job\" TO " + LOOKUP);
        try (var db = JdbcConnections.open(settings.driver, settings.url, LOOKUP, secret)) {
            expectRefusal(RECEIPT_LAYOUT, () -> DmTargetLayoutAdmission.requireWriterLayout(db, HIDDEN, List.of()));
        }
        // VTI is for the existing DM profile's system parameters and instance checks.
        execute(settings, "GRANT VTI TO " + LOOKUP);
        execute(settings, "GRANT SELECT, UPDATE ON " + RECEIPT + " TO " + LOOKUP);
        execute(settings, "GRANT SELECT ON " + CONTROL + ".\"rm3_sink_table\" TO " + LOOKUP);
        execute(settings, "GRANT SELECT ON " + BUSINESS + ".\"_rivomesh_owner_v3\" TO " + LOOKUP);
        var delegated = config(state.resolve("first").toString());
        delegated.targets.getFirst().username = LOOKUP;
        try (var existing = JdbcSink.existing(delegated.targetSettings(delegated.targets.getFirst(), GENERATION))) {
            require(existing.checkpoint().sequence == 2, "Delegated actor must read the foreign legacy receipt");
        }
        execute(settings, "GRANT CREATE TABLE TO " + LOOKUP);
        execute(settings, "CREATE SCHEMA " + OWNED_CONTROL + " AUTHORIZATION " + LOOKUP);
        execute(settings, "CREATE SCHEMA " + OWNED_BUSINESS + " AUTHORIZATION " + LOOKUP);
        var owned = config(state.resolve("owned").toString());
        owned.pipelineId = "dm-layout-admission-owner";
        var target = owned.targets.getFirst();
        target.username = LOOKUP;
        target.metadataSchema = OWNED_CONTROL;
        target.mappings.put("origin", OWNED_BUSINESS);
        initializeLegacy(owned);
        assertWritableLegacy(owned, 1);
        execute(owned.targetSettings(target, GENERATION), "CREATE TABLE " + OWNED_CONTROL + ".\"rm_sink_job\" (ID INT)");
        refusesBeforeDdl(owned);
    }

    private static void assertWritableLegacy(PipelineConfig config, long expected) throws Exception {
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, GENERATION);
        try (var writable = new JdbcSink(settings); var existing = JdbcSink.existing(settings)) {
            require(writable.checkpoint().sequence == expected && existing.checkpoint().sequence == expected,
                    "Worker and administrative open must retain existing receipt");
        }
    }

    private static void refusesBeforeDdl(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, GENERATION);
        try (var db = connect(settings)) {
            expectRefusal(RECEIPT_LAYOUT, () -> JdbcSink.checkReceiptLayout(db, target.product, target.metadataSchema, target.routing()));
        }
        expectRefusal(RECEIPT_LAYOUT, () -> {
            try (var ignored = new JdbcSink(settings)) { }
        });
        expectRefusal(RECEIPT_LAYOUT, () -> {
            try (var ignored = JdbcSink.existing(settings)) { }
        });
    }

    private static void requireTables(JdbcSink.Settings settings, String namespace, String absent, String present)
            throws SQLException {
        try (Connection db = connect(settings)) {
            require(!DmProfile.tableExists(db, namespace, absent) && DmProfile.tableExists(db, namespace, present),
                    "Layout refusal changed native objects");
        }
    }

    private static void expectRefusal(String expected, Action action) throws Exception {
        try {
            action.run();
        } catch (IllegalStateException rejected) {
            require(expected.equals(rejected.getMessage()), "Unexpected layout refusal " + rejected.getMessage());
            return;
        }
        throw new AssertionError("Expected layout refusal");
    }

    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }
}
