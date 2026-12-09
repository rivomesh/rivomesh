package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.util.List;
import java.util.Map;

/** Isolated schema-scoped OceanBase metadata family contract against the native SQL catalog. */
public final class OceanBaseTargetLayoutNative {
    private static final String VARIANT = variant();
    private static final String WRITER = "layout_writer" + VARIANT;
    private static final String CURRENT_META = "layout_current_meta" + VARIANT;
    private static final String CURRENT_DATA = "layout_current_data" + VARIANT;
    private static final String LEGACY_META = "layout_legacy_meta" + VARIANT;
    private static final String LEGACY_DATA = "layout_legacy_data" + VARIANT;
    private static final String SHARED_META = "layout_shared_meta" + VARIANT;
    private static final String SINK_META = "layout_sink_meta" + VARIANT;
    private static final String SINK_DATA = "layout_sink_data" + VARIANT;
    private static final String LOSS = "OCEANBASE_TARGET_LAYOUT_RECEIPT_LOST";
    private static final String MIXED = "OCEANBASE_TARGET_LAYOUT_MIXED";
    private static final String INVALID = "OCEANBASE_TARGET_LAYOUT_OBJECT_INVALID";
    private static final String SHAPE = "OCEANBASE_TARGET_LAYOUT_OBJECT_SHAPE_INVALID";
    private static final String REBUILD = "OCEANBASE_TARGET_LAYOUT_REBUILD_REQUIRED";
    private static final String STORAGE = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin";
    private static final String OLD_JOB_STORAGE = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci";
    private static final String JOB = " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
            + "fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,"
            + "transaction_id VARCHAR(512),transaction_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id))";
    private static final String SNAPSHOT = " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
            + "table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),"
            + "snapshot_state VARCHAR(16),next_part INTEGER NOT NULL,row_count BIGINT NOT NULL,last_part_hash VARCHAR(64),"
            + "PRIMARY KEY(pipeline_id,subscription_id,table_id))";
    private static final String OWNER = " (table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,"
            + "subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL)";

    private OceanBaseTargetLayoutNative() { }

    public static void main(String[] args) throws Exception {
        String url = System.getenv("OB_LAYOUT_URL");
        String password = System.getenv("OB_LAYOUT_PASSWORD");
        if (url == null || !url.matches("jdbc:mysql://127\\.0\\.0\\.1:[0-9]{1,5}/\\?useSSL=false&connectTimeout=3000&socketTimeout=(15000|45000)")
                || password == null || !password.matches("RmT9@[a-f0-9]{20}"))
            throw new IllegalArgumentException("Private fixture required");
        boolean withSink = args.length == 1 && "--with-sink".equals(args[0]);
        try (var administrator = JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, "root@test", password)) {
            var profile = OceanBaseProfile.check(administrator);
            phase("tenant-profile");
            execute(administrator, "CREATE USER '" + WRITER + "'@'%' IDENTIFIED BY '" + password + "'");
            for (String db : List.of(CURRENT_META, CURRENT_DATA, LEGACY_META, LEGACY_DATA, SHARED_META, SINK_META, SINK_DATA)) {
                execute(administrator, "CREATE DATABASE " + db);
                execute(administrator, "GRANT ALL ON " + db + ".* TO '" + WRITER + "'@'%'");
            }
            try (var writer = JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, WRITER + "@test", password)) {
                OceanBaseProfile.check(writer);
                var current = OceanBaseTargetLayout.Layout.CURRENT;
                var legacy = OceanBaseTargetLayout.Layout.LEGACY;
                require(choose(writer, CURRENT_META, CURRENT_DATA, "modern", false) == current, "Empty is current");
                rejects(LOSS, () -> choose(writer, CURRENT_META, CURRENT_DATA, "modern", true));
                execute(writer, "CREATE TABLE " + CURRENT_META + ".rm_sink_job" + JOB + STORAGE);
                require(choose(writer, CURRENT_META, CURRENT_DATA, "modern", false) == current, "Partial current bootstrap resumes");
                rejects(LOSS, () -> choose(writer, CURRENT_META, CURRENT_DATA, "modern", true));
                execute(writer, "CREATE TABLE " + CURRENT_META + ".rm_sink_table" + SNAPSHOT + STORAGE);
                seed(writer, CURRENT_META, CURRENT_DATA, current, "modern");
                require(choose(writer, CURRENT_META, CURRENT_DATA, "modern", true) == current, "Complete current opens");
                execute(writer, "CREATE TABLE " + LEGACY_META + ".rm3_sink_job" + JOB + OLD_JOB_STORAGE);
                execute(writer, "CREATE TABLE " + LEGACY_META + ".rm3_sink_table" + SNAPSHOT + STORAGE);
                seed(writer, LEGACY_META, LEGACY_DATA, legacy, "previous");
                require(choose(writer, LEGACY_META, LEGACY_DATA, "previous", true) == legacy, "Existing legacy opens");
                phase("both-native-layouts-seeded");
                if (withSink) {
                    verifySink(url, password);
                } else {
                    require(choose(writer, SHARED_META, LEGACY_DATA, null, false) == legacy, "Catalog-only preview sees legacy ownership");
                    rejects(REBUILD, () -> choose(writer, SHARED_META, LEGACY_DATA, "new_shared", false));
                    rejects(REBUILD, () -> choose(writer, LEGACY_META, LEGACY_DATA, "new_shared", false));
                    rejects(LOSS, () -> choose(writer, SHARED_META, LEGACY_DATA, "previous", false));
                    rejects(MIXED, () -> choose(writer, LEGACY_META, CURRENT_DATA, "modern", false));
                    rejects(MIXED, () -> OceanBaseTargetLayout.requireOwnership(writer, LEGACY_DATA, current));
                    execute(writer, "CREATE VIEW " + LEGACY_META + ".rm_sink_job AS SELECT 1 AS collision");
                    rejects(INVALID, () -> choose(writer, LEGACY_META, LEGACY_DATA, "previous", true));
                    execute(writer, "DROP VIEW " + LEGACY_META + ".rm_sink_job");
                    execute(writer, "CREATE TABLE " + LEGACY_META + ".rm_sink_job" + JOB + STORAGE);
                    rejects(MIXED, () -> choose(writer, LEGACY_META, LEGACY_DATA, "previous", false));
                    execute(writer, "DROP TABLE " + LEGACY_META + ".rm_sink_job");
                    execute(writer, "RENAME TABLE " + LEGACY_META + ".rm3_sink_table TO " + LEGACY_META + ".fixture_snapshot");
                    rejects(LOSS, () -> choose(writer, LEGACY_META, LEGACY_DATA, "previous", false));
                    execute(writer, "RENAME TABLE " + LEGACY_META + ".fixture_snapshot TO " + LEGACY_META + ".rm3_sink_table");
                    execute(writer, "CREATE TABLE " + SHARED_META + ".rm3_sink_job(id BIGINT PRIMARY KEY)" + STORAGE);
                    rejects(SHAPE, () -> choose(writer, SHARED_META, LEGACY_DATA, "new_shared", false));
                    execute(writer, "DROP TABLE " + SHARED_META + ".rm3_sink_job");
                }
                require(sequence(writer, LEGACY_META + ".rm3_sink_job") == 1, "Legacy receipt is intact");
                require(sequence(writer, CURRENT_META + ".rm_sink_job") == 1, "Current receipt is intact");
            }
            try (var reopened = JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, WRITER + "@test", password)) {
                OceanBaseProfile.check(reopened);
                require(choose(reopened, LEGACY_META, LEGACY_DATA, "previous", true) == OceanBaseTargetLayout.Layout.LEGACY,
                        "Repeat exact legacy classification after reconnect");
                require(choose(reopened, CURRENT_META, CURRENT_DATA, "modern", true) == OceanBaseTargetLayout.Layout.CURRENT,
                        "Repeat exact current classification after reconnect");
            }
            phase("selector-refusals-and-reopen-complete");
            System.out.println(Codec.encode(Map.of("status", "PASS", "profile", profile, "newDefault", "CURRENT",
                    "retainedLegacySequence", 1, "retainedCurrentSequence", 1, "reader", "DATABASE_SCOPED_WRITER", "nativeJdbcSinkVerified", withSink,
                    "nativeReplayAndAdvance", withSink,
                    "guards", withSink ? List.of("open-only empty", "mixed", "same-task orphaned owner", "unrelated legacy task or subscription")
                            : List.of("open-only empty", "mixed", "wrong shape", "reserved view", "missing live receipt",
                                    "same-task orphaned owner", "unrelated legacy task"))));
        }
    }


    private static void verifySink(String url, String password) throws Exception {
        var current = settings(url, password, "native_sink", SINK_META, SINK_DATA);
        var table = new TableSchema();
        table.database = "source";
        table.name = "orders";
        table.id = TableSchema.identity(table.database, "", table.name);
        table.primaryKey.add("id");
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        table.columns.add(id);
        table.version = 1;
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.schemaVersion = table.version;
        snapshot.snapshotId = "10000000-0000-0000-0000-000000000001";
        snapshot.state = "COMPLETE";
        var first = transaction(table, 1);
        var next = transaction(table, 2);
        phase("before-current-initialize");
        try (var sink = new JdbcSink(current)) {
            require(sink.checkpoint().sequence == 0 && sink.checkpoint().epoch == 0, "Fresh current receipt starts at zero");
        }
        phase("current-initialized-at-zero");
        try (var sink = JdbcSink.existing(current)) {
            require(sink.checkpoint().sequence == 0 && sink.checkpoint().epoch == 0, "Fresh current receipt restored at epoch zero");
            phase("current-restored-at-zero");
            sink.activate(1);
            phase("before-current-ownership-table-prepare");
            sink.prepare(1, table);
            phase("current-ownership-prepared");
            sink.beginSnapshot(1, table, snapshot);
            sink.finishSnapshot(1, table, snapshot);
            sink.apply(1, 1, first);
            requireReceipt(sink.checkpoint(), 1, 1, first);
            phase("current-first-transaction-applied");
        }
        try (var sink = JdbcSink.existing(current)) {
            requireReceipt(sink.checkpoint(), 1, 1, first);
            requireReceipt(sink.activate(2), 2, 1, first);
            sink.prepare(2, table);
            sink.apply(2, 1, first);
            requireReceipt(sink.checkpoint(), 2, 1, first);
            sink.apply(2, 2, next);
            sink.apply(2, 2, next);
            requireReceipt(sink.checkpoint(), 2, 2, next);
        }
        try (var sink = JdbcSink.existing(current)) {
            requireReceipt(sink.checkpoint(), 2, 2, next);
        }
        phase("current-replay-and-next-sequence-complete");
        var crossing = settings(url, password, "previous", LEGACY_META, CURRENT_DATA);
        rejects(MIXED, () -> { try (var ignored = new JdbcSink(crossing)) { } });
        var legacy = settings(url, password, "previous", LEGACY_META, LEGACY_DATA);
        try (var sink = JdbcSink.existing(legacy)) {
            requireOriginalReceipt(sink.checkpoint());
        }
        phase("legacy-reopened-at-one");
        try (var sink = new JdbcSink(legacy)) {
            requireOriginalReceipt(sink.checkpoint());
        }
        var unrelated = settings(url, password, "unrelated", LEGACY_META, LEGACY_DATA);
        rejects(REBUILD, () -> { try (var ignored = new JdbcSink(unrelated)) { } });
        var caseVariant = settings(url, password, "Previous", LEGACY_META, LEGACY_DATA);
        rejects(REBUILD, () -> { try (var ignored = new JdbcSink(caseVariant)) { } });
        var unrelatedSubscription = settings(url, password, "previous", LEGACY_META, LEGACY_DATA);
        unrelatedSubscription.id = "another";
        rejects(REBUILD, () -> { try (var ignored = new JdbcSink(unrelatedSubscription)) { } });
        try (var actor = JdbcConnections.open("com.mysql.cj.jdbc.Driver", url, WRITER + "@test", password)) {
            OceanBaseProfile.check(actor);
            phase("legacy-normal-construction-at-one");
            var orphan = settings(url, password, "previous", SHARED_META, LEGACY_DATA);
            rejects(LOSS, () -> JdbcSink.checkReceiptLayout(actor, orphan));
            rejects(REBUILD, () -> JdbcSink.checkReceiptLayout(actor, unrelated));
            rejects(REBUILD, () -> JdbcSink.checkReceiptLayout(actor, caseVariant));
            rejects(REBUILD, () -> JdbcSink.checkReceiptLayout(actor, unrelatedSubscription));
            var emptyLegacy = settings(url, password, "unrelated", SHARED_META, LEGACY_DATA);
            rejects(REBUILD, () -> JdbcSink.checkReceiptLayout(actor, emptyLegacy));
            require(!OceanBaseProfile.tableExists(actor, SHARED_META, "rm3_sink_job"), "No unrelated legacy receipt was created");
            phase("unrelated-legacy-task-and-subscription-refused");
            verifyPreview(actor, current, table, OceanBaseTargetLayout.Layout.CURRENT);
            verifyPreview(actor, legacy, table, OceanBaseTargetLayout.Layout.LEGACY);
            phase("both-native-permission-previews-complete");
            try (var query = actor.createStatement();
                 var rows = query.executeQuery("SELECT id FROM " + SINK_DATA + ".orders ORDER BY id")) {
                require(rows.next() && rows.getLong(1) == 1 && rows.next() && rows.getLong(1) == 2 && !rows.next(),
                        "Replay must not duplicate either native business row");
            }
            require(OceanBaseProfile.tableExists(actor, SINK_META, "rm_sink_job")
                    && OceanBaseProfile.tableExists(actor, SINK_META, "rm_sink_table")
                    && OceanBaseProfile.tableExists(actor, SINK_DATA, "_rivomesh_owner")
                    && !OceanBaseProfile.tableExists(actor, SINK_META, "rm3_sink_job")
                    && !OceanBaseProfile.tableExists(actor, SINK_DATA, "_rivomesh_owner_v3")
                    && !OceanBaseProfile.tableExists(actor, LEGACY_META, "rm_sink_job"), "No duplicate family was created");
        }
    }

    private static SourceTransaction transaction(TableSchema table, int ordinal) {
        String source = "20000000-0000-0000-0000-000000000002";
        var transaction = new SourceTransaction();
        transaction.id = source + ":" + ordinal;
        transaction.streamGeneration = "generation";
        transaction.position = new SourcePosition(1, "MYSQL", "ob-layout-fixture-source", Map.of(
                "gtidSet", source + (ordinal == 1 ? ":1" : ":1-" + ordinal), "file", "bin.000001",
                "offset", Integer.toString(100 + ordinal), "serverUuid", source));
        var change = new Change();
        change.eventId = transaction.id + ":0";
        change.tableId = table.id;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(Integer.toString(ordinal)));
        transaction.changes.add(change);
        return transaction;
    }

    private static void requireReceipt(SinkAdapter.Checkpoint checkpoint, long epoch, long sequence, SourceTransaction tx) {
        require(checkpoint.epoch == epoch && checkpoint.sequence == sequence && tx.id.equals(checkpoint.transactionId)
                && Codec.sha256(Codec.encode(tx)).equals(checkpoint.transactionHash), "The native receipt must match the exact transaction");
    }

    private static void requireOriginalReceipt(SinkAdapter.Checkpoint checkpoint) {
        require(checkpoint.sequence == 1 && checkpoint.epoch == 1 && "transaction".equals(checkpoint.transactionId)
                && "b".repeat(64).equals(checkpoint.transactionHash), "Legacy Worker must preserve the original receipt");
    }

    private static void verifyPreview(Connection actor, JdbcSink.Settings settings, TableSchema model,
                                      OceanBaseTargetLayout.Layout expected) throws Exception {
        JdbcSink.checkReceiptLayout(actor, settings);
        var target = new io.github.rivomesh.PipelineConfig.Target();
        target.id = settings.id;
        target.setProductId(settings.productId());
        target.metadataSchema = settings.metadataSchema;
        target.mappings.putAll(settings.databases);
        var review = new FlowPermissionReview();
        var relation = target.routing().resolve(model);
        var request = new io.github.rivomesh.api.JdbcWritePermissions.Destination(target.id, target.metadataSchema,
                io.github.rivomesh.api.TaskScope.Mode.valueOf(target.effectiveSyncMode().name()), List.of(
                        new io.github.rivomesh.api.JdbcWritePermissions.Relation(relation.namespace(), relation.table(),
                                model.columns.stream().map(column -> column.name).toList(), model.keyless())), target.routing().namespaces());
        new OceanBaseWritePermissions().inspect(actor, request, review.productReview());
        var found = new java.util.HashSet<String>();
        boolean legacyReported = false;
        for (Object entry : (List<?>) review.view().get("checks")) {
            if (entry instanceof FlowPermissionReview.Check check) {
                if ("RECEIPT_DML".equals(check.action())) found.add(check.object());
                legacyReported |= "OCEANBASE_TARGET_LAYOUT_LEGACY".equals(check.evidence());
            }
        }
        require(found.equals(java.util.Set.of(settings.metadataSchema + "." + expected.receipt("job"),
                settings.metadataSchema + "." + expected.receipt("table"), settings.databases.get("source") + "." + expected.ownership())),
                "Permission preview must use the writer's physical naming family");
        require(legacyReported == (expected == OceanBaseTargetLayout.Layout.LEGACY), "Legacy layout fact must match actual scope");
    }

    private static JdbcSink.Settings settings(String url, String password, String pipeline, String meta, String data) {
        var settings = new JdbcSink.Settings();
        settings.setWireProduct("OCEANBASE");
        settings.driver = "com.mysql.cj.jdbc.Driver";
        settings.url = url;
        settings.username = WRITER + "@test";
        settings.password = password;
        settings.pipelineId = pipeline;
        settings.id = "ob";
        settings.generation = "generation";
        settings.fingerprint = "a".repeat(64);
        settings.metadataSchema = meta;
        settings.databases = Map.of("source", data);
        return settings;
    }

    private static void seed(Connection db, String meta, String data, OceanBaseTargetLayout.Layout layout, String pipeline)
            throws Exception {
        execute(db, "CREATE TABLE " + data + "." + layout.ownership() + OWNER + STORAGE);
        execute(db, "INSERT INTO " + data + "." + layout.ownership() + " VALUES('orders','" + pipeline + "','ob','generation')");
        execute(db, "INSERT INTO " + meta + "." + layout.receipt("job") + " VALUES('" + pipeline + "','ob',REPEAT('a',64),"
                + "'generation',1,1,'transaction',REPEAT('b',64))");
    }

    private static OceanBaseTargetLayout.Layout choose(Connection db, String management, String business,
                                                        String pipeline, boolean existingOnly) throws Exception {
        return OceanBaseTargetLayout.select(db, management, List.of(business), pipeline, "ob", existingOnly);
    }

    private static long sequence(Connection db, String receipt) throws Exception {
        try (var statement=db.createStatement(); var rows=statement.executeQuery("SELECT stream_seq FROM " + receipt)) {
            require(rows.next(), "Receipt exists");
            long sequence = rows.getLong(1);
            require(!rows.next(), "One receipt");
            return sequence;
        }
    }

    private static void rejects(String expected, Checked action) throws Exception {
        try {
            action.run();
        } catch (IllegalStateException failure) {
            require(expected.equals(failure.getMessage()), "Expected " + expected + ", got " + failure.getMessage());
            return;
        }
        throw new AssertionError("Expected refusal " + expected);
    }

    private static void execute(Connection db, String sql) throws Exception {
        try (var statement=db.createStatement()) { statement.execute(sql); }
    }

    private static String variant() {
        String value = System.getenv("OB_LAYOUT_VARIANT");
        if (value == null) return "";
        if (!value.matches("_[a-f0-9]{6}")) throw new IllegalArgumentException("Unexpected private fixture variant");
        return value;
    }

    private static void phase(String name) { System.err.println("OCEANBASE_FIXTURE_PHASE " + name); }

    private static void require(boolean ok, String message) { if (!ok) throw new AssertionError(message); }
    @FunctionalInterface private interface Checked { void run() throws Exception; }
}
