package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/** Read-only observation of a stopped task with dedicated Dameng receipt and ownership schemas. */
public final class DmTargetLayoutReview {
    private static final String PREFIX = "DM_TARGET_REVIEW";
    private static final int MAX_SCOPE_ROWS = 1000;
    private static final int MAX_PLAN_BYTES = 8192;
    private static final List<String> RECEIPTS = List.of("job", "table", "skip", "repair", "compensation");
    static final List<String> RECEIPT_NAMES = RECEIPTS.stream()
            .flatMap(suffix -> Stream.of("rm3_sink_" + suffix, "rm_sink_" + suffix)).toList();

    private DmTargetLayoutReview() {}

    public record Review(String version, String layout, String generation, long acknowledged, int snapshots,
                         int ownershipRows, String ddlAutoCommit, String proofSha256) {}
    public record Scope(String version, String pipelineId, String targetId, String metadataSchema,
                        String businessSchema, String configurationSha256) {}
    public record ObjectIds(long snapshotReceipt, long ownership, long jobReceipt) {}
    public record OriginalCut(String generation, long acknowledged, String ddlAutoCommit, String receiptSha256,
                              String journalSha256) {}
    public record Plan(int version, Scope scope, ObjectIds objects, OriginalCut cut) {}
    public record RenameObservation(String stage, int renamedObjects, Review review) {}
    record Layout(ObjectIds objects, boolean snapshotCurrent, boolean ownershipCurrent, boolean jobCurrent) {}
    record BusinessObject(String table, long id) { }
    record NativeHead(long epoch, String transactionId, String transactionHash) { }
    private record ExactEvidence(BusinessObject business, String sourceReceipt, String baseline, String projectedReceipt) { }
    record Reviewed(Review review, Scope scope, Layout layout, OriginalCut cut, BusinessObject business, NativeHead head) { }
    record NativeObject(String name, long id, String type) {}
    private record Receipt(String pipeline, String target, String fingerprint, String generation,
                           long epoch, long sequence, String transaction, String transactionHash) {}

    public static Review review(PipelineConfig config, String targetId) throws Exception {
        return inspect(config, targetId, null).review();
    }

    public static Plan plan(PipelineConfig config, String targetId) throws Exception {
        var reviewed = inspect(config, targetId, null);
        if (!"LEGACY".equals(reviewed.review().layout())) throw refused("PLAN_REQUIRES_LEGACY_LAYOUT");
        return new Plan(1, reviewed.scope(), reviewed.layout().objects(), reviewed.cut());
    }

    /** Observes the original cut after a prefix of snapshot, ownership and job receipt renames. */
    public static RenameObservation observe(PipelineConfig config, String targetId, Plan plan) throws Exception {
        requirePlan(plan);
        var reviewed = inspect(config, targetId, plan);
        return classify(plan, reviewed.scope(), reviewed.layout(), reviewed.review(), reviewed.cut());
    }

    private static Reviewed inspect(PipelineConfig config, String targetId, Plan plan) throws Exception {
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                TargetProduct.DM, PREFIX + "_PROFILE_UNSUPPORTED");
        try (var journals = new TargetMigrationJournals()) {
            var cut = journals.lockCuts(Map.of(member.key(), member), PREFIX).get(member.key());
            var settings = config.targetSettings(member.target, null);
            try (var db = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
                 var deadline = new RepairConnectionGuard(db, 20000)) {
                var reviewed = inspectTarget(member, cut, plan, db, deadline, null, null);
                journals.verify();
                return reviewed;
            }
        }
    }

    static Reviewed inspectTarget(TargetMigrationJournals.Member member, TargetMigrationJournals.Cut cut,
            Plan plan, Connection db, RepairConnectionGuard deadline, TargetMigrationJournals.LockedCut exact,
            DmTargetLayoutCertificate.Sealed parked) throws Exception {
        var destination = member.target;
        var namespaces = destination.routing().namespaces();
        if (namespaces.size() != 1 || namespaces.contains(destination.metadataSchema))
            throw refused("SCOPE_UNSUPPORTED");
        String business = namespaces.iterator().next();
        var settings = member.config.targetSettings(destination, null);
        try {
            var profile = DmProfile.check(db);
            db.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            db.setAutoCommit(false);
            String version = profile.get("version");
            String autoCommit = ddlAutoCommit(db);
            var scope = new Scope(version, settings.pipelineId, settings.id,
                    destination.metadataSchema, business, settings.fingerprint);
            if (plan != null && !plan.scope().equals(scope)) throw refused("PLAN_SCOPE_MISMATCH");
            var control = catalog(db, destination.metadataSchema, RECEIPT_NAMES);
            var ownership = catalog(db, business, List.of(TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE));
            var job = object(control, "rm3_sink_job", "rm_sink_job");
            var table = object(control, "rm3_sink_table", "rm_sink_table");
            var owner = object(ownership, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
            var layout = new Layout(new ObjectIds(table.id(), owner.id(), job.id()),
                    "rm_sink_table".equals(table.name()), TargetOwnership.CURRENT_TABLE.equals(owner.name()),
                    "rm_sink_job".equals(job.name()));
            boolean mixed = layout.snapshotCurrent() != layout.jobCurrent() || layout.ownershipCurrent() != layout.jobCurrent();
            if (plan == null && mixed)
                throw refused("MIXED_LAYOUT");
            if (plan != null && !plan.objects().equals(layout.objects())) throw refused("PLAN_OBJECT_MISMATCH");
            if (control.size() != 2) throw refused("AUXILIARY_STATE_UNSUPPORTED");
            checkDependencies(db, destination.metadataSchema, job);
            checkDependencies(db, destination.metadataSchema, table);
            checkDependencies(db, business, owner);
            var receipt = receipt(db, destination.metadataSchema, job);
            if (!settings.pipelineId.equals(receipt.pipeline()) || !settings.id.equals(receipt.target()))
                throw refused("SHARED_SCOPE");
            String generation = (String) cut.task().get("generation");
            long proofEpoch = parked != null && receipt.epoch() == parked.parkedEpoch()
                    ? parked.originalHead().epoch() : receipt.epoch();
            if (cut.subscriber() == null || !settings.fingerprint.equals(receipt.fingerprint())
                    || !generation.equals(receipt.generation()) || cut.subscriber().acknowledged != receipt.sequence()
                    || proofEpoch < 1 || proofEpoch > (long) cut.task().get("epoch")
                    || receipt.sequence() < 1 || !hash(receipt.transactionHash()) || receipt.transaction() == null)
                throw refused("CHECKPOINT_MISMATCH");
            var snapshots = rows(db, "SELECT pipeline_id,subscription_id,table_id,schema_version,schema_hash,"
                    + "snapshot_id,snapshot_state,next_part,row_count,last_part_hash FROM " + qualified(destination.metadataSchema, table)
                    + " ORDER BY table_id", 10);
            for (var row : snapshots) {
                if (!settings.pipelineId.equals(row.get(0)) || !settings.id.equals(row.get(1))) throw refused("SHARED_SCOPE");
                if (!hash(row.get(2)) || !hash(row.get(4)) || row.get(5) == null || !"COMPLETE".equals(row.get(6)))
                    throw refused("SNAPSHOT_UNVERIFIED");
            }
            var owners = rows(db, "SELECT table_name,pipeline_id,subscription_id,generation FROM "
                    + qualified(business, owner) + " ORDER BY table_name", 4);
            for (var row : owners)
                if (!settings.pipelineId.equals(row.get(1)) || !settings.id.equals(row.get(2)) || !generation.equals(row.get(3)))
                    throw refused("SHARED_SCOPE");
            if (snapshots.isEmpty() || owners.size() != snapshots.size()) throw refused("OWNERSHIP_UNVERIFIED");
            var proofReceipt = new Receipt(receipt.pipeline(), receipt.target(), receipt.fingerprint(), receipt.generation(),
                    proofEpoch, receipt.sequence(), receipt.transaction(), receipt.transactionHash());
            var proof = Codec.sha256(Codec.encode(List.of(proofReceipt, snapshots, owners,
                    destination.metadataSchema, business, job.id(), table.id(), owner.id())));
            var evidence = exact == null ? null : requireExactJournal(exact, member, db, receipt, snapshots, owners);
            deadline.verify();
            db.rollback();
            var review = new Review(version, mixed ? "MIXED" : layout.jobCurrent() ? "CURRENT" : "LEGACY",
                    generation, receipt.sequence(), snapshots.size(), owners.size(), autoCommit, proof);
            var originalJob = new TreeMap<>(cut.task());
            if (exact != null) {
                // The held journal lock has already ruled out a live lease. Preserve all durable cut fields.
                originalJob.put("owner", null);
                originalJob.put("lease", 0L);
            }
            var journalProof = Codec.sha256(Codec.encode(evidence == null ? List.of(originalJob, cut.subscriber())
                    : List.of(originalJob, cut.subscriber(), evidence)));
            return new Reviewed(review, scope, layout,
                    new OriginalCut(generation, receipt.sequence(), autoCommit, proof, journalProof),
                    evidence == null ? null : evidence.business(),
                    new NativeHead(receipt.epoch(), receipt.transaction(), receipt.transactionHash()));
        } catch (SQLException error) {
            throw refused("DATABASE_OBSERVATION_FAILED");
        }
    }

    private static ExactEvidence requireExactJournal(TargetMigrationJournals.LockedCut exact,
            TargetMigrationJournals.Member member, Connection targetConnection, Receipt receipt, List<List<String>> snapshots, List<List<String>> owners) throws Exception {
        JdbcJournal journal = exact.journal();
        Connection connection = exact.connection();
        var cut = exact.cut();
        var schemas = journal.currentSchemas(connection);
        if (schemas.size() != 1 || snapshots.size() != 1) throw refused("EXACT_TABLE_SCOPE_REQUIRED");
        var model = schemas.getFirst();
        var routing = member.target.routing();
        var destination = routing.resolve(model);
        var target = snapshots.getFirst();
        var original = journal.snapshot(connection, "source", model.id, false);
        if (destination == null || !destination.table().equals(owners.getFirst().getFirst())
                || original == null || !"COMPLETE".equals(original.state)
                || original.baseline == null || !model.id.equals(target.get(2))
                || !Integer.toString(model.version).equals(target.get(3))
                || !Codec.sha256(Codec.encode(model)).equals(target.get(4))
                || !original.snapshotId.equals(target.get(5))
                || !Integer.toString(original.nextPart).equals(target.get(7))
                || !Long.toString(original.rows).equals(target.get(8))) throw refused("EXACT_SNAPSHOT_MISMATCH");
        var nativeObject = catalog(targetConnection, destination.namespace(), List.of(destination.table())).get(destination.table());
        if (nativeObject == null || nativeObject.id() < 1 || !"TABLE".equals(nativeObject.type()))
            throw refused("EXACT_BUSINESS_OBJECT_MISSING");
        JdbcSink.verifyDmLayoutBusinessShape(targetConnection, member.config.targetSettings(member.target, receipt.generation()), model);
        var business = new BusinessObject(destination.table(), nativeObject.id());
        try (var query = connection.prepareStatement("SELECT snapshot_id FROM " + journal.table("snapshot_ack")
                + " WHERE pipeline_id=? AND subscription_id=? AND snapshot_scope='source' AND table_id=?")) {
            query.setString(1, receipt.pipeline()); query.setString(2, receipt.target()); query.setString(3, model.id);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !original.snapshotId.equals(rows.getString(1)) || rows.next())
                    throw refused("EXACT_SNAPSHOT_ACK_MISMATCH");
            }
        }
        String captured = (String)cut.task().get("captured");
        if (captured == null) throw refused("EXACT_SOURCE_CUT_REQUIRED");
        var position = Codec.decode(captured, io.github.rivomesh.api.SourcePosition.class);
        if (!member.config.source.clusterId.equals(position.getSourceId())
                || !position.getSourceType().equals(original.baseline.getSourceType())
                || !position.getSourceId().equals(original.baseline.getSourceId())) throw refused("EXACT_SOURCE_CUT_MISMATCH");
        String sql = "SELECT r.payload_hash,n.raw_hash,n.payload_hash, CASE WHEN n.payload_bytes<=2097152 THEN n.payload END FROM "
                + journal.table("receipt") + " r LEFT JOIN " + journal.table("normalized")
                + " n ON n.pipeline_id=r.pipeline_id AND n.stream_seq=r.stream_seq"
                + " WHERE r.pipeline_id=? AND r.stream_seq=? AND r.transaction_id=?";
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, receipt.pipeline()); query.setLong(2, receipt.sequence()); query.setString(3, receipt.transaction());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !hash(rows.getString(1))) throw refused("EXACT_SOURCE_RECEIPT_MISMATCH");
                String raw = rows.getString(1);
                String baseline = Codec.sha256(Codec.encode(original.baseline));
                String normalizedRaw = rows.getString(2);
                if (normalizedRaw == null) return new ExactEvidence(business, raw, baseline, null);
                String json = rows.getString(4);
                if (!raw.equals(normalizedRaw) || json == null || !Codec.sha256(json).equals(rows.getString(3)))
                    throw refused("EXACT_SOURCE_RECEIPT_MISMATCH");
                var normalized = Codec.decode(json, SourceTransaction.class);
                var projected = TransactionProjection.project(normalized, change -> model.id.equals(change.tableId) ? model : null,
                        table -> true);
                if (!receipt.transaction().equals(normalized.id) || !receipt.transactionHash().equals(Codec.sha256(Codec.encode(projected))))
                    throw refused("EXACT_PROJECTED_RECEIPT_MISMATCH");
                return new ExactEvidence(business, raw, baseline, receipt.transactionHash());
            }
        }
    }

    static RenameObservation classify(Plan plan, Scope scope, Layout layout, Review review, OriginalCut cut) {
        requirePlan(plan);
        if (!plan.scope().equals(scope)) throw refused("PLAN_SCOPE_MISMATCH");
        if (!plan.objects().equals(layout.objects())) throw refused("PLAN_OBJECT_MISMATCH");
        if (!plan.cut().equals(cut)) throw refused("PLAN_CUT_MISMATCH");
        if (layout.jobCurrent() && !layout.ownershipCurrent() || layout.ownershipCurrent() && !layout.snapshotCurrent())
            throw refused("PLAN_RENAME_ORDER_MISMATCH");
        int count = layout.jobCurrent() ? 3 : layout.ownershipCurrent() ? 2 : layout.snapshotCurrent() ? 1 : 0;
        String stage = switch (count) {
            case 0 -> "ORIGINAL_LAYOUT";
            case 1 -> "SNAPSHOT_RECEIPT_RENAMED";
            case 2 -> "OWNERSHIP_RENAMED";
            default -> "CURRENT_LAYOUT";
        };
        return new RenameObservation(stage, count, review);
    }

    static void requirePlan(Plan plan) {
        if (plan == null || plan.version() != 1 || plan.scope() == null || plan.objects() == null || plan.cut() == null
                || !hash(plan.scope().configurationSha256()) || !hash(plan.cut().receiptSha256())
                || !hash(plan.cut().journalSha256())
                || plan.cut().generation() == null || plan.cut().acknowledged() < 1
                || !("0".equals(plan.cut().ddlAutoCommit()) || "1".equals(plan.cut().ddlAutoCommit()))
                || plan.objects().snapshotReceipt() < 1 || plan.objects().ownership() < 1 || plan.objects().jobReceipt() < 1) {
            throw refused("PLAN_INVALID");
        }
    }

    static String ddlAutoCommit(Connection db) throws SQLException {
        try (var query = db.prepareStatement("SELECT PARA_VALUE FROM V$DM_INI WHERE PARA_NAME='DDL_AUTO_COMMIT'")) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("DDL_MODE_UNAVAILABLE");
                String value = rows.getString(1);
                if (!"0".equals(value) && !"1".equals(value)) throw refused("DDL_MODE_UNAVAILABLE");
                return value;
            }
        }
    }

    static Map<String, NativeObject> catalog(Connection db, String schema, List<String> names) throws SQLException {
        String markers = String.join(",", Collections.nCopies(names.size(), "?"));
        var objects = new TreeMap<String, NativeObject>();
        try (var query = db.prepareStatement("SELECT OBJECT_NAME,OBJECT_ID,OBJECT_TYPE FROM DBA_OBJECTS "
                + "WHERE OWNER=? AND OBJECT_NAME IN (" + markers + ")")) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            for (int i = 0; i < names.size(); i++) query.setString(i + 2, names.get(i));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (objects.putIfAbsent(name, new NativeObject(name, rows.getLong(2), rows.getString(3))) != null)
                        throw refused("OBJECT_INVALID");
                }
            }
        }
        return objects;
    }

    private static NativeObject object(Map<String, NativeObject> catalog, String oldName, String newName) {
        var old = catalog.get(oldName);
        var current = catalog.get(newName);
        if (old != null && current != null) throw refused("NAME_COLLISION");
        var object = old == null ? current : old;
        if (object == null) throw refused("LAYOUT_NOT_FOUND");
        if (!"TABLE".equals(object.type()) || object.id() <= 0) throw refused("OBJECT_INVALID");
        return object;
    }

    private static void checkDependencies(Connection db, String schema, NativeObject object) throws SQLException {
        for (String sql : List.of(
                "SELECT 1 FROM DBA_DEPENDENCIES WHERE REFERENCED_OWNER=? AND REFERENCED_NAME=?",
                "SELECT 1 FROM DBA_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?",
                "SELECT 1 FROM DBA_SYNONYMS WHERE TABLE_OWNER=? AND TABLE_NAME=?",
                "SELECT 1 FROM DBA_CONSTRAINTS child JOIN DBA_CONSTRAINTS parent "
                        + "ON child.R_OWNER=parent.OWNER AND child.R_CONSTRAINT_NAME=parent.CONSTRAINT_NAME "
                        + "WHERE parent.OWNER=? AND parent.TABLE_NAME=? AND child.CONSTRAINT_TYPE='R'")) {
            try (var query = db.prepareStatement(sql)) {
                query.setQueryTimeout(5);
                query.setMaxRows(1);
                query.setString(1, schema);
                query.setString(2, object.name());
                try (var rows = query.executeQuery()) {
                    if (rows.next()) throw refused("DEPENDENT_OBJECT");
                }
            }
        }
    }

    private static Receipt receipt(Connection db, String schema, NativeObject object) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            query.setMaxRows(2);
            try (var rows = query.executeQuery("SELECT pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq,"
                    + "transaction_id,transaction_hash FROM " + qualified(schema, object))) {
                if (!rows.next()) throw refused("CHECKPOINT_MISMATCH");
                var receipt = new Receipt(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4),
                        rows.getLong(5), rows.getLong(6), rows.getString(7), rows.getString(8));
                if (rows.next()) throw refused("SHARED_SCOPE");
                return receipt;
            }
        }
    }

    private static List<List<String>> rows(Connection db, String sql, int columns) throws SQLException {
        var values = new ArrayList<List<String>>();
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            query.setMaxRows(MAX_SCOPE_ROWS + 1);
            try (var rows = query.executeQuery(sql)) {
                while (rows.next()) {
                    if (values.size() == MAX_SCOPE_ROWS) throw refused("SCOPE_LIMIT");
                    var row = new ArrayList<String>(columns);
                    for (int i = 1; i <= columns; i++) row.add(rows.getString(i));
                    values.add(row);
                }
            }
        }
        return values;
    }

    private static String qualified(String schema, NativeObject object) {
        return Sql.pg(schema) + "." + Sql.pg(object.name());
    }

    private static boolean hash(String value) {
        return value != null && value.matches("[a-f0-9]{64}");
    }

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException(PREFIX + "_" + reason);
    }

    public static void main(String[] args) {
        try {
            Object result;
            if (args.length == 2) {
                result = review(PipelineConfig.load(Path.of(args[0])), args[1]);
            } else if (args.length == 3 && "plan".equals(args[0])) {
                result = plan(PipelineConfig.load(Path.of(args[1])), args[2]);
            } else if (args.length == 4 && "observe".equals(args[0])) {
                result = observe(PipelineConfig.load(Path.of(args[1])), args[2], readPlan(Path.of(args[3])));
            } else {
                throw refused("EXPECTED_TASK_YAML_AND_TARGET");
            }
            System.out.println(Codec.encode(result));
            return;
        } catch (Exception refused) {
            String code = refused.getMessage();
            if (code == null || !code.matches(PREFIX + "_[A-Z_]+")) code = PREFIX + "_INPUT_OR_JOURNAL_UNAVAILABLE";
            System.out.println(Codec.encode(Map.of("status", "REFUSED", "code", code)));
        }
        System.exit(1);
    }

    static Plan readPlan(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw refused("PLAN_INVALID");
        try (var input = Files.newInputStream(file)) {
            var content = input.readNBytes(MAX_PLAN_BYTES + 1);
            if (content.length > MAX_PLAN_BYTES) throw refused("PLAN_INVALID");
            try {
                Plan plan = Codec.JSON.readerFor(Plan.class)
                        .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                        .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                        .readValue(content);
                requirePlan(plan);
                return plan;
            } catch (IOException invalid) {
                throw refused("PLAN_INVALID");
            }
        }
    }
}
