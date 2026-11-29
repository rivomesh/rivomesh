package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.github.rivomesh.cdc.PostgresHashRekey.refused;

/** Explicit standalone operation. Ordinary route cutovers cannot change a hash key. */
public final class PostgresHashRekeyMaintenance {
    private static final int MAX_PLAN = 24 * 1024;
    private static final String DRIVER = "org.postgresql.Driver";

    record Checkpoint(String table, String generation, String snapshot, long sequence, long epoch, String captureSha256) {}
    record Plan(int version, PostgresRekeyAdmission.Identity target, String operation, String previousOperation,
                String maintenanceSha256, String originalFingerprint, String candidateFingerprint,
                Checkpoint checkpoint, PostgresHashRekey.Physical original) {}
    private record Cut(PostgresRouteCutover.Move move, PipelineConfig.Target target, String fingerprint, String original,
                       String candidate, Checkpoint checkpoint, Journal.SnapshotState snapshot,
                       PostgresHashRekey.Physical physical) {}

    private PostgresHashRekeyMaintenance() {}

    public record ManagementPlan(String document, String sha256, String operation, int rows, long sequence) {}
    public record Approval(String document, String sha256, boolean confirmOfflineExclusiveDatabase) {
        public void validate() {
            if (!confirmOfflineExclusiveDatabase || document == null || document.getBytes(StandardCharsets.UTF_8).length > MAX_PLAN
                    || sha256 == null || !sha256.matches("[a-f0-9]{64}") || !Codec.sha256(document).equals(sha256)) throw refused("APPROVAL_CHANGED");
        }
    }

    public static Map<String, Object> review(PipelineConfig before, PipelineConfig after, String maintenanceUrl,
                                             String operation, String previousOperation, Path file) throws Exception {
        var approved = reviewForManagement(before, after, maintenanceUrl, operation, previousOperation);
        PostgresCrossDatabaseRoutePlan.writeNew(file, approved.document().getBytes(StandardCharsets.UTF_8));
        return Map.of("code", "POSTGRES_REKEY_REVIEWED", "operation", operation, "sha256", approved.sha256(),
                "rows", approved.rows(), "sequence", approved.sequence());
    }

    public static ManagementPlan reviewForManagement(PipelineConfig before, PipelineConfig after, String maintenanceUrl,
                                                       String operation, String previousOperation) throws Exception {
        var storage = storage(before, after);
        try (var guard = open(storage, maintenanceUrl); var connection = open(storage, storage.url);
             var journal = JdbcJournal.openForPostgresReview(storage, connection)) {
            var identity = PostgresRekeyAdmission.inspect(connection);
            PostgresRekeyAdmission.review(guard, identity, operation, previousOperation);
            begin(connection);
            var cut = cut(connection, journal, before, after);
            if (!cut.fingerprint().equals(cut.original())) throw refused("ORIGINAL_CUT_CHANGED");
            var review = new Plan(1, identity, operation, previousOperation,
                    Codec.sha256(maintenanceUrl), cut.original(), cut.candidate(), cut.checkpoint(), cut.physical());
            connection.rollback();
            String encoded = Codec.encode(review);
            return new ManagementPlan(encoded, Codec.sha256(encoded), operation, cut.physical().rows().count(), cut.checkpoint().sequence());
        }
    }

    public static Map<String, Object> apply(PipelineConfig before, PipelineConfig after, String maintenanceUrl, Path file,
                                           String approval, boolean abort) throws Exception {
        Plan plan = read(file, approval);
        return applyPlan(before, after, maintenanceUrl, plan, approval, abort, recovering -> {}, pristine -> {});
    }

    public static ManagementPlan validateManaged(PipelineConfig before, PipelineConfig after, String maintenanceUrl,
                                                  String operation, Approval approval) throws Exception {
        approval.validate();
        var plan = readDocument(approval.document(),approval.sha256());
        if (!operation.equals(plan.operation())) throw refused("APPROVAL_CHANGED");
        storage(before, after);
        requireScope(before,after,maintenanceUrl,plan);
        return new ManagementPlan(approval.document(), approval.sha256(), plan.operation(), plan.original().rows().count(),
                plan.checkpoint().sequence());
    }

    public static Map<String, Object> applyManaged(PipelineConfig before, PipelineConfig after, String maintenanceUrl,
                                                  String operation, Approval approval, java.util.function.Consumer<Boolean> authority,
                                                  java.util.function.Consumer<Boolean> pristine) throws Exception {
        validateManaged(before,after,maintenanceUrl,operation,approval);
        var plan=readDocument(approval.document(),approval.sha256());
        return applyPlan(before, after, maintenanceUrl, plan, approval.sha256(),false,Objects.requireNonNull(authority),
                Objects.requireNonNull(pristine));
    }

    private static void requireScope(PipelineConfig before, PipelineConfig after, String maintenanceUrl, Plan plan) {
        if (!before.fingerprint().equals(plan.originalFingerprint()) || !after.fingerprint().equals(plan.candidateFingerprint())
                || !Codec.sha256(maintenanceUrl).equals(plan.maintenanceSha256())) throw refused("APPROVAL_CHANGED");
    }

    private static Map<String, Object> applyPlan(PipelineConfig before, PipelineConfig after, String maintenanceUrl, Plan plan,
                                                String approval, boolean abort, java.util.function.Consumer<Boolean> authority,
                                                java.util.function.Consumer<Boolean> pristine) throws Exception {
        var storage = storage(before, after);
        requireScope(before, after, maintenanceUrl, plan);
        var approved = new PostgresRekeyAdmission.Request(plan.target(), plan.operation(), plan.previousOperation(), approval);
        var result = PostgresRekeyAdmission.execute(approved, () -> open(storage, maintenanceUrl), () -> open(storage, storage.url),
                    (retained, recovering) -> {
                        // The admission protocol owns this connection through proof verification and restoration.
                        var journal = JdbcJournal.openForPostgresReview(storage, retained);
                        begin(retained);
                        var cut = cut(retained, journal, before, after);
                        if (!plan.checkpoint().equals(cut.checkpoint())) throw refused("APPROVED_CUT_CHANGED");
                        var move = cut.move();
                        String receipt = PostgresRouteCutover.renameReceiptTable(cut.target());
                        PostgresRekeyAdmission.Decision decision;
                        if (cut.fingerprint().equals(cut.candidate())) {
                            if (!plan.original().rows().equals(cut.physical().rows())) throw refused("ROWS_CHANGED");
                            PostgresHashRekey.verify(retained, receipt, before.pipelineId, move.targetId(), move.table().id,
                                    new PostgresHashRekey.Applied(approval, plan.original(), cut.physical()));
                            decision = PostgresRekeyAdmission.Decision.APPLIED;
                        } else {
                            if (!plan.original().equals(cut.physical())) throw refused("ORIGINAL_CUT_CHANGED");
                            if (!abort) replace(retained, journal, before, after, cut, approval, receipt);
                            decision = abort ? PostgresRekeyAdmission.Decision.ORIGINAL : PostgresRekeyAdmission.Decision.APPLIED;
                        }
                        authority.accept(recovering);
                        retained.commit();
                        retained.setAutoCommit(true);
                        return decision;
                    }, 15_000, authority, pristine);
        return Map.of("code", "POSTGRES_REKEY_" + result.decision().name(), "operation", approved.operation(),
                "rows", plan.original().rows().count(), "sequence", plan.checkpoint().sequence(), "replay", result.replay());
    }

    private static void replace(Connection connection, JdbcJournal journal, PipelineConfig before, PipelineConfig after,
                                Cut cut, String approval, String receipt) throws Exception {
        var move = cut.move();
        String generation = cut.checkpoint().generation();
        var shards = new PostgresHashShards(after.targetSettings(cut.target(), generation));
        var proof = PostgresHashRekey.replace(connection, move.after(), move.afterShards(), shards, move.table(), cut.physical(), approval);
        String job = Sql.pg(cut.target().metadataSchema) + "." + Sql.pg(PostgresTargetObjectMigration.name("job"));
        if (Sql.execute(connection, "UPDATE " + job + " SET fingerprint=? WHERE pipeline_id=? AND subscription_id=? AND fingerprint=?",
                cut.candidate(), before.pipelineId, move.targetId(), cut.original()) != 1
                || Sql.execute(connection, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                + " WHERE pipeline_id=? AND fingerprint=?", cut.candidate(), before.pipelineId, cut.original()) != 1)
            throw refused("APPROVED_CUT_CHANGED");
        PostgresHashRekey.save(connection, receipt, before.pipelineId, move.targetId(), move.table().id, proof);
        PostgresRouteCutover.verifyTargetCuts(connection, after, Map.of(move.targetId(), cut.target()), move, cut.snapshot(),
                generation, cut.checkpoint().sequence(), cut.checkpoint().epoch());
    }

    private static Cut cut(Connection connection, JdbcJournal journal, PipelineConfig before, PipelineConfig after) throws Exception {
        var oldTargets = PostgresRouteCutover.colocatedTargets(before);
        var newTargets = PostgresRouteCutover.colocatedTargets(after);
        var original = oldTargets.values().iterator().next();
        var candidate = newTargets.get(original.id);
        var state = journal.locked(connection);
        String fingerprint = (String) state.get("fingerprint"), left = before.fingerprint(), right = after.fingerprint();
        if (!fingerprint.equals(left) && !fingerprint.equals(right)) throw refused("APPROVED_CUT_CHANGED");
        if (state.get("owner") != null && (long) state.get("lease") > journal.now(connection)) throw refused("STOP_WORKER_REQUIRED");
        if (!"RUNNING".equals(state.get("state")) && !"OPERATOR_PAUSED".equals(state.get("errorCode"))) throw refused("DRAIN_REQUIRED");
        long sequence = (long) state.get("next") - 1, epoch = (long) state.get("epoch");
        journal.verifyIdentity(connection, fingerprint, before.subscribers());
        var subscription = journal.subscription(connection, original.id, true);
        if ((long) state.get("normalized") != sequence || subscription.acknowledged != sequence || !"RUNNING".equals(subscription.state))
            throw refused("DRAIN_REQUIRED");
        var tables = journal.currentSchemas(connection);
        var rule = original.tableRoutes.getFirst();
        var table = tables.stream().filter(t -> rule.sourceDatabase().equals(t.database) && rule.sourceTable().equals(t.name))
                .findFirst().orElseThrow(() -> refused("DRAIN_REQUIRED"));
        var beforeRouting = original.routing();
        var afterRouting = candidate.routing();
        beforeRouting.verify(tables);
        afterRouting.verify(tables);
        var parent = beforeRouting.resolve(table);
        var from = beforeRouting.shards(table);
        var to = afterRouting.shards(table);
        var snapshot = journal.snapshot(connection, "source", table.id, true);
        if (snapshot == null || !"COMPLETE".equals(snapshot.state)) throw refused("DRAIN_REQUIRED");
        String generation = (String) state.get("generation");
        var cut = new Checkpoint(table.id, generation, snapshot.snapshotId, sequence, epoch,
                Codec.sha256(Objects.toString(state.get("captured"), "")));
        var move = new PostgresRouteCutover.Move(original.id, table, parent, parent, from, to, List.of(), false);
        boolean applied = fingerprint.equals(right);
        var config = applied ? after : before;
        var target = applied ? candidate : original;
        var active = applied ? to : from;
        PostgresRouteCutover.verifyTargetCuts(connection, config, applied ? newTargets : oldTargets, move, snapshot, generation, sequence, epoch);
        try (var sql = connection.createStatement()) {
            sql.execute("LOCK TABLE " + PostgresHashShards.qualified(parent) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        }
        var relations = PostgresRouteCutover.verifiedRelations(connection, config, target, table, parent, active, generation);
        var physical = PostgresHashRekey.observe(connection, parent, active, table, relations.layout());
        return new Cut(move, candidate, fingerprint, left, right, cut, snapshot, physical);
    }

    private static JdbcJournal.Settings storage(PipelineConfig before, PipelineConfig after) {
        var original = PostgresRouteCutover.colocatedTargets(before);
        var candidate = PostgresRouteCutover.colocatedTargets(after);
        if (!"MYSQL".equals(before.effectiveSourceType()) || original.size() != 1 || !original.keySet().equals(candidate.keySet())
                || !before.fingerprintWithoutTableRoutes().equals(after.fingerprintWithoutTableRoutes())) throw refused("PROFILE_UNSUPPORTED");
        var left = original.values().iterator().next();
        var right = candidate.get(left.id);
        if (!left.explicitTablesOnly || !right.explicitTablesOnly || left.tableRoutes.size() != 1 || right.tableRoutes.size() != 1)
            throw refused("PROFILE_UNSUPPORTED");
        var a = left.tableRoutes.getFirst();
        var b = right.tableRoutes.getFirst();
        if (a.shardKey() == null || b.shardKey() == null || a.shardKey().equals(b.shardKey()) || !Integer.valueOf(2).equals(a.shardCount())
                || !a.sourceDatabase().equals(b.sourceDatabase()) || !a.sourceTable().equals(b.sourceTable())
                || !a.targetNamespace().equals(b.targetNamespace()) || !a.targetTable().equals(b.targetTable())
                || !a.shardCount().equals(b.shardCount()) || a.shardSchemas() != null || b.shardSchemas() != null)
            throw refused("PROFILE_UNSUPPORTED");
        var journal = before.existingJournalSettings();
        if (!DRIVER.equals(journal.driver) || !journal.url.equals(after.existingJournalSettings().url)) throw refused("PROFILE_UNSUPPORTED");
        return journal;
    }

    private static void begin(Connection connection) throws Exception {
        connection.setAutoCommit(false);
        try (var sql = connection.createStatement()) {
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL statement_timeout='15s'");
            sql.execute("SET LOCAL synchronous_commit=on");
        }
    }

    private static Connection open(JdbcJournal.Settings settings, String url) throws java.sql.SQLException {
        if (!url.startsWith("jdbc:postgresql://")) throw refused("MAINTENANCE_DB_REQUIRED");
        return JdbcConnections.open(DRIVER, url, settings.username, settings.password,
                Map.of("connectTimeout", "5", "socketTimeout", "20"));
    }

    private static Plan read(Path file, String approval) throws Exception {
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_PLAN + 1);
            if (bytes.length > MAX_PLAN) throw refused("APPROVAL_CHANGED");
            return readDocument(new String(bytes, StandardCharsets.UTF_8),approval);
        }
    }

    private static Plan readDocument(String content, String approval) throws Exception {
        if (!Codec.sha256(content).equals(approval)) throw refused("APPROVAL_CHANGED");
        var plan = Codec.JSON.readValue(content, Plan.class);
        if (plan == null || plan.version() != 1 || !Codec.encode(plan).equals(content)) throw refused("APPROVAL_CHANGED");
        return plan;
    }
}
