package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcHashRekey;
import io.github.rivomesh.api.JdbcReaderAdmission;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Explicit standalone operation. Ordinary route cutovers cannot change a hash key. */
public final class HashRekeyMaintenance {
    private static final int MAX_PLAN = 24 * 1024;

    record Checkpoint(String table, String generation, String snapshot, long sequence, long epoch, String captureSha256) {}
    record Plan(int version, JdbcReaderAdmission.Identity target, String operation, String previousOperation,
                String maintenanceSha256, String originalFingerprint, String candidateFingerprint,
                Checkpoint checkpoint, JdbcHashRekey.Physical original) {}
    private record Cut(RouteCutover.Move move, PipelineConfig.Target target, String fingerprint, String original,
                       String candidate, Checkpoint checkpoint, Journal.SnapshotState snapshot,
                       JdbcHashRekey.Physical physical) {}

    private record Profile(JdbcJournal.Settings storage, JdbcHashRekey rekey, JdbcReaderAdmission admission) {}

    private HashRekeyMaintenance() {}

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
        CrossDatabaseRoutePlan.writeNew(file, approved.document().getBytes(StandardCharsets.UTF_8));
        return Map.of("code", LegacyJdbcOperations.rekeyCode("REVIEWED"), "operation", operation, "sha256", approved.sha256(),
                "rows", approved.rows(), "sequence", approved.sequence());
    }

    public static ManagementPlan reviewForManagement(PipelineConfig before, PipelineConfig after, String maintenanceUrl,
                                                       String operation, String previousOperation) throws Exception {
        var profile = storage(before, after);
        var storage = profile.storage();
        try (var guard = open(profile, maintenanceUrl); var connection = open(profile, storage.url);
             var journal = JdbcJournal.openReview(storage, connection)) {
            var identity = profile.admission().inspect(connection);
            profile.admission().review(guard, identity, operation, previousOperation);
            profile.rekey().begin(connection);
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
        var profile = storage(before, after);
        if (plan.target() != null) profile.admission().validateIdentity(plan.target());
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
        var profile = storage(before, after);
        var storage = profile.storage();
        requireScope(before, after, maintenanceUrl, plan);
        if (plan.target() != null) profile.admission().validateIdentity(plan.target());
        var approved = new JdbcReaderAdmission.Request(plan.target(), plan.operation(), plan.previousOperation(), approval);
        var result = profile.admission().execute(approved, () -> open(profile, maintenanceUrl), () -> open(profile, storage.url),
                    (retained, recovering) -> {
                        // The admission protocol owns this connection through proof verification and restoration.
                        var journal = JdbcJournal.openReview(storage, retained);
                        profile.rekey().begin(retained);
                        var cut = cut(retained, journal, before, after);
                        if (!plan.checkpoint().equals(cut.checkpoint())) throw refused("APPROVED_CUT_CHANGED");
                        var move = cut.move();
                        var receipt = JdbcHashShards.receiptScope(before.pipelineId, cut.target());
                        JdbcReaderAdmission.Decision decision;
                        if (cut.fingerprint().equals(cut.candidate())) {
                            if (!plan.original().rows().equals(cut.physical().rows())) throw refused("ROWS_CHANGED");
                            profile.rekey().verify(retained, receipt, move.table().id,
                                    new JdbcHashRekey.Applied(approval, plan.original(), cut.physical()));
                            decision = JdbcReaderAdmission.Decision.APPLIED;
                        } else {
                            if (!plan.original().equals(cut.physical())) throw refused("ORIGINAL_CUT_CHANGED");
                            if (!abort) replace(retained, journal, before, after, cut, approval, receipt, profile.rekey());
                            decision = abort ? JdbcReaderAdmission.Decision.ORIGINAL : JdbcReaderAdmission.Decision.APPLIED;
                        }
                        authority.accept(recovering);
                        retained.commit();
                        retained.setAutoCommit(true);
                        return decision;
                    }, 15_000, authority, pristine);
        return Map.of("code", LegacyJdbcOperations.rekeyCode(result.decision().name()), "operation", approved.operation(),
                "rows", plan.original().rows().count(), "sequence", plan.checkpoint().sequence(), "replay", result.replay());
    }

    private static void replace(Connection connection, JdbcJournal journal, PipelineConfig before, PipelineConfig after,
                                Cut cut, String approval, ReceiptScope receipt, JdbcHashRekey rekey) throws Exception {
        var move = cut.move();
        String generation = cut.checkpoint().generation();
        var proof = rekey.replace(connection, receipt, JdbcHashShards.relation(move.after()),
                JdbcHashShards.layout(move.afterShards()), move.table(), cut.physical(), approval);
        if (TargetReceiptFingerprints.replace(connection, cut.target(), new Scope(before.pipelineId, move.targetId()),
                cut.original(), cut.candidate()) != 1
                || Sql.execute(connection, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                + " WHERE pipeline_id=? AND fingerprint=?", cut.candidate(), before.pipelineId, cut.original()) != 1)
            throw refused("APPROVED_CUT_CHANGED");
        rekey.save(connection, receipt, move.table().id, proof);
        RouteCutover.verifyTargetCuts(connection, after, Map.of(move.targetId(), cut.target()), move, cut.snapshot(),
                generation, cut.checkpoint().sequence(), cut.checkpoint().epoch());
    }

    private static Cut cut(Connection connection, JdbcJournal journal, PipelineConfig before, PipelineConfig after) throws Exception {
        var oldTargets = RouteCutover.colocatedTargets(before);
        var newTargets = RouteCutover.colocatedTargets(after);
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
        var move = new RouteCutover.Move(original.id, table, parent, parent, from, to, List.of(), false);
        boolean applied = fingerprint.equals(right);
        var config = applied ? after : before;
        var target = applied ? candidate : original;
        var active = applied ? to : from;
        RouteCutover.verifyTargetCuts(connection, config, applied ? newTargets : oldTargets, move, snapshot, generation, sequence, epoch);
        var rekey = JdbcTargets.requireMaintenance(target.productId()).hashPartitions().rekey();
        rekey.lockParent(connection, JdbcHashShards.relation(parent));
        var relations = RouteCutover.verifiedRelations(connection, config, target, table, parent, active, generation);
        var physical = rekey.observe(connection, JdbcHashShards.relation(parent),
                JdbcHashShards.layout(active), table, relations.layout());
        return new Cut(move, candidate, fingerprint, left, right, cut, snapshot, physical);
    }

    private static JdbcHashRekey.RouteShape routeShape(TableRouting.Rule rule) {
        return new JdbcHashRekey.RouteShape(rule.shardKey(),rule.shardCount(),rule.shardSchemas(),rule.shardBucket());
    }

    public static boolean supportsManagedRoute(String sourceProduct, PipelineConfig.Target target) {
        if (!target.explicitTablesOnly || target.tableRoutes.size() != 1) return false;
        var maintenance = JdbcTargets.requireMaintenance(target.productId());
        if (maintenance.managedRekeyProfile() == null) return false;
        var rekey = maintenance.hashPartitions().rekey();
        return rekey.supportsSource(sourceProduct) && rekey.supportsRoute(routeShape(target.tableRoutes.getFirst()));
    }

    private static Profile storage(PipelineConfig before, PipelineConfig after) {
        var original = RouteCutover.colocatedTargets(before);
        var candidate = RouteCutover.colocatedTargets(after);
        if (original.size() != 1 || !original.keySet().equals(candidate.keySet())
                || !before.fingerprintWithoutTableRoutes().equals(after.fingerprintWithoutTableRoutes())) throw refused("PROFILE_UNSUPPORTED");
        var left = original.values().iterator().next();
        var right = candidate.get(left.id);
        if (!left.explicitTablesOnly || !right.explicitTablesOnly || left.tableRoutes.size() != 1 || right.tableRoutes.size() != 1)
            throw refused("PROFILE_UNSUPPORTED");
        var a = left.tableRoutes.getFirst();
        var b = right.tableRoutes.getFirst();
        var maintenance = JdbcTargets.requireMaintenance(left.productId());
        var rekey = maintenance.hashPartitions().rekey();
        if (!rekey.supportsSource(before.effectiveSourceType()) || !rekey.supportsRoute(routeShape(a))
                || !rekey.supportsRoute(routeShape(b)) || a.shardKey().equals(b.shardKey())
                || !a.sourceDatabase().equals(b.sourceDatabase()) || !a.sourceTable().equals(b.sourceTable())
                || !a.targetNamespace().equals(b.targetNamespace()) || !a.targetTable().equals(b.targetTable())
                || !a.shardCount().equals(b.shardCount()))
            throw refused("PROFILE_UNSUPPORTED");
        var journal = before.existingJournalSettings();
        if (!rekey.supportsDriver(journal.driver) || !journal.url.equals(after.existingJournalSettings().url))
            throw refused("PROFILE_UNSUPPORTED");
        return new Profile(journal, rekey, maintenance.readerAdmission());
    }

    private static Connection open(Profile profile, String url) throws java.sql.SQLException {
        var settings = profile.storage();
        return JdbcConnections.open(settings.driver, url, settings.username, settings.password,
                profile.rekey().connectionOptions(url));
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

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException(LegacyJdbcOperations.rekeyCode(reason));
    }
}
