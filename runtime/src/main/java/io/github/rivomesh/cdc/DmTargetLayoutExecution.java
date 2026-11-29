package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.DmTargetLayoutCertificate.*;

/** Standalone-only forward recovery for a drained, dedicated Dameng target layout. */
public final class DmTargetLayoutExecution {
    private static final String PREFIX = "DM_TARGET_MIGRATION_";
    private static final String STATE = "MAINTENANCE";
    private static final int MAX_BYTES = 3072;

    enum Step { JOURNAL_RESERVED, TARGET_INTENT_DURABLE, TARGET_EPOCH_FENCED, SNAPSHOT_RENAMED, OWNERSHIP_RENAMED, JOB_RENAMED,
        CERTIFICATE_DURABLE, JOURNAL_RELEASED }
    public record PlanFile(String status, String sha256) { }
    public record Result(String status, String sha256, long originalAcknowledged) { }
    private record Observed(int stage, long targetEpoch) { }
    private record Rename(String namespace, String from, String to, Step step) { }

    private DmTargetLayoutExecution() { }

    public static PlanFile export(PipelineConfig config, String targetId, Path file) throws Exception {
        var member = member(config, targetId);
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockDmCut(member);
            requireClean(locked.cut());
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 30000)) {
                if (read(db, member.target.metadataSchema) != null) throw refuse("EXISTING_TARGET_INTENT");
                var observed = DmTargetLayoutReview.inspectTarget(member, locked.cut(), null, db, deadline, locked, null);
                if (!"LEGACY".equals(observed.review().layout()) || !"1".equals(observed.cut().ddlAutoCommit()))
                    throw refuse("LEGACY_DDL_AUTOCOMMIT_REQUIRED");
                var plan = new DmTargetLayoutReview.Plan(1, observed.scope(), observed.layout().objects(), observed.cut());
                var sealed = new Sealed(1, requireStandaloneDatabase(db), (long) locked.cut().task().get("epoch"),
                        journalIdentity(config.localDirectory(), config.journal.namespace), observed.business(), observed.head(), plan);
                byte[] bytes = encode(sealed);
                journals.verify();
                deadline.verify();
                PostgresCrossDatabaseRoutePlan.writeNew(file, bytes);
                return new PlanFile("DM_TARGET_MIGRATION_PLAN_EXPORTED", Codec.sha256(bytes));
            }
        }
    }

    public static Result apply(PipelineConfig config, String targetId, Path file, String expectedHash,
                               boolean confirmedOfflineExclusive) throws Exception {
        return apply(config, targetId, file, expectedHash, confirmedOfflineExclusive, step -> { });
    }

    static Result apply(PipelineConfig config, String targetId, Path file, String expectedHash,
                        boolean confirmedOfflineExclusive, Consumer<Step> checkpoint) throws Exception {
        if (!confirmedOfflineExclusive) throw refuse("CONFIRM_OFFLINE_EXCLUSIVE_REQUIRED");
        var member = member(config, targetId);
        var sealed = load(file, expectedHash);
        requireScope(sealed, member);
        if (reserveJournal(member, sealed, expectedHash, checkpoint)) return result(sealed, expectedHash);
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockDmCut(member);
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 90000)) {
                requireDatabase(db, sealed);
                var marker = read(db, member.target.metadataSchema);
                if (!active(locked.cut().task()) && completed(db, sealed, marker)) {
                    requireCompletedJournal(locked, sealed);
                    return result(sealed, expectedHash);
                }
                var original = original(locked, expectedHash);
                try (var durability = locked.journal().connect()) { syncJournal(durability); }
                if (marker != null && !marker.sealed().equals(sealed)) throw refuse("FOREIGN_TARGET_INTENT");
                var observed = observe(member, original, sealed, db, deadline, true);
                int stage = observed.stage();
                if (marker == null) {
                    if (stage != 0 || observed.targetEpoch() != sealed.originalHead().epoch())
                        throw refuse("TARGET_INTENT_MISSING");
                    journals.verify();
                    deadline.verify();
                    db.setAutoCommit(true);
                    reserve(db, sealed);
                    checkpoint.accept(Step.TARGET_INTENT_DURABLE);
                } else if ("CURRENT".equals(marker.phase()) && stage != 3) {
                    throw refuse("CERTIFICATE_OBJECTS_CHANGED");
                }

                if (observed.targetEpoch() == sealed.originalHead().epoch()) {
                    if (stage != 0) throw refuse("NATIVE_TARGET_FENCE_MISSING");
                    journals.verify(5500);
                    deadline.verify(5500);
                    db.setAutoCommit(true);
                    parkTarget(db, sealed);
                    checkpoint.accept(Step.TARGET_EPOCH_FENCED);
                    observed = observe(member, original, sealed, db, deadline, true);
                }
                if (observed.targetEpoch() != sealed.parkedEpoch()) throw refuse("NATIVE_TARGET_FENCE_MISSING");
                for (var renames = renames(sealed); stage < renames.size(); stage++) {
                    var rename = renames.get(stage);
                    journals.verify(5500);
                    deadline.verify(5500);
                    db.setAutoCommit(true);
                    try (var query = db.createStatement()) {
                        query.setQueryTimeout(5);
                        query.execute("ALTER TABLE " + Sql.pg(rename.namespace()) + "." + Sql.pg(rename.from())
                                + " RENAME TO " + Sql.pg(rename.to()));
                    }
                    checkpoint.accept(rename.step());
                    observed = observe(member, original, sealed, db, deadline, true);
                    if (observed.stage() != stage + 1 || observed.targetEpoch() != sealed.parkedEpoch())
                        throw refuse("NATIVE_RENAME_OUTCOME_REQUIRES_RECHECK");
                }

                journals.verify(5500);
                deadline.verify(5500);
                db.setAutoCommit(true);
                if (marker == null || !"CURRENT".equals(marker.phase())) {
                    certify(db, sealed);
                    checkpoint.accept(Step.CERTIFICATE_DURABLE);
                }
                if (!completed(db, sealed, read(db, member.target.metadataSchema))) throw refuse("CERTIFICATE_NOT_CURRENT");
                // Keep the H2 job admission lock until the exact DM certificate is durable and re-observed.
                journals.verify();
                change(locked, expectedHash, false);
                checkpoint.accept(Step.JOURNAL_RELEASED);
                return result(sealed, expectedHash);
            } catch (SQLException uncertain) {
                throw refuse("DATABASE_OUTCOME_REQUIRES_RECHECK");
            }
        }
    }

    private static boolean reserveJournal(TargetMigrationJournals.Member member, Sealed sealed, String hash,
                                          Consumer<Step> checkpoint) throws Exception {
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockDmCut(member);
            if (active(locked.cut().task())) {
                original(locked, hash);
                return false;
            }
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 30000)) {
                requireDatabase(db, sealed);
                var marker = read(db, member.target.metadataSchema);
                if (completed(db, sealed, marker)) {
                    requireCompletedJournal(locked, sealed);
                    return true;
                }
                if (marker != null) throw refuse("FOREIGN_TARGET_INTENT");
                requireClean(locked.cut());
                var observed = observe(member, locked, sealed, db, deadline, false);
                if (observed.stage() != 0 || observed.targetEpoch() != sealed.originalHead().epoch()) throw refuse("ORIGINAL_LAYOUT_REQUIRED");
                journals.verify();
                deadline.verify();
                change(locked, hash, true);
                checkpoint.accept(Step.JOURNAL_RESERVED);
                return false;
            }
        }
    }

    private static Observed observe(TargetMigrationJournals.Member member, TargetMigrationJournals.LockedCut locked,
                               Sealed sealed, Connection db, RepairConnectionGuard deadline, boolean allowParked) throws Exception {
        var plan = sealed.plan();
        if ((long)locked.cut().task().get("epoch") != sealed.journalEpoch()) throw refuse("JOURNAL_CUT_CHANGED");
        var reviewed = DmTargetLayoutReview.inspectTarget(member, locked.cut(), plan, db, deadline, locked, allowParked ? sealed : null);
        if (!sealed.business().equals(reviewed.business())) throw refuse("BUSINESS_OBJECT_CHANGED");
        int stage = DmTargetLayoutReview.classify(plan, reviewed.scope(), reviewed.layout(), reviewed.review(), reviewed.cut()).renamedObjects();
        return new Observed(stage, reviewed.head().epoch());
    }

    private static boolean completed(Connection db, Sealed sealed, Marker marker) throws SQLException {
        if (marker == null || !marker.sealed().equals(sealed) || !"CURRENT".equals(marker.phase())) return false;
        requireExactCurrent(db, sealed);
        return true;
    }

    private static void requireCompletedJournal(TargetMigrationJournals.LockedCut locked, Sealed sealed) {
        var cut = locked.cut();
        var job = cut.task();
        long sequence = sealed.plan().cut().acknowledged();
        if (!sealed.plan().cut().generation().equals(job.get("generation")) || cut.subscriber() == null
                || cut.subscriber().acknowledged < sequence || (long) job.get("epoch") < sealed.journalEpoch()
                || (long) job.get("normalized") < sequence || (long) job.get("next") - 1 < sequence)
            throw refuse("COMPLETED_JOURNAL_MISMATCH");
    }

    private static Result result(Sealed sealed, String sha256) {
        return new Result("DM_TARGET_MIGRATION_APPLIED", sha256, sealed.plan().cut().acknowledged());
    }

    private static List<Rename> renames(Sealed sealed) {
        var scope = sealed.plan().scope();
        return List.of(new Rename(scope.metadataSchema(), "rm3_sink_table", "rm_sink_table", Step.SNAPSHOT_RENAMED),
                new Rename(scope.businessSchema(), TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE, Step.OWNERSHIP_RENAMED),
                new Rename(scope.metadataSchema(), "rm3_sink_job", "rm_sink_job", Step.JOB_RENAMED));
    }

    private static TargetMigrationJournals.Member member(PipelineConfig config, String targetId) {
        config.validate();
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                TargetProduct.DM, PREFIX + "PROFILE_UNSUPPORTED");
        var journal = config.journal;
        if (!"LOCAL".equals(journal.mode) || journal.writerAssignment != null || journal.managedWriter
                || journal.splitStoreHandoff || journal.replicateLocalJournal || journal.automaticFailover
                || config.targets.size() != 1 || member.target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                || member.target.routing().namespaces().size() != 1)
            throw refuse("PROFILE_UNSUPPORTED");
        return member;
    }

    private static Connection connect(TargetMigrationJournals.Member member) throws SQLException {
        var settings = member.config.targetSettings(member.target, null);
        return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
    }

    private static void requireScope(Sealed sealed, TargetMigrationJournals.Member member) {
        var scope = sealed.plan().scope();
        if (!scope.pipelineId().equals(member.config.pipelineId) || !scope.targetId().equals(member.target.id)
                || !scope.metadataSchema().equals(member.target.metadataSchema)
                || !scope.businessSchema().equals(member.target.routing().namespaces().iterator().next())
                || !scope.configurationSha256().equals(member.fingerprint())
                || !sealed.journalIdentity().equals(journalIdentity(member.config.localDirectory(), member.config.journal.namespace))) throw refuse("SCOPE_CHANGED");
    }

    private static long requireStandaloneDatabase(Connection db) throws SQLException {
        var profile = DmProfile.check(db);
        if (!"NORMAL".equals(profile.get("role"))) throw refuse("STANDALONE_DATABASE_REQUIRED");
        if (!"8.1.4.80".equals(profile.get("version"))) throw refuse("NATIVE_VERSION_UNQUALIFIED");
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery("SELECT DSC_NODES FROM V$DATABASE")) {
                if (!rows.next() || rows.getInt(1) > 1 || rows.wasNull() || rows.next())
                    throw refuse("STANDALONE_DATABASE_REQUIRED");
            }
        }
        return databaseMagic(db);
    }

    private static void requireDatabase(Connection db, Sealed sealed) throws SQLException {
        if (requireStandaloneDatabase(db) != sealed.databaseMagic()) throw refuse("DATABASE_IDENTITY_CHANGED");
        if (!"1".equals(DmTargetLayoutReview.ddlAutoCommit(db))) throw refuse("LEGACY_DDL_AUTOCOMMIT_REQUIRED");
    }

    static boolean active(java.util.Map<String, Object> row) {
        return STATE.equals(row.get("state")) && row.get("errorCode") instanceof String code && code.startsWith(PREFIX);
    }

    static void requireInactive(java.util.Map<String, Object> row) {
        if (active(row)) throw refuse("ACTIVE");
    }

    private static TargetMigrationJournals.LockedCut original(TargetMigrationJournals.LockedCut locked, String hash) {
        var cut = locked.cut();
        var job = cut.task();
        if (!active(job) || !(PREFIX + hash).equals(job.get("errorCode")) || (long) job.get("errorGeneration") < 1
                || job.get("owner") != null || (long) job.get("lease") != 0)
            throw refuse("JOURNAL_INTENT_MISMATCH");
        var restored = new TreeMap<>(job);
        restored.put("state", "RUNNING");
        restored.put("errorGeneration", (long) job.get("errorGeneration") - 1);
        restored.put("errorCode", null);
        var original = new TargetMigrationJournals.Cut(cut.key(), restored, cut.subscriber());
        requireClean(original);
        return new TargetMigrationJournals.LockedCut(original, locked.journal(), locked.connection());
    }

    private static void requireClean(TargetMigrationJournals.Cut cut) {
        var job = cut.task();
        var subscriber = cut.subscriber();
        if (!"RUNNING".equals(job.get("state"))
                || job.get("errorCode") != null || subscriber == null || !"RUNNING".equals(subscriber.state)
                || subscriber.errorCode != null || subscriber.acknowledged < 1
                || subscriber.acknowledged != (long) job.get("normalized") || subscriber.acknowledged != (long) job.get("next") - 1
                || JdbcJournal.hasTargetGaps((int) job.get("format")) || JdbcJournal.hasSourceExclusions((int) job.get("format")))
            throw refuse("EXACT_CLEAN_DRAINED_CUT_REQUIRED");
    }

    private static void change(TargetMigrationJournals.LockedCut locked, String hash, boolean reserve) throws SQLException {
        var job = locked.cut().task();
        var journal = locked.journal();
        var db = locked.connection();
        if (!journal.localH2()) throw refuse("PROFILE_UNSUPPORTED");
        String code = PREFIX + hash;
        String sql = "UPDATE " + journal.table("job")
                + " SET run_state=?,error_code=?,error_generation=?,owner=NULL,lease_until=0"
                + " WHERE pipeline_id=? AND generation=? AND fingerprint=? AND epoch=? AND run_state=?"
                + " AND owner IS NOT DISTINCT FROM ? AND lease_until=? AND error_code IS NOT DISTINCT FROM ? AND error_generation=?";
        long version = (long) job.get("errorGeneration");
        if (JdbcJournal.execute(db, sql, reserve ? STATE : "RUNNING", reserve ? code : null,
                reserve ? Math.addExact(version, 1) : version, locked.cut().key().pipelineId(), job.get("generation"),
                job.get("fingerprint"), job.get("epoch"), reserve ? "RUNNING" : STATE, job.get("owner"), job.get("lease"),
                reserve ? null : code, version) != 1)
            throw refuse("JOURNAL_CUT_CHANGED");
        db.commit();
        syncJournal(db);
    }

    private static void syncJournal(Connection db) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute("CHECKPOINT SYNC");
        }
    }

    private static Sealed load(Path file, String hash) throws Exception {
        if (hash == null || !hash.matches("[a-f0-9]{64}") || !Files.isRegularFile(file)) throw refuse("PLAN_INVALID");
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_BYTES + 1);
            if (!hash.equals(Codec.sha256(bytes))) throw refuse("PLAN_DIGEST_CHANGED");
            return parse(bytes);
        }
    }

    static Sealed parse(byte[] bytes) {
        if (bytes.length == 0 || bytes.length > MAX_BYTES) throw refuse("PLAN_INVALID");
        try {
            Sealed sealed = Codec.JSON.readerFor(Sealed.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT).readValue(bytes);
            if (sealed == null || sealed.version() != 1 || sealed.databaseMagic() == 0 || sealed.journalEpoch() < 1 || sealed.journalEpoch() == Long.MAX_VALUE
                    || sealed.journalIdentity() == null || !sealed.journalIdentity().matches("[a-f0-9]{64}")
                    || sealed.originalHead() == null || sealed.originalHead().epoch() < 1
                    || sealed.originalHead().epoch() > sealed.journalEpoch()
                    || sealed.originalHead().transactionId() == null || sealed.originalHead().transactionId().isBlank()
                    || sealed.originalHead().transactionHash() == null || !sealed.originalHead().transactionHash().matches("[a-f0-9]{64}")
                    || sealed.business() == null || sealed.business().id() < 1 || sealed.business().table() == null
                    || !Arrays.equals(bytes, encode(sealed)))
                throw refuse("PLAN_INVALID");
            DmTargetLayoutReview.requirePlan(sealed.plan());
            return sealed;
        } catch (java.io.IOException invalid) {
            throw refuse("PLAN_INVALID");
        }
    }

    private static byte[] encode(Sealed sealed) { return Codec.encode(sealed).getBytes(StandardCharsets.UTF_8); }

    private static IllegalStateException refuse(String reason) { return new IllegalStateException(PREFIX + reason); }
}
