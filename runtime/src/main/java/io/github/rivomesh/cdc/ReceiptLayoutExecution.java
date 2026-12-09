package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.TreeMap;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.ReceiptLayoutCertificate.*;

/** Forward recovery for a drained target with certified receipt and ownership tables. */
public final class ReceiptLayoutExecution {
    private final String product;
    private final ReceiptMigrations.Profile profile;
    private final ReceiptLayoutReview review;
    private final ReceiptLayoutCertificate certificate;
    private static final String STATE = "MAINTENANCE";

    enum Step { JOURNAL_RESERVED, TARGET_INTENT_DURABLE, TARGET_EPOCH_FENCED, SNAPSHOT_RENAMED, OWNERSHIP_RENAMED, JOB_RENAMED,
        CERTIFICATE_DURABLE, JOURNAL_RELEASED }
    public record PlanFile(String status, String sha256) { }
    public record Result(String status, String sha256, long originalAcknowledged) { }
    private record Observed(int stage, long targetEpoch) { }
    private record Rename(String namespace, String from, String to, Step step) { }

    public ReceiptLayoutExecution(String product) {
        this.product = product;
        this.profile = ReceiptMigrations.profile(product);
        if (profile == null) throw new IllegalArgumentException("JDBC_RECEIPT_MIGRATION_PROFILE_UNSUPPORTED");
        this.review = new ReceiptLayoutReview(product);
        this.certificate = new ReceiptLayoutCertificate(product);
    }

    public PlanFile export(PipelineConfig config, String targetId, Path file) throws Exception {
        var member = member(config, targetId);
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockMaintenanceCut(member, profile.migrationPrefix(), 120000);
            requireClean(locked.cut());
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 30000)) {
                if (certificate.read(db, member.target.metadataSchema) != null) throw refuse("EXISTING_TARGET_INTENT");
                var observed = review.inspectTarget(member, locked.cut(), null, db, deadline, locked, null);
                if (!"LEGACY".equals(observed.review().layout()) || !"1".equals(observed.cut().ddlAutoCommit()))
                    throw refuse("LEGACY_DDL_AUTOCOMMIT_REQUIRED");
                var plan = new ReceiptLayoutReview.Plan(1, observed.scope(), observed.layout().objects(), observed.cut());
                var sealed = new Sealed(1, ReceiptMigrations.dialect(product).qualifiedDatabaseIdentity(db), (long) locked.cut().task().get("epoch"),
                        certificate.journalIdentity(config.localDirectory(), config.journal.namespace), observed.business(), observed.head(), plan);
                byte[] bytes = encode(sealed);
                journals.verify();
                deadline.verify();
                CrossDatabaseRoutePlan.writeNew(file, bytes);
                return new PlanFile(profile.code("PLAN_EXPORTED"), Codec.sha256(bytes));
            }
        }
    }

    public Result apply(PipelineConfig config, String targetId, Path file, String expectedHash,
                               boolean confirmedOfflineExclusive) throws Exception {
        return apply(config, targetId, file, expectedHash, confirmedOfflineExclusive, step -> { });
    }

    Result apply(PipelineConfig config, String targetId, Path file, String expectedHash,
                        boolean confirmedOfflineExclusive, Consumer<Step> checkpoint) throws Exception {
        if (!confirmedOfflineExclusive) throw refuse("CONFIRM_OFFLINE_EXCLUSIVE_REQUIRED");
        var member = member(config, targetId);
        var sealed = load(file, expectedHash);
        requireScope(sealed, member);
        if (reserveJournal(member, sealed, expectedHash, checkpoint)) return result(sealed, expectedHash);
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockMaintenanceCut(member, profile.migrationPrefix(), 120000);
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 90000)) {
                requireDatabase(db, sealed);
                var marker = certificate.read(db, member.target.metadataSchema);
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
                    certificate.reserve(db, sealed);
                    checkpoint.accept(Step.TARGET_INTENT_DURABLE);
                } else if ("CURRENT".equals(marker.phase()) && stage != 3) {
                    throw refuse("CERTIFICATE_OBJECTS_CHANGED");
                }

                if (observed.targetEpoch() == sealed.originalHead().epoch()) {
                    if (stage != 0) throw refuse("NATIVE_TARGET_FENCE_MISSING");
                    journals.verify(5500);
                    deadline.verify(5500);
                    db.setAutoCommit(true);
                    certificate.parkTarget(db, sealed);
                    checkpoint.accept(Step.TARGET_EPOCH_FENCED);
                    observed = observe(member, original, sealed, db, deadline, true);
                }
                if (observed.targetEpoch() != sealed.parkedEpoch()) throw refuse("NATIVE_TARGET_FENCE_MISSING");
                for (var renames = renames(sealed); stage < renames.size(); stage++) {
                    var rename = renames.get(stage);
                    journals.verify(5500);
                    deadline.verify(5500);
                    db.setAutoCommit(true);
                    ReceiptMigrations.dialect(product).rename(db, rename.namespace(), rename.from(), rename.to());
                    checkpoint.accept(rename.step());
                    observed = observe(member, original, sealed, db, deadline, true);
                    if (observed.stage() != stage + 1 || observed.targetEpoch() != sealed.parkedEpoch())
                        throw refuse("NATIVE_RENAME_OUTCOME_REQUIRES_RECHECK");
                }

                journals.verify(5500);
                deadline.verify(5500);
                db.setAutoCommit(true);
                if (marker == null || !"CURRENT".equals(marker.phase())) {
                    certificate.certify(db, sealed);
                    checkpoint.accept(Step.CERTIFICATE_DURABLE);
                }
                if (!completed(db, sealed, certificate.read(db, member.target.metadataSchema))) throw refuse("CERTIFICATE_NOT_CURRENT");
                // Keep the local journal admission lock until the exact target certificate is durable and re-observed.
                journals.verify();
                change(locked, expectedHash, false);
                checkpoint.accept(Step.JOURNAL_RELEASED);
                return result(sealed, expectedHash);
            } catch (SQLException uncertain) {
                throw refuse("DATABASE_OUTCOME_REQUIRES_RECHECK");
            }
        }
    }

    private boolean reserveJournal(TargetMigrationJournals.Member member, Sealed sealed, String hash,
                                          Consumer<Step> checkpoint) throws Exception {
        try (var journals = new TargetMigrationJournals()) {
            var locked = journals.lockMaintenanceCut(member, profile.migrationPrefix(), 120000);
            if (active(locked.cut().task())) {
                original(locked, hash);
                return false;
            }
            try (var db = connect(member); var deadline = new RepairConnectionGuard(db, 30000)) {
                requireDatabase(db, sealed);
                var marker = certificate.read(db, member.target.metadataSchema);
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

    private Observed observe(TargetMigrationJournals.Member member, TargetMigrationJournals.LockedCut locked,
                               Sealed sealed, Connection db, RepairConnectionGuard deadline, boolean allowParked) throws Exception {
        var plan = sealed.plan();
        if ((long)locked.cut().task().get("epoch") != sealed.journalEpoch()) throw refuse("JOURNAL_CUT_CHANGED");
        var reviewed = review.inspectTarget(member, locked.cut(), plan, db, deadline, locked, allowParked ? sealed : null);
        if (!sealed.business().equals(reviewed.business())) throw refuse("BUSINESS_OBJECT_CHANGED");
        int stage = review.classify(plan, reviewed.scope(), reviewed.layout(), reviewed.review(), reviewed.cut()).renamedObjects();
        return new Observed(stage, reviewed.head().epoch());
    }

    private boolean completed(Connection db, Sealed sealed, Marker marker) throws SQLException {
        if (marker == null || !marker.sealed().equals(sealed) || !"CURRENT".equals(marker.phase())) return false;
        certificate.requireExactCurrent(db, sealed);
        return true;
    }

    private void requireCompletedJournal(TargetMigrationJournals.LockedCut locked, Sealed sealed) {
        var cut = locked.cut();
        var job = cut.task();
        long sequence = sealed.plan().cut().acknowledged();
        if (!sealed.plan().cut().generation().equals(job.get("generation")) || cut.subscriber() == null
                || cut.subscriber().acknowledged < sequence || (long) job.get("epoch") < sealed.journalEpoch()
                || (long) job.get("normalized") < sequence || (long) job.get("next") - 1 < sequence)
            throw refuse("COMPLETED_JOURNAL_MISMATCH");
    }

    private Result result(Sealed sealed, String sha256) {
        return new Result(profile.code("APPLIED"), sha256, sealed.plan().cut().acknowledged());
    }

    private static List<Rename> renames(Sealed sealed) {
        var scope = sealed.plan().scope();
        return List.of(new Rename(scope.metadataSchema(), "rm3_sink_table", "rm_sink_table", Step.SNAPSHOT_RENAMED),
                new Rename(scope.businessSchema(), TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE, Step.OWNERSHIP_RENAMED),
                new Rename(scope.metadataSchema(), "rm3_sink_job", "rm_sink_job", Step.JOB_RENAMED));
    }

    private TargetMigrationJournals.Member member(PipelineConfig config, String targetId) {
        config.validate();
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                product, profile.code("PROFILE_UNSUPPORTED"));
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

    private void requireScope(Sealed sealed, TargetMigrationJournals.Member member) {
        var scope = sealed.plan().scope();
        if (!scope.pipelineId().equals(member.config.pipelineId) || !scope.targetId().equals(member.target.id)
                || !scope.metadataSchema().equals(member.target.metadataSchema)
                || !scope.businessSchema().equals(member.target.routing().namespaces().iterator().next())
                || !scope.configurationSha256().equals(member.fingerprint())
                || !sealed.journalIdentity().equals(certificate.journalIdentity(member.config.localDirectory(), member.config.journal.namespace))) throw refuse("SCOPE_CHANGED");
    }

    private void requireDatabase(Connection db, Sealed sealed) throws SQLException {
        if (ReceiptMigrations.dialect(product).qualifiedDatabaseIdentity(db) != sealed.databaseMagic()) throw refuse("DATABASE_IDENTITY_CHANGED");
        if (!"1".equals(ReceiptMigrations.dialect(product).ddlAutoCommit(db))) throw refuse("LEGACY_DDL_AUTOCOMMIT_REQUIRED");
    }

    boolean active(java.util.Map<String, Object> row) {
        return STATE.equals(row.get("state")) && row.get("errorCode") instanceof String code && code.startsWith(profile.code(""));
    }

    private TargetMigrationJournals.LockedCut original(TargetMigrationJournals.LockedCut locked, String hash) {
        var cut = locked.cut();
        var job = cut.task();
        if (!active(job) || !(profile.code(hash)).equals(job.get("errorCode")) || (long) job.get("errorGeneration") < 1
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

    private void requireClean(TargetMigrationJournals.Cut cut) {
        var job = cut.task();
        var subscriber = cut.subscriber();
        if (!"RUNNING".equals(job.get("state"))
                || job.get("errorCode") != null || subscriber == null || !"RUNNING".equals(subscriber.state)
                || subscriber.errorCode != null || subscriber.acknowledged < 1
                || subscriber.acknowledged != (long) job.get("normalized") || subscriber.acknowledged != (long) job.get("next") - 1
                || JdbcJournal.hasTargetGaps((int) job.get("format")) || JdbcJournal.hasSourceExclusions((int) job.get("format")))
            throw refuse("EXACT_CLEAN_DRAINED_CUT_REQUIRED");
    }

    private void change(TargetMigrationJournals.LockedCut locked, String hash, boolean reserve) throws SQLException {
        var job = locked.cut().task();
        var journal = locked.journal();
        var db = locked.connection();
        if (!journal.embeddedJournal()) throw refuse("PROFILE_UNSUPPORTED");
        String code = profile.code(hash);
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

    private Sealed load(Path file, String hash) throws Exception {
        if (hash == null || !hash.matches("[a-f0-9]{64}") || !Files.isRegularFile(file)) throw refuse("PLAN_INVALID");
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_BYTES + 1);
            if (!hash.equals(Codec.sha256(bytes))) throw refuse("PLAN_DIGEST_CHANGED");
            return certificate.parse(bytes);
        }
    }

    private IllegalStateException refuse(String reason) { return new IllegalStateException(profile.code(reason)); }
}
