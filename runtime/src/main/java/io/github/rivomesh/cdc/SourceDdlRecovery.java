package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TaskScopes;
import io.github.rivomesh.SourceArchiveReview;
import io.github.rivomesh.api.ArchivedSourceRecovery;
import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryRole;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceRecoveryApprovalProvider;

import java.sql.Connection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Opens a fenced approval scope and gives the product the native proof and replay operations. */
public final class SourceDdlRecovery {
    private SourceDdlRecovery() {}

    public static boolean hasProfile(String sourceProduct) {
        return provider(sourceProduct) != null;
    }

    public static boolean supports(PipelineConfig config) {
        String sourceProduct = config.effectiveSourceType();
        var provider = provider(sourceProduct);
        if (provider == null) return false;
        if (!provider.profile().archivedColumn()) return TaskScopes.coLocatedExternalJournal(config, sourceProduct);
        return "EXTERNAL".equals(config.journal.mode) && !config.targets.isEmpty()
                && config.targets.stream().allMatch(target ->
                JournalStores.supportsColocatedSchemaRecovery(config.journal, target.productId())
                && JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.TRANSACTIONAL_SCHEMA_REPLAY)
                && Objects.equals(config.journal.url, target.url)
                && Objects.equals(config.journal.username, target.username)
                && Objects.equals(config.journal.password, target.password));
    }

    public static boolean supports(PipelineConfig config, String action) {
        var provider = provider(config.effectiveSourceType());
        return provider != null && action.equals(provider.profile().action()) && supports(config);
    }

    private static void requireAction(PipelineConfig config, String action) {
        if (supports(config, action)) return;
        var provider = DatabaseSources.recoveryApprovalForAction(action);
        throw new IllegalStateException(provider == null
                ? "SOURCE_DDL_RECOVERY_PROVIDER_NOT_INSTALLED" : provider.profile().unsupportedCode());
    }

    public static Map<String, Object> reviewForAction(PipelineConfig config, String action, long errorGeneration)
            throws Exception {
        requireAction(config, action);
        return review(config, errorGeneration);
    }

    public static Map<String, Object> approveForAction(PipelineConfig config, String action, long errorGeneration,
            String digest, String requestId, Runnable authorize) throws Exception {
        validateApproval(action, digest, requestId);
        requireAction(config, action);
        return approve(config, errorGeneration, digest, requestId, authorize);
    }

    public static String reviewReportFlag(PipelineConfig config) {
        var provider = provider(config.effectiveSourceType());
        return provider != null && provider.profile().reviewReportFlag() != null && supports(config)
                ? provider.profile().reviewReportFlag() : null;
    }

    public static String unsupportedCodeForAction(String action) {
        var provider = DatabaseSources.recoveryApprovalForAction(action);
        return provider == null ? "SOURCE_DDL_RECOVERY_PROVIDER_NOT_INSTALLED" : provider.profile().unsupportedCode();
    }

    public static String approvedCode(PipelineConfig config) {
        return require(config.effectiveSourceType()).profile().approvedCode();
    }

    public static boolean isFailure(PipelineConfig config, String failure) {
        var provider = provider(config.effectiveSourceType());
        return provider != null && failure != null && failure.startsWith(provider.profile().errorPrefix() + "_");
    }

    public static void validateApproval(String action, String digest, String requestId) {
        var provider = DatabaseSources.recoveryApprovalForAction(action);
        var profile = provider == null ? null : provider.profile();
        String pattern = profile == null ? "[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}" : profile.requestIdPattern();
        if (digest == null || !digest.matches("[0-9a-f]{64}") || requestId == null || !requestId.matches(pattern))
            throw new IllegalArgumentException(profile == null ? "SOURCE_DDL_APPROVAL_INVALID" : profile.invalidApprovalCode());
    }

    public static Map<String, Object> review(PipelineConfig config, long errorGeneration) throws Exception {
        return operate(config, errorGeneration, null, null, null);
    }

    public static Map<String, Object> approve(PipelineConfig config, long errorGeneration, String digest,
                                               String requestId) throws Exception {
        return approve(config, errorGeneration, digest, requestId, () -> {});
    }

    public static Map<String, Object> approve(PipelineConfig config, long errorGeneration, String digest,
                                               String requestId, Runnable authorize) throws Exception {
        validateApproval(require(config.effectiveSourceType()).profile().action(), digest, requestId);
        return operate(config, errorGeneration, digest, requestId, Objects.requireNonNull(authorize));
    }

    private static Map<String, Object> operate(PipelineConfig config, long errorGeneration, String digest,
                                                String requestId, Runnable authorize) throws Exception {
        var provider = require(config.effectiveSourceType());
        if (!supports(config)) throw new IllegalStateException(provider.profile().unsupportedCode());
        try (var journal = new JdbcJournal(config.existingJournalSettings());
             var connection = journal.connect();
             var guard = provider.profile().archivedColumn() ? null : new RepairConnectionGuard(connection, 30000)) {
            journal.verifyIdentity(config.fingerprint(), config.subscribers());
            return provider.operate(new Context(config, journal, connection, guard), errorGeneration,
                    digest, requestId, authorize);
        }
    }

    public static void restore(PipelineConfig config, JdbcJournal journal, SourceAdapter source,
                               SourcePosition checkpoint, String generation) throws Exception {
        var provider = provider(source.type());
        if (provider == null || provider.profile().archivedColumn()) return;
        if (checkpoint == null || !supports(config)) {
            provider.restore(null, source, checkpoint, generation);
            return;
        }
        try (var connection = journal.connect()) {
            provider.restore(new Context(config, journal, connection, null), source, checkpoint, generation);
        }
    }

    private static SourceRecoveryApprovalProvider provider(String product) {
        var source = DatabaseSources.find(product);
        return source == null ? null : source.recoveryApproval();
    }

    private static SourceRecoveryApprovalProvider require(String product) {
        var provider = provider(product);
        if (provider == null) throw new IllegalStateException("SOURCE_DDL_RECOVERY_PROVIDER_NOT_INSTALLED");
        return provider;
    }

    private record Context(PipelineConfig config, JdbcJournal journal, Connection connection,
                           RepairConnectionGuard guard) implements SourceRecoveryApprovalProvider.ApprovalContext {
        @Override public String pipelineId() { return config.pipelineId; }
        @Override public String fingerprint() { return config.fingerprint(); }
        @Override public String sourceDatabase() { return config.source.database; }
        @Override public String table(String name) { return journal.table(name); }

        @Override public void beginRecovery() throws Exception {
            journal.schemaRecovery().beginRecovery(connection, RecoveryRole.COORDINATOR);
        }

        @Override public boolean receiptExists(String name) throws Exception {
            return JdbcSchemaRecovery.receiptExists(connection, journal, name);
        }

        @Override public Map<String, Object> lockedJob() throws Exception {
            return journal.locked(connection);
        }

        @Override public void requirePhysicalEvidenceTable(String name) throws Exception {
            journal.requirePhysicalEvidenceTable(connection, name);
        }

        @Override public Map<String, Object> failureEvidence(String failureCode, long errorGeneration,
                                                             SourcePosition checkpoint) throws Exception {
            return journal.sourceFailureEvidence(failureCode, errorGeneration, checkpoint);
        }

        @Override public void requireDrained(long sequence, Map<String, Object> job, String errorPrefix)
                throws Exception {
            JdbcSchemaRecovery.requireDrained(connection, journal, config.targets, sequence, job, errorPrefix);
        }

        @Override public List<TableSchema> currentSchemas() throws Exception {
            return journal.currentSchemas(connection);
        }

        @Override public Journal.SnapshotState snapshot(String tableId) throws Exception {
            return journal.snapshot(connection, "source", tableId, true);
        }

        @Override public Map<String, Map<String, String>> reviewTruncateTargets(
                Map<TableSchema, Journal.SnapshotState> snapshots, long sequence, String generation,
                boolean sourceRestartsIdentity, String errorPrefix) throws Exception {
            Map<String, Map<String, String>> reviewed = new TreeMap<>();
            for (var table : snapshots.keySet()) reviewed.put(table.id, new TreeMap<>());
            for (var target : config.targets.stream().sorted(Comparator.comparing(t -> t.id)).toList()) {
                var projected = new LinkedHashMap<TableSchema, String>();
                for (var entry : snapshots.entrySet()) {
                    if (!target.includes(entry.getKey())) continue;
                    var snapshot = entry.getValue();
                    JdbcSchemaRecovery.requireSnapshotAcknowledged(connection, journal, target.id,
                            snapshot, errorPrefix);
                    projected.put(entry.getKey(), snapshot.snapshotId);
                }
                if (projected.isEmpty()) continue;
                var sink = JdbcSink.openSchemaReview(config.targetSettings(target, generation), connection);
                sink.reviewTruncate(connection, projected, sequence, sourceRestartsIdentity)
                        .forEach((tableId, cut) -> reviewed.get(tableId).put(target.id, cut));
            }
            return reviewed;
        }

        @Override public ArchivedSourceRecovery.ColumnChange archivedColumn(long errorGeneration, String generation,
                SourcePosition checkpoint, Object event) throws Exception {
            return SourceArchiveReview.column(config, generation, checkpoint, journal.dependencies(), currentSchemas(), event);
        }

        @Override public SourceRecoveryApprovalProvider.ColumnTargets reviewColumnTargets(TableSchema before,
                TableSchema after, Journal.SnapshotState snapshot, long sequence, String generation, boolean applying,
                String errorPrefix) throws Exception {
            var destinations = new TreeMap<String, JdbcSchemaRecovery.TargetCut>();
            var cuts = new TreeMap<String, SourceRecoveryApprovalProvider.ColumnCut>();
            var sinks = new TreeMap<String, JdbcSink>();
            for (var target : config.targets.stream().sorted(Comparator.comparing(t -> t.id)).toList()) {
                if (!target.includes(before)) continue;
                JdbcSchemaRecovery.requireSnapshotAcknowledged(connection, journal, target.id, snapshot, errorPrefix);
                var sink = JdbcSink.openSchemaReview(config.targetSettings(target, generation), connection);
                var destination = sink.reviewSchemaCut(connection, before, after, null, snapshot, sequence,
                        applying, false, false);
                destinations.put(target.id, destination);
                cuts.put(target.id, new SourceRecoveryApprovalProvider.ColumnCut(
                        destination.relation(), destination.nativeCutSha256()));
                sinks.put(target.id, sink);
            }
            return new SourceRecoveryApprovalProvider.ColumnTargets() {
                @Override public Map<String, SourceRecoveryApprovalProvider.ColumnCut> cuts() {
                    return Map.copyOf(cuts);
                }

                @Override public void apply() throws Exception {
                    for (var sink : sinks.entrySet())
                        sink.getValue().applyReviewedSchema(connection, before, after, null, destinations.get(sink.getKey()));
                }
            };
        }

        @Override public void requireSafeDdlSession(String errorPrefix) throws Exception {
            journal.schemaRecovery().requireSafeDdlSession(connection, errorPrefix);
        }

        @Override public void executeDdl(String statement) throws Exception {
            journal.ddl(connection, statement);
        }

        @Override public void verifyDeadline() { guard.verify(); }
    }
}
