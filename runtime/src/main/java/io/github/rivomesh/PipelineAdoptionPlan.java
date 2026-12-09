package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JournalStoreProvider.Maintenance;
import io.github.rivomesh.cdc.JournalStores;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.cdc.JdbcTargets;

import io.github.rivomesh.api.JdbcAdoptedUnique;
import io.github.rivomesh.api.JdbcWriterAdministration;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.FrozenSource;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.TargetAdoptionRead;
import io.github.rivomesh.cdc.TargetBaselineAdoption;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.SQLException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Observation and approval of an existing target baseline. */
final class PipelineAdoptionPlan {
    private static final int MAX_ROWS = 10_000;
    private static final int MAX_ROW_BYTES = 1024 * 1024;
    private static final long MAX_RETAINED_BYTES = 16L * 1024 * 1024;
    private static final long MAX_MILLIS = 30_000;

    private PipelineAdoptionPlan() {}

    static Map<String,Object> inspect(PipelineConfig config, String targetId, String expectedDigest) throws Exception {
        if (expectedDigest != null && !expectedDigest.matches("[a-f0-9]{64}")) {
            throw failure("ADOPTION_PLAN_DIGEST_INVALID");
        }
        PipelineConfig.Target target = profile(config, targetId);
        try (FrozenSource source = PipelineSources.openFrozen(config, null, MAX_MILLIS);
             TargetAdoptionRead destination = JdbcSink.adoptionRead(config.targetSettings(target, "adoption-plan"), MAX_MILLIS)) {
            Observation observed = observe(config, target, source, destination, expectedDigest, null);
            return Map.of("status", "ADOPTION_PLAN_OBSERVED", "observedAt", Instant.now().toString(),
                    "expectedDigestMatched", expectedDigest != null, "planSha256", observed.digest, "plan", observed.plan);
        } catch (Exception error) {
            throw sanitized(error);
        }
    }

    static Map<String,Object> execute(PipelineConfig config, String targetId, String table, String digest,
                                      String requestId, String actor, boolean exclusiveFreeze) throws Exception {
        if (!exclusiveFreeze) throw failure("ADOPTION_EXCLUSIVE_FREEZE_ACK_REQUIRED");
        PipelineConfig.Target target = profile(config, targetId);
        TargetBaselineAdoption.Approval approval = new TargetBaselineAdoption.Approval(table, digest, requestId, actor);
        TargetBaselineAdoption.Receipt receipt = null;
        boolean replayed = false;
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings());
             TargetBaselineAdoption bootstrap = JdbcSink.adoptionBootstrap(
                     config.targetSettings(target, "adoption-install"), journal, MAX_MILLIS)) {
            bootstrap.lock(approval);
            TargetBaselineAdoption.Replay replay = bootstrap.replay();
            if (replay != null) {
                verifyTargetRows(bootstrap, replay);
                receipt = replay.receipt();
                replayed = true;
            } else {
                try (FrozenSource source = PipelineSources.openFrozen(config, null, MAX_MILLIS)) {
                    Observation observed = observe(config, target, source, bootstrap.observation(), digest, table);
                    receipt = bootstrap.install(observed.table, observed.cut, observed.plan, observed.digest,
                            () -> verifyExecutionFreeze(source));
                }
            }
        } catch (Exception error) {
            if (receipt == null) throw sanitized(error);
        }
        return Map.of("status", "EXISTING_TARGET_ADOPTED", "acknowledged", true, "replayed", replayed,
                "resumeErrorGeneration", 1, "receipt", receipt);
    }

    static Map<String,Object> prepareWriter(PipelineConfig config, String targetId,
                                            TargetBaselineAdoption.Approval adoption,
                                            JdbcWriterAdministration.ReadinessApproval approval, boolean exclusiveFreeze) throws Exception {
        if (!exclusiveFreeze) throw failure("WRITER_READINESS_EXCLUSIVE_FREEZE_ACK_REQUIRED");
        PipelineConfig.Target target = profile(config, targetId);
        JdbcWriterAdministration.ReadinessOutcome outcome = null;
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings());
             TargetBaselineAdoption bootstrap = JdbcSink.adoptionBootstrap(
                     config.targetSettings(target, "writer-readiness"), journal, MAX_MILLIS)) {
            bootstrap.lock(adoption);
            TargetBaselineAdoption.Replay replay = bootstrap.replay();
            if (replay == null) throw failure("WRITER_READINESS_ADOPTED_CUT_REQUIRED");
            try (FrozenSource source = PipelineSources.openFrozen(config, null, MAX_MILLIS)) {
                verifyFrozenRows(config, replay, source);
                verifyTargetRows(bootstrap, replay);
                outcome = bootstrap.prepareWriter(approval, () -> verifyExecutionFreeze(source));
            }
        } catch (Exception error) {
            if (outcome == null) throw sanitized(error);
        }
        return Map.of("status", "TARGET_WRITER_READINESS_RECORDED", "acknowledged", true,
                "replayed", outcome.replayed(), "receipt", outcome.receipt(),
                "receiptSha256", Codec.sha256(Codec.encode(outcome.receipt())));
    }

    static Map<String,Object> restoreUnique(PipelineConfig config, String targetId,
                                            TargetBaselineAdoption.Approval adoption,
                                            JdbcAdoptedUnique.Approval approval, boolean exclusiveFreeze) throws Exception {
        if (!exclusiveFreeze) throw failure("ADOPTED_UNIQUE_EXCLUSIVE_FREEZE_ACK_REQUIRED");
        PipelineConfig.Target target = profile(config, targetId);
        JdbcAdoptedUnique.Outcome outcome = null;
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings());
             TargetBaselineAdoption bootstrap = JdbcSink.adoptionBootstrap(
                     config.targetSettings(target, "adopted-unique"), journal, MAX_MILLIS)) {
            bootstrap.lock(adoption);
            TargetBaselineAdoption.Replay replay = bootstrap.replay();
            if (replay == null) throw failure("ADOPTED_UNIQUE_CUT_REQUIRED");
            try (FrozenSource source = PipelineSources.openFrozen(config, null, MAX_MILLIS)) {
                verifyFrozenRows(config, replay, source);
                verifyTargetRows(bootstrap, replay);
                outcome = bootstrap.restoreUnique(approval, () -> verifyExecutionFreeze(source));
            }
        } catch (Exception error) {
            if (outcome == null) throw sanitized(error);
        }
        return Map.of("status", "ADOPTED_UNIQUE_RESTORED", "acknowledged", true,
                "replayed", outcome.replayed(), "receipt", outcome.receipt(),
                "receiptSha256", Codec.sha256(Codec.encode(outcome.receipt())));
    }

    static Map<String,Object> transitionWriter(PipelineConfig config, String targetId,
                                               TargetBaselineAdoption.Approval adoption, String readySha256,
                                               JdbcWriterAdministration.HandoffApproval approval, boolean exclusiveFreeze,
                                               boolean failback) throws Exception {
        if (!exclusiveFreeze) throw failure("TARGET_WRITER_EXCLUSIVE_FREEZE_ACK_REQUIRED");
        PipelineConfig.Target target = profile(config, targetId);
        JdbcWriterAdministration.HandoffOutcome outcome = null;
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings());
             TargetBaselineAdoption bootstrap = JdbcSink.adoptionBootstrap(
                     config.targetSettings(target, "writer-transition"), journal, MAX_MILLIS)) {
            bootstrap.lock(adoption);
            var transition = bootstrap.writerHandoff();
            TargetBaselineAdoption.Replay replay = transition.verifyBaseline(readySha256, approval, failback);
            try (FrozenSource source = PipelineSources.openFrozen(config, null, MAX_MILLIS)) {
                verifyFrozenRows(config, replay, source);
                verifyTargetRows(bootstrap, replay);
                outcome = transition.finish(approval, failback, () -> verifyExecutionFreeze(source));
            }
        } catch (Exception error) {
            if (outcome == null) throw sanitized(error);
        }
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("status", failback ? "TARGET_WRITER_REVOKED" : "TARGET_WRITER_AUTHORIZED");
        result.put("acknowledged", true);
        result.put("replayed", outcome.replayed());
        result.put("receipt", outcome.receipt());
        if (failback) result.put("resumeErrorGeneration", 2);
        return result;
    }

    private static void verifyFrozenRows(PipelineConfig config, TargetBaselineAdoption.Replay replay,
                                         FrozenSource source) throws Exception {
        source.verifyDurable();
        TableSchema table = source.singleTable(config.databases.get(0));
        if (!replay.receipt().sourceSha256().equals(Codec.sha256(Codec.encode(source.boundary())))
                || !replay.receipt().schemaSha256().equals(Codec.sha256(Codec.encode(table)))) {
            throw failure("WRITER_READINESS_SOURCE_CUT_CHANGED");
        }
        PipelineAdoptionPreview.RowComparison rows = comparison(table);
        source.scanRows(table, MAX_ROW_BYTES, MAX_ROWS, rows::source);
        if (rows.sourceRows() != replay.receipt().rows() || !rows.sourceDigest().equals(replay.receipt().rowsSha256())) {
            throw failure("WRITER_READINESS_SOURCE_ROWS_CHANGED");
        }
    }

    private static void verifyTargetRows(TargetBaselineAdoption bootstrap, TargetBaselineAdoption.Replay replay) throws Exception {
        PipelineAdoptionPreview.RowComparison rows = comparison(replay.table());
        bootstrap.observation().scan(replay.table(), MAX_ROW_BYTES, rows::source);
        if (rows.sourceRows() != replay.receipt().rows() || !rows.sourceDigest().equals(replay.receipt().rowsSha256())) {
            throw failure("ADOPTION_BOOTSTRAP_ROWS_CHANGED");
        }
    }

    private static PipelineConfig.Target profile(PipelineConfig config, String targetId) {
        PipelineConfig.Target target = config.targets.stream().filter(candidate -> candidate.id.equals(targetId))
                .findFirst().orElseThrow(() -> failure("ADOPTION_TARGET_UNKNOWN"));
        if (!config.supportsLegacyTask(LegacyTaskFeature.ADOPT_EXISTING_TARGET) || !"AUTO".equals(config.source.topology)
                || !config.source.nodes.isEmpty() || config.databases.size() != 1) {
            throw failure("ADOPTION_PLAN_SOURCE_PROFILE_UNSUPPORTED");
        }
        String database = config.databases.get(0);
        String schema = target.mappings.get(database);
        if (config.targets.size() != 1 || !JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.TARGET_ADOPTION) || schema == null
                || !JournalStores.supportsTargetMaintenance(config.journal, target.productId(), Maintenance.COLOCATED)
                || !target.url.equals(config.journal.url) || config.journal.writerAssignment != null
                || schema.equalsIgnoreCase(config.journal.namespace)
                || target.metadataSchema.equalsIgnoreCase(config.journal.namespace)) {
            throw failure("ADOPTION_PLAN_ATOMIC_BOOTSTRAP_PROFILE_REQUIRED");
        }

        return target;
    }

    private record Observation(TableSchema table, SourcePosition cut, Map<String,Object> plan, String digest) {}

    private static Observation observe(PipelineConfig config, PipelineConfig.Target target, FrozenSource source,
                                       TargetAdoptionRead destination, String expectedDigest, String lockedTable) throws Exception {
        String database = config.databases.get(0);
        String schema = target.mappings.get(database);
        source.verifyDurable();
        TableSchema table = source.singleTable(database);
        requireShape(table);
        if (lockedTable != null && !lockedTable.equals(table.name)) throw failure("ADOPTION_PLAN_CHANGED");
        if (destination.pin(List.of(table))) throw failure("ADOPTION_TARGET_CHECKPOINT_EXISTS");
        String targetEvidence = destination.planEvidence(table, config.journal.namespace);
        PipelineAdoptionPreview.RowComparison rows = comparison(table);
        source.scanRows(table, MAX_ROW_BYTES, MAX_ROWS, rows::source);
        String rowRoot = rows.sourceDigest();
        destination.scan(table, MAX_ROW_BYTES, rows::target);
        if (rows.sourceRows() == 0) throw failure("ADOPTION_PLAN_SOURCE_EMPTY");
        if (!rows.matched()) throw failure("ADOPTION_PLAN_ROWS_DIFFER");
        destination.verify();
        source.verifyDurable();
        Map<String,Object> plan = new LinkedHashMap<>();
        plan.put("formatVersion", 1);
        String profile = JdbcTargets.requireMaintenance(target.productId()).adoptionPlanProfile();
        if (profile == null) throw failure("ADOPTION_PLAN_ATOMIC_BOOTSTRAP_PROFILE_REQUIRED");
        plan.put("profile", profile);
        plan.put("pipelineId", config.pipelineId);
        plan.put("configurationSha256", config.fingerprint());
        plan.put("sourceTable", table.name);
        plan.put("sourceSchema", database);
        plan.put("sourcePositionSha256", Codec.sha256(Codec.encode(source.boundary())));
        plan.put("sourceSchemaSha256", Codec.sha256(Codec.encode(table)));
        plan.put("targetId", target.id);
        plan.put("targetSchema", schema);
        plan.put("targetMetadataSchema", target.metadataSchema);
        plan.put("journalNamespace", config.journal.namespace);
        plan.put("targetCatalogSha256", targetEvidence);
        plan.put("matchedRows", rows.sourceRows());
        plan.put("matchedRowsSha256", rowRoot);
        JdbcAdoptedUnique.Proposal unique = destination.proposedUnique(table);
        if (unique != null) plan.put("restoreUnique", unique);
        String digest = Codec.sha256(Codec.encode(plan));
        if (expectedDigest != null && !expectedDigest.equals(digest)) throw failure("ADOPTION_PLAN_CHANGED");

        return new Observation(table, source.boundary(), plan, digest);
    }

    private static PipelineAdoptionPreview.RowComparison comparison(TableSchema table) {
        return new PipelineAdoptionPreview.RowComparison(table, MAX_ROWS, MAX_ROW_BYTES, MAX_RETAINED_BYTES);
    }

    private static void verifyExecutionFreeze(FrozenSource source) {
        try {
            source.verifyDurable();
        } catch (IllegalStateException rejection) {
            throw rejection;
        } catch (SQLException | RuntimeException lost) {
            throw failure("ADOPTION_SOURCE_FENCE_LOST");
        }
    }

    private static IllegalStateException sanitized(Exception error) {
        if (error instanceof SQLException sql) return failure("SQL_" + sql.getSQLState());
        if (error instanceof InterruptedException) Thread.currentThread().interrupt();
        String code = error.getMessage();
        if (code != null && code.startsWith("UNIQUE_RESTORE_SOURCE_")) {
            code = "ADOPTION_PLAN_" + code.substring("UNIQUE_RESTORE_".length());
        }
        return failure(code);
    }

    private static void requireShape(TableSchema table) {
        if (table.primaryKey.size() != 1 || table.indexes.stream().anyMatch(index -> !"BTREE".equalsIgnoreCase(index.method)
                || index.descending.stream().anyMatch(Boolean.TRUE::equals))) {
            throw failure("ADOPTION_PLAN_SOURCE_INDEX_UNSUPPORTED");
        }
        for (TableSchema.Column column : table.columns) {
            if (table.primaryKey.contains(column.name) && !"bigint".equals(column.sourceType)) {
                throw failure("ADOPTION_PLAN_SOURCE_INDEX_UNSUPPORTED");
            }
            boolean supported = switch (column.type) {
                case INT64, JSON -> true;
                case STRING -> column.sourceType.startsWith("varchar(") && column.length > 0 && column.length <= 4000
                        && "utf8mb4_0900_bin".equals(column.collation);
                default -> false;
            };
            if (!supported || column.generationKind != null) throw failure("ADOPTION_PLAN_SOURCE_TYPE_UNSUPPORTED");
        }
    }

    private static IllegalStateException failure(String code) {
        return new IllegalStateException(code != null && code.matches("[A-Z][A-Z0-9_]{2,95}")
                ? code : "ADOPTION_PLAN_FAILED");
    }
}
