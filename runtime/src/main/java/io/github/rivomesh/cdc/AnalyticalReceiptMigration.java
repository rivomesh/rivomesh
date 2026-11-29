package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Fences the journal and checks the native receipt before renaming its physical table. */
public final class AnalyticalReceiptMigration {
    interface ReceiptTable extends AutoCloseable {
        boolean hasReceiptRoot() throws Exception;
        String verifyReceiptRoot(String progress, String expectedIdentity) throws Exception;
        void renameReceiptRoot(boolean destinationLegacy) throws Exception;
    }

    private AnalyticalReceiptMigration() {}

    static final String CLICKHOUSE_DATA_PLAN_FORMAT = "CLICKHOUSE_ATOMIC_DATA_LAYOUT_V1";
    private static final String CLICKHOUSE_DATA_REVIEW = "CLICKHOUSE_DATA_LAYOUT_REVIEW";

    static String legacyDataName(String name) {
        return "rm3_" + name.substring("rm_".length());
    }

    public record Result(String target, String generation, long acknowledged, String tableIdentity,
                         String checkpointSha256, String layout) {}

    public enum DataLayout { CURRENT, VIEW_AND_METADATA_PLAN_REQUIRED, NAME_COLLISION }

    public record DataCollision(String name, String identity, String definitionSha256) {}

    public record DataRelation(String namespace, String viewName, String viewIdentity, String dataNamespace,
                               String dataName, String dataIdentity, String currentDataName, DataLayout status,
                               String dataDefinitionSha256, String viewDefinitionSha256, String schemaRecordId,
                               String schemaRecordSha256, String plannedViewQuerySha256, DataCollision collision) {}

    public record DataReview(String target, String generation, long acknowledged, String receiptTableIdentity,
                             List<DataRelation> relations, String planFormat, String checkpointSha256,
                             String planSha256) {}

    /** Checks materialization identities and dependencies at the stopped task's durable receipt. */
    public static DataReview reviewClickHouseData(PipelineConfig config, String targetId) throws Exception {
        return withClickHouseData(config, targetId, false, (fences, cut, receipt, materializer, identity, generation) -> {
            var relations = materializer.reviewDataLayout(fences::verify);
            String checkpoint = dataCheckpoint(cut, receipt, identity);
            return new DataReview(targetId, generation, receipt.sequence(), identity, relations,
                    CLICKHOUSE_DATA_PLAN_FORMAT, checkpoint, dataPlanDigest(checkpoint, relations));
        }, (result, locked) -> result);
    }

    public static ClickHouseDataLayoutRecovery.Report reviewClickHouseRecovery(PipelineConfig config, String targetId,
            ClickHouseDataLayoutRecovery.Intent intent) throws Exception {
        return reviewClickHouseRecovery(config, targetId, intent, (report, locked) -> report);
    }

    /** Derives a draft from the pinned catalog and registration at the same original durable cut. */
    public static ClickHouseDataLayoutRecovery.Intent draftClickHouseRecovery(PipelineConfig config, String targetId) throws Exception {
        requireMaintenanceProfile(config);
        return withClickHouseData(config, targetId, false, (fences, cut, receipt, materializer, identity, generation) -> {
            var relations = materializer.reviewDataLayout(fences::verify);
            String checkpoint = dataCheckpoint(cut, receipt, identity);
            var review = new DataReview(targetId, generation, receipt.sequence(), identity, relations,
                    CLICKHOUSE_DATA_PLAN_FORMAT, checkpoint, dataPlanDigest(checkpoint, relations));
            var intent = materializer.draftDataRecovery(review, fences::verify);
            var relation = ClickHouseDataLayoutRecovery.validate(intent);
            var verified = inspectClickHouseRecovery(intent, relation, fences, cut, receipt, materializer,
                    identity, generation, targetId);
            if (verified.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_DRAFT_CATALOG_CHANGED");
            return intent;
        }, (intent, locked) -> intent);
    }

    /** Saves approval evidence while the journal is still fenced and the original objects are observable. */
    public static ClickHouseDataLayoutRecovery.Report sealClickHouseRecovery(PipelineConfig config, String targetId,
            ClickHouseDataLayoutRecovery.Intent intent, String approvedDigest, Path output) throws Exception {
        if (!ClickHouseDataLayoutRecovery.intentDigest(intent).equals(approvedDigest))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_RECOVERY_APPROVAL_MISMATCH");
        return reviewClickHouseRecovery(config, targetId, intent, (report, locked) -> {
            if (report.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_SEAL_REQUIRES_ORIGINAL_STATE");
            ClickHouseDataMaintenance.requireInactive(locked.cut().task());
            ClickHouseDataLayoutRecovery.writeSeal(output, intent, approvedDigest);
            return report;
        });
    }

    public static ClickHouseDataLayoutRecovery.Report updateClickHouseRecoveryMaintenance(PipelineConfig config,
            String targetId, Path sealedIntent, String approvedDigest, boolean reserve) throws Exception {
        requireMaintenanceProfile(config);
        var intent = ClickHouseDataLayoutRecovery.readSealedIntent(sealedIntent);
        if (!ClickHouseDataLayoutRecovery.intentDigest(intent).equals(approvedDigest))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_RECOVERY_APPROVAL_MISMATCH");
        return reviewClickHouseRecovery(config, targetId, intent, (report, locked) -> {
            if (report.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                throw new IllegalStateException("CLICKHOUSE_DATA_MAINTENANCE_REQUIRES_ORIGINAL_STATE");
            ClickHouseDataMaintenance.change(locked, approvedDigest, reserve);
            return report.withMaintenance(reserve);
        });
    }

    public static ClickHouseDataQuiescence.Report observeClickHouseRecoveryQuiescence(PipelineConfig config,
            String targetId, Path sealedIntent, String observer, String observerPassword) throws Exception {
        requireMaintenanceProfile(config);
        var target = config.targets.getFirst();
        if (target.product != TargetProduct.CLICKHOUSE || !"http".equals(URI.create(target.url).getScheme()))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_QUIESCENCE_PROFILE_UNSUPPORTED");
        if (observer == null || observer.isBlank() || observerPassword == null || observer.equals(target.username))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_QUIESCENCE_SEPARATE_OBSERVER_REQUIRED");
        var intent = ClickHouseDataLayoutRecovery.readSealedIntent(sealedIntent);
        var relation = ClickHouseDataLayoutRecovery.validate(intent);
        var credentials = new QuiescenceCredentials(observer, observerPassword);
        return withClickHouseData(config, targetId, true, credentials,
                (fences, cut, receipt, materializer, identity, generation) -> {
                    materializer.verifyDataQuiescenceProfile(observer, fences::verify);
                    var first = materializer.observeDataQuiescence(target.username, relation, fences::verify);
                    var recovered = inspectClickHouseRecovery(intent, relation, fences, cut, receipt, materializer,
                            identity, generation, targetId);
                    if (recovered.state() != ClickHouseDataLayoutRecovery.State.ORIGINAL)
                        throw new IllegalStateException("CLICKHOUSE_DATA_QUIESCENCE_REQUIRES_ORIGINAL_STATE");
                    var last = materializer.observeDataQuiescence(target.username, relation, fences::verify);
                    return ClickHouseDataQuiescence.review(recovered, first, last);
                }, (report, locked) -> report);
    }

    private static void requireMaintenanceProfile(PipelineConfig config) {
        if (!"LOCAL".equals(config.journal.mode) || config.journal.replicateLocalJournal || config.targets.size() != 1)
            throw new IllegalArgumentException("CLICKHOUSE_DATA_MAINTENANCE_PROFILE_UNSUPPORTED");
    }

    private static ClickHouseDataLayoutRecovery.Report reviewClickHouseRecovery(PipelineConfig config, String targetId,
            ClickHouseDataLayoutRecovery.Intent intent, DataConfirmation<ClickHouseDataLayoutRecovery.Report> confirmation)
            throws Exception {
        var relation = ClickHouseDataLayoutRecovery.validate(intent);
        return withClickHouseData(config, targetId, true, (fences, cut, receipt, materializer, identity, generation) ->
                inspectClickHouseRecovery(intent, relation, fences, cut, receipt, materializer, identity, generation, targetId),
                confirmation);
    }

    private static ClickHouseDataLayoutRecovery.Report inspectClickHouseRecovery(ClickHouseDataLayoutRecovery.Intent intent,
            DataRelation relation, TargetMigrationJournals fences, TargetMigrationJournals.Cut cut,
            JdbcPublicationStore.OfflineReceipt receipt, ClickHouseMaterializer materializer,
            String identity, String generation, String targetId) throws Exception {
        var original = ClickHouseDataMaintenance.originalCut(cut, ClickHouseDataLayoutRecovery.intentDigest(intent));
        String checkpoint = dataCheckpoint(original, receipt, identity);
        ClickHouseDataLayoutRecovery.Observation observation = null;
        if (checkpoint.equals(intent.review().checkpointSha256())) {
            var first = materializer.observeDataRecovery(intent, relation, fences::verify);
            var last = materializer.observeDataRecovery(intent, relation, fences::verify);
            if (first.equals(last)) observation = last;
        }
        return ClickHouseDataLayoutRecovery.report(intent, targetId, generation, receipt.sequence(), identity,
                checkpoint, observation).withMaintenance(ClickHouseDataMaintenance.active(cut.task()));
    }

    static String dataPlanDigest(String checkpoint, List<DataRelation> relations) {
        return Codec.sha256(Codec.encode(List.of(CLICKHOUSE_DATA_PLAN_FORMAT, checkpoint, relations)));
    }

    private static String dataCheckpoint(TargetMigrationJournals.Cut cut, JdbcPublicationStore.OfflineReceipt receipt,
                                         String receiptIdentity) {
        return Codec.sha256(Codec.encode(List.of(CLICKHOUSE_DATA_PLAN_FORMAT, cut, receipt, receiptIdentity)));
    }

    @FunctionalInterface private interface DataInspection<T> {
        T read(TargetMigrationJournals fences, TargetMigrationJournals.Cut cut, JdbcPublicationStore.OfflineReceipt receipt,
               ClickHouseMaterializer materializer, String receiptIdentity, String generation) throws Exception;
    }

    @FunctionalInterface private interface DataConfirmation<T> {
        T afterReceiptCheck(T result, TargetMigrationJournals.LockedCut locked) throws Exception;
    }

    private record QuiescenceCredentials(String user, String password) {}

    private static <T> T withClickHouseData(PipelineConfig config, String targetId, boolean allowMaintenance,
                                            DataInspection<T> inspection, DataConfirmation<T> confirmation) throws Exception {
        return withClickHouseData(config, targetId, allowMaintenance, null, inspection, confirmation);
    }

    private static <T> T withClickHouseData(PipelineConfig config, String targetId, boolean allowMaintenance,
                                            QuiescenceCredentials observer,
                                            DataInspection<T> inspection, DataConfirmation<T> confirmation) throws Exception {
        String prefix = CLICKHOUSE_DATA_REVIEW;
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                TargetProduct.CLICKHOUSE, prefix + "_PROFILE_UNSUPPORTED");
        if (member.target.clickhouse.keeperReplicas > 0)
            throw new IllegalArgumentException(prefix + "_PROFILE_UNSUPPORTED");

        try (var fences = new TargetMigrationJournals()) {
            var locked = fences.lockClickHouseCut(member, prefix, allowMaintenance);
            var cut = locked.cut();
            if (observer != null && !ClickHouseDataMaintenance.active(cut.task()))
                throw new IllegalStateException("CLICKHOUSE_DATA_QUIESCENCE_MAINTENANCE_REQUIRED");
            String generation = (String) cut.task().get("generation");
            var receipt = publicationReceipt(config, targetId, generation);
            if (receipt.sequence() != cut.subscriber().acknowledged || receipt.progress() == null
                    || receipt.identityHash() == null)
                throw new IllegalStateException(prefix + "_CHECKPOINT_CHANGED");

            var settings = config.clickHouseSettings(member.target, generation);
            if (observer != null) {
                settings.http.username = observer.user();
                settings.http.password = observer.password();
                settings.http.closeConnectionAfterRequest = true;
            }
            settings.http.connectTimeoutMillis = Math.min(settings.http.connectTimeoutMillis, 2000);
            settings.http.requestTimeoutMillis = Math.min(settings.http.requestTimeoutMillis, 3000);
            try (var materializer = new ClickHouseMaterializer(settings)) {
                fences.verify();
                String identity = materializer.verifyReceiptRoot(receipt.progress(), receipt.identityHash());
                T result = inspection.read(fences, cut, receipt, materializer, identity, generation);
                fences.verify();
                materializer.recheckDataReviewReceipt();
                fences.verify();
                result = confirmation.afterReceiptCheck(result, locked);
                fences.verify();
                return result;
            }
        }
    }

    public static Result migrate(PipelineConfig config, String targetId, TargetProduct product, String rollbackProof)
            throws Exception {
        String prefix = product.name() + "_RECEIPT_MIGRATION";
        String changed = prefix + "_CHECKPOINT_CHANGED";
        if (rollbackProof != null && !rollbackProof.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(prefix + "_RECEIPT_INVALID");
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                product, prefix + "_PROFILE_UNSUPPORTED");
        boolean forward = rollbackProof == null;
        // The synchronous Hive DDL may spend a query timeout and one socket read waiting for its result.
        int querySeconds = product == TargetProduct.HIVE ? member.target.hive.queryTimeoutSeconds : 0;
        long renameMillis = querySeconds == 0 ? 0 : Duration.ofSeconds(
                querySeconds + Math.max(5, Math.min(120, querySeconds))).toMillis();
        if (product == TargetProduct.CLICKHOUSE && member.target.clickhouse.keeperReplicas > 0) {
            var http = member.target.clickhouse;
            renameMillis = (long) http.connectTimeoutMillis + 2L * http.requestTimeoutMillis;
        }
        long fenceMillis = Duration.ofSeconds(30).toMillis() + 2 * renameMillis;
        try (var fences = new TargetMigrationJournals()) {
            var cut = fences.lockCuts(Map.of(member.key(), member), prefix, fenceMillis).get(member.key());
            String generation = (String) cut.task().get("generation");
            var receipt = publicationReceipt(config, targetId, generation);
            if (receipt.sequence() != cut.subscriber().acknowledged || receipt.progress() == null
                    || receipt.identityHash() == null)
                throw new IllegalStateException(changed);
            try (var from = table(member, generation, forward);
                 var to = table(member, generation, !forward)) {
                boolean before = from.hasReceiptRoot(), after = to.hasReceiptRoot();
                if (before && after) throw new IllegalStateException(prefix + "_NAME_COLLISION");
                if (!before && !after) throw new IllegalStateException(prefix + "_LAYOUT_NOT_FOUND");
                var visible = before ? from : to;
                String identity = visible.verifyReceiptRoot(receipt.progress(), receipt.identityHash());
                String proof = Codec.sha256(Codec.encode(List.of(cut, receipt, identity)));
                if (!forward && !proof.equals(rollbackProof)) throw new IllegalStateException(changed);
                fences.verify();
                if (before) {
                    fences.verify(renameMillis);
                    from.renameReceiptRoot(!forward);
                    if (from.hasReceiptRoot() || !identity.equals(to.verifyReceiptRoot(receipt.progress(), receipt.identityHash())))
                        throw new IllegalStateException(changed);
                }
                fences.verify();
                return new Result(targetId, generation, receipt.sequence(), identity, proof, forward ? "CURRENT" : "LEGACY");
            }
        }
    }

    private static ReceiptTable table(TargetMigrationJournals.Member member, String generation, boolean legacy)
            throws Exception {
        return switch(member.target.product) {
            case CLICKHOUSE -> new ClickHouseMaterializer(member.config.clickHouseSettings(member.target,generation),legacy);
            case DORIS -> new DorisMaterializer(member.config.dorisSettings(member.target,generation),legacy);
            case HIVE -> new HiveMaterializer(member.config.hiveSettings(member.target,generation),legacy);
            default -> throw new IllegalArgumentException("TARGET_RECEIPT_MIGRATION_PROFILE_UNSUPPORTED");
        };
    }

    private static JdbcPublicationStore.OfflineReceipt publicationReceipt(PipelineConfig config,
            String target, String generation) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings());
             var connection = journal.connect()) {
            return new JdbcPublicationStore(journal,target,null).offlineReceipt(connection,generation);
        }
    }
}
