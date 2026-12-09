package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TaskScopes;
import io.github.rivomesh.api.AnalyticalMaintenanceProvider;
import io.github.rivomesh.api.AnalyticalTargetProvider;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Keeps journal locks and durable receipt proofs inside the host. */
public final class AnalyticalReceiptMigration {
    private AnalyticalReceiptMigration() {}

    public record Result(String target, String generation, long acknowledged, String tableIdentity,
                         String checkpointSha256, String layout) {}

    public static AnalyticalMaintenanceProvider.Context context(PipelineConfig config, String targetId, String product) {
        return new MaintenanceContext(config, targetId, product);
    }

    private record MaintenanceContext(PipelineConfig config, String targetId, String product)
            implements AnalyticalMaintenanceProvider.Context {
        @Override public boolean singleTargetLocalJournal() {
            return "LOCAL".equals(config.journal.mode) && !config.journal.replicateLocalJournal
                    && config.targets.size() == 1;
        }

        @Override public AnalyticalMaintenanceProvider.Target target(String missing, String unsupported) {
            var target = config.targets.stream().filter(item -> item.id.equals(targetId)).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(missing));
            if (!product.equals(target.productId())) throw new IllegalArgumentException(unsupported);
            var scope = TaskScopes.target(config, target);
            var route = scope.routeCount() != null && scope.routeCount() == 1 && !scope.shardedRoute()
                    ? target.tableRoutes.getFirst() : null;
            var destination = route == null ? null
                    : new AnalyticalMaintenanceProvider.Route(route.targetNamespace(), route.targetTable());
            return new AnalyticalMaintenanceProvider.Target(scope, config.analyticalSettings(target, null),
                    target.providedAnalytical(), destination);
        }

        @Override public <T> T withDataCut(String prefix, boolean allowMaintenance, String maintenanceRequired,
                                           AnalyticalMaintenanceProvider.DataInspection<T> inspection) throws Exception {
            var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                    product, prefix + "_PROFILE_UNSUPPORTED");
            try (var fences = new TargetMigrationJournals()) {
                var locked = fences.lockDataLayoutCut(member, prefix, allowMaintenance);
                var cut = locked.cut();
                if (maintenanceRequired != null && !TargetDataMaintenance.active(cut.task()))
                    throw new IllegalStateException(maintenanceRequired);
                String generation = (String) cut.task().get("generation");
                var receipt = publicationReceipt(config, targetId, generation);
                requireReceiptAtCut(cut, receipt, prefix + "_CHECKPOINT_CHANGED");
                return inspection.inspect(new DataCut(fences, locked, receipt, generation,
                        config.analyticalSettings(member.target, generation),
                        TargetRecoveryCompatibility.maintenanceCode(product)));
            }
        }
    }

    private record DataCut(TargetMigrationJournals fences, TargetMigrationJournals.LockedCut locked,
                           JdbcPublicationStore.OfflineReceipt receipt, String generation,
                           AnalyticalTargetProvider.Settings settings, String maintenanceCode)
            implements AnalyticalMaintenanceProvider.DataCut {
        @Override public long sequence() { return receipt.sequence(); }
        @Override public String progress() { return receipt.progress(); }
        @Override public String receiptIdentity() { return receipt.identityHash(); }
        @Override public boolean maintenanceActive() { return TargetDataMaintenance.active(locked.cut().task()); }
        @Override public void verify() { fences.verify(); }
        @Override public void requireInactive() { TargetDataMaintenance.requireInactive(locked.cut().task()); }

        @Override public String checkpoint(String format, String nativeIdentity) {
            return digest(format, locked.cut(), nativeIdentity);
        }

        @Override public String originalCheckpoint(String format, String nativeIdentity, String intentDigest) {
            return digest(format, TargetDataMaintenance.originalCut(locked.cut(), intentDigest, maintenanceCode),
                    nativeIdentity);
        }

        private String digest(String format, TargetMigrationJournals.Cut cut, String nativeIdentity) {
            return Codec.sha256(Codec.encode(List.of(format, cut, receipt, nativeIdentity)));
        }

        @Override public void changeMaintenance(String intentDigest, boolean reserve) throws Exception {
            TargetDataMaintenance.change(locked, intentDigest, reserve, maintenanceCode);
        }
    }

    public static Result migrate(PipelineConfig config, String targetId, String product, String rollbackProof)
            throws Exception {
        String prefix = product + "_RECEIPT_MIGRATION";
        String changed = prefix + "_CHECKPOINT_CHANGED";
        if (rollbackProof != null && !rollbackProof.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(prefix + "_RECEIPT_INVALID");
        var member = TargetMigrationJournals.member(new TargetMigrationJournals.Subscription(config, targetId),
                product, prefix + "_PROFILE_UNSUPPORTED");
        if (member.target.providedAnalytical() || !AnalyticalTargets.operations(product).supportsReceiptMigration())
            throw new IllegalArgumentException(prefix + "_PROFILE_UNSUPPORTED");
        boolean forward = rollbackProof == null;
        // Reserve time for the native DDL and receipt verification before and after the rename.
        long renameMillis = receiptRenameMillis(member);
        long fenceMillis = Duration.ofSeconds(30).toMillis() + 2 * renameMillis;
        try (var fences = new TargetMigrationJournals()) {
            var cut = fences.lockCuts(Map.of(member.key(), member), prefix, fenceMillis).get(member.key());
            String generation = (String) cut.task().get("generation");
            var receipt = publicationReceipt(config, targetId, generation);
            requireReceiptAtCut(cut, receipt, changed);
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

    private static AnalyticalReceiptTable table(TargetMigrationJournals.Member member, String generation, boolean legacy)
            throws Exception {
        return AnalyticalTargets.operations(member.target.productId())
                .openReceiptTable(member.config.analyticalSettings(member.target, generation), legacy);
    }

    private static long receiptRenameMillis(TargetMigrationJournals.Member member) {
        var provider = AnalyticalTargets.operations(member.target.productId());
        var settings = member.config.analyticalSettings(member.target, null);
        return provider instanceof AnalyticalMaintenanceProvider maintenance
                ? maintenance.receiptRenameMillis(settings) : provider.legacyReceiptRenameMillis(settings);
    }

    private static void requireReceiptAtCut(TargetMigrationJournals.Cut cut, JdbcPublicationStore.OfflineReceipt receipt,
                                            String changed) {
        if (receipt.sequence() != cut.subscriber().acknowledged || receipt.progress() == null
                || receipt.identityHash() == null)
            throw new IllegalStateException(changed);
    }

    private static JdbcPublicationStore.OfflineReceipt publicationReceipt(PipelineConfig config,
            String target, String generation) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings());
             var connection = journal.connect()) {
            return new JdbcPublicationStore(journal,target,null).offlineReceipt(connection,generation);
        }
    }
}
