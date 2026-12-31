package io.github.rivomesh;

import io.github.rivomesh.cdc.*;

/** Selects the destination's actual checkpoint and consistency protocol. */
public final class PipelineSinks {
    private PipelineSinks(){}
    public static SinkAdapter open(PipelineConfig config,PipelineConfig.Target target,String generation,JdbcJournal journal,
                                   Journal.Lease lease,long acknowledged)throws Exception{
        return open(config, target, generation, journal, lease, acknowledged, null, null);
    }

    static SinkAdapter open(PipelineConfig config, PipelineConfig.Target target, String generation, JdbcJournal journal,
                            Journal.Lease lease, long acknowledged, SourceAdapter source, FidelityPlan verified) throws Exception {
        if (StatefulTargets.supports(target.productId())) {
            boolean allowBootstrap = acknowledged == 0 && !journal.hasTargetSnapshotReceipt(target.id);
            return StatefulTargets.open(target.productId(), config.statefulSettings(target, generation),
                    new JdbcPublicationStore(journal, target.id, lease), allowBootstrap);
        }
        if (target.providedFile()) {
            var store = new JdbcPublicationStore(journal, target.id, lease);
            return PipelineFileSnapshots.openTarget(target, config.fingerprint(), store);
        }
        if (target.providedNative()) {
            var store = new JdbcPublicationStore(journal, target.id, lease);
            return PipelineNativeSnapshots.openTarget(target, config.fingerprint(), store);
        }
        if (CatalogSnapshots.hasCatalogTargetProfile(target.productId()))
            return CatalogSnapshots.target(target.productId()).openTarget(target.nativeSettings(config.fingerprint()),
                    new JdbcPublicationStore(journal,target.id,lease),Sql::retryable);
        boolean analyticalProvider = target.providedAnalytical();
        if (analyticalProvider || PipelineConfig.legacyAnalytical(target)) {
            int maximumMessageBytes = analyticalProvider ? 4 * 1024 * 1024 : PipelineConfig.v1AnalyticalMessageLimit(target);
            return MessageSink.analytical(target.productId(), config.analyticalSettings(target, generation),
                    new JdbcPublicationStore(journal, target.id, lease), maximumMessageBytes,
                    target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY);
        }
        if(target.product.messaging()){
            var store=new JdbcPublicationStore(journal,target.id,lease);
            if (MessagePublishers.usesNativeRelay(config, target))
                return MessagePublishers.openRelay(config, target, store, JdbcJournal.Fenced::new);
            return new MessageSink(target.id,target.mappings,store,()->{
                var skip=store.activeSkipNotice();
                if(skip!=null){
                    if(skip.terminalNotice!=null)MessageTerminalSkip.verifyRetained(config,target,skip.terminalNotice);
                    else DestinationGapNotice.verifyRetainedSkip(config,target,skip.nativeGapNotice);
                }
                return MessagePublishers.open(target,MessagePublishers.binding(config.pipelineId,target.id,generation));
            },target.messaging.maxMessageBytes,target.physicalMessageTarget()?config.publicationOwnershipGrant:null,
                    target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY);
        }
        var settings = config.targetSettings(target,generation);
        if (settings.nativePlan != null) {
            if (verified == null) throw new IllegalStateException("FIDELITY_INSPECTION_REQUIRED");
            settings.verifiedOutput = verified.output(target.id);
        }
        var sqlTarget = io.github.rivomesh.cdc.JdbcVendorProfiles.sqlTarget(target.productId());
        boolean selectableLayout = target.providedJdbc() || ReceiptMigrations.supports(target.productId()) || sqlTarget != null && sqlTarget.choosesReceiptLayout()
                || JdbcTargets.hasNativeReceiptLayout(target.productId())
                || target.product.usesProductSessionWriter();
        boolean existing = selectableLayout && (acknowledged > 0 || journal.hasTargetSnapshotReceipt(target.id));
        return JdbcSink.openWithSourceIdentity(settings, existing, source);
    }
}
