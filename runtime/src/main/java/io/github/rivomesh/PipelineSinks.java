package io.github.rivomesh;

import io.github.rivomesh.cdc.*;

/** Selects the destination's actual checkpoint and consistency protocol. */
public final class PipelineSinks {
    private PipelineSinks(){}
    public static SinkAdapter open(PipelineConfig config,PipelineConfig.Target target,String generation,JdbcJournal journal,
                                   Journal.Lease lease,long acknowledged)throws Exception{
        if(target.product==TargetProduct.GBASE_8A){
            var settings=config.gbase8aSettings(target,generation);
            return new Gbase8aSink(settings,new JdbcPublicationStore(journal,target.id,lease));
        }
        if(target.product==TargetProduct.HIVE)return new HiveSink(config.hiveSettings(target,generation),new JdbcPublicationStore(journal,target.id,lease),target.hive.maxMessageBytes);
        if (StatefulTargets.supports(target.productId())) {
            boolean allowBootstrap = acknowledged == 0 && !journal.hasTargetSnapshotReceipt(target.id);
            return StatefulTargets.open(target.productId(), config.statefulSettings(target, generation),
                    new JdbcPublicationStore(journal, target.id, lease), allowBootstrap);
        }
        if (target.providedFile()) {
            var store = new JdbcPublicationStore(journal, target.id, lease);
            return PipelineFileSnapshots.openTarget(target, config.fingerprint(), store);
        }
        if(target.product==TargetProduct.PARQUET)
            return new ParquetSnapshotSink(target,new JdbcPublicationStore(journal,target.id,lease),config.fingerprint());
        if(target.product==TargetProduct.APACHE_AGE)
            return new ApacheAgeSnapshotSink(target,new JdbcPublicationStore(journal,target.id,lease),config.fingerprint());
        if(target.product==TargetProduct.QDRANT)
            return new QdrantSnapshotSink(target,new JdbcPublicationStore(journal,target.id,lease),config.fingerprint());
        if(target.product==TargetProduct.OPENSEARCH)
            return new OpenSearchSnapshotSink(target,new JdbcPublicationStore(journal,target.id,lease),config.fingerprint());
        if(target.product==TargetProduct.STARROCKS)
            return new StarRocksSnapshotSink(target,new JdbcPublicationStore(journal,target.id,lease),config.fingerprint());
        if(target.providedAnalytical())return MessageSink.analytical(target.productId(),config.analyticalSettings(target,generation),
                new JdbcPublicationStore(journal,target.id,lease),4*1024*1024);
        if(target.product==TargetProduct.DORIS)return new DorisSink(config.dorisSettings(target,generation),new JdbcPublicationStore(journal,target.id,lease),target.doris.maxMessageBytes);
        if(target.product==TargetProduct.CLICKHOUSE)return new ClickHouseSink(config.clickHouseSettings(target,generation),
                new JdbcPublicationStore(journal,target.id,lease),target.clickhouse==null?4*1024*1024:target.clickhouse.maxMessageBytes,
                target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY);
        if(target.product.messaging()){
            var store=new JdbcPublicationStore(journal,target.id,lease);
            if("KAFKA".equals(config.effectiveSourceType()))return new KafkaRawSink(config,target,store);
            return new MessageSink(target.id,target.mappings,store,()->{
                var skip=store.activeSkipNotice();
                if(skip!=null){
                    if(skip.kafkaNotice!=null)KafkaTerminalSkip.verifyRetained(config,target,skip.kafkaNotice);
                    else DestinationGapNotice.verifyRetainedSkip(config,target,skip.nativeGapNotice);
                }
                return MessagePublishers.open(target,MessagePublishers.binding(config.pipelineId,target.id,generation));
            },target.messaging.maxMessageBytes,target.product==TargetProduct.KAFKA?config.kafkaPhysicalGrant:null,
                    target.effectiveSyncMode()==PipelineConfig.SyncMode.INCREMENTAL_ONLY);
        }
        var settings = config.targetSettings(target,generation);
        boolean selectableLayout = target.providedJdbc() || target.product == TargetProduct.DM || target.product == TargetProduct.GBASE_8S
                || target.product == TargetProduct.GAUSS || target.product == TargetProduct.GAUSSDB
                || target.product == TargetProduct.OCEANBASE;
        if (selectableLayout && (acknowledged > 0 || journal.hasTargetSnapshotReceipt(target.id)))
            return JdbcSink.existing(settings);
        return new JdbcSink(settings);
    }
}
