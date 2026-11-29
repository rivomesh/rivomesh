import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Exercises the real colocated journal and Rabbit publisher with deterministic source transactions. */
public final class RabbitPreparedAppendNative {
    private static final String UUID="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", GENERATION="fixture-generation";
    public static void main(String[] args)throws Exception{
        var config=PipelineConfig.load(Path.of(args[0]));
        var mode=args[1];
        if("ratis".equals(mode)){
            TargetAdditionNative.checkRatisApplyRecovery(config,PipelineConfig.load(Path.of(args[2])));
            System.out.println(Codec.encode(Map.of("status","PASS","voters",3,"owner","a","remoteEntry","b",
                    "wrongOwnerRejected",true,"vhostAliasRejected",true,"ownerReconciledWhileBrokerDown",true)));
            return;
        }
        var table=table();
        try(var journal=new JdbcJournal(config.journalSettings())){
            if("seed".equals(mode))journal.initialize(config.fingerprint(),GENERATION,config.subscribers());
            else journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var lease=journal.claim("native-rabbit-"+mode,30000,config.fingerprint());
            var sinks=new ArrayList<SinkAdapter>();
            try{
                if("seed".equals(mode)){
                    journal.saveSchema(lease,table);
                    journal.baseline(lease,position(1));
                    var baseline=journal.beginSnapshot(lease,"source",table,position(1));
                    journal.appendSnapshot(lease,baseline,0,List.of(List.of(Cell.value("1"))));
                    journal.finishSnapshot(lease,baseline);
                    while(!journal.seedIdentities(lease,table,journal.snapshot("source",table.id))){}
                }
                if("capture".equals(mode)){
                    require(journal.append(lease,transaction(table,Integer.parseInt(args[2])))==Integer.parseInt(args[2])-1,"New capture");
                    return;
                }
                var snapshot=journal.snapshot("source",table.id);
                if(config.targets.size()==2){
                    var start=journal.subscriptionStarts(lease,position(2));
                    require(position(2).equals(start.get("rabbit")),"Introduced native Rabbit starts at original cut");
                }
                for(var target:config.targets){
                    var subscription=journal.subscriptions().stream().filter(s->target.id.equals(s.id)).findFirst().orElseThrow();
                    var sink=PipelineSinks.open(config,target,GENERATION,journal,lease,subscription.acknowledged);
                    sinks.add(sink);
                    if(target.product==TargetProduct.RABBITMQ)
                        SnapshotDispatcher.prepareForChanges(lease,sink,List.of(table),()->{},new SubscriberFailure());
                    else SnapshotDispatcher.prepare(journal,lease,sink,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                }
                if("seed".equals(mode))require(journal.append(lease,transaction(table,2))==1,"Historical transaction");
                var dispatch=new FanoutDispatcher(journal,lease,sinks,Map.of(table.id,table),
                        record->journal.normalize(lease,record,Map.of(table.id,table),Map.of(table.id,snapshot.baseline),
                                (baseline,id)->MysqlCdcSource.coversRetainedPosition(baseline,position(Integer.parseInt(id.split(":")[1])))));
                int expected=config.targets.size();
                require(dispatch.drain(10)==expected,"Both sinks applied exactly one captured transaction: "+dispatch.states());
                if("seed".equals(mode))require(journal.collect(lease,10)==1,"Historical payload may be reclaimed");
                System.out.println(Codec.encode(Map.of("status","PASS","snapshot",snapshot.snapshotId,
                        "sequence",sinks.getLast().checkpoint().sequence,"confirmed",expected)));
            }finally{
                for(var sink:sinks)sink.close();
                journal.release(lease);
            }
        }
    }

    private static SourcePosition position(int ordinal){
        return new SourcePosition(1,"MYSQL","fixture-origins",Map.of("gtidSet",UUID+(ordinal==1?":1":":1-"+ordinal),
                "file","bin.000001","offset",Integer.toString(ordinal),"serverUuid",UUID));
    }

    private static TableSchema table(){
        var table=new TableSchema();
        table.database="origin";
        table.name="items";
        table.id=TableSchema.identity(table.database,"",table.name);
        table.primaryKey.add("id");
        var id=new TableSchema.Column();
        id.name="id";
        id.type=TableSchema.Type.INT64;
        id.nullable=false;
        table.columns.add(id);
        return table;
    }

    private static SourceTransaction transaction(TableSchema table,int ordinal){
        var transaction=new SourceTransaction();
        transaction.id=UUID+":"+ordinal;
        transaction.streamGeneration=GENERATION;
        transaction.position=position(ordinal);
        var change=new Change();
        change.eventId=transaction.id+":0";
        change.tableId=table.id;
        change.after=List.of(Cell.value(Integer.toString(ordinal)));
        change.operation=Change.Operation.INSERT;
        transaction.changes.add(change);
        return transaction;
    }

    private static void require(boolean valid,String reason){if(!valid)throw new AssertionError(reason);}
}
