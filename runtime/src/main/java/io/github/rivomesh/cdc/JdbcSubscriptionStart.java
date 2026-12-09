package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.TreeMap;

import static io.github.rivomesh.cdc.JdbcJournal.execute;

/** Binds an initial CDC boundary to the existing task generation and subscription. */
final class JdbcSubscriptionStart {
    record Start(SourcePosition position,long excludedThrough) {}
    private JdbcSubscriptionStart() {}

    static void initialize(JdbcJournal journal,Connection c)throws Exception{
        String introductionColumns=journal.embeddedJournal()
                ?",previous_fingerprint VARCHAR(64),introduced_after BIGINT":"";
        journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table("subscription_start")
                +" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
                +"generation VARCHAR(128) NOT NULL,position_json "+journal.text()+" NOT NULL,position_hash VARCHAR(64) NOT NULL,"
                +"excluded_through BIGINT NOT NULL"+introductionColumns+","
                +"PRIMARY KEY(pipeline_id,subscription_id))");
    }

    static void introduced(JdbcJournal journal, Connection c, JournalStoreProvider.OfflineTargetAddition external,
                           String subscription, String generation, String previousFingerprint,
                           SourcePosition position, long sequence) throws Exception {
        if (external != null) {
            initialize(journal, c);
            external.prepareSubscriptionStart(c, journal.settings.namespace, journal.objectName("subscription_start"));
        }
        String encoded=Codec.encode(position);
        if(execute(c,"INSERT INTO "+journal.table("subscription_start")
                        +" (pipeline_id,subscription_id,generation,position_json,position_hash,excluded_through,previous_fingerprint,introduced_after)"
                        +" VALUES (?,?,?,?,?,?,?,?)",journal.settings.pipelineId,subscription,generation,encoded,
                Codec.sha256(encoded),sequence,previousFingerprint,sequence)!=1)
            throw new IllegalStateException("TARGET_ADDITION_START_CHANGED");
    }

    static void requireLocalIntroductionLayout(JdbcJournal journal,Connection c)throws SQLException{
        try(var query=c.prepareStatement("SELECT previous_fingerprint,introduced_after FROM "
                +journal.table("subscription_start")+" WHERE 1=0")){
            try(var rows=query.executeQuery()){
                if(rows.next())throw new IllegalStateException("TARGET_ADDITION_LOCAL_LAYOUT_REQUIRED");
            }
        }catch(SQLException missing){
            if(missing.getSQLState()!=null&&missing.getSQLState().startsWith("42"))
                throw new IllegalStateException("TARGET_ADDITION_LOCAL_LAYOUT_REQUIRED",missing);
            throw missing;
        }
    }

    static Start introduction(JdbcJournal journal,Connection c,String subscription,String generation,
                              String previousFingerprint,long lastSequence)throws SQLException{
        try(var query=c.prepareStatement("SELECT position_json,position_hash,excluded_through,introduced_after FROM "
                +journal.table("subscription_start")+" WHERE pipeline_id=? AND subscription_id=? AND generation=? AND previous_fingerprint=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,subscription);
            query.setString(3,generation);
            query.setString(4,previousFingerprint);
            try(var rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException("TARGET_ADDITION_PROVENANCE_MISSING");
                String encoded=rows.getString(1);
                long excluded=rows.getLong(3),introduced=rows.getLong(4);
                if(rows.wasNull()||introduced<0||introduced>excluded||excluded>lastSequence
                        ||!Codec.sha256(encoded).equals(rows.getString(2)))
                    throw new IllegalStateException("TARGET_ADDITION_START_CHANGED");
                return new Start(Codec.decode(encoded,SourcePosition.class),introduced);
            }
        }catch(SQLException missing){
            if("42703".equals(missing.getSQLState())||"42P01".equals(missing.getSQLState()))
                throw new IllegalStateException("TARGET_ADDITION_PROVENANCE_MISSING",missing);
            throw missing;
        }
    }

    static Map<String,Start> open(JdbcJournal journal,Journal.Lease lease,SourcePosition requested)throws Exception{
        var targets=journal.settings.incrementalOnlyTargets;
        if(targets.isEmpty())return Map.of();
        if(lease==null&&requested!=null)throw new JdbcJournal.Fenced();
        String pipeline=journal.settings.pipelineId;
        try(Connection c=journal.connect()){
            c.setAutoCommit(false);
            var job=lease==null?journal.locked(c):journal.fence(c,lease);
            var starts=new TreeMap<String,Start>();
            String generation=(String)job.get("generation");
            try(var query=c.prepareStatement("SELECT subscription_id,generation,position_json,position_hash,excluded_through FROM "
                    +journal.table("subscription_start")+" WHERE pipeline_id=?")){
                query.setString(1,pipeline);
                try(var rows=query.executeQuery()){
                    while(rows.next()){
                        String id=rows.getString(1),encoded=rows.getString(3);
                        if(!targets.contains(id)||!generation.equals(rows.getString(2))||!Codec.sha256(encoded).equals(rows.getString(4)))
                            throw new IllegalStateException("TARGET_START_POSITION_CHANGED");
                        long excludedThrough=rows.getLong(5);
                        if(excludedThrough<0||excludedThrough>=(long)job.get("next"))
                            throw new IllegalStateException("TARGET_START_SEQUENCE_CHANGED");
                        starts.put(id,new Start(Codec.decode(encoded,SourcePosition.class),excludedThrough));
                    }
                }
            }
            if(starts.isEmpty()&&requested!=null){
                String encoded=Codec.encode(requested),hash=Codec.sha256(encoded);
                for(String id:targets){
                    if(journal.subscription(c,id,true).acknowledged!=0)
                        throw new IllegalStateException("TARGET_START_POSITION_MISSING");
                    try(var evidence=c.prepareStatement("SELECT 1 FROM "+journal.table("publication")
                            +" WHERE pipeline_id=? AND subscription_id=?")){
                        evidence.setString(1,pipeline);
                        evidence.setString(2,id);
                        try(var rows=evidence.executeQuery()){
                            if(rows.next())throw new IllegalStateException("TARGET_START_POSITION_MISSING");
                        }
                    }
                    execute(c,"INSERT INTO "+journal.table("subscription_start")
                            +" (pipeline_id,subscription_id,generation,position_json,position_hash,excluded_through) VALUES (?,?,?,?,?,0)",
                            pipeline,id,generation,encoded,hash);
                    starts.put(id,new Start(requested,0));
                }
            }
            if(!starts.isEmpty()&&!starts.keySet().equals(targets))
                throw new IllegalStateException("TARGET_START_POSITION_MISSING");
            c.commit();
            return Map.copyOf(starts);
        }
    }

    static void acknowledgeBeforeStart(JdbcJournal journal,Journal.Lease lease,String id,long sequence)throws Exception{
        if(!journal.settings.incrementalOnlyTargets.contains(id))
            throw new IllegalArgumentException("TARGET_INCREMENTAL_MODE_REQUIRED");
        String pipeline=journal.settings.pipelineId;
        try(Connection c=journal.connect()){
            c.setAutoCommit(false);
            var job=journal.fence(c,lease);
            var subscription=journal.subscription(c,id,true);
            if(!"RUNNING".equals(subscription.state))throw new JdbcJournal.Paused();
            if(sequence!=Math.addExact(subscription.acknowledged,1)||sequence>(long)job.get("normalized"))
                throw new IllegalStateException("TARGET_START_SEQUENCE_CHANGED");
            String generation=(String)job.get("generation");
            String proof="SELECT 1 FROM "+journal.table("subscription_start")+" s JOIN "+journal.table("normalized")
                    +" n ON n.pipeline_id=s.pipeline_id AND n.stream_seq=? JOIN "+journal.table("log")
                    +" l ON l.pipeline_id=n.pipeline_id AND l.stream_seq=n.stream_seq AND l.payload_hash=n.raw_hash"
                    +" WHERE s.pipeline_id=? AND s.subscription_id=? AND s.generation=?";
            try(var ready=c.prepareStatement(proof)){
                ready.setLong(1,sequence);
                ready.setString(2,pipeline);
                ready.setString(3,id);
                ready.setString(4,generation);
                try(var rows=ready.executeQuery()){
                    if(!rows.next())throw new IllegalStateException("TARGET_START_SEQUENCE_CHANGED");
                }
            }
            if(execute(c,"UPDATE "+journal.table("publication")+" SET stream_seq=? WHERE pipeline_id=? AND subscription_id=?"
                        +" AND generation=? AND epoch=? AND stream_seq=? AND transaction_id IS NULL AND transaction_hash IS NULL",
                    sequence,pipeline,id,generation,lease.epoch,subscription.acknowledged)!=1)
                throw new IllegalStateException("TARGET_START_SEQUENCE_CHANGED");
            execute(c,"UPDATE "+journal.table("subscription")+" SET acknowledged=? WHERE pipeline_id=? AND subscription_id=?",
                    sequence,pipeline,id);
            if(execute(c,"UPDATE "+journal.table("subscription_start")+" SET excluded_through=? WHERE pipeline_id=?"
                    +" AND subscription_id=? AND generation=? AND excluded_through=?",
                    sequence,pipeline,id,generation,subscription.acknowledged)!=1)
                throw new IllegalStateException("TARGET_START_SEQUENCE_CHANGED");
            c.commit();
        }
    }
}
