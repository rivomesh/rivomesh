package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.*;
import static io.github.rivomesh.cdc.JdbcJournal.execute;

/** Local-journal receipts for at-least-once event destinations; not a broker transaction claim. */
public final class JdbcPublicationStore implements PublicationStore, PublicationReceiptProtocol.ReceiptStore {
    record OfflineReceipt(long sequence, String transactionId, String transactionHash, String progress, String identityHash) {}
    enum OfflineStart { UNPROVEN, UNBOUND, IDENTITY_PINNED, ADVANCED }
    private final JdbcJournal journal;
    private final Journal.Lease lease;
    private final String subscription,pipeline;
    public JdbcPublicationStore(JdbcJournal journal,String subscription,Journal.Lease lease){this.journal=journal;this.subscription=subscription;this.lease=lease;pipeline=journal.settings.pipelineId;}
    static void initialize(JdbcJournal j,Connection c)throws Exception{
        j.ddl(c,"CREATE TABLE IF NOT EXISTS "+j.table("publication")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),transaction_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id))");
        j.ddl(c,"CREATE TABLE IF NOT EXISTS "+j.table("publication_schema")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,schema_version INTEGER NOT NULL,payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY(pipeline_id,subscription_id,table_id,schema_version))");
        j.ddl(c,"CREATE TABLE IF NOT EXISTS "+j.table("publication_snapshot")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36) NOT NULL,run_state VARCHAR(16) NOT NULL,next_part INTEGER NOT NULL,row_count BIGINT NOT NULL,last_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id))");
        j.ddl(c,"CREATE TABLE IF NOT EXISTS "+j.table("publication_transport")+" (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL,payload VARCHAR(2048) NOT NULL,PRIMARY KEY(pipeline_id,subscription_id))");
    }
    private String t(String table){return journal.table(table);}
    OfflineReceipt offlineReceipt(Connection connection, String generation) throws Exception {
        var checkpoint=checkpoint(connection);
        String identity=null;
        try(var query=connection.prepareStatement("SELECT payload_hash FROM "+t("publication_schema")
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id='_transport' AND schema_version=0")){
            query.setString(1,pipeline);
            query.setString(2,subscription);
            try(var rows=query.executeQuery()){
                if(rows.next())identity=rows.getString(1);
            }
        }
        return new OfflineReceipt(checkpoint.sequence,checkpoint.transactionId,checkpoint.transactionHash,
                progress(connection,generation),identity);
    }
    @Override public String pipelineId(){return pipeline;}
    @Override public String generation()throws Exception{return (String)journal.status().get("generation");}
    private Map<String,Object> fence(Connection c,long epoch)throws Exception{
        Map<String,Object> job=lease==null?journal.locked(c):journal.fence(c,lease);
        if((long)job.get("epoch")!=epoch)throw new JdbcJournal.Fenced();
        if(lease==null&&"RUNNING".equals(job.get("state")))throw new IllegalStateException("CONTROL_FENCE_REQUIRES_PAUSE");
        boolean exists=false;for(Journal.Subscription sub:journal.subscriptions(c))if(subscription.equals(sub.id)){exists=true;if(lease!=null&&!"RUNNING".equals(sub.state))throw new JdbcJournal.Paused();}if(!exists)throw new IllegalArgumentException("SUBSCRIPTION_NOT_FOUND");return job;
    }
    @Override public void check(long epoch)throws Exception{try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);c.rollback();}}
    void recordAttempt(long epoch,long sequence,String projectedHash,JdbcPublicationAttempt.State state)throws Exception{
        if(!journal.settings.publicationAttemptTargets.contains(subscription))return;
        try(Connection c=journal.connect()){
            c.setAutoCommit(false);
            String generation=(String)fence(c,epoch).get("generation");
            var checkpoint=checkpoint(c);
            if(checkpoint.epoch!=epoch||sequence!=Math.addExact(checkpoint.sequence,1))
                throw new IllegalStateException("PUBLICATION_ATTEMPT_CUT_CHANGED");
            JdbcPublicationAttempt.record(journal,c,subscription,generation,checkpoint.sequence,projectedHash,state);
            c.commit();
        }
    }
    void beforeSend(long epoch,List<ConfirmedPublisher.Message> messages)throws Exception{
        if(!journal.hasPublicationHistoryOrigin()||!journal.settings.publicationEvidenceTargets.contains(subscription))return;
        try(Connection c=journal.connect()){
            c.setAutoCommit(false);
            if(lease==null)throw new JdbcJournal.Fenced();
            Map<String,Object> job=fence(c,epoch);
            PublicationReceiptProtocol.require().beforeSend(new JdbcPublicationEvidenceAccess(journal),c,subscription,(String)job.get("generation"),epoch,messages);
            c.commit();
        }
    }
    private String progress(Connection c,String generation)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT generation,payload FROM "+t("publication_transport")+" WHERE pipeline_id=? AND subscription_id=?")){p.setString(1,pipeline);p.setString(2,subscription);try(ResultSet rs=p.executeQuery()){if(!rs.next())return null;if(!generation.equals(rs.getString(1)))throw new IllegalStateException("PUBLICATION_GENERATION_MISMATCH");return rs.getString(2);}}
    }
    @Override public String progress()throws Exception{String generation=generation();try(Connection c=journal.connect()){return progress(c,generation);}}

    /** A positive offline start cursor can exist before this subscription has published anything. */
    OfflineStart introducedOfflineStart(long epoch) throws Exception {
        return introducedOfflineStart(epoch,false);
    }

    OfflineStart localIntroduction(long epoch) throws Exception {
        return introducedOfflineStart(epoch,true);
    }

    private OfflineStart introducedOfflineStart(long epoch,boolean localJournal) throws Exception {
        if (lease == null || !journal.settings.incrementalOnlyTargets.contains(subscription)) {
            return OfflineStart.UNPROVEN;
        }
        try (Connection connection = journal.connect()) {
            if (localJournal ? !journal.embeddedJournal() : !journal.supportsPhysicalPublication(connection)) {
                return OfflineStart.UNPROVEN;
            }
            connection.setAutoCommit(false);
            var job = fence(connection, epoch);
            String proof = """
                    SELECT s.previous_fingerprint, s.position_json, s.position_hash, i.payload_hash,
                           (s.introduced_after=s.excluded_through
                           AND p.stream_seq=s.introduced_after AND a.acknowledged=p.stream_seq
                           AND p.transaction_id IS NULL AND p.transaction_hash IS NULL
                           AND NOT EXISTS (SELECT 1 FROM %s m WHERE m.pipeline_id=s.pipeline_id
                               AND m.subscription_id=s.subscription_id AND m.schema_version>0)
                           AND NOT EXISTS (SELECT 1 FROM %s b WHERE b.pipeline_id=s.pipeline_id
                               AND b.subscription_id=s.subscription_id)
                           AND NOT EXISTS (SELECT 1 FROM %s r WHERE r.pipeline_id=s.pipeline_id
                               AND r.subscription_id=s.subscription_id)) AS unpublished
                      FROM %s s
                      JOIN %s p ON p.pipeline_id=s.pipeline_id AND p.subscription_id=s.subscription_id
                      JOIN %s a ON a.pipeline_id=s.pipeline_id AND a.subscription_id=s.subscription_id
                      LEFT JOIN %s i ON i.pipeline_id=s.pipeline_id AND i.subscription_id=s.subscription_id
                          AND i.table_id='_transport' AND i.schema_version=0
                     WHERE s.pipeline_id=? AND s.subscription_id=? AND s.generation=?
                       AND p.generation=s.generation AND p.epoch=?
                       AND s.introduced_after>=0
                    """.formatted(t("publication_schema"), t("publication_snapshot"), t("publication_transport"),
                    t("subscription_start"), t("publication"), t("subscription"), t("publication_schema"));
            try (var query = connection.prepareStatement(proof)) {
                query.setString(1, pipeline);
                query.setString(2, subscription);
                query.setString(3, (String) job.get("generation"));
                query.setLong(4, epoch);
                try (var row = query.executeQuery()) {
                    if (row.next()) {
                        String fingerprint = row.getString(1);
                        if (fingerprint != null && fingerprint.matches("[a-f0-9]{64}")
                                && Codec.sha256(row.getString(2)).equals(row.getString(3))) {
                            if (!row.getBoolean(5)) return OfflineStart.ADVANCED;
                            return row.getString(4) == null ? OfflineStart.UNBOUND : OfflineStart.IDENTITY_PINNED;
                        }
                    }
                }
            } catch (SQLException missing) {
                // Older journals can lack the optional offline introduction columns.
                if (!"42703".equals(missing.getSQLState())
                        && !(localJournal && Set.of(42102,42122).contains(missing.getErrorCode()))) throw missing;
            }
            return OfflineStart.UNPROVEN;
        }
    }

    @Override public void progress(long epoch,String expected,String confirmed)throws Exception{
        if(confirmed==null||confirmed.isEmpty()||confirmed.length()>2048)throw new IllegalArgumentException("PUBLICATION_TRANSPORT_PROGRESS_INVALID");
        try(Connection c=journal.connect()){c.setAutoCommit(false);Map<String,Object> job=fence(c,epoch);String generation=(String)job.get("generation"),previous=progress(c,generation);
            if(!Objects.equals(previous,expected))throw new IllegalStateException("PUBLICATION_TRANSPORT_PROGRESS_CHANGED");
            if(previous==null)execute(c,"INSERT INTO "+t("publication_transport")+" (pipeline_id,subscription_id,generation,payload) VALUES (?,?,?,?)",pipeline,subscription,generation,confirmed);
            else execute(c,"UPDATE "+t("publication_transport")+" SET payload=? WHERE pipeline_id=? AND subscription_id=?",confirmed,pipeline,subscription);c.commit();}
    }
    @Override public void identity(long epoch,String identity)throws Exception{
        if(identity==null||identity.isEmpty())throw new IllegalArgumentException("BROKER_IDENTITY_REQUIRED");String hash=Codec.sha256(identity);
        // Real table versions start at one. Version zero is a reserved transport binding.
        try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);String previous=null;
            try(PreparedStatement p=c.prepareStatement("SELECT payload_hash FROM "+t("publication_schema")+" WHERE pipeline_id=? AND subscription_id=? AND table_id='_transport' AND schema_version=0")){p.setString(1,pipeline);p.setString(2,subscription);try(ResultSet rs=p.executeQuery()){if(rs.next())previous=rs.getString(1);}}
            if(previous==null)execute(c,"INSERT INTO "+t("publication_schema")+" (pipeline_id,subscription_id,table_id,schema_version,payload_hash) VALUES (?,?,'_transport',0,?)",pipeline,subscription,hash);
            else if(!previous.equals(hash))throw new IllegalStateException("BROKER_IDENTITY_CHANGED");c.commit();
        }
    }
    private SinkAdapter.Checkpoint checkpoint(Connection c)throws Exception{
        var checkpoint=new SinkAdapter.Checkpoint();
        try(PreparedStatement p=c.prepareStatement("SELECT epoch,stream_seq,transaction_id,transaction_hash FROM "+t("publication")+" WHERE pipeline_id=? AND subscription_id=?")){
            p.setString(1,pipeline);p.setString(2,subscription);
            try(ResultSet rs=p.executeQuery()){
                if(rs.next()){
                    checkpoint.epoch=rs.getLong(1);
                    checkpoint.sequence=rs.getLong(2);
                    checkpoint.transactionId=rs.getString(3);
                    checkpoint.transactionHash=rs.getString(4);
                }
            }
        }
        if(journal.settings.publicationAttemptTargets.contains(subscription))
            return JdbcPublicationAttempt.logicalCheckpoint(journal,c,subscription,checkpoint);
        return checkpoint;
    }
    @Override public SinkAdapter.Checkpoint checkpoint()throws Exception{
        try(Connection c=journal.connect()){
            if(!journal.settings.publicationAttemptTargets.contains(subscription))return checkpoint(c);
            c.setAutoCommit(false);
            journal.locked(c);
            var checkpoint=checkpoint(c);
            c.rollback();
            return checkpoint;
        }
    }
    public io.github.rivomesh.recovery.SkipReceipt activeSkipNotice()throws Exception{
        if(!journal.settings.publicationAttemptTargets.contains(subscription))return null;
        try(Connection c=journal.connect();var deadline=new RepairConnectionGuard(c,10000)){
            c.setAutoCommit(false);
            var job=journal.locked(c);
            var checkpoint=checkpoint(c);
            if(checkpoint.skipOperation==null){
                c.rollback();
                return null;
            }
            var receipt=JdbcSkipJournal.verifyCheckpoint(journal,c,job,subscription,checkpoint);
            if(receipt.nativeGapNotice==null&&receipt.terminalNotice==null)throw new IllegalStateException("MESSAGE_SKIP_RECEIPT_INVALID");
            deadline.verify();
            c.rollback();
            return receipt;
        }
    }
    @Override public RuntimeException fenced(){return new JdbcJournal.Fenced();}
    @Override public SinkAdapter.Checkpoint activate(long epoch)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);Map<String,Object> job=fence(c,epoch);
            boolean exists;try(PreparedStatement p=c.prepareStatement("SELECT generation FROM "+t("publication")+" WHERE pipeline_id=? AND subscription_id=?")){p.setString(1,pipeline);p.setString(2,subscription);try(ResultSet rs=p.executeQuery()){exists=rs.next();if(exists&&!job.get("generation").equals(rs.getString(1)))throw new IllegalStateException("PUBLICATION_GENERATION_MISMATCH");}}
            if(!exists)execute(c,"INSERT INTO "+t("publication")+" (pipeline_id,subscription_id,generation,epoch,stream_seq) VALUES (?,?,?,?,0)",pipeline,subscription,job.get("generation"),epoch);
            else execute(c,"UPDATE "+t("publication")+" SET epoch=? WHERE pipeline_id=? AND subscription_id=?",epoch,pipeline,subscription);
            SinkAdapter.Checkpoint cp=checkpoint(c);c.commit();return cp;
        }
    }
    private String schemaHash(Connection c,TableSchema table)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT payload_hash FROM "+t("publication_schema")+" WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND schema_version=?")){
            p.setString(1,pipeline);p.setString(2,subscription);p.setString(3,table.id);p.setInt(4,table.version);try(ResultSet rs=p.executeQuery()){return rs.next()?rs.getString(1):null;}
        }
    }
    @Override public boolean schemaPrepared(TableSchema table)throws Exception{try(Connection c=journal.connect()){String hash=schemaHash(c,table);if(hash!=null&&!hash.equals(Codec.sha256(Codec.encode(table))))throw new IllegalStateException("PUBLICATION_SCHEMA_CHANGED");return hash!=null;}}
    @Override public void schemaPrepared(long epoch,TableSchema table)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);String hash=schemaHash(c,table),expected=Codec.sha256(Codec.encode(table));if(hash!=null&&!hash.equals(expected))throw new IllegalStateException("PUBLICATION_SCHEMA_CHANGED");
            if(hash==null)execute(c,"INSERT INTO "+t("publication_schema")+" (pipeline_id,subscription_id,table_id,schema_version,payload_hash) VALUES (?,?,?,?,?)",pipeline,subscription,table.id,table.version,expected);c.commit();}
    }
    @Override public void committed(long epoch,long sequence,String transactionId,String hash)throws Exception{
        committed(epoch,sequence,transactionId,hash,null);
    }
    @Override public void committed(long epoch,long sequence,String transactionId,String hash,PublicationOwnership.Signed evidence)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);var job=fence(c,epoch);SinkAdapter.Checkpoint cp=checkpoint(c);
            if(cp.epoch!=epoch)throw new JdbcJournal.Fenced();if(cp.sequence==sequence&&transactionId.equals(cp.transactionId)&&hash.equals(cp.transactionHash)){c.commit();return;}
            if(sequence!=cp.sequence+1)throw new IllegalStateException("PUBLICATION_SEQUENCE_GAP");
            if(journal.settings.publicationAttemptTargets.contains(subscription))
                JdbcPublicationAttempt.committed(journal,c,subscription,(String)job.get("generation"),cp.sequence,hash);
            if(evidence!=null)PublicationReceiptProtocol.require().stage(new JdbcPublicationEvidenceAccess(journal),c,subscription,(String)job.get("generation"),epoch,sequence,hash,evidence);
            execute(c,"UPDATE "+t("publication")+" SET stream_seq=?,transaction_id=?,transaction_hash=? WHERE pipeline_id=? AND subscription_id=?",sequence,transactionId,hash,pipeline,subscription);c.commit();}
    }
    @Override public boolean fixedPublicationRoute(){
        return journal.settings.fixedPublicationTopics.containsKey(subscription);
    }
    @Override public PublicationOwnership.Signed publicationReceipt(String generation,PublicationOwnership.Grant grant)throws Exception{
        try(Connection c=journal.connect()){
            return PublicationReceiptProtocol.require().verified(new JdbcPublicationEvidenceAccess(journal),c,subscription,generation,grant);
        }
    }
    private SinkAdapter.SnapshotCheckpoint snapshot(Connection c,String tableId)throws Exception{
        try(PreparedStatement p=c.prepareStatement("SELECT snapshot_id,run_state,next_part,row_count FROM "+t("publication_snapshot")+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){
            p.setString(1,pipeline);p.setString(2,subscription);p.setString(3,tableId);try(ResultSet rs=p.executeQuery()){if(!rs.next())return null;SinkAdapter.SnapshotCheckpoint cp=new SinkAdapter.SnapshotCheckpoint();cp.snapshotId=rs.getString(1);cp.state=rs.getString(2);cp.nextPart=rs.getInt(3);cp.rows=rs.getLong(4);return cp;}
        }
    }
    @Override public SinkAdapter.SnapshotCheckpoint snapshot(String tableId)throws Exception{try(Connection c=journal.connect()){return snapshot(c,tableId);}}
    @Override public void begin(long epoch,TableSchema table,Journal.SnapshotState state)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);SinkAdapter.SnapshotCheckpoint cp=snapshot(c,table.id);
            if(cp==null)execute(c,"INSERT INTO "+t("publication_snapshot")+" (pipeline_id,subscription_id,table_id,snapshot_id,run_state,next_part,row_count) VALUES (?,?,?,?,'BUILDING',0,0)",pipeline,subscription,table.id,state.snapshotId);
            else if(!state.snapshotId.equals(cp.snapshotId))throw new IllegalStateException("PUBLICATION_SNAPSHOT_REBASE_REQUIRES_PLAN");c.commit();}
    }
    @Override public void part(long epoch,TableSchema table,String snapshotId,int part,int rows,String hash)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);SinkAdapter.SnapshotCheckpoint cp=snapshot(c,table.id);
            if(cp==null||!snapshotId.equals(cp.snapshotId))throw new IllegalStateException("PUBLICATION_SNAPSHOT_CHANGED");
            if(part==cp.nextPart-1){try(PreparedStatement p=c.prepareStatement("SELECT last_hash FROM "+t("publication_snapshot")+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){p.setString(1,pipeline);p.setString(2,subscription);p.setString(3,table.id);try(ResultSet rs=p.executeQuery()){rs.next();if(!hash.equals(rs.getString(1)))throw new IllegalStateException("PUBLICATION_PART_CHANGED");}}c.commit();return;}
            if(!"BUILDING".equals(cp.state)||part!=cp.nextPart)throw new IllegalStateException("PUBLICATION_PART_GAP");
            execute(c,"UPDATE "+t("publication_snapshot")+" SET next_part=?,row_count=?,last_hash=? WHERE pipeline_id=? AND subscription_id=? AND table_id=?",Math.addExact(part,1),Math.addExact(cp.rows,rows),hash,pipeline,subscription,table.id);c.commit();}
    }
    @Override public void finish(long epoch,TableSchema table,Journal.SnapshotState state)throws Exception{
        try(Connection c=journal.connect()){c.setAutoCommit(false);fence(c,epoch);SinkAdapter.SnapshotCheckpoint cp=snapshot(c,table.id);
            if(cp==null||!state.snapshotId.equals(cp.snapshotId)||cp.nextPart!=state.nextPart||cp.rows!=state.rows)throw new IllegalStateException("PUBLICATION_SNAPSHOT_MANIFEST_MISMATCH");
            execute(c,"UPDATE "+t("publication_snapshot")+" SET run_state='COMPLETE' WHERE pipeline_id=? AND subscription_id=? AND table_id=?",pipeline,subscription,table.id);c.commit();}
    }
}
