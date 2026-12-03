package io.github.rivomesh.platform;

import io.github.rivomesh.*;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.SQLException;
import java.util.*;

final class PipelineBackend {
    private PipelineBackend(){}
    static Map<String,Object> status(PipelineConfig c)throws Exception{
        try(JdbcJournal journal=new JdbcJournal(c.existingJournalSettings())){
            try{journal.verifyIdentity(c.fingerprint(),c.subscribers());}
            catch(SQLException missing){
                // The connection succeeded. These errors identify a missing journal object or namespace
                // during the first qualified metadata read.
                if ("EXTERNAL".equals(c.journal.mode) && (
                        c.journal.product!=null && c.journal.product.mysqlDialect() && missing.getErrorCode()==1049 && "42000".equals(missing.getSQLState())
                        || c.journal.product==TargetProduct.ORACLE && missing.getErrorCode()==942
                        || c.journal.product==TargetProduct.DM && DmProfile.missingTable(missing)
                        || c.journal.product==TargetProduct.IBM_DB2 && Db2Profile.missingTable(missing))) return Collections.emptyMap();
                throw missing;
            }
            Map<String,Object> status=journal.status(),preview=journal.snapshotSummary(100);status.putAll(preview);
            if(c.journal.managedWriter)status.remove("writerPlacement");
            List<Map<String,Object>> subscriptions=journal.subscriptionDiagnostics();Map<String,Object> frame=journal.deliveryProgress();
            var starts=journal.subscriptionStartProgress();
            @SuppressWarnings("unchecked")Map<String,Map<String,Object>> progress=(Map<String,Map<String,Object>>)frame.get("subscriptions");long captured=Long.parseLong((String)frame.get("capturedSequence")),minimum=captured;
            for(Map<String,Object> sub:subscriptions){
                Map<String,Object> point=progress.get(sub.get("id"));if(point==null)throw new IllegalStateException("GAP_PROGRESS_SUBSCRIPTION_CHANGED");sub.putAll(point);
                sub.putIfAbsent("lastDeliveryTiming",Map.of("state","UNKNOWN"));
                PipelineConfig.Target target=c.targets.stream().filter(t->t.id.equals(sub.get("id"))).findFirst().orElseThrow(()->new IllegalStateException("GAP_PROGRESS_SUBSCRIPTION_CHANGED"));
                sub.put("syncMode",target.effectiveSyncMode().name());
                var start=starts.get(target.id);
                if(start!=null){
                    sub.putAll(start);
                    long excluded=Long.parseLong((String)start.get("excludedBeforeStartThrough"));
                    long delivered=Long.parseLong((String)point.get("contiguousDeliveredSequence"));
                    if(delivered<=excluded)sub.put("contiguousDeliveredSequence","0");
                }
                if(target.effectiveSyncMode()==PipelineConfig.SyncMode.SNAPSHOT_ONLY){
                    sub.put("pendingTransactions","0");
                }else{
                    long covered=Long.parseLong((String)point.get("safeCoveredSequence"));
                    minimum=Math.min(minimum,covered);
                    sub.put("pendingTransactions",Long.toString(captured-covered));
                }
                sub.put("progressSemantics",target.product==TargetProduct.PROVIDED_FILE?"FILE_PUBLISHED":target.product.messaging()?"BROKER_ACCEPTED":(target.product.materialized()||target.product==TargetProduct.OPENSEARCH||target.product==TargetProduct.QDRANT||target.product==TargetProduct.APACHE_AGE||target.product==TargetProduct.PARQUET)?"MATERIALIZER_ACKNOWLEDGED":target.product==TargetProduct.MONGODB?"DOCUMENT_COMMITTED":target.product==TargetProduct.REDIS?"KEY_VALUE_COMMITTED":"SQL_COMMITTED");
            }
            status.put("captured_sequence",Long.toString(captured));status.put("covered_sequence",Long.toString(minimum));status.put("pending_transactions",captured-minimum);status.put("node_id",status.get("owner"));status.put("error_code",status.get("errorCode"));status.put("error_count",status.get("errorGeneration"));
            if(status.containsKey("errorStage"))status.put("error_stage",status.get("errorStage"));
            long totalSnapshots=((Number)preview.get("table_count")).longValue();@SuppressWarnings("unchecked")Map<String,Long> snapshotAcks=(Map<String,Long>)preview.get("snapshotAcknowledgments");boolean targetsReady=true;for(Map<String,Object> sub:subscriptions)if(!PipelineConfig.SyncMode.INCREMENTAL_ONLY.name().equals(sub.get("syncMode"))&&snapshotAcks.getOrDefault((String)sub.get("id"),0L)<totalSnapshots)targetsReady=false;
            boolean snapshotComplete=c.onlySnapshots()&&((Number)status.get("snapshotBytes")).longValue()==0
                    &&subscriptions.stream().allMatch(sub->Journal.SNAPSHOT_DONE.equals(sub.get("state")));
            status.put("phase",snapshotComplete?Journal.SNAPSHOT_DONE:totalSnapshots==0?"DISCOVERY":!preview.get("table_count").equals(preview.get("completed_tables"))?"SNAPSHOT":!targetsReady||c.onlySnapshots()?"TARGET_SNAPSHOT":((Number)status.get("pending_transactions")).longValue()>0?"CATCHUP":"STREAMING");
            SourcePosition position=journal.captured();
            if(position!=null){
                if ("MONGODB".equals(position.getSourceType()) && position.getPayload().containsKey("resumeToken")) {
                    var summary = new TreeMap<>(position.getPayload());
                    summary.put("resumeTokenSha256", Codec.sha256(summary.remove("resumeToken")));
                    status.put("sourcePosition", new SourcePosition(position.getFormatVersion(), position.getSourceType(),
                            position.getSourceId(), summary));
                } else status.put("sourcePosition",position);
                if("MYSQL".equals(position.getSourceType()))status.put("capture_gtid",position.getPayload().get("gtidSet"));
                if("POSTGRESQL".equals(position.getSourceType()))status.put("capture_lsn",position.getPayload().get("lsn"));
                if("ORACLE".equals(position.getSourceType()))status.put("capture_scn",position.getPayload().get("scn"));
            }
            status.put("subscriptions",subscriptions);status.put("maxBytes",c.journal.maxBytes);return status;
        }catch(IllegalStateException e){if("JOURNAL_NOT_INITIALIZED".equals(e.getMessage()))return Collections.emptyMap();throw e;}
        catch(SQLException e){if(Arrays.asList("42P01","3F000","3F001","42S02","90079").contains(e.getSQLState()))return Collections.emptyMap();throw e;}
    }
    static Map<String,Object> pause(PipelineConfig c)throws Exception{return PipelineControls.pause(c);}
    static void resume(PipelineConfig c,long generation)throws Exception{try(JdbcJournal journal=new JdbcJournal(c.existingJournalSettings())){journal.verifyIdentity(c.fingerprint(),c.subscribers());journal.resumePipeline(generation,c.fingerprint());}}
    static void subscription(PipelineConfig c,String id,String action,long generation)throws Exception{
        if(c.targets.stream().noneMatch(target->target.id.equals(id)))throw new IllegalArgumentException("SUBSCRIPTION_NOT_FOUND");
        try(JdbcJournal journal=new JdbcJournal(c.existingJournalSettings())){
            journal.verifyIdentity(c.fingerprint(),c.subscribers());
            if("RESUME_TARGET".equals(action))journal.resume(id,generation,c.fingerprint());
            else throw new IllegalArgumentException("SUBSCRIPTION_ACTION_INVALID");
        }
    }
}
