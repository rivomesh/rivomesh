package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.PipelineConfig;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.cdc.PublicationHistory;
import io.github.rivomesh.cdc.PublicationReceiptProtocol;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Map;
import java.util.TreeMap;

/** Signed enrollment and compare-and-set readiness share the task authority transaction. */
final class PublicationHistoryEnrollments {
    static final String TABLE=MessageRecoveryV1.name("HISTORY_LOGICAL_TABLE");
    private static final ObjectMapper YAML=new ObjectMapper(new YAMLFactory())
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    record Enrollment(PublicationHistory.Origin origin,boolean ready){}

    private final JdbcControlStore db;
    private final String cluster,authority;
    private final ControlCipher cipher;

    PublicationHistoryEnrollments(JdbcControlStore db,String cluster,String authority,ControlCipher cipher){
        this.db=db;this.cluster=cluster;this.authority=authority;this.cipher=cipher;
    }

    static boolean requested(String yaml)throws Exception {
        JsonNode config=YAML.readTree(yaml);
        if(!PipelineConfig.hasCurrentFormat(config))return false;
        JsonNode option=config.path(MessageRecoveryV1.name("HISTORY_PROPERTY"));
        if(option.isMissingNode())return false;
        if(!option.isBoolean())throw new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_CONFIG_INVALID"));
        return option.booleanValue();
    }

    static void requireUnchangedRoutes(String previous,String desired)throws Exception {
        if(!fixedRoutes(previous).equals(fixedRoutes(desired)))
            throw new TaskService.Conflict(MessageRecoveryV1.code("PHYSICAL_ROUTE_CREATE_ONLY"));
    }

    record FixedRoute(String topic,String clusterSha256,String topicId) {}

    static Map<String,FixedRoute> fixedRoutes(String yaml)throws Exception {
        Map<String,FixedRoute> fixed=new TreeMap<>();
        for(JsonNode target:YAML.readTree(yaml).path("targets")){
            JsonNode messages=target.path("messaging");
            JsonNode address=messages.path("physicalTopic");
            if(address.isObject())
                fixed.put(target.path("id").asText(),new FixedRoute(messages.path("topic").asText(),
                        address.path("clusterSha256").asText(),address.path("topicId").asText()));
        }
        return fixed;
    }

    static void bootstrap(JdbcControlStore db,Connection c,String suffix)throws Exception {
        JdbcControlStore.execute(c,"CREATE TABLE IF NOT EXISTS "+db.table(TABLE)
                +" (cluster_id VARCHAR(128) NOT NULL,task_id VARCHAR(128) NOT NULL,directory_id VARCHAR(36) NOT NULL,"
                +"initial_version VARCHAR(36) NOT NULL,generation VARCHAR(36) NOT NULL,signature VARCHAR(43) NOT NULL,"
                +"phase_signature VARCHAR(43) NOT NULL,PRIMARY KEY(cluster_id,task_id))"+suffix);
    }

    void enroll(Connection c,GlobalTaskStore.Record record)throws Exception {
        db.requireDurableTaskTable(c,TABLE);
        var enrollment = operations().enroll(authority, record.id, record.directory, record.configurationVersion,
                cipher::signature);
        var origin = enrollment.origin();
        db.update(c,"INSERT INTO "+db.table(TABLE)+" (cluster_id,task_id,directory_id,initial_version,generation,signature,phase_signature)"
                +" VALUES (?,?,?,?,?,?,?)",cluster,record.id,record.directory,record.configurationVersion,origin.generation(),
                origin.signature(),enrollment.phaseSignature());
    }

    Enrollment require(Connection c,GlobalTaskStore.Record record)throws Exception {
        db.requireDurableTaskTable(c,TABLE);
        try(PreparedStatement p=db.prepare(c,"SELECT directory_id,initial_version,generation,signature,phase_signature FROM "
                +db.table(TABLE)+" WHERE cluster_id=? AND task_id=? FOR UPDATE",cluster,record.id);
                ResultSet r=p.executeQuery()){
            if(!r.next())throw new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_CREATE_REQUIRED"));
            var origin = new PublicationHistory.Origin(authority,record.id,r.getString(1),r.getString(2),r.getString(3),r.getString(4));
            String phase = r.getString(5);
            var operations = operations();
            boolean ready = operations.matchesPhase(origin, PublicationHistory.Phase.READY, phase, cipher::matches);
            if (!record.directory.equals(origin.directory()) || !operations.verifies(origin, cipher::matches)
                    || !ready && !operations.matchesPhase(origin, PublicationHistory.Phase.PENDING, phase, cipher::matches))
                throw invalid();
            return new Enrollment(origin,ready);
        }
    }

    void ready(Connection c,PublicationHistory.Origin origin)throws Exception {
        var operations = operations();
        if(db.update(c,"UPDATE "+db.table(TABLE)+" SET phase_signature=? WHERE cluster_id=? AND task_id=? AND signature=?"
                +" AND phase_signature=?",operations.signPhase(origin, PublicationHistory.Phase.READY, cipher::signature),
                cluster,origin.task(),origin.signature(),
                operations.signPhase(origin, PublicationHistory.Phase.PENDING, cipher::signature))!=1)
            throw invalid();
    }

    static PublicationHistory operations() {
        return PublicationReceiptProtocol.require().history();
    }

    private static TaskService.Conflict invalid(){return new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_AUTHORITY_CHANGED"));}
    static void describeRecovery(PipelineConfig config, PipelineConfig.Target target, Map<String, Object> row) {
        if (target.physicalMessageTarget() && target.messaging.recoveryNotice != null) {
            row.put(MessageRecoveryV1.name("NOTICE_PLANNING_PROPERTY"), true);
            if (config.publicationHistoryFromFirstSend && target.messaging.physicalTopic != null
                    && target.messaging.retainPublicationAttempts) row.put(MessageRecoveryV1.name("SKIP_AVAILABLE_PROPERTY"), true);
        }
    }

    static TaskWorker.LaunchGrant workerGrant(io.github.rivomesh.cdc.PublicationOwnership.Grant grant) {
        if (grant == null) return null;
        var protocol = PublicationReceiptProtocol.require();
        return new TaskWorker.LaunchGrant(protocol.workerGrantVariable(),
                protocol.encodeGrant(grant), grant.scope().workerProjectionSha256(),
                MessageRecoveryV1.code("PHYSICAL_WORKER_REQUIRED"), MessageRecoveryV1.code("PHYSICAL_WORKER_PROJECTION_CHANGED"));
    }
}
