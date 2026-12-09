package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.PublicationReceiptProtocol;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.PublicationOwnership;
import java.nio.file.Paths;
import java.util.function.Supplier;

/** Issues a Worker grant against the shared owner lease and original publication history. */
record ManagedPublicationGrants(PlatformConfig config, GlobalTaskStore authority, AgentDirectory agents,
                                Supplier<ControlStore.Lease> leases, String directory) {
    private record PublicationGrantRegistration(PipelineConfig config,PublicationOwnership.Grant grant,
                                         PublicationHistoryEnrollments.Enrollment enrollment){}
    PublicationOwnership.Grant issue(String task,String projected)throws Exception{
        PublicationGrantRegistration registration=publicationGrantRegistration(task,projected,null);
        if(registration.enrollment()==null)return registration.grant();
        // Local journal initialization and the shared authority lock never overlap.
        PipelineConfig pipeline=registration.config();
        boolean creating=!registration.enrollment().ready();
        pipeline.prepareLocalDirectory();
        var storage=creating?pipeline.journalSettings():pipeline.existingJournalSettings();
        storage.publicationOwnershipGrant=registration.grant();
        try(JdbcJournal journal=new JdbcJournal(storage)){
            journal.preparePublicationHistoryOrigin(pipeline.fingerprint(),pipeline.subscribers(),creating);
        }
        return publicationGrantRegistration(task,projected,registration).grant();
    }
    private PublicationGrantRegistration publicationGrantRegistration(String task,String projected,PublicationGrantRegistration prepared)throws Exception{
        return authority.service((c,accounts)->{
            ControlStore.Lease lease=leases.get();
            agents.require(c,lease,directory);
            GlobalTaskStore.Record record=authority.record(c,task);
            if(!lease.nodeId.equals(record.owner)||!directory.equals(record.directory)||record.activeConfigurationVersion==null
                    ||!record.activeConfigurationVersion.equals(record.configurationVersion))
                throw new TaskService.Conflict(MessageRecoveryV1.PHYSICAL_CONFIGURATION_NOT_ACTIVE);
            TaskDefinition expected=TaskDefinition.parse(authority.activeYaml(c,record),Paths.get(config.tasksDirectory),
                    Paths.get(config.dataDirectory),lease.nodeId);
            ObjectMapper yaml=new ObjectMapper(new YAMLFactory());
            if(!yaml.readTree(expected.workerYaml).equals(yaml.readTree(projected)))
                throw new TaskService.Conflict(MessageRecoveryV1.PHYSICAL_WORKER_PROJECTION_CHANGED);
            PublicationOwnership.Scope scope=new PublicationOwnership.Scope(authority.identity,task,directory,
                    record.activeConfigurationVersion,Codec.sha256(projected.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            var enrollment=expected.pipeline.publicationHistoryFromFirstSend?authority.publicationHistoryEnrollments.require(c,record):null;
            if(prepared!=null&&(enrollment==null||!enrollment.origin().equals(prepared.enrollment().origin())
                    ||!scope.equals(prepared.grant().scope())))throw new TaskService.Conflict(MessageRecoveryV1.HISTORY_ORIGIN_AUTHORITY_CHANGED);
            var live=agents.require(c,lease,directory);
            var member=new PublicationOwnership.Member(scope,lease.nodeId,lease.incarnation,lease.epoch,
                    live.observedUtcMillis(),live.expiresUtcMillis());
            if(prepared!=null){
                var original=prepared.grant().member().member();
                if(original.epoch()!=member.epoch()||!original.incarnation().equals(member.incarnation()))throw new ControlStore.Fenced();
                if(!enrollment.ready())authority.publicationHistoryEnrollments.ready(c,enrollment.origin());
            }
            var cipher=authority.commandCipher();
            var grant = PublicationReceiptProtocol.require().issueGrant(member,
                    enrollment == null ? null : enrollment.origin(), cipher::signature);
            return new PublicationGrantRegistration(expected.pipeline,grant,enrollment);
        });
    }
}
