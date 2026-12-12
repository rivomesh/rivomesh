package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.Model;
import java.sql.Connection;
import java.util.*;

/** Shared task entry. Enabled only by the global runtime after migration/admission gates. */
final class GlobalTaskPlane implements TaskControlPlane {
    private final GlobalTaskStore tasks;
    private final DurableCommands commands;
    private final AgentDirectory agents;
    private final GlobalTaskViews views;
    private final OwnerQueries queries;
    private final SharedMessageRecovery recovery;
    private final ManagedHandoff handoff;
    private final String localNode;
    private final ConfigurationDocuments documents;
    private final boolean localExecution;
    GlobalTaskPlane(GlobalTaskStore tasks,DurableCommands commands,AgentDirectory agents,GlobalTaskViews views,OwnerQueries queries,String localNode){this(tasks,commands,agents,views,queries,localNode,true);}
    GlobalTaskPlane(GlobalTaskStore tasks,DurableCommands commands,AgentDirectory agents,GlobalTaskViews views,OwnerQueries queries,String localNode,boolean localExecution){this(tasks,commands,agents,views,queries,localNode,localExecution,null);}
    GlobalTaskPlane(GlobalTaskStore tasks,DurableCommands commands,AgentDirectory agents,GlobalTaskViews views,OwnerQueries queries,String localNode,boolean localExecution,ManagedHandoff handoff){this.tasks=tasks;this.commands=commands;this.agents=agents;this.views=views;this.queries=queries;this.recovery=new SharedMessageRecovery(tasks,commands.messageRecovery(),queries);this.localNode=localNode;this.localExecution=localExecution;this.handoff=handoff;documents=new ConfigurationDocuments(Base64.getUrlDecoder().decode(tasks.commandCipher().signature("shared-config-references")));}
    public boolean localOnly(){return false;}
    public Map<String,Object> invoke(TaskRequest supplied,AccessControl.Principal proposed)throws Exception{
        TaskRequest request=supplied.snapshot();AccessControl.Principal actor=tasks.principal(proposed);
        if(request.admin()&&!actor.administers()||request.kind==TaskRequest.Kind.ACTION&&!actor.operatesTask(request.taskId))throw new SecurityException("FORBIDDEN");
        commands.requireRecovery(request);
        if (recovery.handles(request.kind)) return recovery.invoke(request,actor);
        switch(request.kind){
            case LIST:{Map<String,Object> page=tasks.page(request.cursor==null?"":request.cursor,request.limit,request.ownerNodeId,request.taskId,actor,this::view,request.listFilter);page.put("invalidConfigs",Collections.emptyList());return page;}
            case VIEW:return get(request.taskId,actor);
            case RECOVERY_RECEIPT:return recoveryReceipt(request,actor);
            case CONFIG_BACKUP:case DESTINATION_RECEIPT:return queries.await(queries.submit(request,actor),actor);
            case HANDOFF_RAW_HISTORY:case HANDOFF_FAILURE_HISTORY:
                try{return queries.await(queries.submit(request,actor),actor);}
                catch(TaskService.Conflict rejected){
                    if(!"OWNER_DATA_NOT_FOUND".equals(rejected.getMessage()))throw rejected;
                    throw new NoSuchElementException(request.kind+"_NOT_FOUND");
                }
            case HANDOFF_ASSESS:case HANDOFF_LATEST:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return request.kind==TaskRequest.Kind.HANDOFF_ASSESS?handoff.assess(request,actor):handoff.latest(request.taskId,actor);
            case HANDOFF_PROBE:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.probe(request,actor,queries);
            case HANDOFF_STAGE:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return queries.await(queries.submitHandoffStaging(request,actor),actor);
            case HANDOFF_COMMIT_OWNER:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.orchestratePreparedWriter(request,actor,queries);
            case HANDOFF_OFFLINE_OWNER_COMMIT:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.orchestrateOfflineOwner(request,actor,queries);
            case HANDOFF_FREEZE_ORIGINAL:case HANDOFF_CANCEL_FREEZE:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.changeOriginalFreeze(request,actor,queries);
            case HANDOFF_TARGET_FENCE:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.requestTargetFence(request,actor);
            case HANDOFF_START_WORKER:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return handoff.requestWorkerStart(request,actor);
            case HANDOFF_PREPARE:case HANDOFF_PREPARATION:case HANDOFF_RELEASE:
                if(handoff==null)throw new TaskService.Conflict("GLOBAL_HANDOFF_REQUIRED");
                return switch(request.kind){
                    case HANDOFF_PREPARE->handoff.prepare(request,actor);
                    case HANDOFF_RELEASE->handoff.releasePreparation(request,actor);
                    default->handoff.latestPreparation(request.taskId,actor);
                };
            case CREATE:{
                String id=TaskDefinition.yamlTaskId(request.yaml);
                if("AUTO".equals(request.placement)){
                    commands.allocate(id,request,actor,agents,queries);
                    return get(id,actor);
                }
                if(request.ownerNodeId==null&&!localExecution)throw new TaskService.Conflict("TASK_OWNER_REQUIRED");String owner=request.ownerNodeId==null?localNode:request.ownerNodeId;
                if(!actor.node(owner)||!actor.task(id))throw new SecurityException("FORBIDDEN");AgentDirectory.Binding binding=agents.owner(owner);commands.create(id,owner,binding.directory,request,actor);return get(id,actor);
            }
            case ACTION:
                if (TaskRequest.archivalAction(request.action)) throw new TaskService.Conflict("TASK_LIFECYCLE_CONTROL_PROFILE_UNSUPPORTED");
                if(tasks.get(request.taskId,actor).activeConfigurationVersion==null&&!"STOP".equals(request.action))throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");commands.enqueue(request,actor);return get(request.taskId,actor);
            case CONFIGURATION:{
                GlobalTaskStore.Record record=tasks.get(request.taskId,actor);Map<String,Object> result=new LinkedHashMap<>();result.put("revision",record.revision);result.put("configurationVersion",record.configurationVersion);result.put("activeConfigurationVersion",record.activeConfigurationVersion);result.put("config",documents.redact(document(record.yaml),record.id,record.revision));return result;
            }
            case CONFIG_HISTORY:return tasks.history(request.taskId,request.cursor,actor);
            case ROUTE_CUTOVER:throw new TaskService.Conflict("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
            case MANAGED_REKEY:throw new TaskService.Conflict(LegacyJdbcOperations.rekeyCode("RATIS_REQUIRED"));
            case CONFIG_PREVIEW:case CONFIG_UPDATE:{
                if (request.tuning()) throw new TaskService.Conflict("TASK_TUNING_PROFILE_UNSUPPORTED");
                if(request.kind==TaskRequest.Kind.CONFIG_UPDATE&&commands.existing(request,actor)!=null)return get(request.taskId,actor);
                GlobalTaskStore.Record record=tasks.get(request.taskId,actor);if(!Objects.equals(record.revision,request.revision))throw new TaskService.Conflict("REVISION_CHANGED");JsonNode restored=documents.restore(request.document,document(record.yaml),record.id,record.revision);
                if(request.kind==TaskRequest.Kind.CONFIG_PREVIEW)return preview(request.taskId,restored,request.revision,
                        request.configurationProjection,request.crossDatabaseRouteReview,actor);
                commands.update(request.taskId,new ObjectMapper(new YAMLFactory()).writeValueAsString(restored),request,actor);return get(request.taskId,actor);
            }
            case RESTORE_PREVIEW:case RESTORE:{
                if(request.kind==TaskRequest.Kind.RESTORE&&commands.existing(request,actor)!=null)return get(request.taskId,actor);
                GlobalTaskStore.Version selected=tasks.selected(request.taskId,request.reference,request.revision,actor);
                if(request.kind==TaskRequest.Kind.RESTORE_PREVIEW)return preview(request.taskId,document(selected.yaml),request.revision,null,null,actor);
                commands.update(request.taskId,selected.yaml,request,actor);return get(request.taskId,actor);
            }
            case VALIDATION_REPORTS:case VALIDATION_REPORT:case VALIDATION_DIFFERENCES:case VALIDATION_STORAGE:case REPAIR_PLAN:case CAPTURE_RECOVERY:case SOURCE_DDL_REVIEW:case CAPTURE_EXCLUSIONS:case DIAGNOSTICS:
            case DIAGNOSTIC_BUNDLE:case DIAGNOSTICS_CLEANUP:case FAILURE_EVIDENCE_SUMMARY:case FAILURE_EVIDENCE_EVENTS:case SKIP_PLAN:case SKIP_PLANS:case GAPS:case GAP_VERIFICATION:case CORRECTION_SCHEMA:case CORRECTION_PREVIEW:return queries.await(queries.submit(request,actor),actor);
            default:throw new TaskService.Conflict("GLOBAL_CONFIGURATION_WORKFLOW_PENDING");
        }
    }
    private Map<String,Object> recoveryReceipt(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> retained=commands.recoveryReceipt(request.taskId,request.reference,actor);
        if(SharedMessageRecovery.controlAuthorityReceipt(retained))return retained;
        boolean adopted=tasks.transaction(request.taskId,actor,(c,task,current)->{
            HandoffPreparations.Plan plan=tasks.preparations().latest(c,task.id,tasks.database().now(c));
            return HandoffPreparations.evidenceInstalled(plan)
                    &&(task.revision.equals(plan.writerCommit().revision())||HandoffPreparations.workerAdmitted(plan))
                    &&plan.writerCommit().configuration().equals(task.activeConfigurationVersion)
                    &&plan.writerCommit().configuration().equals(task.configurationVersion)
                    &&task.owner.equals(plan.evidence().candidate().node())&&task.directory.equals(plan.evidence().candidate().directory())
                    &&Objects.equals(retained.get("ownerNodeId"),plan.evidence().original().node());
        });
        if(!adopted)return retained;
        try{
            Map<String,Object> candidate=queries.await(queries.submit(request,actor),actor);
            for(String field:List.of("id","status","code","actorRole"))
                if(!Objects.equals(retained.get(field),candidate.get(field)))throw new TaskService.Conflict("HANDOFF_ADOPTED_RECEIPT_CHANGED");
            retained.put("candidateCustody","VERIFIED");
        }catch(ControlStore.Fenced|ControlStore.Unavailable deferred){
            // The authenticated historical result remains available independently of the candidate lease.
        }catch(TaskService.Conflict deferred){
            if(!Set.of("OWNER_DATA_NOT_FOUND","OWNER_QUERY_UNAVAILABLE","OWNER_QUERY_TIMEOUT","OWNER_QUERY_EXPIRED",
                    "OWNER_QUERY_CAPACITY").contains(deferred.getMessage()))throw deferred;
        }
        return retained;
    }

    private static JsonNode document(String yaml)throws Exception{return new ObjectMapper(new YAMLFactory()).readTree(yaml);}
    private Map<String,Object> preview(String id,JsonNode document,String revision,Boolean projection,
                                      Boolean crossDatabaseRoute,AccessControl.Principal actor)throws Exception{
        TaskRequest request=TaskRequest.of(TaskRequest.Kind.CONFIG_PREVIEW,id);
        request.document=document;
        request.revision=revision;
        request.configurationProjection=projection;
        request.crossDatabaseRouteReview=crossDatabaseRoute;
        return queries.await(queries.submit(request,actor),actor);
    }
    private Map<String,Object> get(String id,AccessControl.Principal actor)throws Exception{return tasks.transaction(id,actor,(c,record,current)->view(c,record,current));}
    private Map<String,Object> view(Connection c,GlobalTaskStore.Record task,AccessControl.Principal actor)throws Exception{
        Map<String,Object> result=views.read(c,task,actor);List<Map<String,Object>> operations=commands.operations(c,task.id,actor);Map<String,Map<?,?>> observed=new HashMap<>();
        Object local=result.get("operations");if(local instanceof List)for(Object value:(List<?>)local)if(value instanceof Map){Map<?,?> operation=(Map<?,?>)value;observed.put(String.valueOf(operation.get("id")),operation);}
        for(Map<String,Object> operation:operations){
            Map<?,?> actual=observed.get(operation.get("id"));
            // Keep durable routing/authorization fields authoritative while retaining the owner's public workflow inputs.
            if(actual!=null)for(String field:Arrays.asList("result","validation","repair","failureEvidenceId","skipPlanId","skip","gapPlanId","gap","compensation","cancelRequested","finishedAt","errorCount","subscriptionId"))if(actual.containsKey(field))operation.put(field,actual.get(field));
        }
        result.put("operations",operations);result.put("authority","SHARED");result.put("activeConfigurationVersion",task.activeConfigurationVersion);result.put("configurationPending",!Objects.equals(task.configurationVersion,task.activeConfigurationVersion));return result;
    }
}
