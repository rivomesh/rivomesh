package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.cdc.JournalWriterAssignment;
import io.github.rivomesh.validation.ValidationArchive;
import io.github.rivomesh.validation.ValidationRetention;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/** Fixed business operations shared by HTTP and durable owner dispatch. Never reflect method names. */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder(alphabetic=true)
final class TaskRequest {
    enum Kind { LIST,VIEW,CREATE,CONFIGURATION,CONFIG_BACKUP,NODE_RECOVERY_BUNDLE,CONFIG_HISTORY,CONFIG_PREVIEW,CONFIG_UPDATE,ROUTE_CUTOVER,POSTGRES_REKEY,TARGET_ADDITION,RESTORE_PREVIEW,RESTORE,VALIDATION_REPORTS,VALIDATION_REPORT,VALIDATION_DIFFERENCES,VALIDATION_STORAGE,REPAIR_PLAN,CAPTURE_RECOVERY,MYSQL_DDL_REVIEW,POSTGRES_TRUNCATE_REVIEW,ORACLE_COLUMN_REVIEW,GAUSS_DDL_REVIEW,CAPTURE_EXCLUSIONS,DIAGNOSTICS,DIAGNOSTIC_BUNDLE,STRUCTURE,FAILURE_EVIDENCE_SUMMARY,FAILURE_EVIDENCE_EVENTS,SKIP_PLAN,SKIP_PLANS,GAPS,GAP_VERIFICATION,CORRECTION_SCHEMA,CORRECTION_PREVIEW,HANDOFF_ASSESS,HANDOFF_LATEST,HANDOFF_PROBE,HANDOFF_PREPARE,HANDOFF_PREPARATION,HANDOFF_RELEASE,HANDOFF_TARGET_FENCE,HANDOFF_START_WORKER,HANDOFF_STAGE,HANDOFF_COMMIT_OWNER,HANDOFF_FREEZE_ORIGINAL,HANDOFF_CANCEL_FREEZE,HANDOFF_OFFLINE_OWNER_COMMIT,HANDOFF_OFFLINE_READY_RPC,HANDOFF_FREEZE_ORIGINAL_RPC,HANDOFF_CANCEL_FREEZE_RPC,HANDOFF_CANDIDATE_PROBE,HANDOFF_EVIDENCE_PROBE,HANDOFF_CUSTODY_PROBE,HANDOFF_STAGING_RPC,HANDOFF_READINESS_RPC,HANDOFF_RAW_HISTORY,HANDOFF_FAILURE_HISTORY,RECOVERY_RECEIPT,AUTO_PLACEMENT_PROBE,DESTINATION_RECEIPT,KAFKA_NOTICE_PLAN,KAFKA_NOTICE_APPROVAL,KAFKA_NOTICE_PREFLIGHT,KAFKA_NOTICE_DISPATCH,KAFKA_CATALOG_PROBE,KAFKA_PHYSICAL_RECEIPT,TASK_METRICS,CONNECTION_PROBE,CONNECTION_BROWSE,DRAFT_CONFIG_PREVIEW,ACTION,NODE_METRICS,TASK_METRICS_FRAGMENT }
    static final String ARCHIVE_TASK = "ARCHIVE_TASK";
    static final String RESTORE_ARCHIVED_TASK = "RESTORE_ARCHIVED_TASK";
    static final String DELETE_ARCHIVED_TASK = "DELETE_ARCHIVED_TASK";

    static boolean archivalAction(String action) {
        return ARCHIVE_TASK.equals(action) || RESTORE_ARCHIVED_TASK.equals(action) || DELETE_ARCHIVED_TASK.equals(action);
    }

    public int version=1;
    public Kind kind;
    public String taskId,requestId,revision,yaml,reference,cursor,reportId,planId,target,tableId,after,identityHash,action,subscriptionId,ownerNodeId;
    public String placement;
    public TaskListFilter listFilter;
    public String diagnosticCategory,diagnosticSince;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String workspaceMetric;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public Long workspaceOwnerRevision;
    public java.util.UUID workspacePriorAssignment;
    public String workspacePartition;
    public WorkspaceMetrics.Collector workspaceNodeCollector;
    public ConnectionRegistry.Role connectionProbeRole;
    public RatisNodeDirectory.ProbeExecutor connectionProbeExecutor;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public ConnectionExplorer.BrowseSelection connectionBrowse;
    public DatabaseStructure.Selection structure;
    public JsonNode document;
    public Boolean configurationProjection;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public Boolean crossDatabaseRouteReview;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePlan.Approval crossDatabaseRouteApproval;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public ManagedPostgresRekeyProfile.Review postgresRekeyReview;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public ManagedPostgresRekeyProfile.Approved postgresRekeyApproval;
    public long errorCount=-1;
    public int limit=50;
    public ValidationRequest validation;
    public RepairRequest repair;
    public CommitRequest commit;
    public SkipRequest skip;
    public GapVerificationRequest gap;
    public CompensationRequest compensation;
    public CorrectionRequest correction;
    public CaptureExclusionRequest captureExclusion;
    public ValidationRetention.Request validationRetention;
    public ValidationArchive.Request validationArchive;
    public JournalWriterAssignment.ExpectedCut handoffCut;
    public SharedHandoffEvidence.Scope handoffEvidenceScope;
    public SharedHandoffEvidence.Archive handoffArchive;
    public SharedHandoffEvidence.ReceiptPlan handoffClosedReceipts;
    public HandoffStaging.Binding handoffStaging;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String handoffInventorySha256;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public Boolean confirmOriginalUnavailable;
    public RawCaptureHandoffStaging.Binding handoffRawStaging;
    public DurableCommands.KafkaNoticePredecessor kafkaNoticePredecessor;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String kafkaSkipReason;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String backupKey;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String nodeRecoveryRecipient;
    public HandoffPreparations.Plan handoffPreparation;
    public HandoffEvidenceAdoption.Receipt adoptedEvidence;
    TaskRequest(){}
    static TaskRequest of(Kind kind,String task){TaskRequest request=new TaskRequest();request.kind=kind;request.taskId=task;return request;}
    boolean mutation(){return kind==Kind.CREATE||kind==Kind.CONFIG_UPDATE||kind==Kind.ROUTE_CUTOVER||kind==Kind.POSTGRES_REKEY||kind==Kind.TARGET_ADDITION||kind==Kind.RESTORE||kind==Kind.HANDOFF_ASSESS||kind==Kind.HANDOFF_PREPARE||kind==Kind.HANDOFF_RELEASE||kind==Kind.HANDOFF_TARGET_FENCE||kind==Kind.HANDOFF_START_WORKER||kind==Kind.HANDOFF_STAGE||kind==Kind.HANDOFF_COMMIT_OWNER||kind==Kind.HANDOFF_FREEZE_ORIGINAL||kind==Kind.HANDOFF_CANCEL_FREEZE||kind==Kind.HANDOFF_OFFLINE_OWNER_COMMIT||kind==Kind.KAFKA_NOTICE_APPROVAL||kind==Kind.KAFKA_NOTICE_DISPATCH||kind==Kind.ACTION;}
    private boolean rekeyRevision(){return revision!=null&&revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");}
    boolean admin(){return kind!=Kind.LIST&&kind!=Kind.VIEW&&kind!=Kind.TASK_METRICS&&kind!=Kind.TASK_METRICS_FRAGMENT&&kind!=Kind.VALIDATION_REPORT&&kind!=Kind.VALIDATION_REPORTS&&(kind!=Kind.ACTION||!Arrays.asList("CHECK","START","STOP","PAUSE","RESUME","RESUME_TARGET").contains(action));}
    void validate(){
        if(version!=1)throw new IllegalArgumentException("TASK_REQUEST_VERSION_INVALID");
        if(kind==null)throw new IllegalArgumentException("TASK_REQUEST_KIND_REQUIRED");
        if(ownerNodeId!=null&&!ownerNodeId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))throw new IllegalArgumentException("TASK_OWNER_INVALID");
        if(placement!=null&&(kind!=Kind.CREATE||!"AUTO".equals(placement)||ownerNodeId!=null))
            throw new IllegalArgumentException("TASK_PLACEMENT_INVALID");
        if(taskId==null&&kind!=Kind.LIST&&kind!=Kind.CREATE
                ||taskId!=null&&!taskId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("TASK_REQUEST_ID_INVALID");
        if (kind == Kind.CONNECTION_PROBE || kind == Kind.CONNECTION_BROWSE || kind == Kind.DRAFT_CONFIG_PREVIEW) {
            var executor = connectionProbeExecutor;
            if (kind == Kind.DRAFT_CONFIG_PREVIEW) {
                if (revision != null || yaml != null || connectionProbeRole != null || document == null || !document.isObject()
                        || !document.path("config").isObject() || !document.path("bindings").isObject()
                        || !taskId.equals(document.path("config").path("pipelineId").textValue())
                        || executor == null || !Objects.equals(executor.nodeId(),document.path("ownerNodeId").textValue()))
                    throw new IllegalArgumentException("DRAFT_PREFLIGHT_INVALID");
            } else if (!taskId.matches("[a-z0-9][a-z0-9._-]{0,63}") || revision == null
                    || !revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")) {
                throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
            }
            if (executor == null || executor.nodeId() == null
                    || !executor.nodeId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || executor.epoch() < 1 || executor.directory() == null || executor.incarnation() == null
                    || !executor.directory().matches("[a-f0-9-]{36}") || !executor.incarnation().matches("[a-f0-9-]{36}"))
                throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        } else if (connectionProbeRole != null || connectionProbeExecutor != null) {
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        }
        if (kind == Kind.CONNECTION_BROWSE) {
            if (connectionBrowse == null || connectionProbeRole == null)
                throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
            connectionBrowse.validate();
        } else if (connectionBrowse != null) {
            throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        }
        if (kind == Kind.TASK_METRICS || kind == Kind.TASK_METRICS_FRAGMENT) {
            if (limit < 1 || limit > 30 || subscriptionId != null && !subscriptionId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
            WorkspaceMetrics.Metric.named(subscriptionId == null ? HistoricalMetrics.Scope.DATA_FLOW : HistoricalMetrics.Scope.SUBSCRIPTION,
                    workspaceMetric);
            if (workspaceOwnerRevision != null && workspaceOwnerRevision <= 0)
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
            if (workspacePriorAssignment != null && (workspacePriorAssignment.version() != 4
                    || WorkspaceMetrics.Metric.DELIVERY_MILLIS.id().equals(workspaceMetric)))
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        } else if (kind == Kind.NODE_METRICS) {
            if (taskId == null || taskId.length() > 64 || limit < 1 || limit > 30 || subscriptionId != null
                    || workspaceOwnerRevision != null
                    || workspaceNodeCollector != null && !workspaceNodeCollector.validFor(taskId))
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
            WorkspaceMetrics.Metric.named(HistoricalMetrics.Scope.NODE, workspaceMetric);
        } else if (workspaceMetric != null || workspaceOwnerRevision != null) {
            throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        }
        if (kind == Kind.TASK_METRICS_FRAGMENT) {
            if (workspacePriorAssignment == null || workspaceOwnerRevision == null || workspaceNodeCollector == null
                    || workspacePartition == null || !workspacePartition.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        } else if (workspacePartition != null || workspacePriorAssignment != null && kind != Kind.TASK_METRICS
                || workspaceNodeCollector != null && kind != Kind.NODE_METRICS)
            throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        if(mutation()&&(requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}")))throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        if(kind==Kind.HANDOFF_ASSESS&&(ownerNodeId==null||revision==null||!revision.matches("[0-9a-f-]{36}")
                ||reference!=null&&(!reference.matches("[A-Za-z0-9_-]{8,128}")||reference.equals(requestId))))
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        if((kind==Kind.HANDOFF_PREPARE||kind==Kind.HANDOFF_RELEASE)&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")
                ||reference.equals(requestId)||kind==Kind.HANDOFF_PREPARE&&(revision==null||!revision.matches("[0-9a-f-]{36}")
                ||identityHash==null||!identityHash.matches("[0-9a-f]{64}"))))
            throw new IllegalArgumentException("HANDOFF_PREPARATION_REQUEST_INVALID");
        if((kind==Kind.HANDOFF_TARGET_FENCE||kind==Kind.HANDOFF_START_WORKER)&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")
                ||reference.equals(requestId)||revision==null||!revision.matches("[0-9a-f-]{36}")))
            throw new IllegalArgumentException(kind==Kind.HANDOFF_TARGET_FENCE?"HANDOFF_TARGET_FENCE_REQUEST_INVALID":"HANDOFF_WORKER_START_REQUEST_INVALID");
        if((handoffRpc()||kind==Kind.HANDOFF_PROBE)&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")
                ||handoffRpc()&&(revision==null||!revision.matches("[0-9a-f-]{36}"))))
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        boolean offline=kind==Kind.HANDOFF_OFFLINE_OWNER_COMMIT||offlineReadyRpc();
        if(offline?!Boolean.TRUE.equals(confirmOriginalUnavailable):confirmOriginalUnavailable!=null)
            throw new IllegalArgumentException("HANDOFF_OFFLINE_COMMIT_REQUEST_INVALID");
        boolean freeze=kind==Kind.HANDOFF_FREEZE_ORIGINAL||kind==Kind.HANDOFF_CANCEL_FREEZE||originalFreezeRpc()||offline;
        if(freeze?(handoffInventorySha256==null||!handoffInventorySha256.matches("[a-f0-9]{64}")):handoffInventorySha256!=null)
            throw new IllegalArgumentException("HANDOFF_ORIGINAL_FREEZE_REQUEST_INVALID");
        if((kind==Kind.HANDOFF_STAGE||kind==Kind.HANDOFF_COMMIT_OWNER||preparedHandoffRpc()||freeze)
                &&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")||revision==null||!revision.matches("[0-9a-f-]{36}")
                ||identityHash==null||!identityHash.matches("[a-f0-9]{64}")
                ||requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}")||requestId.equals(reference))
                ||handoffStaging!=null&&!preparedHandoffRpc()&&kind!=Kind.HANDOFF_FREEZE_ORIGINAL_RPC
                ||handoffRawStaging!=null&&!preparedHandoffRpc()
                ||handoffPreparation!=null&&kind!=Kind.HANDOFF_READINESS_RPC&&!originalFreezeRpc()&&!offlineReadyRpc())
            throw new IllegalArgumentException("HANDOFF_STAGING_REQUEST_INVALID");
        if(handoffCut!=null&&kind!=Kind.HANDOFF_CANDIDATE_PROBE)
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        if(handoffEvidenceScope!=null&&kind!=Kind.HANDOFF_EVIDENCE_PROBE&&kind!=Kind.HANDOFF_CUSTODY_PROBE
                ||(handoffArchive!=null)!=(kind==Kind.HANDOFF_CUSTODY_PROBE))
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        if(handoffClosedReceipts!=null&&kind!=Kind.HANDOFF_EVIDENCE_PROBE&&!originalFreezeRpc())
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        if((kind==Kind.CREATE||placementProbe())&&(yaml==null||yaml.getBytes(StandardCharsets.UTF_8).length>1024*1024))
            throw new IllegalArgumentException("CONFIG_REQUIRED");
        if(placementProbe()&&(requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}")
                ||identityHash==null||!identityHash.matches("[a-f0-9]{64}")||ownerNodeId==null||document!=null))
            throw new IllegalArgumentException("PLACEMENT_PROBE_INVALID");
        if(kind==Kind.CONFIG_PREVIEW||kind==Kind.CONFIG_UPDATE||kind==Kind.ROUTE_CUTOVER||kind==Kind.POSTGRES_REKEY||kind==Kind.TARGET_ADDITION){if(document==null||!document.isObject())throw new IllegalArgumentException("CONFIG_REQUIRED");ConfigurationDocuments.validate(document);}
        if(configurationProjection!=null&&(kind!=Kind.CONFIG_PREVIEW||!configurationProjection))
            throw new IllegalArgumentException("CONFIG_REQUIRED");
        if (crossDatabaseRouteReview != null && (kind != Kind.CONFIG_PREVIEW || !crossDatabaseRouteReview
                || configurationProjection != null || revision == null
                || !revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")))
            throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_REQUEST_INVALID");
        if (postgresRekeyReview!=null && (kind!=Kind.CONFIG_PREVIEW || ownerNodeId==null || !rekeyRevision()
                || configurationProjection!=null || crossDatabaseRouteReview!=null || postgresRekeyApproval!=null))
            throw new IllegalArgumentException("POSTGRES_REKEY_REVIEW_INVALID");
        if ((kind==Kind.POSTGRES_REKEY)!=(postgresRekeyApproval!=null))
            throw new IllegalArgumentException("POSTGRES_REKEY_APPROVAL_CHANGED");
        if (kind==Kind.POSTGRES_REKEY) {
            if (ownerNodeId==null || !rekeyRevision() || reference==null || !reference.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("POSTGRES_REKEY_APPROVAL_CHANGED");
            postgresRekeyApproval.validate(requestId);
        }
        if (crossDatabaseRouteApproval != null) {
            if (kind != Kind.ROUTE_CUTOVER || reference == null || !reference.matches("[a-f0-9]{64}")
                    || revision == null || !revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
                throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_REQUEST_INVALID");
            crossDatabaseRouteApproval.validate();
        }
        if(kind==Kind.TARGET_ADDITION&&(revision==null||!revision.matches("[0-9a-f-]{36}")
                ||reference==null||!reference.matches("ratis\\.[a-f0-9]{64}\\.[a-f0-9]{64}")))
            throw new IllegalArgumentException("TARGET_ADDITION_REQUEST_INVALID");
        if(kind==Kind.VALIDATION_REPORTS&&(cursor==null||!cursor.isEmpty()&&!cursor.matches("[0-9]{1,18}_[a-f0-9-]{36}")
                ||limit<1||limit>25))throw new IllegalArgumentException("VALIDATION_CATALOG_PAGE_INVALID");
        if(kind==Kind.VALIDATION_STORAGE&&(reportId==null||!reportId.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")))
            throw new IllegalArgumentException("VALIDATION_ID_INVALID");
        if(reviewValidationRetention()){
            if(validationRetention==null||revision==null||revision.isEmpty()||revision.length()>128)
                throw new IllegalArgumentException("VALIDATION_RETENTION_REVIEW_INVALID");
            validationRetention.validate();
        }else if(validationRetention!=null)throw new IllegalArgumentException("VALIDATION_RETENTION_REVIEW_INVALID");
        if(archivesValidation()){
            if(validationArchive==null||revision==null||revision.isEmpty()||revision.length()>128)
                throw new IllegalArgumentException("VALIDATION_ARCHIVE_REQUEST_INVALID");
            validationArchive.validate(action);
        }else if(validationArchive!=null)throw new IllegalArgumentException("VALIDATION_ARCHIVE_REQUEST_INVALID");
        if(adoptedEvidence!=null&&(!readsAdoptedEvidence()||!taskId.equals(adoptedEvidence.task())))
            throw new IllegalArgumentException("HANDOFF_ADOPTED_SCOPE_CHANGED");
        if(kind==Kind.RECOVERY_RECEIPT&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("RECOVERY_RECEIPT_ID_INVALID");
        if(kind==Kind.DESTINATION_RECEIPT&&(revision==null||!revision.matches("[0-9a-f-]{36}")
                ||subscriptionId==null||!subscriptionId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                ||errorCount<1||document!=null||yaml!=null))
            throw new IllegalArgumentException("DESTINATION_RECEIPT_REQUEST_INVALID");
        if(kind==Kind.KAFKA_NOTICE_APPROVAL&&(revision==null||!revision.matches("[a-f0-9-]{36}")
                ||reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")||reference.equals(requestId)
                ||identityHash==null||!identityHash.matches("[a-f0-9]{64}")||yaml!=null||document!=null))
            throw new IllegalArgumentException("KAFKA_NOTICE_APPROVAL_REQUEST_INVALID");
        if(kafkaSkipReason!=null&&(kind!=Kind.KAFKA_NOTICE_PLAN&&kind!=Kind.KAFKA_NOTICE_APPROVAL
                ||!io.github.rivomesh.cdc.KafkaNoticePlanning.validSkipReason(kafkaSkipReason)))
            throw new IllegalArgumentException("KAFKA_NOTICE_TERMINAL_APPROVAL_INVALID");
        if((kind==Kind.KAFKA_NOTICE_PREFLIGHT||kind==Kind.KAFKA_NOTICE_DISPATCH)&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")
                ||revision==null||!revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                ||identityHash==null||!identityHash.matches("[a-f0-9]{64}")||kind==Kind.KAFKA_NOTICE_PREFLIGHT&&requestId!=null||yaml!=null||document!=null))
            throw new IllegalArgumentException(kind==Kind.KAFKA_NOTICE_DISPATCH
                    ?"KAFKA_NOTICE_DISPATCH_REQUEST_INVALID":"KAFKA_NOTICE_PREFLIGHT_REQUEST_INVALID");
        if(kind==Kind.KAFKA_NOTICE_DISPATCH&&requestId.equals(reference))
            throw new IllegalArgumentException("KAFKA_NOTICE_DISPATCH_REQUEST_INVALID");
        if(kind==Kind.KAFKA_CATALOG_PROBE&&(revision==null||!revision.matches("[a-f0-9-]{36}")
                ||identityHash==null||!identityHash.matches("[a-f0-9]{64}")||yaml!=null||document!=null))
            throw new IllegalArgumentException("KAFKA_NOTICE_CATALOG_PROBE_INVALID");
        if(kind==Kind.KAFKA_NOTICE_PLAN||kind==Kind.KAFKA_PHYSICAL_RECEIPT){
            String invalid=kind==Kind.KAFKA_PHYSICAL_RECEIPT?"KAFKA_PHYSICAL_RECEIPT_REQUEST_INVALID":"KAFKA_NOTICE_REQUEST_INVALID";
            if(kind==Kind.KAFKA_PHYSICAL_RECEIPT&&(yaml!=null||document!=null)||reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")
                    ||revision==null||!revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
                throw new IllegalArgumentException(invalid);
            if(kafkaNoticePredecessor!=null&&(kafkaNoticePredecessor.task()==null||kafkaNoticePredecessor.administrator()==null
                    ||kafkaNoticePredecessor.receipt()==null||!taskId.equals(kafkaNoticePredecessor.task().taskId())
                    ||!revision.equals(kafkaNoticePredecessor.task().revision())
                    ||!reference.equals(kafkaNoticePredecessor.receipt().requestId())))
                throw new IllegalArgumentException(invalid);
        }else if(kafkaNoticePredecessor!=null)throw new IllegalArgumentException("KAFKA_NOTICE_REQUEST_INVALID");
        if (kind == Kind.CONFIG_BACKUP) {
            if (backupKey == null || !backupKey.matches("[A-Za-z0-9+/]{43}=") || revision == null
                    || !revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")) {
                throw new IllegalArgumentException("CONFIG_BACKUP_REQUEST_INVALID");
            }
        } else if (kind == Kind.NODE_RECOVERY_BUNDLE) {
            if (!taskId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || (backupKey == null) == (nodeRecoveryRecipient == null)
                    || backupKey != null && !backupKey.matches("[A-Za-z0-9+/]{43}=")
                    || nodeRecoveryRecipient != null && !nodeRecoveryRecipient.matches("[A-Za-z0-9+/=]{200,800}")) {
                throw new IllegalArgumentException("RATIS_RECOVERY_REQUEST_INVALID");
            }
        } else if (backupKey != null) {
            throw new IllegalArgumentException("CONFIG_BACKUP_REQUEST_INVALID");
        }
        if (nodeRecoveryRecipient != null && kind != Kind.NODE_RECOVERY_BUNDLE) {
            throw new IllegalArgumentException("RATIS_RECOVERY_REQUEST_INVALID");
        }
        if (kind == Kind.STRUCTURE) {
            if (structure == null || revision == null || !revision.matches("[a-f0-9-]{36}"))
                throw new IllegalArgumentException("STRUCTURE_SELECTION_INVALID");
            structure.validate();
        } else if (structure != null) throw new IllegalArgumentException("STRUCTURE_SELECTION_INVALID");
        if(kind==Kind.DIAGNOSTICS)WorkerDiagnostics.validatePage(cursor,limit,subscriptionId,diagnosticCategory,diagnosticSince);
        else if(diagnosticCategory!=null||diagnosticSince!=null)throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
        if(kind==Kind.CAPTURE_EXCLUSIONS&&(cursor==null||!cursor.isEmpty()&&!cursor.matches("[A-Za-z0-9_-]{8,128}")
                ||limit<1||limit>25))throw new IllegalArgumentException("CAPTURE_EXCLUSION_PAGE_INVALID");
        if(ddlReview()||ddlApproval()){
            if(errorCount<0||revision==null||!revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                    ||subscriptionId!=null||yaml!=null||document!=null
                    ||ddlReview()&&(reference!=null||requestId!=null))
                throw new IllegalArgumentException(mysqlDdlApply()||kind==Kind.MYSQL_DDL_REVIEW
                        ?"MYSQL_DDL_REQUEST_INVALID":oracleColumnApply()||kind==Kind.ORACLE_COLUMN_REVIEW
                        ?"ORACLE_DDL_REQUEST_INVALID":gaussDdlApply()||kind==Kind.GAUSS_DDL_REVIEW
                        ?"GAUSSDB_DDL_REQUEST_INVALID":"POSTGRESQL_TRUNCATE_REQUEST_INVALID");
            if(mysqlDdlApply())io.github.rivomesh.cdc.JdbcMysqlSchemaMigration.validateApproval(reference,requestId);
            if(postgresTruncateApprove())io.github.rivomesh.cdc.PostgresTruncateRecovery.validateApproval(reference,requestId);
            if(oracleColumnApply())io.github.rivomesh.cdc.JdbcOracleColumnMigration.validateApproval(reference,requestId);
            if(gaussDdlApply())io.github.rivomesh.cdc.JdbcGaussDdlReplay.validateApproval(reference,requestId);
        }
        if(captureRetention()&&(errorCount<0||subscriptionId!=null||reference==null||!reference.matches("[0-9a-f]{64}")))
            throw new IllegalArgumentException("CAPTURE_EVIDENCE_REQUEST_INVALID");
        if(excludesCapture()){
            if(captureExclusion==null||errorCount<0||subscriptionId!=null)
                throw new IllegalArgumentException("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
            captureExclusion.validate();
        }else if(captureExclusion!=null)throw new IllegalArgumentException("CAPTURE_EXCLUSION_ACTION_REQUIRED");
        if(kind==Kind.FAILURE_EVIDENCE_SUMMARY||kind==Kind.FAILURE_EVIDENCE_EVENTS){
            io.github.rivomesh.recovery.FailureEvidence.uuid(reference);
            if(kind==Kind.FAILURE_EVIDENCE_EVENTS&&(!Arrays.asList("RAW","NORMALIZED").contains(action)||limit<1||limit>100||cursor==null||!cursor.matches("0|[1-9][0-9]{0,6}")))throw new IllegalArgumentException("FAILURE_EVIDENCE_PAGE_INVALID");
        }
        if(correctionAction()||correctionRead()){
            if(correction==null||targetForCorrectionInvalid())throw new IllegalArgumentException("CORRECTION_REQUEST_INVALID");
            correction.validate(kind==Kind.CORRECTION_SCHEMA,correctionAction());
        }else if(correction!=null)throw new IllegalArgumentException("CORRECTION_ACTION_REQUIRED");
        if (compensationAction()) {
            if (compensation == null) throw new IllegalArgumentException("COMPENSATION_APPROVAL_INVALID");
            compensation.validate(action);
        } else if (compensation != null) throw new IllegalArgumentException("COMPENSATION_ACTION_REQUIRED");
        if(gapAction()){if(gap==null)throw new IllegalArgumentException("GAP_VERIFICATION_REQUEST_INVALID");gap.validate("GAP_VERIFY_EXECUTE".equals(action));}else if(gap!=null)throw new IllegalArgumentException("GAP_VERIFICATION_ACTION_REQUIRED");
        if(kind==Kind.GAP_VERIFICATION&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")))throw new IllegalArgumentException("GAP_VERIFICATION_PLAN_INVALID");
        if(skipAction()){if(skip==null)throw new IllegalArgumentException("SKIP_REQUEST_INVALID");skip.validate(action);}else if(skip!=null)throw new IllegalArgumentException("SKIP_ACTION_REQUIRED");
        if(kind==Kind.SKIP_PLAN&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")||action!=null&&!"NATIVE".equals(action)))throw new IllegalArgumentException("SKIP_PLAN_REFERENCE_INVALID");
        if(kind==Kind.SKIP_PLANS||kind==Kind.GAPS){
            if(target==null||!target.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||limit<1||limit>100||cursor==null)throw new IllegalArgumentException("SKIP_PAGE_INVALID");
            if(kind==Kind.SKIP_PLANS&&!cursor.isEmpty()&&!cursor.matches("[A-Za-z0-9_-]{8,128}"))throw new IllegalArgumentException("SKIP_PAGE_INVALID");
            if(kind==Kind.GAPS)try{if(!cursor.matches("0|[1-9][0-9]{0,18}")||Long.parseLong(cursor)<0)throw new IllegalArgumentException();}catch(RuntimeException invalid){throw new IllegalArgumentException("GAP_CURSOR_INVALID");}
        }
        if(commitRecovery()){if(commit==null)throw new IllegalArgumentException("FAILURE_ACK_REQUEST_INVALID");commit.validate();}else if(commit!=null)throw new IllegalArgumentException("FAILURE_ACK_ACTION_REQUIRED");
        if(recoveryCancel()&&(reference==null||!reference.matches("[A-Za-z0-9_-]{8,128}")||reference.equals(requestId)))
            throw new IllegalArgumentException("RECOVERY_CANCEL_REQUEST_INVALID");
        if(kafkaReview())validateKafkaScope(revision,subscriptionId,errorCount);
        if (kind == Kind.ACTION && DELETE_ARCHIVED_TASK.equals(action) && !Objects.equals(taskId, reference))
            throw new IllegalArgumentException("TASK_DELETE_CONFIRMATION_REQUIRED");
        if (kind == Kind.ACTION && ACCEPT_GAUSS_DN_RISK.equals(action)
                && (!Objects.equals(taskId,reference) || errorCount < 0 || subscriptionId != null))
            throw new IllegalArgumentException("GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED");
        if(kind==Kind.ACTION&&!archivalAction(action)&&!validationMaintenance()&&!captureRetention()&&!ddlApproval()&&!excludesCapture()&&!recoveryCancel()&&!correctionAction()&&!compensationAction()&&!kafkaReview()&&!journalMigration(action)&&!Arrays.asList("START","STOP","PAUSE","RESUME",ACCEPT_GAUSS_DN_RISK,"CHECK","RESUME_TARGET","VALIDATE","VALIDATE_RETRY","VALIDATE_CANCEL","REPAIR_PLAN","REPAIR_EXECUTE","REPAIR_CANCEL","FAILURE_REVIEW","CONFIRM_COMMIT","SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","GAP_VERIFY_CANCEL").contains(action))throw new IllegalArgumentException("ACTION_INVALID");
    }
    static final String KAFKA_REVIEW_ACTION="REVIEW_KAFKA_RECEIPTS";
    static final String ACCEPT_GAUSS_DN_RISK="ACCEPT_GAUSS_DN_RISK";
    static final String MIGRATE_POSTGRES_JOURNAL="MIGRATE_POSTGRES_JOURNAL";
    static final String MIGRATE_MYSQL_JOURNAL="MIGRATE_MYSQL_JOURNAL";
    static final String MIGRATE_LOCAL_JOURNAL="MIGRATE_LOCAL_JOURNAL";
    static final String MIGRATE_GAUSS_JOURNAL="MIGRATE_GAUSS_JOURNAL";
    static boolean journalMigration(String action){
        return MIGRATE_POSTGRES_JOURNAL.equals(action)||MIGRATE_MYSQL_JOURNAL.equals(action)
                ||MIGRATE_LOCAL_JOURNAL.equals(action)||MIGRATE_GAUSS_JOURNAL.equals(action);
    }
    static void validateKafkaScope(String revision,String subscription,long generation){
        if(revision==null||!revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                ||subscription==null||!subscription.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||generation<0)
            throw new IllegalArgumentException("KAFKA_RECOVERY_REQUEST_INVALID");
    }
    boolean kafkaReview(){return kind==Kind.ACTION&&KAFKA_REVIEW_ACTION.equals(action);}
    boolean reviewValidationRetention(){return kind==Kind.ACTION&&ValidationRetention.ACTION.equals(action);}
    boolean archivesValidation(){return kind==Kind.ACTION&&(ValidationArchive.COPY.equals(action)
            ||ValidationArchive.RESTORE.equals(action)||ValidationArchive.RECLAIM.equals(action));}
    boolean validationMaintenance(){return reviewValidationRetention()||archivesValidation();}
    boolean skipAction(){return kind==Kind.ACTION&&Arrays.asList("SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL").contains(action);}
    private boolean targetForCorrectionInvalid(){return subscriptionId==null||!subscriptionId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||errorCount<0||revision==null||revision.isEmpty()||revision.length()>128;}
    boolean correctionAction(){return kind==Kind.ACTION&&"CORRECTION_EXECUTE".equals(action);}
    boolean correctionRead(){return kind==Kind.CORRECTION_SCHEMA||kind==Kind.CORRECTION_PREVIEW;}
    boolean handoffRpc(){return kind==Kind.HANDOFF_CANDIDATE_PROBE||kind==Kind.HANDOFF_EVIDENCE_PROBE
            ||kind==Kind.HANDOFF_CUSTODY_PROBE||preparedHandoffRpc()||originalFreezeRpc()||offlineReadyRpc();}
    boolean placementProbe(){return kind==Kind.AUTO_PLACEMENT_PROBE;}
    boolean offlineReadyRpc(){return kind==Kind.HANDOFF_OFFLINE_READY_RPC;}
    boolean originalFreezeRpc(){return kind==Kind.HANDOFF_FREEZE_ORIGINAL_RPC||kind==Kind.HANDOFF_CANCEL_FREEZE_RPC;}
    boolean preparedHandoffRpc(){return kind==Kind.HANDOFF_STAGING_RPC||kind==Kind.HANDOFF_READINESS_RPC;}
    boolean readsAdoptedEvidence(){return kind==Kind.VALIDATION_REPORTS||kind==Kind.VALIDATION_REPORT
            ||kind==Kind.VALIDATION_STORAGE||kind==Kind.VALIDATION_DIFFERENCES||kind==Kind.RECOVERY_RECEIPT||kind==Kind.HANDOFF_RAW_HISTORY||kind==Kind.HANDOFF_FAILURE_HISTORY;}
    boolean readAtRevision(){return ddlReview()||kind==Kind.CONFIG_PREVIEW||kind==Kind.CONFIG_BACKUP||kind==Kind.DESTINATION_RECEIPT||kind==Kind.KAFKA_NOTICE_PLAN||kind==Kind.KAFKA_CATALOG_PROBE
            ||kind==Kind.KAFKA_PHYSICAL_RECEIPT||correctionRead()||handoffRpc();}
    boolean compensationAction(){return kind==Kind.ACTION&&CompensationRequest.handles(action);}
    boolean gapAction(){return kind==Kind.ACTION&&Arrays.asList("GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE").contains(action);}
    boolean recoveryCancel(){return kind==Kind.ACTION&&"RECOVERY_CANCEL".equals(action);}
    static boolean cancellableRecovery(String action){return CompensationRequest.handles(action)||"CORRECTION_EXECUTE".equals(action);}
    boolean skipRecovery(){return recoveryCancel()||correctionRead()||correctionAction()||compensationAction()||kind==Kind.ACTION&&"GAP_VERIFY_CANCEL".equals(action)||gapAction()||kind==Kind.GAP_VERIFICATION||skipAction()||kind==Kind.SKIP_PLAN||kind==Kind.SKIP_PLANS||kind==Kind.GAPS;}
    boolean commitRecovery(){return kind==Kind.ACTION&&"CONFIRM_COMMIT".equals(action);}
    static final String MYSQL_DDL_APPLY="MYSQL_DDL_APPLY";
    boolean mysqlDdlApply(){return kind==Kind.ACTION&&MYSQL_DDL_APPLY.equals(action);}
    static final String POSTGRES_TRUNCATE_APPROVE="POSTGRES_TRUNCATE_APPROVE";
    boolean postgresTruncateApprove(){return kind==Kind.ACTION&&POSTGRES_TRUNCATE_APPROVE.equals(action);}
    static final String ORACLE_COLUMN_APPLY="ORACLE_COLUMN_APPLY";
    boolean oracleColumnApply(){return kind==Kind.ACTION&&ORACLE_COLUMN_APPLY.equals(action);}
    static final String GAUSS_DDL_APPLY="GAUSS_DDL_APPLY";
    boolean gaussDdlApply(){return kind==Kind.ACTION&&GAUSS_DDL_APPLY.equals(action);}
    boolean ddlApproval(){return mysqlDdlApply()||postgresTruncateApprove()||oracleColumnApply()||gaussDdlApply();}
    boolean ddlReview(){return kind==Kind.MYSQL_DDL_REVIEW||kind==Kind.POSTGRES_TRUNCATE_REVIEW||kind==Kind.ORACLE_COLUMN_REVIEW||kind==Kind.GAUSS_DDL_REVIEW;}
    String captureDigest(){return captureRetention()||ddlApproval()?reference:null;}
    boolean excludesCapture(){return kind==Kind.ACTION&&"CAPTURE_EXCLUDE".equals(action);}
    boolean captureRetention(){return kind==Kind.ACTION&&"CAPTURE_RETAIN".equals(action);}
    boolean failureReview(){return kafkaReview()||kind==Kind.DESTINATION_RECEIPT||kind==Kind.KAFKA_NOTICE_PLAN||kind==Kind.KAFKA_NOTICE_APPROVAL
            ||kind==Kind.KAFKA_NOTICE_PREFLIGHT||kind==Kind.KAFKA_NOTICE_DISPATCH||kind==Kind.KAFKA_CATALOG_PROBE||kind==Kind.KAFKA_PHYSICAL_RECEIPT||kind==Kind.FAILURE_EVIDENCE_SUMMARY
            ||kind==Kind.FAILURE_EVIDENCE_EVENTS||kind==Kind.ACTION&&"FAILURE_REVIEW".equals(action);}
    TaskRequest snapshot()throws Exception{validate();return Model.JSON.readValue(Model.JSON.writeValueAsBytes(this),TaskRequest.class);}
}
