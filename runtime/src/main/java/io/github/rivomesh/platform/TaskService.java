package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.cdc.LocalJournalCheckpointRecovery;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.FidelityPlan;
import io.github.rivomesh.cdc.JdbcEndpointProfiles;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import io.github.rivomesh.cdc.SourceSchemaWorkflows;
import io.github.rivomesh.SourceCaptureRecovery;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.LocalJournalNamespaceMigration;
import io.github.rivomesh.cdc.JournalObjectMigration;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.CrossDatabaseRoutePreflight;
import io.github.rivomesh.cdc.CrossDatabaseRouteExecution;
import io.github.rivomesh.cdc.CrossDatabaseRouteRecovery;
import io.github.rivomesh.cdc.CrossDatabaseRoutePlan;
import io.github.rivomesh.cdc.RouteCutover;
import io.github.rivomesh.cdc.HashRekeyMaintenance;
import io.github.rivomesh.cdc.BucketExpansion;
import io.github.rivomesh.cdc.OfflineTargetAddition;
import io.github.rivomesh.cdc.PreparedMessageTargets;
import io.github.rivomesh.cdc.SourceDdlRecovery;
import io.github.rivomesh.api.RetainedCaptureArchive;
import io.github.rivomesh.*;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageReceiptReview;
import io.github.rivomesh.cdc.TargetDataMaintenance;
import io.github.rivomesh.cdc.TargetRecoveryCompatibility;
import io.github.rivomesh.platform.HistoricalMetrics.Lifecycle;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessEvent;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessRole;
import io.github.rivomesh.validation.ValidationArchive;
import io.github.rivomesh.validation.ValidationRetention;
import java.io.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/** Durable operator intent, bounded asynchronous controls, and an isolated JVM for each configuration. */
public final class TaskService implements AutoCloseable {
    static final String ROUTE_CUTOVER = LegacyJdbcOperations.name("routeCutoverAction", "APPLY_ROUTE_CUTOVER");
    static final String MANAGED_REKEY = LegacyJdbcOperations.name("managedRekeyAction", "APPLY_MANAGED_REKEY");
    static final String TARGET_ADDITION = LegacyJdbcOperations.name("targetAdditionAction", "APPLY_TARGET_ADDITION");
    public static final class Conflict extends IllegalStateException { public Conflict(String code) { super(code); } }
    @com.fasterxml.jackson.databind.annotation.JsonNaming(TaskPropertyNames.class)
    public static final class Operation {
        public String id, action, subscriptionId, status="PENDING", code, createdAt=Instant.now().toString(), finishedAt;
        public long errorCount=-1;
        public String actorId,actorRole;
        public Map<String,Object> result=new LinkedHashMap<>();
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public MessageReceiptReview.Observation messageReceiptReview;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationRequest validation;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public RepairRequest repair;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CommitRequest commit;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public SkipRequest skip;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public GapVerificationRequest gap;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CompensationRequest compensation;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CorrectionRequest correction;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String gapPlanId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String skipPlanId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String failureEvidenceId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String failureActorRevision;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        @com.fasterxml.jackson.annotation.JsonProperty("ddlTenant") // Retain pending operations across upgrades.
        public TenantDirectory.SessionScope tenantSession;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String captureBoundaryHash;
        private final Map<String, String> sourceDdlPlans = new LinkedHashMap<>();

        @com.fasterxml.jackson.annotation.JsonAnyGetter
        public Map<String, String> sourceDdlPlans() { return sourceDdlPlans; }

        @com.fasterxml.jackson.annotation.JsonAnySetter
        public void sourceDdlPlan(String property, Object hash) {
            if (SourceDdlRoutes.planProperty(property) && hash instanceof String value) sourceDdlPlans.put(property, value);
        }

        private String ddlPlanHash() {
            var route = SourceDdlRoutes.forAction(action);
            return route == null ? null : sourceDdlPlans.get(route.planProperty());
        }
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String routeCutoverVersion,routeCutoverHash;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CrossDatabaseRoutePlan.Approval crossDatabaseRoute;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Boolean crossDatabaseRouteRatisDecision;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ManagedRekeyBinding.Approved managedRekey;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public TargetAdditionStage targetAddition;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public CaptureExclusionRequest captureExclusion;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationRetention.Request validationRetention;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ValidationArchive.Request validationArchive;
        public boolean cancelRequested;
    }
    @com.fasterxml.jackson.databind.annotation.JsonNaming(TaskPropertyNames.class)
    public static final class Control {
        public String revision=UUID.randomUUID().toString(), desired="STOPPED", fingerprint;
        public String createdBy,createdRole,createdAt;
        // Missing on existing registries and restored tasks. Only createReserved enrolls new drafts.
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean pendingFidelity;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String creatorGrant;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String archivedAt, archivedBy;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String deletedAt;
        public String configurationVersion,configurationHash,configurationFile;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public ManagedRecipientImport.Receipt recipientImport;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String recipientStart;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String automaticRecovery;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public TopologyRiskAcceptance topologyRisk;
        public List<Operation> operations=new ArrayList<>();
    }
    public record TopologyRiskAcceptance(String projectionHash, String acceptedAt) {}
    public static final class Receipt {
        public String taskId, signature, actorId,actorRole;
        public Receipt() {}
        Receipt(String taskId,String signature) { this.taskId=taskId; this.signature=signature; }
    }
    public static final class Registry {
        public int version=1;
        public String auditIdentity;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String sharedAccessIdentity,sharedClusterId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String globalTaskIdentity,globalNodeId,ownerDirectoryIdentity;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public AccountDirectory.State accounts;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String localOidcProfile;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public LocalNodeSettings localNodeSettings;
        public Map<String,Control> tasks=new LinkedHashMap<>();
        public Map<String,Receipt> requests=new LinkedHashMap<>();
        public List<AuditStore.Event> auditOutbox=new ArrayList<>();
    }
    record LocalNodeSettings(String revision, String baseRevision, String operation, String actor,
                             NodeRuntimeSettings settings) {}
    private String activeLocalSettings;
    private String localSettingsProblem;

    public record TargetAdditionStage(String version,String hash,String approvedCut,String originalRevision,boolean clustered) {}
    private static final class WorkerRuntime {
        final UUID attempt = UUID.randomUUID();
        final HistoricalMetrics.Subject subject;
        boolean readyRecorded;

        WorkerRuntime(HistoricalMetrics.Subject subject) { this.subject = subject; }
    }
    private static final class Entry {
        final Path path,configurationFile; final TaskDefinition config;
        final DecodeProgressSample progressSample = new DecodeProgressSample();
        volatile boolean projectionPending; final AtomicBoolean busy=new AtomicBoolean();
        volatile TaskWorker worker;
        WorkerRuntime workerRuntime;
        HistoricalMetrics.Subject workerRestartSubject;
        volatile TaskWorker.Diagnostic workerDiagnostic;
        volatile Map<String,Object> database=Collections.emptyMap();
        volatile HistoricalMetrics.Subject workspaceMetricsSubject;
        volatile String observedAt, problem, workerState="STOPPED";
        long routeCutoverRetryAt;
        long targetAdditionRetryAt;
        volatile long schemaReplayGeneration = -1, schemaReplayRetryAt;
        volatile int schemaReplayAttempts;
        volatile Map<String,Object> schemaReplay = Map.of();

        boolean replayBusy() {
            return "ACTIVE".equals(schemaReplay.get("state"));
        }
        volatile boolean statusAvailable;
        volatile long stoppedTenantVersion = -1;
        volatile int exits; volatile long retryAt;
        volatile boolean sourceStartBlocked, waitingForWorkerSlot;
        long recoveryReceiptRetryAt;
        volatile boolean permit;
        boolean ratisHandoff;
        Entry(Path path,Path configurationFile,TaskDefinition config) { this.path=path;this.configurationFile=configurationFile; this.config=config; }
    }
    private final PlatformConfig config;
    private final TaskBackend backend;
    private final OwnerMessageRecovery messageRecovery;
    private final ConfigurationVersions versions;
    private AuditStore audit;
    private SharedAccessStore sharedAccess;
    private volatile RatisManagedAccess ratisAccess;
    private volatile RatisTaskCreatorAccess ratisTaskCreators;
    private boolean ratisAccessPinned;
    private String auditProblem;
    private final ConfigurationDocuments documents;
    private final WorkerDiagnostics.ReadBudget diagnosticReads=new WorkerDiagnostics.ReadBudget();
    private final Semaphore structureReads = new Semaphore(2);
    private final Semaphore targetAdditionReads = new Semaphore(1);
    private final TaskWorker.Factory workers;
    private final TenantInFlight tenantInFlight = new TenantInFlight();
    private final Map<String,Entry> entries=new LinkedHashMap<>();
    record UnavailableConnector(String yaml, String code, com.fasterxml.jackson.databind.JsonNode document) {}
    private final Map<String,UnavailableConnector> unavailableConnectors = new LinkedHashMap<>();
    private final Map<String,Thread> operationThreads=new ConcurrentHashMap<>();
    private final Map<String,AtomicBoolean> recoveryCancellations=new HashMap<>();
    private final Set<String> ownerRequests=new HashSet<>();
    private final Set<String> ownerStartBlocks=new HashSet<>(),retiredOwners=new HashSet<>();
    private volatile OwnerWorkerLease ownerWorkerLease;
    @FunctionalInterface interface RatisTaskAdmission {
        void require(TaskDefinition task, TaskDefinition proposed, String operation, ControlStore.Lease lease);
    }
    private volatile RatisTaskAdmission ratisTaskAdmission;
    private volatile RatisTaskAdmission ratisCrossDatabaseRouteAdmission;
    @FunctionalInterface interface CrossDatabaseRouteCoordinator {
        CrossDatabaseRouteExecution.Coordinator open(TaskDefinition original, TaskDefinition candidate,
                                                            String operation, String actorRevision, CrossDatabaseRoutePlan.Approval approval,
                                                            ControlStore.Lease lease) throws IOException;
    }
    private volatile CrossDatabaseRouteCoordinator ratisCrossDatabaseRouteCoordinator;
    @FunctionalInterface interface RekeyEscrow {
        void retain(TaskDefinition original,TaskDefinition candidate,TaskRequest request,String actorRevision,
                    ControlStore.Lease lease) throws IOException;
    }
    private volatile RekeyEscrow ratisManagedRekeyEscrow;
    private volatile RatisTaskAdmission ratisManagedRekeyAdmission;
    @FunctionalInterface interface RatisTargetAdditionAdmission {
        void require(TaskDefinition task,TaskDefinition proposed,String operation,ControlStore.Lease lease);
    }
    private volatile RatisTargetAdditionAdmission ratisTargetAdditionAdmission;
    private java.util.function.Predicate<String> ratisWorkerStartAllowed;
    @FunctionalInterface interface PublicationGrantIssuer {PublicationOwnership.Grant issue(String task,String projection)throws Exception;}
    private volatile PublicationGrantIssuer publicationGrantIssuer;
    private final List<Map<String,String>> invalid=new ArrayList<>();
    private final Path statePath, logDirectory, workerDirectory, workspaceMetricsDirectory;
    private final LocalOidcSettings localOidc;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService controls;
    private final ExecutorService validations;
    // A long source scan must not occupy the sole validation thread or a control thread.
    // Leave excess work with the scheduler so an operator can still pause a waiting task.
    private final ExecutorService automaticReplays = new ThreadPoolExecutor(0,2,30,TimeUnit.SECONDS,
            new SynchronousQueue<>(),daemon("rivomesh-automatic-ddl"));
    private final ExecutorService progressChecks = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), daemon("rivomesh-decode-progress"));
    private final ExecutorService projectionChecks = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), daemon("rivomesh-mapping-preview"));
    private final Semaphore slots;
    private volatile WorkspaceMetrics workspaceMetrics;
    private volatile TaskWorkspaceMetrics taskWorkspaceMetrics;
    private volatile String workspaceMetricsNodeId;
    private final UUID managementAttempt = UUID.randomUUID();
    private final AtomicBoolean managementStartRecorded = new AtomicBoolean();
    private volatile boolean closed;
    private boolean schedulingStarted;
    private Registry registry;
    private final AccountDirectory.State configuredAccounts;

    public TaskService(PlatformConfig c) throws Exception {
        this(c,new TaskBackend.Database(),TaskWorker.Jvm.factory(c));
    }
    public TaskService(PlatformConfig c,TaskBackend backend,TaskWorker.Factory workers) throws Exception {
        this(c,backend,workers,true);
    }
    private TaskService(PlatformConfig c,TaskBackend backend,TaskWorker.Factory workers,boolean online) throws Exception {
        c.validate();configuredAccounts=AccountDirectory.configured(c); this.config=c; this.backend=backend; this.messageRecovery=new OwnerMessageRecovery(this,c,backend); this.workers=workers;
        if (c.cluster != null && c.cluster.ratis != null && c.cluster.ratis.commandKey != null) {
            var referenceCipher = new ControlCipher(c.cluster.ratis.commandKey, c.cluster.id, "ratis-task-configuration");
            var referenceKey = Base64.getUrlDecoder().decode(referenceCipher.signature(c.cluster.nodeId));
            documents = new ConfigurationDocuments(referenceKey);
            Arrays.fill(referenceKey, (byte) 0);
        } else {
            documents = new ConfigurationDocuments();
        }

        Path data=Paths.get(c.dataDirectory).toAbsolutePath().normalize();
        if (c.cluster == null) managedFiles = new ManagedFiles(data.resolve("managed-files"), null, null, () -> {});
        PrivateFiles.directory(data); PrivateFiles.directory(Paths.get(c.tasksDirectory));
        logDirectory=data.resolve("logs"); PrivateFiles.directory(logDirectory);
        workerDirectory=data.resolve("worker-configs");PrivateFiles.directory(workerDirectory);
        statePath=data.resolve("controller.json");
        localOidc = c.cluster == null ? new LocalOidcSettings(data, java.time.Clock.systemUTC()) : null;
        workspaceMetricsDirectory = data.resolve("telemetry").resolve("workspace");
        workspaceMetricsNodeId = nodeId();
        versions=new ConfigurationVersions(data);
        lockChannel=FileChannel.open(data.resolve("controller.lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
        FileLock acquired;
        try { acquired=lockChannel.tryLock(); }
        catch (OverlappingFileLockException e) { lockChannel.close(); throw new Conflict("CONTROLLER_ALREADY_RUNNING"); }
        if (acquired==null) { lockChannel.close(); throw new Conflict("CONTROLLER_ALREADY_RUNNING"); }
        lock=acquired;
        try {
            if ((c.cluster == null || c.cluster.ratis == null)
                    && Files.exists(data.resolve("ratis-control/identity"), LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("RATIS_CONTROL_REQUIRED");
            }
            Path accessMarker = data.resolve("ratis-managed-access");
            if (Files.isSymbolicLink(accessMarker)) throw new IOException("RATIS_ACCESS_MARKER_INVALID");
            if (Files.exists(accessMarker)) {
                if (!c.ratisManagedAccess() || !c.cluster.id.equals(new String(PrivateFiles.read(accessMarker, 256), StandardCharsets.UTF_8))) {
                    throw new IOException("RATIS_MANAGED_ACCESS_REQUIRED");
                }
                ratisAccessPinned = true;
            }
            if (Files.isSymbolicLink(statePath)) throw new IOException("SYMLINK_STATE");
            registry=Files.exists(statePath)?Model.JSON.readValue(Files.readAllBytes(statePath),Registry.class):new Registry();
            if ((registry.version!=1&&registry.version!=2&&registry.version!=3&&registry.version!=4) || registry.tasks==null || registry.requests==null || registry.auditOutbox==null) throw new IOException("CONTROL_STATE_INVALID");
            if (c.cluster == null && registry.localNodeSettings != null) loadLocalSettings();
            audit=new AuditStore(data,c.auditMaxEvents);
            if(c.cluster!=null&&!c.cluster.executes()){
                boolean files;try(Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))){files=paths.anyMatch(p->p.getFileName().toString().matches(".*\\.ya?ml"));}
                if(!registry.tasks.isEmpty()||files)throw new Conflict("CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY");
            }
            if(c.cluster!=null&&c.cluster.sharedTasks&&registry.version<4){
                boolean files;try(Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))){files=paths.anyMatch(p->p.getFileName().toString().matches(".*\\.ya?ml"));}
                if(!registry.tasks.isEmpty()||files)throw new Conflict("GLOBAL_TASK_IMPORT_REQUIRED");
            }
            if(registry.auditIdentity!=null&&!registry.auditIdentity.equals(audit.identity()))throw new IOException("AUDIT_STORE_IDENTITY_CHANGED");
            registry.auditIdentity=audit.identity();
            if(registry.version==2&&registry.accounts==null||registry.version==1&&registry.accounts!=null)throw new IOException("ACCOUNT_STATE_INVALID");
            if(registry.version>=3&&(registry.sharedAccessIdentity==null||!registry.sharedAccessIdentity.matches("[a-f0-9-]{36}")||registry.sharedClusterId==null||c.cluster==null||!c.cluster.sharedAccess||!registry.sharedClusterId.equals(c.cluster.id)))throw new IOException("SHARED_ACCESS_REQUIRED");
            if(registry.version<3&&(registry.sharedAccessIdentity!=null||registry.sharedClusterId!=null))throw new IOException("CONTROL_STATE_INVALID");
            if(registry.version==4&&(c.cluster==null||!c.cluster.sharedTasks||!Objects.equals(c.cluster.nodeId,registry.globalNodeId)||!uuid(registry.globalTaskIdentity)||!uuid(registry.ownerDirectoryIdentity)))throw new IOException("GLOBAL_TASK_AUTHORITY_REQUIRED");
            if(registry.version!=4&&(registry.globalTaskIdentity!=null||registry.globalNodeId!=null||registry.ownerDirectoryIdentity!=null))throw new IOException("CONTROL_STATE_INVALID");
            if(registry.accounts==null&&((Number)audit.accessAnchor().get("version")).longValue()>0)throw new IOException("ACCOUNT_STATE_REQUIRED");
            if (c.ratisManagedAccess() && registry.accounts != null) throw new Conflict("RATIS_ACCESS_MIGRATION_REQUIRED");
            if(registry.accounts!=null)AccountDirectory.validate(registry.accounts);
            else if(!c.ratisManagedAccess()&&c.accessMode==PlatformConfig.AccessMode.MANAGED&&(c.cluster==null||!c.cluster.sharedAccess)){
                if(((Number)audit.accessAnchor().get("version")).longValue()>0)throw new IOException("ACCOUNT_STATE_REQUIRED");
                AccountDirectory.State initial=Model.JSON.readValue(Model.JSON.writeValueAsBytes(configuredAccounts),AccountDirectory.State.class);initial.managed=true;initial.identity=UUID.randomUUID().toString();initial.revision=UUID.randomUUID().toString();initial.version=1;AccountDirectory.validate(initial);registry.version=2;registry.accounts=initial;registry.auditOutbox.add(AccountDirectory.event(initial,"ACTIVATE",null,null));
            }

            Set<Path> managed=new HashSet<>();
            for(Map.Entry<String,Control> registered:registry.tasks.entrySet())if(registered.getValue().configurationVersion!=null){Control state=registered.getValue();Path file=configurationFile(state.configurationFile);if(!managed.add(file))throw new IOException("CONTROL_STATE_INVALID");loadManaged(registered.getKey(),state,file);}
            try (Stream<Path> paths=Files.list(Paths.get(c.tasksDirectory))) {
                paths.filter(p -> !managed.contains(p.toAbsolutePath().normalize())&&p.getFileName().toString().matches(".*\\.ya?ml")).sorted().forEach(p -> load(p));
            }
            if(registry.version>=3){verifyAccessAnchor();bindSharedAccess();}
            persist(registry);
            flushAudit();verifyAccessAnchor();
            if(c.cluster!=null&&c.cluster.sharedAccess&&sharedAccess==null)bindSharedAccess();
            AuditStore.Event started=new AuditStore.Event();started.kind="AGENT".equals(nodeRole())?"AGENT_STARTED":"CONTROLLER_STARTED";started.status="READY";
            if (activeLocalSettings != null) {
                started.correlation = activeLocalSettings;
                started.code = "NODE_SETTINGS_APPLIED";
            }
            appendAudit(started);
        } catch (Exception e) { if(audit!=null)try{audit.close();}catch(IOException ignored){}lock.release(); lockChannel.close(); throw e; }
        slots=new Semaphore(c.maxRunningTasks);
        controls=Executors.newFixedThreadPool(c.controlThreads,daemon("rivomesh-control"));
        validations=new ThreadPoolExecutor(1,1,0,TimeUnit.MILLISECONDS,new ArrayBlockingQueue<>(c.maxTasks),daemon("rivomesh-validation"),new ThreadPoolExecutor.AbortPolicy());
        scheduler=Executors.newSingleThreadScheduledExecutor(daemon("rivomesh-scheduler"));
        if (online) {
            workspaceMetrics = new WorkspaceMetrics(workspaceMetricsDirectory);
            recordManagementStart();
            if (c.cluster == null || !c.cluster.sharedTasks && c.cluster.ratis == null) beginOwnerScheduling();
            else if (!c.cluster.executes()) {
                scheduler.scheduleWithFixedDelay(this::observeWorkspaceNode, 0, c.pollMillis, TimeUnit.MILLISECONDS);
            }
        }
    }
    static TaskService deferredOwner(PlatformConfig config,TaskBackend backend,TaskWorker.Factory workers)throws Exception{
        if(config.cluster==null||!config.cluster.sharedAccess)throw new IllegalArgumentException("OWNER_SHARED_STORE_REQUIRED");return new TaskService(config,backend,workers,false);
    }
    synchronized void beginOwnerScheduling() {
        ensureOpen();
        if (config.cluster != null && !config.cluster.executes()) throw new Conflict("OWNER_ROLE_REQUIRED");
        if (config.cluster != null && config.cluster.ratis != null && ratisTaskAdmission == null) {
            throw new Conflict("OWNER_WORKER_LEASE_REQUIRED");
        }
        if (!schedulingStarted) {
            if (workspaceMetrics == null) workspaceMetrics = new WorkspaceMetrics(workspaceMetricsDirectory);
            recordManagementStart();
            scheduler.scheduleWithFixedDelay(this::schedule, 0, config.pollMillis, TimeUnit.MILLISECONDS);
            schedulingStarted = true;
        }
    }
    void bindOwnerWorkerLease(OwnerWorkerLease lease){ownerWorkerLease=Objects.requireNonNull(lease);}
    void bindRatisWorkerLease(OwnerWorkerLease lease, RatisTaskAdmission admission,
                              java.util.function.Predicate<String> startAllowed) {
        bindOwnerWorkerLease(lease);
        ratisWorkerStartAllowed = Objects.requireNonNull(startAllowed);
        ratisTaskAdmission = Objects.requireNonNull(admission);
    }
    void bindRatisTargetAdditionAdmission(RatisTargetAdditionAdmission admission){
        ratisTargetAdditionAdmission=Objects.requireNonNull(admission);
    }
    void bindRatisCrossDatabaseRouteAdmission(RatisTaskAdmission admission, CrossDatabaseRouteCoordinator coordinator) {
        ratisCrossDatabaseRouteCoordinator=Objects.requireNonNull(coordinator);
        ratisCrossDatabaseRouteAdmission=Objects.requireNonNull(admission);
    }

    void bindRatisManagedRekey(RatisTaskAdmission admission,RekeyEscrow escrow) {
        ratisManagedRekeyEscrow=Objects.requireNonNull(escrow);
        ratisManagedRekeyAdmission=Objects.requireNonNull(admission);
    }

    private boolean confirmRatisTask(Entry entry) {
        RatisTaskAdmission admission = ratisTaskAdmission;
        if (admission == null) return true;
        for(var target:entry.config.pipeline.targets) {
            String owner = PreparedMessageTargets.ownerNode(target);
            if (owner != null && !owner.equals(config.cluster.nodeId))
                throw new Conflict(PreparedMessageTargets.wrongOwner(target));
        }
        var lease = ownerWorkerLease.launchGeneration();
        if (lease != null) {
            try {
                admission.require(entry.config, null, null, lease);
                if (ownerWorkerLease.permitsStart(lease)) return true;
            } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable unavailable) {
                // Keep unstarted work pending until the node can confirm a new admission.
            }
        }
        entry.problem = "CONTROL_STORE_UNAVAILABLE";
        return false;
    }

    void bindPublicationGrantIssuer(PublicationGrantIssuer issuer){publicationGrantIssuer=Objects.requireNonNull(issuer);}

    record PublicationGrantInput(String version, PipelineConfig pipeline) {}
    record PublicationHistoryInitial(String version, String requestId, Map<String, PublicationHistoryEnrollments.FixedRoute> routes) {}

    synchronized PublicationGrantInput publicationGrantInput(String task, String projection) {
        var entry = require(task);
        var current = registry.tasks.get(task);
        if (current.configurationVersion == null) {
            throw new Conflict(MessageRecoveryV1.PHYSICAL_CONFIGURATION_NOT_ACTIVE);
        }
        if (!entry.config.workerYaml.equals(projection)) {
            throw new Conflict(MessageRecoveryV1.PHYSICAL_WORKER_PROJECTION_CHANGED);
        }
        return new PublicationGrantInput(current.configurationVersion, entry.config.pipeline);
    }

    synchronized PublicationHistoryInitial publicationHistoryInitial(String task) throws Exception {
        var current = registry.tasks.get(task);
        String version = current.configurationVersion, hash = current.configurationHash;
        var activeRoutes = PublicationHistoryEnrollments.fixedRoutes(require(task).config.workerYaml);
        Set<String> seen = new HashSet<>();
        while (version != null && seen.add(version)) {
            var stored = versions.read(task, version, hash);
            if (!PublicationHistoryEnrollments.requested(stored.yaml)
                    || !activeRoutes.equals(PublicationHistoryEnrollments.fixedRoutes(stored.yaml))) {
                throw new Conflict(MessageRecoveryV1.HISTORY_ORIGIN_AUTHORITY_CHANGED);
            }
            var metadata = stored.version;
            if (metadata.parent == null && "CREATE".equals(metadata.action) && metadata.requestId != null) {
                return new PublicationHistoryInitial(metadata.id, metadata.requestId, activeRoutes);
            }
            version = metadata.parent;
            hash = metadata.parentHash;
        }
        throw new Conflict(MessageRecoveryV1.HISTORY_ORIGIN_CREATE_REQUIRED);
    }

    private PublicationOwnership.Grant publicationGrant(Entry entry)throws Exception{
        PublicationGrantIssuer issuer=publicationGrantIssuer;
        PipelineConfig pipeline=entry.config.pipeline;
        boolean enrolled=pipeline.publicationHistoryFromFirstSend;
        if(issuer==null&&enrolled)throw new Conflict(MessageRecoveryV1.HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED);
        PublicationOwnership.Grant grant=issuer!=null
                &&pipeline.targets.stream().anyMatch(target->target.physicalMessageTarget())
                ?issuer.issue(entry.config.jobId,entry.config.workerYaml):null;
        if(enrolled)entry.config.holdExistingLocalJournal();
        return grant;
    }

    private OwnerWorkerLease managedWorkerLease(Entry entry){
        if (config.cluster != null && config.cluster.ratis != null) return ownerWorkerLease;
        PipelineConfig pipeline=entry.config.pipeline;
        return pipeline.journal.managedWriter||pipeline.publicationHistoryFromFirstSend?ownerWorkerLease:null;
    }
    synchronized void holdOwnerStart(String task,boolean hold){if(hold)ownerStartBlocks.add(task);else ownerStartBlocks.remove(task);}
    synchronized ManagedRecipientImport.Receipt installStoppedRecipient(ManagedRecipientImport.Grant grant,
            ManagedRecipientImport.FrozenConfig frozen)throws Exception{
        ensureOpen();
        ManagedRecipientImport.Receipt receipt=ManagedRecipientImport.validate(grant,frozen);
        HandoffPreparations.Plan plan=grant.committed();HandoffPreparations.WriterCommit commit=plan.writerCommit();
        HandoffPreparations.Binding destination=plan.evidence().candidate();
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!destination.node().equals(config.cluster.nodeId)||!grant.authority().equals(registry.globalTaskIdentity)
                ||!destination.directory().equals(registry.ownerDirectoryIdentity))throw new ControlStore.Fenced();
        String id=plan.task();
        TaskDefinition parsed=parseTask(frozen.successorYaml());
        if(!id.equals(parsed.jobId))throw new Conflict("HANDOFF_RECIPIENT_FROZEN_CONFIG_CHANGED");
        Control existing=registry.tasks.get(id);
        if(existing!=null){
            Entry entry=require(id);
            if(!receipt.equals(existing.recipientImport)||!"STOPPED".equals(existing.desired)||entry.worker!=null&&entry.worker.alive()
                    ||!commit.revision().equals(existing.revision)||!commit.configuration().equals(existing.configurationVersion)
                    ||!parsed.fingerprint().equals(existing.fingerprint)||!existing.operations.isEmpty()
                    ||!frozen.successorYaml().equals(versions.read(id,existing.configurationVersion,existing.configurationHash).yaml))
                throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
            return projectStoppedRecipient(entry,receipt);
        }
        validateTask(parsed,null);
        Path path=configurationFile(id+".yml");
        if(Files.exists(path,LinkOption.NOFOLLOW_LINKS))throw new Conflict("CONFIG_FILE_EXISTS");
        ConfigurationVersions.Stored stored=versions.importHandoff(id,commit.configuration(),frozen.successorYaml(),plan.id(),plan.closedAt());
        Control admitted=new Control();admitted.revision=commit.revision();admitted.fingerprint=parsed.fingerprint();
        admitted.configurationVersion=stored.version.id;admitted.configurationHash=stored.hash;admitted.configurationFile=path.getFileName().toString();
        admitted.recipientImport=receipt;
        Registry next=copy();next.tasks.put(id,admitted);
        AuditStore.Event event=new AuditStore.Event();event.kind="HANDOFF_RECIPIENT_CONFIG_IMPORTED";event.taskId=id;
        event.actorId=commit.actor();event.actorRole="ADMIN";event.subjectId=commit.configuration();
        event.clientRequestHash=AuditStore.hash(plan.id());event.operationHash=receipt.configurationSha256();event.status="STOPPED";
        next.auditOutbox.add(event);
        persist(next);
        Entry entry=new Entry(stored.document,path,parsed);entries.put(id,entry);
        return projectStoppedRecipient(entry,receipt);
    }
    HandoffEvidenceAdoption.Receipt installAdoptedHandoffEvidence(ManagedRecipientImport.Grant grant)throws Exception{
        ControlCipher guard;
        synchronized(this){
            requireEvidenceRecipient(grant);
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        HandoffEvidenceAdoption.Receipt result=HandoffEvidenceAdoption.install(statePath.getParent(),grant.committed(),guard);
        synchronized(this){requireEvidenceRecipient(grant);}
        return result;
    }
    synchronized io.github.rivomesh.PipelineConfig parkedFenceConfig(ManagedRecipientImport.Grant grant)throws Exception{
        requireEvidenceRecipient(grant);
        var configured=require(grant.committed().task()).config.pipeline;
        if(configured==null||!Set.of("FENCE_PENDING","START_PENDING").contains(grant.committed().phase()))
            throw new Conflict("HANDOFF_TARGET_FENCE_REQUEST_CHANGED");
        return configured;
    }
    private void requireEvidenceRecipient(ManagedRecipientImport.Grant grant)throws Exception{
        ensureOpen();
        HandoffPreparations.Plan plan=grant.committed();
        HandoffPreparations.WriterCommit commit=plan.writerCommit();
        HandoffPreparations.Binding candidate=plan.evidence().candidate();
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!candidate.node().equals(nodeId())||!grant.authority().equals(registry.globalTaskIdentity)
                ||!candidate.directory().equals(registry.ownerDirectoryIdentity))throw new ControlStore.Fenced();
        if(commit==null||!HandoffPreparations.evidenceEligible(plan))
            throw new Conflict("HANDOFF_RECIPIENT_PROJECTION_REQUIRED");
        Control local=registry.tasks.get(plan.task());
        Entry entry=entries.get(plan.task());
        var expected=new ManagedRecipientImport.Receipt(plan.id(),commit.configurationSha256(),commit.stagingSha256());
        if(local==null||entry==null||!expected.equals(local.recipientImport)||!"STOPPED".equals(local.desired)
                ||entry.worker!=null&&entry.worker.alive()||entry.projectionPending
                ||!commit.revision().equals(local.revision)||!commit.configuration().equals(local.configurationVersion)
                ||!grant.successorYaml().equals(versions.read(plan.task(),local.configurationVersion,local.configurationHash).yaml))
            throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
        if(!Files.notExists(reports(plan.task()),LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
    }
    private ManagedRecipientImport.Receipt projectStoppedRecipient(Entry entry,ManagedRecipientImport.Receipt receipt){
        project(entry);
        if(entry.projectionPending)throw new Conflict("HANDOFF_RECIPIENT_PROJECTION_PENDING");
        return receipt;
    }
    synchronized void requireLocalHandoffSettled(String task){
        if(retiredOwners.contains(task))throw new Conflict("HANDOFF_ORIGINAL_RETIRED");
        Control control=registry.tasks.get(task);
        if(control!=null&&control.recipientImport!=null&&control.recipientStart==null)throw new Conflict("HANDOFF_RECIPIENT_IMPORT_REQUIRED");
    }
    synchronized void retainRetiredOwners(Set<String> tasks){
        ensureOpen();
        for(String id:tasks){
            Entry entry=require(id);Control control=registry.tasks.get(id);
            if(!"STOPPED".equals(control.desired)||entry.worker!=null&&entry.worker.alive()
                    ||control.operations.stream().anyMatch(op->"PENDING".equals(op.status)))
                throw new Conflict("HANDOFF_ORIGINAL_WORKER_CHANGED");
        }
        retiredOwners.clear();retiredOwners.addAll(tasks);
    }
    synchronized Map<String,String> ownerRecipientStarts(){
        Map<String,String> local=new HashMap<>();
        for(var item:registry.tasks.entrySet())if(item.getValue().recipientImport!=null)
            local.put(item.getKey(),item.getValue().recipientStart);
        return local;
    }
    synchronized String projectStartedRecipient(ManagedRecipientImport.Grant grant)throws Exception{
        ensureOpen();
        HandoffPreparations.Plan plan=grant.committed();
        if(!HandoffPreparations.workerAdmitted(plan)||!grant.authority().equals(registry.globalTaskIdentity)
                ||!nodeId().equals(plan.evidence().candidate().node())
                ||!registry.ownerDirectoryIdentity.equals(plan.evidence().candidate().directory()))throw new ControlStore.Fenced();
        var commit=plan.writerCommit();
        Control task=registry.tasks.get(plan.task());
        var expected=new ManagedRecipientImport.Receipt(plan.id(),commit.configurationSha256(),commit.stagingSha256());
        if(task==null||!expected.equals(task.recipientImport)||!commit.configuration().equals(task.configurationVersion)
                ||!grant.successorYaml().equals(versions.read(plan.task(),task.configurationVersion,task.configurationHash).yaml))
            throw new Conflict("HANDOFF_RECIPIENT_LOCAL_CONFIGURATION_CHANGED");
        String request=plan.workerStart().id();
        if(task.recipientStart!=null){
            if(!request.equals(task.recipientStart))throw new Conflict("HANDOFF_WORKER_START_REQUEST_CHANGED");
            return request;
        }
        requireEvidenceRecipient(grant);
        Registry next=copy();Control projected=next.tasks.get(plan.task());projected.recipientStart=request;projected.desired="RUNNING";
        AuditStore.Event event=new AuditStore.Event();event.kind="HANDOFF_WORKER_START_PROJECTED";event.taskId=plan.task();
        event.actorId=plan.workerStart().actor();event.actorRole="ADMIN";event.clientRequestHash=AuditStore.hash(request);event.status="RUNNING_REQUESTED";
        next.auditOutbox.add(event);
        persist(next);
        return request;
    }
    synchronized Map<String,String> ownerDocuments() {
        ensureOpen();
        Set<String> known = new HashSet<>(entries.keySet());
        known.addAll(unavailableConnectors.keySet());
        if (invalid.size() != unavailableConnectors.size() || !known.equals(registry.tasks.keySet()))
            throw new Conflict("OWNER_LOCAL_CONFIGURATION_INVALID");
        Map<String,String> result = new LinkedHashMap<>();
        entries.forEach((id, entry) -> result.put(id, entry.config.workerYaml));
        return result;
    }
    synchronized Map<String,UnavailableConnector> ownerUnavailableConnectors() {
        return Map.copyOf(unavailableConnectors);
    }
    synchronized List<Map<String,Object>> ownerTaskObservations() {
        List<Map<String,Object>> result = new ArrayList<>();
        for (String id : entries.keySet()) if (!deleted(id)) result.add(view(id));
        unavailableConnectors.forEach((id, blocked) -> {
            if (!deleted(id)) result.add(unavailableConnectorView(id, blocked));
        });
        return result;
    }

    private Map<String,Object> unavailableConnectorView(String id, UnavailableConnector blocked) {
        Control state = registry.tasks.get(id);
        Map<String,Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("revision", state.revision);
        row.put("configurationVersion", state.configurationVersion);
        row.put("desired", state.desired);
        if (state.archivedAt != null) {
            row.put("archivedAt", state.archivedAt);
            row.put("archivedBy", state.archivedBy);
        }
        row.put("workerState", "START_BLOCKED");
        row.put("problem", blocked.code());
        row.put("workerErrorCode", blocked.code());
        row.put("workerSlotOccupied", false);
        row.put("statusAvailable", false);
        row.put("captureLeaseState", "UNKNOWN");
        row.put("status", Map.of());
        row.put("operations", List.of());
        row.put("destinations", List.of());
        row.put("configurationReadOnly", true);
        row.put("sourceType", DatabaseSources.v1Product(blocked.document().path("source")));
        var targets = blocked.document().path("targets");
        if (targets.isArray() && !targets.isEmpty()) {
            row.put("targetCount", targets.size());
            row.put("targetType", targets.size() == 1 ? targets.get(0).path("product").asText() : "MULTIPLE");
        }
        return row;
    }
    private void bindSharedAccess()throws Exception{
        Map<String,Object> localHead=audit.page(0,0,1),anchor=new LinkedHashMap<>();anchor.put("storeId",localHead.get("storeId"));anchor.put("lastSequence",localHead.get("lastSequence"));anchor.put("lastHash",localHead.get("lastHash"));
        sharedAccess=new SharedAccessStore(config,registry.accounts==null?configuredAccounts:registry.accounts,registry.sharedAccessIdentity,anchor);
        Registry bound=copy();bound.version=Math.max(3,bound.version);bound.sharedAccessIdentity=sharedAccess.identity;bound.sharedClusterId=config.cluster.id;writeRegistry(bound);
    }
    static boolean uuid(String value){try{return value!=null&&UUID.fromString(value).toString().equals(value);}catch(IllegalArgumentException invalid){return false;}}
    SharedAccessStore sharedAccess(){if(sharedAccess==null)throw new Conflict("SHARED_ACCESS_REQUIRED");return sharedAccess;}
    synchronized String globalTaskIdentity(){return registry.globalTaskIdentity;}
    synchronized String boundOwnerDirectoryIdentity(){return registry.ownerDirectoryIdentity;}
    synchronized String ownerDirectoryIdentity()throws IOException{
        Path file=statePath.getParent().resolve("owner-directory-id");if(Files.isSymbolicLink(file))throw new IOException("OWNER_DIRECTORY_INVALID");String id;
        if(Files.exists(file))id=new String(PrivateFiles.read(file,64),StandardCharsets.US_ASCII).trim();
        else{if(registry.version==4)throw new IOException("OWNER_DIRECTORY_REQUIRED");id=UUID.randomUUID().toString();PrivateFiles.write(file,id.getBytes(StandardCharsets.US_ASCII));}
        if(!uuid(id)||registry.version==4&&!id.equals(registry.ownerDirectoryIdentity))throw new IOException("OWNER_DIRECTORY_INVALID");return id;
    }
    synchronized void bindGlobal(String identity,String directory)throws Exception{
        if(config.cluster==null||!config.cluster.sharedTasks||!uuid(identity)||!uuid(directory))throw new Conflict("GLOBAL_TASK_AUTHORITY_REQUIRED");
        if(registry.version==4&&(!identity.equals(registry.globalTaskIdentity)||!directory.equals(registry.ownerDirectoryIdentity)))throw new Conflict("GLOBAL_TASK_IDENTITY_CHANGED");
        if(registry.version<4&&!entries.isEmpty())throw new Conflict("GLOBAL_TASK_IMPORT_REQUIRED");Registry next=copy();next.version=4;next.globalTaskIdentity=identity;next.globalNodeId=config.cluster.nodeId;next.ownerDirectoryIdentity=directory;writeRegistry(next);
    }
    @FunctionalInterface
    interface StoppedTaskOperation<T> {
        T apply(TaskDefinition definition) throws Exception;
    }

    <T> T withStoppedRatisTask(String id, AccessControl.Principal actor, StoppedTaskOperation<T> operation)
            throws Exception {
        Entry entry;
        synchronized (this) {
            requireRatisHandoffActor(id, actor);
            entry = require(id);
            Control state = registry.tasks.get(id);
            if (!"STOPPED".equals(state.desired) || entry.worker != null
                    || state.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) {
                throw new Conflict("HANDOFF_RECIPIENT_MUST_BE_STOPPED");
            }
            if (!entry.busy.compareAndSet(false, true)) throw new Conflict("TASK_BUSY");
            entry.ratisHandoff = true;
        }
        try {
            return operation.apply(entry.config);
        } finally {
            synchronized (this) {
                entry.ratisHandoff = false;
                entry.busy.set(false);
            }
        }
    }

    synchronized void requireRatisHandoffActor(String id, AccessControl.Principal actor) {
        ensureOpen();
        if (config.cluster == null || config.cluster.ratis == null) {
            throw new NoSuchElementException("TASK_NOT_FOUND");
        }
        currentActor(actor);
        if (actor == null || !actor.administers() || !actor.task(id) || !nodeAllowed(actor)) {
            throw new SecurityException("FORBIDDEN");
        }
        require(id);
    }

    boolean accessReady(){return sharedAccess==null||sharedAccess.ready();}

    void checkAccessAuthority() {
        if (sharedAccess != null) sharedAccess.accounts();
        if (ratisAccess != null) {
            ratisAccess.accounts();
            if (!ratisAccessPinned) {
                try {
                    PrivateFiles.write(statePath.getParent().resolve("ratis-managed-access"),
                            config.cluster.id.getBytes(StandardCharsets.UTF_8));
                    ratisAccessPinned = true;
                } catch (IOException failure) {
                    throw new ControlStore.Unavailable(failure);
                }
            }
        }
    }

    void bindRatisManagedAccess(RatisManagedAccess authority) {
        ratisAccess = Objects.requireNonNull(authority);
    }

    void bindRatisTaskCreators(RatisTaskCreatorAccess access) {
        ratisTaskCreators = Objects.requireNonNull(access);
    }

    synchronized BrowserSessionPolicy.Settings updateBrowserSessionPolicy(BrowserSessionPolicy policy, JsonNode input,
                                                                            AccessControl.Principal supplied) throws IOException {
        var actor = currentPrincipal(supplied);
        if (!actor.managesSessionPolicy()) throw new SecurityException("FORBIDDEN");
        return policy.update(input, guardManagedAccess(actor));
    }

    boolean ratisSetupRequired() {
        return ratisAccess != null && ratisAccess.accounts() == null;
    }

    boolean ratisManagedAccess() {
        return config.ratisManagedAccess();
    }

    RatisControlStore.Change guardManagedAccess(AccessControl.Principal actor) throws IOException {
        return ratisAccess == null ? null : ratisAccess.guard(actor);
    }

    void claimRatisAccess(String code, String id, String password) throws Exception {
        ratisAccess.claim(code, id, password);
    }

    AccessControl.Principal authenticatePassword(String id, String password) {
        return ratisAccess.authenticatePassword(id, password);
    }
    private static ThreadFactory daemon(String name) { return r -> { Thread t=new Thread(r,name);t.setDaemon(true);return t; }; }
    static boolean validTaskLifecycle(Control state) {
        if ("DELETED".equals(state.desired)) {
            return state.archivedAt != null && state.archivedBy != null && state.deletedAt != null;
        }
        if (state.deletedAt != null) return false;
        if ("ARCHIVED".equals(state.desired)) return state.archivedAt != null && state.archivedBy != null;
        return state.desired != null && Set.of("STOPPED", "RUNNING", "PAUSED").contains(state.desired)
                && state.archivedAt == null && state.archivedBy == null;
    }

    private void load(Path path) {
        String yaml = null;
        try {
            if (Files.isSymbolicLink(path) || !Files.isRegularFile(path)) throw new Conflict("CONFIG_NOT_REGULAR");
            if (Files.size(path)>1024*1024) throw new Conflict("CONFIG_TOO_LARGE");
            yaml = new String(PrivateFiles.read(path,1024*1024), StandardCharsets.UTF_8);
            TaskDefinition task=parseTask(yaml,path.toAbsolutePath().getParent()); validateTask(task,null);
            Control state=registry.tasks.get(task.jobId);
            if (state==null) { state=new Control();state.desired=config.autoStart?"RUNNING":"STOPPED";registry.tasks.put(task.jobId,state); }
            if (state.fingerprint!=null && !state.fingerprint.equals(task.fingerprint())) throw new Conflict("CONFIG_IDENTITY_CHANGED");
            if (!validTaskLifecycle(state) || state.operations==null || state.revision==null)
                throw new Conflict("CONTROL_STATE_INVALID");
            state.fingerprint=task.fingerprint();Path snapshot=workerDirectory.resolve(task.jobId+".yml");
            PrivateFiles.write(snapshot,task.workerYaml.getBytes(StandardCharsets.UTF_8));entries.put(task.jobId,new Entry(snapshot,path.toAbsolutePath().normalize(),task));
        } catch (Exception e) {
            String code = safeCode(e);
            if (yaml != null && standaloneTaskStore() && unavailableConnector(code))
                retainUnavailableLocalTask(path, yaml, code);
            invalid.add(Map.of("file", path.getFileName().toString(), "code", code));
        }
    }

    private boolean standaloneTaskStore() {
        return config.cluster == null || !config.cluster.sharedTasks && config.cluster.ratis == null;
    }

    private void retainUnavailableLocalTask(Path source, String yaml, String code) {
        try {
            String id = TaskDefinition.yamlTaskId(yaml);
            Control state = registry.tasks.get(id);
            if (!retainedTask(state) || state.configurationVersion != null || entries.containsKey(id)) return;
            Path projection = workerDirectory.resolve(id + ".yml");
            if (!Files.isRegularFile(projection, LinkOption.NOFOLLOW_LINKS)) return;
            String accepted = new String(PrivateFiles.read(projection, 1024 * 1024), StandardCharsets.UTF_8);
            if (TaskDefinition.matchesUnavailableConnectorProjection(yaml, accepted, source.toAbsolutePath().getParent(),
                    Paths.get(config.dataDirectory))) retainUnavailableTask(id, accepted, code);
        } catch (IOException | IllegalArgumentException invalid) {
            // Keep the original load error. An unchecked document cannot supply a read-only task view.
        }
    }

    private static boolean retainedTask(Control state) {
        return state != null && state.fingerprint != null && state.fingerprint.matches("[a-f0-9]{64}")
                && validTaskLifecycle(state) && state.operations != null && state.revision != null;
    }

    private void retainUnavailableTask(String id, String yaml, String code) throws IOException {
        if (id.equals(TaskDefinition.yamlTaskId(yaml)))
            unavailableConnectors.putIfAbsent(id, new UnavailableConnector(yaml, code, WorkerSecretReferences.taskDocument(yaml)));
    }

    private Path configurationFile(String name)throws IOException{
        if(name==null||name.isEmpty()||!name.matches(".*\\.ya?ml")||!Paths.get(name).getFileName().toString().equals(name))throw new IOException("CONTROL_STATE_INVALID");Path base=Paths.get(config.tasksDirectory).toAbsolutePath().normalize(),file=base.resolve(name).normalize();if(!base.equals(file.getParent()))throw new IOException("CONTROL_STATE_INVALID");return file;
    }
    private void project(Entry entry){try{byte[] bytes=entry.config.workerYaml.getBytes(StandardCharsets.UTF_8);PrivateFiles.write(entry.configurationFile,bytes);Path snapshot=workerDirectory.resolve(entry.config.jobId+".yml");if(!snapshot.equals(entry.path))PrivateFiles.write(snapshot,bytes);entry.projectionPending=false;}catch(IOException failure){entry.projectionPending=true;}}
    private void loadManaged(String id, Control state, Path file) {
        ConfigurationVersions.Stored stored = null;
        try {
            if (state.configurationHash == null || !state.configurationHash.matches("[a-f0-9]{64}"))
                throw new IOException("CONFIG_VERSION_CORRUPT");
            if (!validTaskLifecycle(state) || state.operations == null || state.revision == null)
                throw new Conflict("CONTROL_STATE_INVALID");
            stored = versions.read(id, state.configurationVersion, state.configurationHash);
            TaskDefinition task = parseTask(stored.yaml);
            if (!id.equals(task.jobId) || state.fingerprint == null || !state.fingerprint.equals(task.fingerprint()))
                throw new Conflict("CONFIG_IDENTITY_CHANGED");
            validateTask(task, null);
            Entry entry = new Entry(stored.document, file, task);
            entries.put(id, entry);
            project(entry);
        } catch (Exception failure) {
            String code = safeCode(failure);
            if (stored != null && (standaloneTaskStore() || registry.version == 4 && config.cluster.ratis == null)
                    && retainedTask(state) && unavailableConnector(code)) {
                try { retainUnavailableTask(id, stored.yaml, code); }
                catch (IOException | IllegalArgumentException invalid) {
                    // Only the verified, matching configuration may back the blocked task view.
                }
            }
            invalid.add(Map.of("file", file.getFileName().toString(), "code", code));
        }
    }

    private static boolean unavailableConnector(String code) {
        return switch (code) {
            case "MESSAGE_CONNECTOR_NOT_INSTALLED", "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED",
                    "JDBC_TARGET_PROVIDER_NOT_INSTALLED", "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED",
                    "STATEFUL_TARGET_PROVIDER_NOT_INSTALLED", "HISTORICAL_START_PROVIDER_NOT_INSTALLED",
                    "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED", "NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED",
                    "DATABASE_SOURCE_PROVIDER_NOT_INSTALLED", "JOURNAL_STORE_PROVIDER_NOT_INSTALLED",
                    "CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED", "CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED",
                    "CONNECTOR_SPI_VERSION_UNSUPPORTED" -> true;
            default -> false;
        };
    }
    private volatile ManagedFiles managedFiles;

    ManagedFiles managedFiles() { return managedFiles; }
    void bindManagedFiles(ManagedFiles files) { managedFiles = files; }

    TaskDefinition parseTask(String yaml)throws Exception{
        return parseTask(yaml,Paths.get(config.tasksDirectory));
    }
    Map<String, Object> previewNewTaskProjection(String yaml, AccessControl.Principal actor, FidelityPlan.Origin origin) throws Exception {
        return awaitTaskProjection(() -> {
            currentActor(actor);
            if (!actor.administers()) throw new SecurityException("FORBIDDEN");
            var draft = parseTask(yaml, Paths.get(config.tasksDirectory), null);
            if (!actor.task(draft.jobId)) throw new SecurityException("FORBIDDEN");
            var result = PipelineEngine.previewProjection(draft.pipeline,origin);
            currentActor(actor);
            return result;
        }, 0);
    }

    Map<String, Object> previewEditedTaskProjection(String id, com.fasterxml.jackson.databind.JsonNode supplied,
                                                    String revision, AccessControl.Principal actor, long deadline) throws Exception {
        return awaitTaskProjection(() -> {
            TaskDefinition draft;
            boolean pending;
            synchronized (this) {
                ensureOpen();
                currentActor(actor);
                if (!actor.administers() || !actor.task(id)) throw new SecurityException("FORBIDDEN");
                draft = candidate(id, supplied, revision);
                pending = registry.tasks.get(id).pendingFidelity;
            }
            var projection = PipelineEngine.previewProjection(draft.pipeline,
                    pending ? FidelityPlan.Origin.EDIT_DRAFT : FidelityPlan.Origin.EDIT);
            synchronized (this) {
                ensureOpen();
                currentActor(actor);
                require(id);
                if (!revision.equals(registry.tasks.get(id).revision)) throw new Conflict("REVISION_CHANGED");
            }
            return Map.of("projectionPreview", projection, "nodeId", Objects.toString(workspaceMetricsNodeId(), "local"),
                    "observedAt", Instant.now().toString());
        }, deadline);
    }

    Map<String, Object> reviewCrossDatabaseRoute(String id, com.fasterxml.jackson.databind.JsonNode supplied,
                                                 String revision, AccessControl.Principal actor, long ownerDeadline) throws Exception {
        long deadline = ownerDeadline == 0 ? System.nanoTime() + TimeUnit.SECONDS.toNanos(12) : ownerDeadline;
        try {
            return awaitTaskProjection(() -> {
                TaskDefinition original;
                TaskDefinition draft;
                synchronized (this) {
                    original = stoppedCrossDatabaseRoute(id, revision, actor);
                    draft = candidate(id, supplied, revision);
                }
                CrossDatabaseRoutePreflight.ManagementReview managed;
                try {
                    if(BucketExpansion.supportsManaged(original.pipeline,draft.pipeline)){
                        if(!bucketExpansionRatisAvailable())throw new Conflict("BUCKET_EXPANSION_RATIS_REQUIRED");
                        var review=BucketExpansion.review(original.pipeline,draft.pipeline);
                        synchronized(this){stoppedCrossDatabaseRoute(id,revision,actor);}
                        var plan=BucketExpansion.prepareManaged(original.pipeline,draft.pipeline,review);
                        return Map.of("bucketExpansionReview",review,"nodeId",config.cluster.nodeId,
                                "observedAt",Instant.now().toString(),
                                "planDownload",Map.of("document",plan.document(),"documentSha256",plan.documentSha256()),
                                "managedReviewProof",crossDatabaseRouteProof(id,revision,supplied,actor,plan.documentSha256()));
                    }
                    var recovery = CrossDatabaseRouteRecovery.inspect(original.pipeline, draft.pipeline, deadline);
                    if (recovery.needsRecoveryReview()) {
                        synchronized (this) {
                            stoppedCrossDatabaseRoute(id, revision, actor);
                        }
                        return Map.of("routeRecovery", recovery, "nodeId", Objects.toString(workspaceMetricsNodeId(), "local"),
                                "observedAt", Instant.now().toString());
                    }
                    managed = CrossDatabaseRoutePreflight.reviewForManagement(original.pipeline, draft.pipeline, deadline);
                } catch (IllegalStateException failure) {
                    String code = failure.getMessage();
                    if (code != null && code.matches("(?:CROSS_DATABASE_ROUTE|BUCKET_EXPANSION)_[A-Z_]+")) throw new Conflict(code);
                    throw failure;
                }
                synchronized (this) {
                    stoppedCrossDatabaseRoute(id, revision, actor);
                }
                var review=managed.review();
                var download=CrossDatabaseRoutePlan.prepare(original.pipeline,draft.pipeline,review);
                var result=new LinkedHashMap<String,Object>();
                result.put("routeReview",review);
                result.put("nodeId",Objects.toString(workspaceMetricsNodeId(),"local"));
                result.put("observedAt",Instant.now().toString());
                result.put("planDownload",Map.of("document",download.json(),"documentSha256",download.sha256()));
                if (managed.managedWriteProfile() && crossDatabaseRouteAvailable()
                        && (review.cut().sequence()==0 || review.cut().retainedProjectionVerified()))
                    result.put("managedReviewProof",crossDatabaseRouteProof(id,revision,supplied,actor,download.sha256()));
                return result;
            }, deadline);
        } catch (Conflict failure) {
            if ("MAPPING_PREVIEW_TIMEOUT".equals(failure.getMessage())) throw new Conflict("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
            throw failure;
        }
    }

    private TaskDefinition stoppedCrossDatabaseRoute(String id, String revision, AccessControl.Principal actor) {
        ensureOpen();
        currentActor(actor);
        if (!actor.administers() || !actor.task(id)) throw new SecurityException("FORBIDDEN");
        Entry entry = require(id);
        Control control = registry.tasks.get(id);
        if (!control.revision.equals(revision)) throw new Conflict("REVISION_CHANGED");
        if (!"STOPPED".equals(control.desired) || entry.worker != null)
            throw new Conflict("CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED");
        if (control.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) throw new Conflict("TASK_BUSY");
        return entry.config;
    }

    Map<String,Object> reviewManagedRekey(TaskRequest request,AccessControl.Principal actor,long deadline)throws Exception {
        return awaitTaskProjection(()->{
            TaskDefinition original,draft;
            synchronized(this){
                original=stoppedManagedRekey(request,actor);
                draft=candidate(request.taskId,request.document,request.revision);
            }
            var selection=request.managedRekeyReview;
            var maintenance=managedRekeyProfile(original,draft,selection).maintenanceUrl();
            var review=HashRekeyMaintenance.reviewForManagement(original.pipeline,draft.pipeline,maintenance,
                    selection.operation(),selection.previousOperation());
            synchronized(this){stoppedManagedRekey(request,actor);}
            return Map.of("rekeyPlan",review,"reviewProof",managedRekeyProof(request,actor,selection,review.sha256()),
                    "nodeId",config.cluster.nodeId);
        },deadline);
    }

    private TaskDefinition stoppedManagedRekey(TaskRequest request,AccessControl.Principal actor) {
        if(config.cluster==null||ratisManagedRekeyAdmission==null||ratisManagedRekeyEscrow==null)
            throw new Conflict(LegacyJdbcOperations.rekeyCode("RATIS_REQUIRED"));
        if(!config.cluster.nodeId.equals(request.ownerNodeId))throw new Conflict("RATIS_TASK_OWNER_MISMATCH");
        return stoppedCrossDatabaseRoute(request.taskId,request.revision,actor);
    }

    private ManagedRekeyBinding.Bound managedRekeyProfile(TaskDefinition original,TaskDefinition draft,
                                                                  ManagedRekeyBinding.Review review)throws Exception {
        return ManagedRekeyBinding.bind(original.jobId,original.workerYaml,draft.workerYaml,review.selection(),
                config.workerSecretReferences,config.workerEnvironment());
    }

    private Map<String, Object> awaitTaskProjection(Callable<Map<String, Object>> work, long deadline) throws Exception {
        long budget = deadline == 0 ? TimeUnit.SECONDS.toNanos(12) : deadline - System.nanoTime();
        if (budget <= 0) throw new Conflict("MAPPING_PREVIEW_TIMEOUT");
        Future<Map<String, Object>> preview;
        try {
            preview = projectionChecks.submit(() -> WorkerJdbcTrust.withFiles(managedFiles, work));
        } catch (RejectedExecutionException busy) {
            throw new Conflict("MAPPING_PREVIEW_BUSY");
        }
        try {
            return preview.get(budget, TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            preview.cancel(true);
            throw new Conflict("MAPPING_PREVIEW_TIMEOUT");
        } catch (InterruptedException interrupted) {
            preview.cancel(true);
            Thread.currentThread().interrupt();
            throw new ControlStore.Unavailable(interrupted);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof Exception expected) throw expected;
            throw failure;
        }
    }

    TaskDefinition parseTask(String yaml,Path directory)throws Exception{
        String expected=config.cluster != null && config.cluster.executes()
                && (config.cluster.sharedTasks || config.cluster.ratis != null) ? config.cluster.nodeId : null;
        return parseTask(yaml,directory,expected);
    }
    private TaskDefinition parseTask(String yaml,Path directory,String expectedOwner)throws Exception{
        try{TaskWorker.Jvm.environment(config.workerEnvironment(),yaml,config.protectedEnvironment,config.workerSecretReferences);}
        catch(IllegalArgumentException denied){
            String code=denied.getMessage();
            throw new Conflict(code!=null&&code.matches("WORKER_SECRET_[A-Z_]{1,50}")?code:"WORKER_ENVIRONMENT_DENIED");
        }
        return TaskDefinition.parse(yaml,directory,Paths.get(config.dataDirectory),expectedOwner,config.workerEnvironment()::get);
    }
    private boolean strictFixedMessageRoutes() {
        return MessageRecoveryAdmission.strictFixedMessageRoutes(config);
    }

    private void validateTask(TaskDefinition task,String replacing) throws Exception {
        task.validate();
        if (config.cluster != null && (config.cluster.ratis == null || config.cluster.ratis.commandKey == null)) {
            String refusal = io.github.rivomesh.cdc.MessageDestinationReservations.commandRequirement(task.pipeline);
            if (refusal != null) throw new Conflict(refusal);
        }
        if (task.pipeline.journal.replicateLocalJournal && config.dataReplicaWorker == null) {
            throw new Conflict("DATA_REPLICA_PROFILE_REQUIRED");
        }
        if (task.pipeline.journal.automaticFailover && (config.cluster == null || config.cluster.ratis == null
                || config.cluster.ratis.commandKey == null || !config.cluster.executes())) {
            throw new Conflict("AUTOMATIC_FAILOVER_RATIS_REQUIRED");
        }
        MessageRecoveryAdmission.validateTask(config, task);
        if (!task.jobId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new Conflict("TASK_ID_INVALID");
        if (replacing == null && !deleted(task.jobId)
                && entries.keySet().stream().filter(id -> !deleted(id)).count() >= localTaskCapacity())
            throw new Conflict("TASK_LIMIT");
        var serverIdentity = task.sharedServerIdentity();
        String sourceClaim = io.github.rivomesh.DatabaseSourceV1.resourceClaim(task.source, task.sourceType());
        for (Entry entry:entries.values()) {
            TaskDefinition other=entry.config;
            if (other.jobId.equals(replacing)) continue;
            if (other.jobId.equals(task.jobId)) throw new Conflict("TASK_EXISTS");
            if (other.overlaps(task))
                throw new Conflict("DESTINATION_OVERLAP");
            if (serverIdentity != null && serverIdentity.conflictsWith(other.sharedServerIdentity()))
                throw new Conflict("REPLICATION_SERVER_ID_COLLISION");
            if (sourceClaim != null && sourceClaim.equals(io.github.rivomesh.DatabaseSourceV1.resourceClaim(other.source, other.sourceType())))
                throw new Conflict(io.github.rivomesh.DatabaseSourceV1.resourceCollision(task.sourceType()));
        }
        for(var registered:registry.tasks.entrySet()){
            if(registered.getKey().equals(task.jobId)||registered.getKey().equals(replacing))continue;
            for(var operation:registered.getValue().operations){
                if(!"PENDING".equals(operation.status))continue;
                ConfigurationVersions.Stored staged;
                if(TARGET_ADDITION.equals(operation.action)){
                    var stage=operation.targetAddition;
                    if(stage==null)throw new Conflict("TARGET_ADDITION_STAGED_CONFIG_CHANGED");
                    staged=versions.read(registered.getKey(),stage.version,stage.hash);
                }else if(ROUTE_CUTOVER.equals(operation.action)&&operation.crossDatabaseRoute!=null){
                    staged=versions.read(registered.getKey(),operation.routeCutoverVersion,operation.routeCutoverHash);
                }else continue;
                if(parseTask(staged.yaml).overlaps(task))throw new Conflict("DESTINATION_OVERLAP");
            }
        }
    }
    private Registry copy() throws IOException { return Model.JSON.readValue(Model.JSON.writeValueAsBytes(registry),Registry.class); }
    private void persist(Registry next) throws IOException {
        if(registry!=null&&next!=registry)for(Map.Entry<String,Control> task:next.tasks.entrySet()){
            Control previous=registry.tasks.get(task.getKey());
            for(Operation operation:task.getValue().operations){
                Operation old=previous==null?null:previous.operations.stream().filter(item->Objects.equals(item.id,operation.id)).findFirst().orElse(null);
                if(old!=null&&Objects.equals(old.status,operation.status))continue;
                AuditStore.Event event=new AuditStore.Event();event.kind="OPERATION_COMMITTED";event.taskId=task.getKey();event.action=operation.action;event.status=operation.status;event.code=operation.code;event.actorId=operation.actorId;event.actorRole=operation.actorRole;event.operationHash=AuditStore.hash(operation.id);event.clientRequestHash=event.operationHash;
                event.rememberActorName(auditActorName(operation.actorId));
                next.auditOutbox.add(event);
                if(operation.captureExclusion!=null){event.subjectId=operation.id;event.operationHash=operation.captureExclusion.planHash;}
                else if(operation.ddlPlanHash()!=null){event.subjectId=operation.id;event.operationHash=operation.ddlPlanHash();}
                else if(operation.validation!=null)event.subjectId=operation.validation.reportId;
                else if(operation.validationRetention!=null)event.subjectId=operation.validationRetention.reportId();
                else if(operation.validationArchive!=null){
                    event.subjectId=operation.validationArchive.reportId();
                    if(operation.result.get("hash") instanceof String hash)event.operationHash=hash;
                }
                else if(operation.repair!=null){event.subjectId=operation.repair.planId;if(operation.repair.approvedHash!=null)event.operationHash=operation.repair.approvedHash;else if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.gapPlanId!=null){event.subjectId=operation.gapPlanId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.skipPlanId!=null){event.subjectId=operation.skipPlanId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(operation.failureEvidenceId!=null){event.subjectId=operation.failureEvidenceId;if(operation.result.get("hash") instanceof String)event.operationHash=(String)operation.result.get("hash");}
                else if(Arrays.asList("VALIDATE_CANCEL","REPAIR_CANCEL","GAP_VERIFY_CANCEL","RECOVERY_CANCEL").contains(operation.action))event.subjectId=(String)operation.result.get("subjectId");
            }
        }
        writeRegistry(next);
        try{flushAudit();}catch(AuditStore.Unavailable failure){auditProblem="AUDIT_UNAVAILABLE";}
    }
    private void writeRegistry(Registry next)throws IOException{PrivateFiles.write(statePath,Model.JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(next));registry=next;}
    void appendAudit(AuditStore.Event event) throws AuditStore.Unavailable {
        appendAudit(event, null);
    }

    private void appendAudit(AuditStore.Event event, WorkspaceSqlDetail detail) throws AuditStore.Unavailable {
        audit.append(event, detail);
        if (sharedAccess != null) sharedAccess.append(event);
    }

    void prepareWorkspaceSqlDetail() throws AuditStore.Unavailable {
        audit.prepareWorkspaceSqlDetail();
    }

    Optional<WorkspaceSqlDetail> workspaceSqlDetail(String eventId, AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (!currentPrincipal(actor).readsAuditDetails()) throw new SecurityException("FORBIDDEN");
        return audit.workspaceSqlDetail(eventId);
    }
    Optional<WorkspaceSqlDetail> workspaceSqlDetail(WorkspaceSqlDetail.Origin origin, AccessControl.Principal actor)
            throws AuditStore.Unavailable {
        var principal = currentPrincipal(actor);
        var scope = sqlDetailScope(principal);
        if (!principal.node(origin.nodeId())) throw new SecurityException("FORBIDDEN");
        if (!workspaceMetricsNodeId().equals(origin.nodeId())) return Optional.empty();
        return audit.workspaceSqlDetail(origin.eventId(), origin, scope);
    }

    void recordConnectionQuery(ConnectionQuery.AuditEvent observation) {
        var event = new AuditStore.Event();
        event.kind = "CONNECTION_QUERY_" + observation.stage().name();
        event.action = observation.action().name() + "_CONNECTION_QUERY";
        event.actorId = observation.scope().actor();
        event.actorRole = observation.scope().actorRole().name();
        event.rememberActorName(observation.actorDisplayName());
        event.subjectId = observation.scope().connectionId();
        event.nodeId = observation.scope().executor();
        event.correlation = observation.queryId().toString();
        event.status = observation.stage().name();
        event.code = observation.code() == null ? null : observation.code().name();
        event.sql = observation.sql();
        event.operationHash = observation.historyScope();
        try {
            if (observation.action() == ConnectionQuery.Action.EXECUTE && observation.stage() == ConnectionQuery.Stage.REQUESTED)
                prepareWorkspaceSqlDetail();
            appendAudit(event, observation.detail());
        } catch (AuditStore.Unavailable unavailable) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.AUDIT_UNAVAILABLE);
        }
    }
    void recordWorkspaceWrite(WorkspaceWrites.AuditEvent observation) {
        var event = new AuditStore.Event();
        event.id = observation.eventId();
        event.at = observation.at();
        event.workspaceTable = observation.table();
        event.workspacePlannedRows = observation.plannedRows();
        event.kind = "WORKSPACE_WRITE_" + observation.stage().name();
        event.action = observation.action().name() + "_WORKSPACE_WRITE";
        event.actorId = observation.actor();
        event.actorRole = observation.actorRole().name();
        event.rememberActorName(observation.actorDisplayName());
        event.subjectId = observation.connectionId();
        event.nodeId = observation.executor();
        event.correlation = observation.correlation();
        event.status = observation.stage().name();
        event.code = observation.code();
        event.sql = observation.sql();
        try {
            if (observation.sql() != null && observation.stage() == WorkspaceWrites.Stage.REQUESTED)
                prepareWorkspaceSqlDetail();
            appendAudit(event, observation.detail());
        } catch (AuditStore.Unavailable unavailable) {
            throw new TaskService.Conflict("AUDIT_UNAVAILABLE");
        }
    }
    BrowserSessions.Store sessionStore() {
        if (sharedAccess != null) return sharedAccess.sessions();
        try { return LocalBrowserSessions.open(statePath.getParent(), config.sessions, this); }
        catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
    }
    private void flushAudit()throws AuditStore.Unavailable{
        try{while(!registry.auditOutbox.isEmpty()){
            appendAudit(registry.auditOutbox.get(0));Registry drained=copy();drained.auditOutbox.remove(0);writeRegistry(drained);
        }auditProblem=null;}catch(Exception failure){auditProblem="AUDIT_UNAVAILABLE";throw failure instanceof AuditStore.Unavailable?(AuditStore.Unavailable)failure:new AuditStore.Unavailable(failure);}
    }
    synchronized AuditStore.Event auditBegin(String action,String task,AccessControl.Principal actor,String peer,String request)throws AuditStore.Unavailable{
        return auditBegin(action, task, actor, peer, request, null);
    }
    synchronized AuditStore.Event auditBegin(String action,String task,AccessControl.Principal actor,String peer,String request,
                                              String subject)throws AuditStore.Unavailable{
        flushAudit();AuditStore.Event event=new AuditStore.Event();event.kind="HTTP_BEGIN";event.correlation=event.id;event.action=action;event.taskId=entries.containsKey(task)?task:null;event.peer=peer;
        event.subjectId=subject;
        event.nodeId=Objects.toString(workspaceMetricsNodeId,"local");
        event.actor(actor);
        if(request!=null)event.clientRequestHash=AuditStore.hash(request);appendAudit(event);return event;
    }
    void auditComplete(AuditStore.Event begin, int status, String code) throws AuditStore.Unavailable {
        auditComplete(begin, status, code, null);
    }

    synchronized void auditComplete(AuditStore.Event begin, int status, String code, WorkspaceSqlDetail detail)
            throws AuditStore.Unavailable {
        AuditStore.Event event=new AuditStore.Event();event.kind="HTTP_END";event.correlation=begin.correlation;event.action=begin.action;event.taskId=begin.taskId;event.peer=begin.peer;event.copyActor(begin);event.clientRequestHash=begin.clientRequestHash;event.httpStatus=status;event.status=status>=400?"REJECTED":"RESPONSE_PREPARED";event.code=code!=null&&code.matches("[A-Z0-9_]{1,120}")?code:null;
        event.subjectId=begin.subjectId;
        event.nodeId=begin.nodeId;
        event.operationHash=begin.operationHash;
        event.sql=begin.sql;
        appendAudit(event, detail);
    }
    private int localTaskCapacity() {
        var staged = registry.localNodeSettings;
        return config.cluster == null && staged != null && localSettingsProblem == null
                ? Math.min(config.maxTasks, staged.settings().maxTasks()) : config.maxTasks;
    }

    private long registeredTaskCount() {
        return registry.tasks.keySet().stream().filter(id -> !deleted(id)).count();
    }

    private String localSettingsBlocker(NodeRuntimeSettings settings) throws IOException {
        var entry = settings.browserEntry();
        if (entry != null) {
            entry.validate(false);
            var provider = localOidc.read(registry.localOidcProfile);
            if (config.oidc != null && entry.publicOrigin() == null
                    || provider != null && provider.enabled() && entry.callbackUrl(config.port) == null) {
                return "NODE_SETTINGS_BROWSER_ENTRY_REQUIRED";
            }
        }
        if (settings.maxTasks() < registeredTaskCount()) return "NODE_SETTINGS_TASK_LIMIT";
        if (settings.validationArchiveReclaim() && config.validationArchiveDirectory == null)
            return "NODE_SETTINGS_VALIDATION_ARCHIVE_REQUIRED";
        return null;
    }

    private void loadLocalSettings() throws IOException {
        var saved = registry.localNodeSettings;
        if (saved.settings() == null || !uuid(saved.revision())) throw new IOException("NODE_SETTINGS_STATE_INVALID");
        saved.settings().validate("NODE_SETTINGS_STATE_INVALID");
        localSettingsProblem = localSettingsBlocker(saved.settings());
        if (localSettingsProblem == null) {
            saved.settings().apply(config);
            activeLocalSettings = saved.revision();
        }
    }

    synchronized Map<String,Object> localNodeSettings(String node, AccessControl.Principal actor) {
        var principal = requireLocalNodeSettings(node, actor);
        var saved = registry.localNodeSettings;
        var result = new LinkedHashMap<String,Object>();
        result.put("standalone", true);
        result.put("active", true);
        result.put("revision", saved == null ? "" : saved.revision());
        result.put("effective", NodeRuntimeSettings.read(config));
        if (principal.administers()) {
            var browserEntry = NodeRuntimeSettings.BrowserEntry.read(config);
            result.put("browserEntry", browserEntry);
            result.put("callbackUrl", browserEntry.callbackUrl(config.port));
        }
        result.put("appliedRevision", activeLocalSettings);
        result.put("validationArchiveConfigured", config.validationArchiveDirectory != null);
        result.put("runtime", Map.of("javaVersion", System.getProperty("java.runtime.version"),
                "controllerHeapMiB", Runtime.getRuntime().maxMemory() / (1024 * 1024),
                "processors", Runtime.getRuntime().availableProcessors(), "registeredTasks", registeredTaskCount(),
                "availableWorkerSlots", slots.availablePermits()));
        if (saved != null) {
            result.put("published", principal.administers() ? saved.settings() : saved.settings().withBrowserEntry(null));
            result.put("operation", saved.operation());
            result.put("phase", saved.revision().equals(activeLocalSettings) ? "APPLIED"
                    : localSettingsProblem == null ? "RESTART_REQUIRED" : "BLOCKED");
            if (localSettingsProblem != null) result.put("problem", localSettingsProblem);
        }
        return result;
    }

    synchronized Map<String,Object> changeLocalNodeSettings(String node, JsonNode input, String request,
                                                            boolean publish, AccessControl.Principal actor) throws IOException {
        var principal = requireLocalNodeSettings(node, actor);
        String expected = input.path("expectedRevision").textValue();
        if (input.size() != 2 || expected == null || !expected.isEmpty() && !uuid(expected)
                || publish && (request == null || !request.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("NODE_SETTINGS_INVALID");
        var desired = NodeRuntimeSettings.parse(input.get("settings"), "NODE_SETTINGS_INVALID");
        var saved = registry.localNodeSettings;
        if (!principal.administers())
            desired.requireOperationalChange(saved == null ? NodeRuntimeSettings.read(config) : saved.settings());
        if (saved != null) desired = desired.inheritBrowserEntry(saved.settings());
        if (publish && saved != null && request.equals(saved.operation())) {
            if (!expected.equals(saved.baseRevision()) || !desired.equals(saved.settings()) || !principal.id.equals(saved.actor()))
                throw new Conflict("NODE_SETTINGS_REQUEST_REUSED");
            return localNodeSettings(node, principal);
        }
        String revision = saved == null ? "" : saved.revision();
        if (!expected.equals(revision)) throw new Conflict("NODE_SETTINGS_CHANGED");
        String blocker = localSettingsBlocker(desired);
        if (blocker != null) throw new Conflict(blocker);
        var current = saved == null ? NodeRuntimeSettings.read(config) : saved.settings();
        boolean requiresRestart = !desired.matches(config);
        if (current.equals(desired) || saved == null && !requiresRestart) throw new Conflict("NODE_SETTINGS_UNCHANGED");
        if (!publish) return nodeSettingsPreview(revision,
                principal.administers() ? desired : desired.withBrowserEntry(null), requiresRestart, config.port);

        flushAudit();
        var event = new AuditStore.Event();
        event.kind = "OPERATION_COMMITTED";
        event.action = "NODE_RUNTIME_SETTINGS";
        event.status = requiresRestart ? "RESTART_REQUIRED" : "APPLIED";
        event.code = requiresRestart ? "NODE_SETTINGS_SAVED" : "NODE_SETTINGS_CANCELLED";
        event.actor(principal);
        event.nodeId = node;
        event.subjectId = node;
        event.correlation = UUID.randomUUID().toString();
        event.clientRequestHash = AuditStore.hash(request);
        Registry next = copy();
        next.localNodeSettings = new LocalNodeSettings(event.correlation, revision, request, principal.id, desired);
        next.auditOutbox.add(event);
        persist(next);
        localSettingsProblem = null;
        if (!requiresRestart) activeLocalSettings = event.correlation;
        return localNodeSettings(node, principal);
    }

    static Map<String,Object> nodeSettingsPreview(String revision, NodeRuntimeSettings settings,
                                                   boolean requiresRestart, int standalonePort) {
        var result = new LinkedHashMap<String,Object>();
        result.put("phase", "VALIDATED");
        result.put("revision", revision);
        result.put("settings", settings);
        result.put("requiresRestart", requiresRestart);
        if (settings.browserEntry() != null) {
            result.put("callbackUrl", settings.browserEntry().callbackUrl(standalonePort));
        }
        return result;
    }

    private AccessControl.Principal requireLocalNodeSettings(String node, AccessControl.Principal actor) {
        if (config.cluster != null || !Objects.equals(node, workspaceMetricsNodeId)) throw new NoSuchElementException("NOT_FOUND");
        var principal = currentPrincipal(actor);
        if (!principal.managesNodeRuntime(node)) throw new SecurityException("FORBIDDEN");
        return principal;
    }

    synchronized Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters) throws AuditStore.Unavailable {
        flushAudit();
        return sharedAccess == null ? audit.auditTimeline(before, limit, filters)
                : sharedAccess.auditTimeline(before, limit, filters);
    }

    synchronized Optional<WorkspaceSqlDetail> tenantSqlDetail(AccessControl.Principal actor,String revision,String id)
            throws AuditStore.Unavailable {
        if (actor.tenantScope == null || !actor.tenantScope.revision().equals(revision)) throw new SecurityException("FORBIDDEN");
        return audit.workspaceSqlDetail(id,null,sqlDetailScope(actor));
    }

    // A null projection is reserved for platform audit readers. Both peers rebuild scoped access.
    synchronized AuditProjection sqlDetailScope(AccessControl.Principal actor) {
        var current = currentPrincipal(actor);
        var context = current.tenantScope;
        if (context == null) {
            if (!current.readsAuditDetails()) throw new SecurityException("FORBIDDEN");
            return null;
        }
        String revision = context.revision();
        if (!nodeAllowed(current)) throw new SecurityException("FORBIDDEN");
        var state = accounts();
        var member = resourceMembership(state,current,context.login(),context.tenant(),revision);
        if (!member.administers()) throw new SecurityException("FORBIDDEN");
        return AuditProjection.authorize(state,current,context.login(),context.tenant(),revision);
    }

    synchronized Map<String,Object> scopedAudit(AccessControl.Principal actor, TenantDirectory.Login login,
            String tenant, String revision, String before, int limit, Map<String,String> filters) throws AuditStore.Unavailable {
        var scope = AuditProjection.authorize(accounts(),actor,login,tenant,revision);
        if (tenant != null && !auditNodeAssigned(tenant)) throw new SecurityException("FORBIDDEN");
        flushAudit();
        var page = ratisAccess != null ? ratisAccess.scopedAudit(scope,before,limit,filters)
                : sharedAccess != null ? sharedAccess.scopedAudit(scope,before,limit,filters)
                : audit.auditTimeline(before,limit,filters,scope);
        if (sharedAccess != null || ratisAccess != null) AccountDirectory.current(accounts(),actor);
        return page;
    }

    private boolean auditNodeAssigned(String tenant) {
        if (config.cluster == null) return registry.version == 2;
        if (ratisAccess == null && sharedAccess == null) return false;
        return config.cluster.servesTenant(nodeId(),tenant);
    }

    String auditActorName(String id) {
        if (id == null || "system".equals(id)) return null;
        try {
            var directory = accounts();
            var user = directory.users.get(id);
            return user == null ? null : AccountDirectory.auditDisplayName(directory, user);
        } catch (ControlStore.Unavailable | ControlStore.Expired | ControlStore.Fenced unavailable) {
            return null;
        }
    }

    synchronized Map<String,String> auditActorDisplayNames() {
        var directory = accounts();
        var names = new HashMap<String,String>();
        for (var user : directory.users.values()) {
            String name = AccountDirectory.auditDisplayName(directory, user);
            if (!name.equals(user.id)) names.put(user.id, name);
        }
        return names;
    }

    synchronized Map<String,Object> auditPage(long after,long through,int limit)throws AuditStore.Unavailable{
        flushAudit();Map<String,Object> page=sharedAccess==null?audit.page(after,through,limit):sharedAccess.auditPage(after,through,limit);page.put("pendingOperations",registry.auditOutbox.size());page.put("problem",auditProblem);return page;
    }
    Map<String, Object> localAuditPage(long after, int limit) throws AuditStore.Unavailable {
        return audit.page(after, 0, limit);
    }
    RatisSqlCancellation sqlCancellation(AccessControl.Principal actor,String connection,String execution) {
        if (ratisAccess == null || actor.tenantScope == null) return null;
        return ratisAccess.sqlCancellation(queryReaderKey(actor),actor.tenantScope.tenant(),connection,execution);
    }

    String workspaceHistoryScope(AccessControl.Principal actor, String id, String revision, String role, String database) {
        // Bind the derived history index to the authenticated account and exact workspace without storing database names.
        String scope = AuditStore.hash(Codec.encode(
                Arrays.asList("workspace-history-v1", queryReaderKey(actor), id, revision, role, database)));
        return actor.tenantScope == null ? scope :
                AuditStore.hash(Codec.encode(List.of("tenant-native-history-v1", actor.tenantScope.tenant(), scope)));
    }

    String restrictedQueryHistoryScope(AccessControl.Principal actor, ConnectionQueryProfiles.View profile,
                                       ConnectionQueryProfiles.ReaderAccess reader, String database) {
        var tenant = reader == null || reader.tenantAccess() == null ? null : reader.tenantAccess().tenant();
        // Legacy tenant routes supply the platform principal and a membership-checked reader.
        if (reader != null && !actor.id.equals(reader.actor())
                || actor.tenantScope != null && !actor.tenantScope.tenant().equals(tenant))
            throw new SecurityException("FORBIDDEN");
        // v1 combined several databases. Do not fall back to an ambiguous history bucket.
        return AuditStore.hash(Codec.encode(Arrays.asList("restricted-query-history-v2", tenant,
                queryReaderKey(actor), profile.connectionId(), profile.connectionRevision(),
                profile.profileRevision(), database)));
    }

    List<AuditStore.WorkspaceEntry> workspaceHistory(String scope) throws AuditStore.Unavailable {
        return ratisAccess == null ? audit.workspaceHistory(scope) : ratisAccess.workspaceHistory(scope,audit);
    }
    private AccountDirectory.State accounts() {
        if (config.ratisManagedAccess()) {
            if (ratisAccess == null) throw new ControlStore.Unavailable();
            var current = ratisAccess.accounts();
            return current == null ? configuredAccounts : current;
        }
        return sharedAccess != null ? sharedAccess.accounts() : registry.accounts == null ? configuredAccounts : registry.accounts;
    }
    private void verifyAccessAnchor()throws Exception{
        Map<String,Object> anchor=audit.accessAnchor();AccountDirectory.State state=registry.accounts;long version=((Number)anchor.get("version")).longValue();
        if(state==null){if(version!=0)throw new IOException("ACCOUNT_STATE_REQUIRED");}
        else if(version!=state.version||!Objects.equals(anchor.get("identity"),state.identity)||!Objects.equals(anchor.get("revision"),state.revision))throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");
    }
    synchronized AccessControl.Principal authenticate(String header) {
        var state = accounts();
        return taskCreatorGrants(state, AccountDirectory.authenticate(state, header));
    }

    private AccessControl.Principal taskCreatorGrants(AccountDirectory.State state, AccessControl.Principal actor) {
        if (actor == null || actor.administers()) return actor;
        String key = queryReaderKey(state, actor.id);
        if (key == null) return actor;
        if (ratisTaskCreators != null) {
            try {
                return actor.withOwnedTasks(ratisTaskCreators.tasks(key));
            } catch (IOException unavailable) {
                throw new ControlStore.Unavailable(unavailable);
            }
        }
        if (config.cluster != null) return actor;
        return actor.withOwnedTasks(registry.tasks.entrySet().stream()
                .filter(entry -> entry.getValue().deletedAt == null && key.equals(entry.getValue().creatorGrant))
                .map(Map.Entry::getKey).toList());
    }
    synchronized AccessControl.Principal oidcPrincipal(AccountDirectory.ExternalIdentity identity, String verifiedName,
                                                       String verifiedRevision) throws Exception {
        var current = accounts();
        var bound = AccountDirectory.externalPrincipal(current, identity);
        if (verifiedRevision == null) return bound;
        if (bound != null && !AccountDirectory.canRefreshOrganizationName(current, identity, verifiedName)) return bound;
        if (ratisAccess != null) return ratisAccess.enrollOrganization(identity, verifiedName, verifiedRevision);
        if (localOidc == null) return bound;
        var profile = oidcProvider();
        if (profile == null || !profile.permitsEnrollment(identity, verifiedRevision)) return bound;

        var enrollment = bound == null ? AccountDirectory.enrollOrganization(current, identity, verifiedName)
                : AccountDirectory.refreshOrganizationName(current, identity, verifiedName);
        if (enrollment == null) return bound;
        flushAudit();
        verifyAccessAnchor();
        var next = copy();
        next.accounts = enrollment.state;
        next.auditOutbox.add(enrollment.audit);
        persist(next);
        flushAudit();
        verifyAccessAnchor();
        return AccountDirectory.externalPrincipal(enrollment.state, identity);
    }
    synchronized AccessControl.Principal browserSessionPrincipal(String id, String revision) {
        var state = accounts();
        var actor = AccountDirectory.browserPrincipal(state, id, revision);
        return actor == null ? null : taskCreatorGrants(state, actor);
    }
    synchronized boolean browserRotationCurrent(String id, String credentialRevision, AccessControl.Principal replacement) {
        return AccountDirectory.browserRotationCurrent(accounts(), id, credentialRevision, replacement);
    }
    RatisControlStore.Change guardBrowserRotation(String id, String credentialRevision,
                                                 AccessControl.Principal replacement) throws IOException {
        return ratisAccess.guardBrowserRotation(id, credentialRevision, replacement);
    }
    synchronized boolean sessionCurrent(AccessControl.Principal actor){
        AccountDirectory.State state=accounts();AccountDirectory.User user=state.users.get(actor.id);
        return user!=null&&user.enabled&&!user.deleted&&Objects.equals(actor.authorizationRevision,state.revision);
    }
    synchronized String queryReaderKey(AccessControl.Principal actor) {
        var state = accounts();
        AccountDirectory.current(state, actor);
        return queryReaderKey(state, actor.id);
    }

    synchronized ConnectionQueryProfiles.ReaderAccess queryReaderAccess(AccessControl.Principal actor) {
        var state = accounts();
        AccountDirectory.current(state, actor);
        var user = state.users.get(actor.id);
        if (user == null || !user.enabled || user.deleted || user.role.effective() != actor.role)
            throw new SecurityException("FORBIDDEN");
        var current = AccountDirectory.principal(state, user);
        String directKey = actor.role == PlatformConfig.Role.MEMBER
                ? null : queryReaderKey(state, actor.id);
        return new ConnectionQueryProfiles.ReaderAccess(actor.id, directKey, current.readableConnections, current.workspaceWriterReadScope());
    }

    synchronized String connectionStatusAccountKey(AccessControl.Principal actor, String accountId) {
        var state = accounts();
        AccountDirectory.current(state, actor);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        String key = queryReaderKey(state, accountId);
        if (key == null) throw new NoSuchElementException("ACCOUNT_NOT_FOUND");
        return key;
    }

    synchronized Map<String, String> queryReaderKeys(AccessControl.Principal actor, List<String> ids) {
        var state = accounts();
        AccountDirectory.current(state, actor);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        var keys = new LinkedHashMap<String, String>();
        for (String id : ids) {
            String key = queryReaderKey(state, id);
            if (key == null || keys.putIfAbsent(id, key) != null)
                throw new IllegalArgumentException("CONNECTION_QUERY_READER_INVALID");
        }
        return keys;
    }

    static String queryReaderKey(AccountDirectory.State state, String id) {
        var user = state.users.get(id);
        if (user == null || !user.enabled || user.deleted) return null;
        String identity = state.managed ? state.identity : user.tokenHash;
        return AuditStore.hash(id + "\n" + identity + "\n" + Objects.toString(user.externalIdentity, ""));
    }
    boolean platformDelegate(AccessControl.Principal actor) {
        return actor.tenantMode && !actor.administers() && accounts().formatVersion == AccountDirectory.TENANT_FORMAT
                && (actor.readsNodes() || actor.managesAccountMemberships() || actor.managesSessionPolicy()
                || actor.revokesBrowserSessions() || actor.grants.allows(AccountGrants.Permission.GUIDE_READ)
                || actor.grants.allows(AccountGrants.Permission.CONNECTORS_READ));
    }

    boolean platformAuditor(AccessControl.Principal actor) {
        return actor.tenantMode && actor.auditOnly() && accounts().formatVersion == AccountDirectory.TENANT_FORMAT;
    }

    boolean requiresTenant(AccessControl.Principal actor) {
        return actor.tenantMode && !actor.administers();
    }

    synchronized void tenantNavigation(Map<String,Object> identity, AccessControl.Principal actor, TenantDirectory.Login login) {
        var state = accounts();
        AccountDirectory.current(state,actor);
        var choices = TenantDirectory.choices(state,actor.id,login);
        if (requiresTenant(actor)) {
            var owners = new TenantOwnership(state.tenantOwners);
            boolean local = localTenantOperations();
            boolean onNode = local && actor.node(workspaceMetricsNodeId());
            identity.put("connectionStatusAvailable",local || choices.stream().anyMatch(m -> sharedTenantResources(actor,m.id())));
            identity.put("tenantChoices",choices.stream().map(m -> {
                boolean shared = sharedTenantResources(actor,m.id());
                var access = onNode || shared ? connectionAccess(state,actor,m,owners) : null;
                var choice = new LinkedHashMap<String,Object>();
                choice.put("id",m.id());
                choice.put("name",m.name());
                choice.put("sharedResources",shared);
                choice.put("auditAvailable",auditNodeAssigned(m.id()) && m.permissions().contains(AccountGrants.Permission.AUDIT_READ));
                choice.put("localOperations",local);
                choice.put("workspaceWritesAvailable",access != null && !AccountGrants.Effective.workspaceWrites(access).empty());
                choice.put("tenantAdministrator",access != null && state.formatVersion == AccountDirectory.TENANT_FORMAT && m.administers());
                var grants = m.grants();
                choice.put("taskMenuAvailable",m.administers() || grants.allows(AccountGrants.Permission.TASK_READ)
                        || grants.allows(AccountGrants.Permission.TASK_CONTROL) || grants.allows(AccountGrants.Permission.TASK_CREATE));
                choice.put("connectionMenuAvailable",access != null && access.hasConnectionMenu());
                choice.put("queryAvailable",access != null && access.reader(actor.id).canDiscoverConnections());
                choice.put("revision",AccountDirectory.tenantRevision(state,m.id(),actor.id,login));
                choice.put("fileRoles",local || shared ? m.fileRoles() : Set.of());
                choice.put("connectionCreateAvailable",access != null && access.canCreate());
                return choice;
            }).toList());
        }
        var managed = choices.stream().filter(TenantDirectory.Membership::administers)
                .map(m -> Map.of("id",m.id(),"name",m.name())).toList();
        if (!managed.isEmpty()) identity.put("managedTenants",managed);
    }

    synchronized TenantDirectory.Tenant managedTenant(AccessControl.Principal actor, TenantDirectory.Login login, String id) {
        var state = accounts();
        AccountDirectory.current(state,actor);
        return TenantDirectory.administrator(state,id,actor.id,login);
    }

    synchronized boolean archivedTask(String id) {
        var task = registry.tasks.get(id);
        return task != null && ("ARCHIVED".equals(task.desired) || "DELETED".equals(task.desired));
    }

    synchronized Map<String,Object> updateTenantConnection(AccessControl.Principal actor,TenantDirectory.Login login,
            String tenant,String revision,String id,JsonNode input,ConnectionRegistry connections) throws IOException {
        if (!requiresTenant(actor) || sharedAccess != null) throw new SecurityException("FORBIDDEN");
        var access = tenantResourceConnections(actor,login,tenant,revision);
        flushAudit();

        return connections.updateTenant(access,id,input,guardManagedAccess(actor));
    }

    synchronized Map<String,Object> tenantSettings(AccessControl.Principal actor, TenantDirectory.Login login, String id) {
        var state = accounts();
        var tenant = managedTenant(actor,login,id);
        var allowed = tenant.assignablePermissions(actor.id,state.formatVersion);
        var templates = TenantDirectory.templates(state).stream()
                .filter(role -> tenant.delegable(role.name(),allowed,state.formatVersion)).toList();
        var memberNames = new LinkedHashMap<String,String>();
        tenant.members().keySet().forEach(member -> memberNames.put(member,
                AccountDirectory.displayName(state, state.users.get(member))));
        return Map.ofEntries(Map.entry("allTenantRoles",TenantDirectory.templates(state)),Map.entry("revision",state.revision),Map.entry("tenant",tenant),Map.entry("tenantRoles",templates),Map.entry("memberNames",memberNames),
                Map.entry("assignableFiles",tenant.assignableFiles(actor.id,state.formatVersion)),Map.entry("tenantFilePermissions",TenantDirectory.FILE_ROLES.stream().sorted().toList()),
                Map.entry("resourceChoices",TenantDirectory.resourceChoices(state,id,actor.id)),
                Map.entry("formatVersion",state.formatVersion),Map.entry("tenantPermissions",TenantDirectory.ASSIGNABLE),Map.entry("assignablePermissions",allowed));
    }

    synchronized AccountGrants.ResourceScope tenantFiles(AccessControl.Principal actor, TenantDirectory.Login login,
                                                          String tenant,String revision,TenantDirectory.Role required) {
        if (!requiresTenant(actor)) throw new SecurityException("FORBIDDEN");
        var state = accounts();
        var member = resourceMembership(state,actor,login,tenant,revision);
        var roles = member.fileRoles();
        if (roles.isEmpty() || required != null && !roles.contains(required.name())) throw new SecurityException("FORBIDDEN");
        return new TenantOwnership(state.tenantOwners).restrict(tenant,TenantOwnership.Kind.FILE,AccountGrants.ResourceScope.ALL);
    }

    synchronized ManagedFiles.Entry createTenantFile(AccessControl.Principal actor, TenantDirectory.Login login,
                                                       String tenant, String revision, String request, JsonNode input) throws IOException {
        var owned = tenantFiles(actor,login,tenant,revision,TenantDirectory.Role.FILE_MANAGER);
        if (sharedAccess != null) throw new SecurityException("FORBIDDEN");
        if (!AccountDirectory.requestId(request)) throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        String key = AuditStore.hash("tenant-file-v1\n"+tenant+"\n"+actor.id+"\n"+request);
        String id = new UUID(Long.parseUnsignedLong(key.substring(0,16),16),
                Long.parseUnsignedLong(key.substring(16,32),16)).toString();
        flushAudit();
        var limits = accounts().tenants.get(tenant).quotas();
        if (!owned.contains(id)) TenantDirectory.Quota.FILES.check(limits.get(TenantDirectory.Quota.FILES),owned.ids().size()+1L);
        return managedFiles.upload(id,input,null,(published,writes) ->
                bindTenantResource(actor,tenant,TenantOwnership.Kind.FILE,id,published,writes),owned,limits.get(TenantDirectory.Quota.FILE_BYTES));
    }

    synchronized ManagedFiles.Entry uploadTenantVersion(AccessControl.Principal actor, TenantDirectory.Login login,
            String tenant, String revision, String id, JsonNode input) throws IOException {
        var owned = tenantFiles(actor,login,tenant,revision,TenantDirectory.Role.FILE_MANAGER);
        if (!owned.contains(id)) throw new SecurityException("FORBIDDEN");
        var limit = accounts().tenants.get(tenant).quotas().get(TenantDirectory.Quota.FILE_BYTES);
        return managedFiles.upload(id,input,guardManagedAccess(actor),null,owned,limit);
    }

    synchronized Map<String,Object> createTenantConnection(AccessControl.Principal actor, TenantDirectory.Login login,
            String tenant, String revision, String request, JsonNode input, ConnectionRegistry connections) throws IOException {
        var access = tenantResourceConnections(actor,login,tenant,revision);
        if (!requiresTenant(actor) || sharedAccess != null || !access.canCreate())
            throw new SecurityException("FORBIDDEN");
        flushAudit();
        var limit = accounts().tenants.get(tenant).quotas().get(TenantDirectory.Quota.CONNECTIONS);
        if (limit != null && !access.owns(input.path("id").asText()))
            TenantDirectory.Quota.CONNECTIONS.check(limit,
                    access.owners().restrict(tenant,TenantOwnership.Kind.CONNECTION,AccountGrants.ResourceScope.ALL).ids().size()+1L);
        return connections.createDelegated(input,request,access.accountKey(),guardManagedAccess(actor),access,
                (id,writes) -> bindTenantResource(actor,tenant,TenantOwnership.Kind.CONNECTION,id,false,writes));
    }

    private void bindTenantResource(AccessControl.Principal actor,String tenant,TenantOwnership.Kind kind,
                                    String id,boolean published,List<RatisControlStore.Change> writes) throws IOException {
        var resource = new TenantOwnership.Resource(kind,id);
        if (ratisAccess != null) {
            ratisAccess.bindResource(actor,tenant,resource,published,writes);
            return;
        }
        for (var existing : registry.accounts.tenantOwners) {
            if (!existing.resource().equals(resource)) continue;
            if (!tenant.equals(existing.tenant())) throw new SecurityException("FORBIDDEN");
            return;
        }
        if (published) throw new SecurityException("FORBIDDEN");
        var next = copy();
        bindTenantResource(next,actor,tenant,resource);
        persist(next);
    }

    private static void bindTenantResource(Registry next,AccessControl.Principal actor,String tenant,
                                           TenantOwnership.Resource resource) {
        next.auditOutbox.add(assignTenantResource(next.accounts,actor,tenant,resource));
    }

    static AuditStore.Event assignTenantResource(AccountDirectory.State state,AccessControl.Principal actor,
                                                  String tenant,TenantOwnership.Resource resource) {
        state.tenantOwners = new ArrayList<>(state.tenantOwners);
        state.tenantOwners.add(new TenantOwnership.Assignment(resource,tenant));
        state.browserSecurityRevision = state.browserRevision();
        state.version = Math.incrementExact(state.version);
        state.revision = UUID.randomUUID().toString();
        AccountDirectory.validate(state);
        return AccountDirectory.event(state,"BIND_"+resource.kind(),resource.id(),actor);
    }

    AccessControl.Principal workspaceActor(AccessControl.Principal actor, TenantDirectory.SessionScope scope) {
        if (scope == null) {
            if (requiresTenant(actor)) throw new SecurityException("FORBIDDEN");
            return actor;
        }
        if (actor.tenantScope == null && actor.tenantMode) actor = tenantActor(actor,scope.tenant(),scope.login());
        if (!requiresTenant(actor) || actor.tenantScope != null && !scope.equals(actor.tenantScope))
            throw new SecurityException("FORBIDDEN");
        var access = tenantResourceConnections(actor,scope.login(),scope.tenant(),scope.revision());
        return new AccessControl.Principal(actor, AccountGrants.ResourceScope.EMPTY, scope,
                AccountGrants.Effective.workspaceWrites(access));
    }

    record TenantStream(AccessControl.Principal inbox, AccountGrants.ResourceScope tasks,
                        AccountGrants.ResourceScope files) {}

    synchronized TenantStream tenantStream(AccessControl.Principal actor, TenantDirectory.SessionScope scope) {
        if (!requiresTenant(actor)) throw new SecurityException("FORBIDDEN");
        var state = accounts();
        var member = resourceMembership(state,actor,scope.login(),scope.tenant(),scope.revision());
        var owners = new TenantOwnership(state.tenantOwners);
        var files = member.fileRoles().isEmpty() ? AccountGrants.ResourceScope.EMPTY :
                owners.restrict(scope.tenant(),TenantOwnership.Kind.FILE,AccountGrants.ResourceScope.ALL);
        var grants = AccountGrants.Effective.workspaceWrites(connectionAccess(state,actor,member,owners));
        var allowed = member.tasks(owners);
        if (ratisAccess != null) {
            var readable = allowed.read().ids().stream().filter(id -> allowed.canRead(actor,id,false)).toList();
            return new TenantStream(new AccessControl.Principal(actor,AccountGrants.ResourceScope.EMPTY,scope,grants),
                    AccountGrants.ResourceScope.selected(readable),files);
        }
        boolean creator = canImportTask(actor,member.permissions());
        var visible = nodeAllowed(actor) ? registry.tasks.entrySet().stream()
                .filter(entry -> entry.getValue().deletedAt == null)
                .map(Map.Entry::getKey)
                .filter(id -> allowed.canRead(actor,id,creator && ownsCreatedTask(state,actor,member,owners,id)))
                .toList() : List.<String>of();
        return new TenantStream(new AccessControl.Principal(actor,AccountGrants.ResourceScope.EMPTY,scope,grants),
                AccountGrants.ResourceScope.selected(visible),files);
    }

    synchronized TenantDirectory.ConnectionAccess tenantConnections(AccessControl.Principal actor, TenantDirectory.Login login,
                                                                      String tenant, String revision) {
        var state = accounts();
        var member = requireLocalMembership(state,actor,login,tenant,revision);
        if (!actor.node(workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        return connectionAccess(state,actor,member,new TenantOwnership(state.tenantOwners));
    }


    static TenantDirectory.ConnectionAccess connectionAccess(AccountDirectory.State state,AccessControl.Principal actor,
            TenantDirectory.Membership member,TenantOwnership owners) {
        return new TenantDirectory.ConnectionAccess(member.id(),owners,
                queryReaderKey(state,actor.id),state.formatVersion == AccountDirectory.TENANT_FORMAT ? member.grants() : actor.grants,
                new AccountGrants.Effective(member.selectedGrants()),member.permissions(),member.roles());
    }

    private boolean sharedTenantResources(AccessControl.Principal actor,String tenant) {
        return ratisAccess != null && config.cluster.ratis.bootstrapTenant && actor.node(nodeId()) && config.cluster.servesTenant(nodeId(),tenant);
    }

    synchronized TenantDirectory.ConnectionAccess tenantResourceConnections(AccessControl.Principal actor,
            TenantDirectory.Login login,String tenant,String revision) {
        if (localTenantOperations()) return tenantConnections(actor,login,tenant,revision);
        var state = accounts();
        var member = resourceMembership(state,actor,login,tenant,revision);
        return connectionAccess(state,actor,member,new TenantOwnership(state.tenantOwners));
    }

    private TenantDirectory.Membership resourceMembership(AccountDirectory.State state, AccessControl.Principal actor,
            TenantDirectory.Login login,String tenant,String revision) {
        var membership = requireMembership(state,actor,login,tenant,revision);
        if (!localTenantOperations() && (!sharedTenantResources(actor,tenant)
                || !new TenantDirectory.SessionScope(tenant,login,revision).equals(actor.tenantScope)))
            throw new Conflict("TENANT_LOCAL_REQUIRED");
        return membership;
    }

    private boolean localTenantOperations() {
        return config.cluster == null && registry.version == 2;
    }

    private TenantDirectory.Membership requireLocalMembership(AccountDirectory.State state, AccessControl.Principal actor,
                                                              TenantDirectory.Login login,String tenant,String revision) {
        var member = requireMembership(state,actor,login,tenant,revision);
        if (!localTenantOperations()) throw new Conflict("TENANT_LOCAL_REQUIRED");
        return member;
    }

    private TenantDirectory.Membership requireMembership(AccountDirectory.State state, AccessControl.Principal actor,
            TenantDirectory.Login login,String tenant,String revision) {
        AccountDirectory.current(state,actor);
        var member = TenantDirectory.membership(state,actor.id,login,tenant);
        if (member == null) throw new SecurityException("FORBIDDEN");
        if (!AccountDirectory.tenantRevision(state,tenant,actor.id,login).equals(revision))
            throw new Conflict("AUTHORIZATION_CHANGED");
        return member;
    }

    Map<String,Object> tenantTaskReceipt(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                         String id,String request,NodeDirectory nodes) throws Exception {
        if (!nodes.hasSharedTenantTasks() || !session.equals(actor.tenantScope))
            throw new SecurityException("FORBIDDEN");
        var state = accounts();
        var member = resourceMembership(state,actor,session.login(),session.tenant(),session.revision());
        if (!member.tasks(new TenantOwnership(state.tenantOwners)).canRead(actor,id,false))
            throw new SecurityException("FORBIDDEN");
        return nodes.commandReceipt(id,request,actor);
    }

    Map<String,Object> tenantTaskPage(AccessControl.Principal actor,TenantDirectory.Login login,String tenant,
                                      String revision,String taskId,NodeDirectory nodes) throws Exception {
        if (ratisAccess == null) return tenantTasks(actor,login,tenant,revision,taskId);
        var state = accounts();
        var member = resourceMembership(state,actor,login,tenant,revision);
        var scope = member.tasks(new TenantOwnership(state.tenantOwners));
        var ids = scope.read().ids().stream().filter(id -> (taskId == null || id.equals(taskId))
                && scope.canRead(actor,id,false)).sorted().toList();
        if (taskId != null) {
            if (ids.isEmpty()) throw new SecurityException("FORBIDDEN");
            return nodes.tenantObservation(TaskRequest.of(TaskRequest.Kind.VIEW,taskId),actor,actor.tenantScope);
        }
        var rows = nodes.tenantTaskOverviews(ids,actor,tenant);
        currentPrincipal(actor);
        return Map.of("tenantId",tenant,"revision",revision,"tasks",rows,"canImport",
                config.cluster.executes() && canImportTask(actor,member.permissions()));
    }

    synchronized Map<String,Object> tenantTasks(AccessControl.Principal actor, TenantDirectory.Login login,
                                                 String tenant, String revision, String taskId) {
        var state = accounts();
        var member = taskId == null ? requireLocalMembership(state,actor,login,tenant,revision)
                : resourceMembership(state,actor,login,tenant,revision);
        var owners = new TenantOwnership(state.tenantOwners);
        var scope = member.tasks(owners);
        boolean canImport = localTenantOperations() && canImportTask(actor,member.permissions());
        var rows = new ArrayList<Map<String,Object>>();
        for (var entry : registry.tasks.entrySet()) {
            String id = entry.getKey();
            var task = entry.getValue();
            if (task.deletedAt != null || taskId != null && !taskId.equals(id)) continue;
            boolean creator = canImport && ownsCreatedTask(state,actor,member,owners,id);
            if (!scope.canRead(actor,id,creator)) continue;
            var local = entries.get(id);
            boolean available = local != null && nodeAllowed(actor);
            var actions = new ArrayList<String>();
            var row = new LinkedHashMap<String,Object>();
            row.put("id",id);
            row.put("desired",task.desired);
            row.put("revision",task.revision);
            if (available) {
                row.put("sourceType",local.config.sourceType());
                row.put("commonCutSupported",supportsCommonCut(local.config.pipeline));
                row.put("formatVersion",PipelineConfig.FORMAT_VERSION);
                row.put("observedAt",local.observedAt);
                row.put("captureLeaseState",local.statusAvailable ? local.database.getOrDefault("captureLeaseState","UNKNOWN") : "UNKNOWN");
                row.put("destinations",local.config.pipeline.targets.stream()
                        .map(target -> Map.of("id",target.id,"product",target.productId(),
                                "consistency",TaskDefinition.consistency(target))).toList());
            }
            row.put("canDiagnose",available);
            row.put("workerSlotOccupied",available && local.permit);
            boolean statusAvailable = available && local.statusAvailable;
            row.put("statusAvailable",statusAvailable);
            row.put("workerState",available ? local.workerState : "UNAVAILABLE");
            row.put("status",statusAvailable ? tenantTaskStatus(local,member.administers()) : Map.of());
            row.put("connectionBindings",available ? tenantTaskBindings(local.config.pipeline,owners,tenant) : null);
            boolean controls = available && scope.canControl(actor,id,creator);
            boolean administer = controls && member.administers();
            row.put("canCleanupDiagnostics",administer && localTenantOperations());
            if (controls) {
                for (int i = task.operations.size()-1; i >= 0; i--) {
                    Operation op = task.operations.get(i);
                    if (!"CHECK".equals(op.action)) continue;
                    var check = new LinkedHashMap<String,Object>();
                    check.put("status",op.status);
                    check.put("finishedAt",op.finishedAt);
                    if ("FAILED".equals(op.status)) check.put("code",WorkerDiagnostics.publicCode(op.code));
                    row.put("lastCheck",check);
                    break;
                }
            }
            if (administer) {
                addSchemaStatus(row,local,task);
                if (task.archivedAt != null) row.put("archivedAt",task.archivedAt);
                if ("BACKOFF".equals(local.workerState) && local.retryAt > 0)
                    row.put("workerRetryAt",Instant.ofEpochMilli(local.retryAt).toString());
                var startup = local.workerDiagnostic;
                if (startup != null && !statusAvailable && "RUNNING".equals(task.desired)) {
                    row.put("workerErrorStage",startup.phase.name());
                    row.put("workerErrorCode",WorkerDiagnostics.publicCode(startup.code));
                }
                // Keep only the recent action summaries. Results can include configuration and evidence.
                row.put("operations",task.operations.stream().skip(Math.max(0,task.operations.size()-8))
                        .map(TaskService::tenantOperation)
                        .toList());
            }
            boolean ready = controls && !local.ratisHandoff
                    && task.operations.stream().noneMatch(op -> "PENDING".equals(op.status));
            boolean canTune = (localTenantOperations() || ratisManagedAccess()) && ready && local.config.pipeline.connectionBindings != null && tuningAvailable(local,task);
            row.put("canTune",canTune);
            if (canTune) row.put("tuning",taskTuning(local.config.pipeline));
            if (ready && !"ARCHIVED".equals(task.desired)) {
                if (local.config.pipeline.connectionBindings != null) {
                    actions.add("CHECK");
                    var runState = local.database.get("run_state");
                    if ("PAUSED".equals(runState) || "ERROR".equals(runState)) {
                        if (local.statusAvailable && !local.replayBusy()
                                && local.database.get("error_count") instanceof Number count) {
                            actions.add("RESUME");
                            row.put("errorCount",count.longValue());
                        }
                    } else if (!"RUNNING".equals(task.desired)) actions.add("START");
                    if ("RUNNING".equals(task.desired)) actions.add("PAUSE");
                }
                if (!"STOPPED".equals(task.desired)) actions.add("STOP");
            }
            if ((localTenantOperations() || ratisManagedAccess()) && ready && administer) {
                if ("STOPPED".equals(task.desired) && local.worker == null) actions.add(TaskRequest.ARCHIVE_TASK);
                if ("ARCHIVED".equals(task.desired)) actions.add(TaskRequest.RESTORE_ARCHIVED_TASK);
            }
            row.put("actions",actions);
            rows.add(row);
        }
        if (taskId != null && rows.isEmpty()) throw new SecurityException("FORBIDDEN");
        return Map.of("tenantId",tenant,"revision",revision,"tasks",rows,"canImport",canImport);
    }

    // Task readers get delivery counters, never source positions, error details or broker diagnostics.
    private static boolean supportsCommonCut(PipelineConfig config) {
        var source = DatabaseSources.find(config.effectiveSourceType());
        return source != null && source.supportsCommonCutValidation();
    }

    private static Map<String,Object> tenantOperation(Operation op) {
        var row=new LinkedHashMap<String,Object>();
        row.put("action",op.action);
        row.put("status",op.status);
        if ("CAPTURE_RETAIN".equals(op.action) && op.result!=null && op.result.get("exclusionPlan")!=null)
            row.put("result",Map.of("exclusionPlan",op.result.get("exclusionPlan")));
        if (tenantReviewAction(op.action)) {
            if (op.failureEvidenceId!=null) row.put("failureEvidenceId",op.failureEvidenceId);
            if (op.skipPlanId!=null) row.put("skipPlanId",op.skipPlanId);
            if (op.gapPlanId!=null) row.put("gapPlanId",op.gapPlanId);
            if (op.cancelRequested) row.put("cancelRequested",true);
            if (op.result!=null && ("FAILURE_REVIEW".equals(op.action) || "COMPENSATION_PLAN".equals(op.action))) {
                var summary=new LinkedHashMap<>(op.result);
                summary.keySet().retainAll(Set.of("checkpointObservation","checkpointProblem","code","hash","tables",
                        "subscriptionId","sequence","errorGeneration","evidenceId","evidenceHash"));
                row.put("result",summary);
            }
            row.put("id",op.id);
            row.put("code",op.code);
            row.put("createdAt",op.createdAt);
            if (op.validation!=null && op.validation.reportId!=null)
                row.put("validation",Map.of("reportId",op.validation.reportId));
            if (op.repair!=null && op.repair.reportId!=null && op.repair.planId!=null)
                row.put("repair",Map.of("reportId",op.repair.reportId,"planId",op.repair.planId));
        }
        return row;
    }

    private static Map<String,Object> tenantTaskStatus(Entry entry,boolean administrator) {
        var db = entry.database;
        var status = new LinkedHashMap<String,Object>();
        if (db.get("run_state") instanceof String state && Set.of("RUNNING","PAUSED","ERROR").contains(state))
            status.put("run_state",state);
        if (db.get("phase") instanceof String phase && Set.of("DISCOVERY","SNAPSHOT","TARGET_SNAPSHOT","STREAMING","CATCHUP","SNAPSHOT_DONE").contains(phase))
            status.put("phase",phase);
        for (var key : List.of("pending_transactions","table_count","completed_tables")) {
            if (db.get(key) instanceof Number count && count.longValue() >= 0) status.put(key,count.longValue());
        }
        for (var key : List.of("snapshot_rows","pendingBytes","snapshotBytes","identityBytes","maxBytes",
                "captured_sequence","normalized_sequence","lastSequence","applied_sequence","covered_sequence")) {
            var value = db.get(key);
            if (value != null && value.toString().matches("[0-9]{1,20}")) status.put(key,value.toString());
        }
        // publicStatus filters table columns and restricts target counters to configured subscriptions.
        for (var key : List.of("snapshotAcknowledgments","snapshotAcknowledgedRows","gapsBySubscription"))
            if (db.containsKey(key)) status.put(key,db.get(key));
        if (administrator) {
            for (String key : List.of("epoch","hasGaps","hasOpenGaps","hasSourceExclusions","error_count"))
                if (db.containsKey(key)) status.put(key,db.get(key));
            for (String key : LegacyJdbcOperations.statusFields())
                if (db.containsKey(key)) status.put(key,db.get(key));
            if (db.containsKey("tables")) status.put("tables",db.get("tables"));
            var payload = Model.JSON.valueToTree(db.get("sourcePosition")).path("payload");
            String profile = payload.path("profile").asText();
            if (profile.matches("[A-Z][A-Z0-9_]{0,63}")) status.put("captureProfile",profile);
            String csn = payload.path("csn").asText();
            if (csn.matches("[0-9]{1,20}")) status.put("checkpointCsn",csn);
            for (String key : List.of("error_stage","worker_error_stage"))
                if (db.get(key) instanceof String stage && Arrays.stream(io.github.rivomesh.cdc.PipelineFailure.Phase.values())
                        .anyMatch(phase -> phase.name().equals(stage))) status.put(key,stage);
            for (String key : List.of("error_code","worker_error_code")) {
                String code = WorkerDiagnostics.publicCode(Objects.toString(db.get(key),null));
                if (code != null) status.put(key,code);
            }
        }
        var progress = new ArrayList<Map<String,Object>>();
        if (db.get("subscriptions") instanceof JsonNode subscriptions && subscriptions.isArray()) {
            var targets = entry.config.pipeline.subscribers();
            for (var sub : subscriptions) {
                var id = sub.path("id").textValue();
                var ack = sub.path("acknowledged");
                if (id != null && targets.contains(id) && ack.isIntegralNumber() && ack.canConvertToLong() && ack.longValue() >= 0) {
                    var item = new LinkedHashMap<String,Object>();
                    item.put("id",id);
                    item.put("acknowledged",ack.longValue());
                    var mode = sub.path("syncMode").asText("");
                    if (Set.of("INCREMENTAL_ONLY","SNAPSHOT_ONLY","SNAPSHOT_AND_INCREMENTAL").contains(mode))
                        item.put("syncMode",mode);
                    var state = sub.path("state").asText("");
                    if (Set.of("RUNNING","PAUSED","ERROR","SNAPSHOT_DONE","STOPPED").contains(state))
                        item.put("state",state);
                    if (administrator) {
                        String phase=sub.path("failurePhase").asText("");
                        if (phase.matches("[A-Z_]{1,64}")) item.put("failurePhase",phase);
                        var generation=sub.path("errorGeneration");
                        if (generation.isIntegralNumber() && generation.canConvertToLong() && generation.longValue()>=0)
                            item.put("errorGeneration",generation.longValue());
                        String code = WorkerDiagnostics.publicCode(sub.path("errorCode").textValue());
                        if (code != null) item.put("errorCode",code);
                    }
                    var delivered = sub.path("contiguousDeliveredSequence");
                    if (delivered.isIntegralNumber() && delivered.canConvertToLong() && delivered.longValue() >= 0)
                        item.put("contiguousDeliveredSequence",delivered.longValue());
                    progress.add(item);
                }
            }
        }
        status.put("subscriptions",progress);
        return status;
    }

    // A partial or foreign binding cannot identify a trustworthy task baseline.
    private static JsonNode tenantTaskBindings(PipelineConfig pipeline, TenantOwnership owners, String tenant) {
        var pins = pipeline.connectionBindings;
        if (pins == null || !pins.hasNonNull("source") || !pins.path("targets").isObject()
                || pins.path("targets").size() != pipeline.targets.size()) return null;
        for (var fields = pins.fields(); fields.hasNext();) {
            var field = fields.next();
            var section = field.getKey();
            if ("targets".equals(section)) {
                for (var target : pipeline.targets)
                    if (!tenantTaskPin(field.getValue().path(target.id),"SINK",owners,tenant)) return null;
            } else {
                boolean source = "source".equals(section) || ConnectionTaskBindings.datasetPin(section) || io.github.rivomesh.DatabaseSourceV1.auxiliaryReferenceFields().contains(section);
                if ((!source && !"journal".equals(section))
                        || !tenantTaskPin(field.getValue(),source ? "SOURCE" : "SINK",owners,tenant)) return null;
            }
        }
        return pins.deepCopy();
    }

    private static boolean tenantTaskPin(JsonNode pin,String role,TenantOwnership owners,String tenant) {
        return pin.isObject() && pin.size() == (pin.has("role") ? 3 : 2)
                && (!pin.has("role") || role.equals(pin.path("role").textValue()))
                && uuid(pin.path("revision").textValue())
                && owners.owns(tenant,TenantOwnership.Kind.CONNECTION,pin.path("id").textValue());
    }

    boolean canImportTask(AccessControl.Principal actor,Set<AccountGrants.Permission> permissions) {
        return nodeAllowed(actor) && actor.grants.allows(AccountGrants.Permission.TASK_CREATE)
                && permissions.contains(AccountGrants.Permission.TASK_CREATE);
    }

    private boolean ownsCreatedTask(AccountDirectory.State state, AccessControl.Principal actor,
                                    TenantDirectory.Membership member,TenantOwnership owners,String id) {
        var task = registry.tasks.get(id);
        return task != null && task.creatorGrant != null && owners.owns(member.id(),TenantOwnership.Kind.TASK,id)
                && task.creatorGrant.equals(queryReaderKey(state,actor.id));
    }

    synchronized Map<String,Object> tenantTaskImport(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            JsonNode input,String request,boolean preview,ConnectionRegistry connections,NodeDirectory nodes) throws Exception {
        ensureOpen();
        var state = accounts();
        var member = resourceMembership(state,actor,session.login(),session.tenant(),session.revision());
        if (!localTenantOperations() && !config.cluster.executes()) throw new Conflict("TENANT_NODE_NOT_ASSIGNED");
        if (!canImportTask(actor,member.permissions())) throw new SecurityException("FORBIDDEN");
        var access = connectionAccess(state,actor,member,new TenantOwnership(state.tenantOwners));
        String id, yaml, signature;
        if (input.has("config")) {
            yaml = wizardYaml(input,access,connections);
            id = input.path("config").path("pipelineId").asText();
            signature = Codec.sha256("TENANT_CREATE\n"+session.tenant()+"\n"+input);
        } else {
            var delegated = delegatedImport(input,session.tenant(),access,connections);
            yaml = delegated.yaml();
            id = delegated.id();
            signature = delegated.signature();
        }
        if (!preview) {
            requestId(request);
            if (replay(request,signature,actor) != null) {
                if (!ownsCreatedTask(state,actor,member,access.owners(),id)) throw new SecurityException("FORBIDDEN");
                return Map.of("taskId",id,"desired",registry.tasks.get(id).desired);
            }
        }
        if (registry.tasks.containsKey(id) || state.tenantOwners.stream().anyMatch(a ->
                a.resource().equals(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,id)))) throw new Conflict("TASK_EXISTS");
        requireTenantTaskCount(state,session.tenant(),id);
        if (preview) validateTask(parseTask(yaml),null);
        else if (!localTenantOperations()) createReserved(yaml,request,signature,actor,
                task -> nodes.admitTenantTask(task,actor,connections),queryReaderKey(state,actor.id),null);
        else createReserved(yaml,request,signature,actor,null,queryReaderKey(state,actor.id),session.tenant());
        return Map.of("taskId",id,"desired","STOPPED");
    }

    private record ImportDraft(String id, String yaml, String signature) {}

    private static ImportDraft delegatedImport(JsonNode input, String tenant, TenantDirectory.ConnectionAccess access,
                                               ConnectionRegistry connections) throws Exception {
        if (!(input instanceof com.fasterxml.jackson.databind.node.ObjectNode object))
            throw new IllegalArgumentException("DELEGATED_TASK_REQUEST_INVALID");
        var primary = object.deepCopy();
        var additional = DelegatedTaskCreation.additionalTargets(primary.remove("additionalTargets"));
        var draft = DelegatedTaskCreation.read(primary);
        var refs = new ArrayList<>(List.of(draft.source(),draft.target()));
        additional.forEach(destination -> refs.add(destination.target()));
        for (var ref : refs) {
            if (!access.owns(ref.id()) || !access.canBind(connections.jdbcBinding(ref.id(),ref.revision())))
                throw new SecurityException("FORBIDDEN");
        }
        String yaml = draft.materialize(connections,AccountGrants.ResourceScope.selected(
                refs.stream().map(DelegatedTaskCreation.Reference::id).toList()),additional);
        String suffix = additional.isEmpty() ? "" : "\n"+Model.JSON.writeValueAsString(additional);
        String signature = Codec.sha256(tenant+"\n"+delegatedTaskSignature(draft)+suffix);
        return new ImportDraft(draft.id(),yaml,signature);
    }

    private static String wizardYaml(JsonNode input,TenantDirectory.ConnectionAccess access,
                                     ConnectionRegistry connections) throws IOException {
        if (!access.administrator()) throw new SecurityException("FORBIDDEN");
        if (input.size()!=2 || !input.path("bindings").isObject()) throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
        var pins = input.get("bindings");
        requireTenantBindings(pins,access,connections,true);
        var resolved = tenantDocument(input.get("config"),pins,connections);
        return new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory())
                .writeValueAsString(resolved);
    }

    Map<String,Object> tenantProjection(AccessControl.Principal actor,TenantDirectory.SessionScope session,String id,
                                        JsonNode input,ConnectionRegistry connections,FidelityPlan.Origin origin) throws Exception {
        return awaitTaskProjection(() -> {
            TaskDefinition draft;
            boolean pending = false;
            synchronized (this) {
                if (id == null) {
                    var access = tenantResourceConnections(actor,session.login(),session.tenant(),session.revision());
                    if (!canImportTask(actor,access.permissions())) throw new SecurityException("FORBIDDEN");
                    if (!access.administrator()) throw new SecurityException("FORBIDDEN");
                    draft = parseTask(input.has("config") ? wizardYaml(input,access,connections)
                            : delegatedImport(input,session.tenant(),access,connections).yaml());
                } else {
                    requireTenantTaskAdmin(actor,session,id,connections);
                    var revision = input.path("expectedRevision").textValue();
                    draft = candidate(id,editableDocument(id,input,revision,connections),revision);
                    pending = registry.tasks.get(id).pendingFidelity;
                }
            }
            var result = PipelineEngine.previewProjection(draft.pipeline,pending ? FidelityPlan.Origin.EDIT_DRAFT : origin);
            synchronized (this) {
                var access = tenantResourceConnections(actor,session.login(),session.tenant(),session.revision());
                if (!access.administrator()) throw new SecurityException("FORBIDDEN");
                if (id != null && !registry.tasks.get(id).revision.equals(input.path("expectedRevision").textValue()))
                    throw new Conflict("REVISION_CHANGED");
            }
            return Map.of("projectionPreview",result,"nodeId",Objects.toString(workspaceMetricsNodeId(),"local"),
                    "observedAt",Instant.now().toString());
        },0);
    }

    private synchronized TenantDirectory.ConnectionAccess tenantTaskAccess(AccessControl.Principal actor,
            TenantDirectory.SessionScope session, String id, boolean control) {
        if (control && !localTenantOperations()) throw new Conflict("TENANT_LOCAL_REQUIRED");
        return ownerTaskAccess(actor,session,id,control);
    }

    private TenantDirectory.ConnectionAccess ownerTaskAccess(AccessControl.Principal actor,
            TenantDirectory.SessionScope session, String id, boolean control) {
        var state = accounts();
        var member = resourceMembership(state,actor,session.login(),session.tenant(),session.revision());
        var owners = new TenantOwnership(state.tenantOwners);
        var scope = member.tasks(owners);
        boolean creator = canImportTask(actor,member.permissions()) && ownsCreatedTask(state,actor,member,owners,id);
        if (!nodeAllowed(actor) || !scope.canRead(actor,id,creator) || control && !scope.canControl(actor,id,creator))
            throw new SecurityException("FORBIDDEN");
        require(id);
        return connectionAccess(state,actor,member,owners);
    }

    private static void requireTenantBindings(JsonNode bindings,TenantDirectory.ConnectionAccess access,
                                               ConnectionRegistry connections,boolean creating) throws IOException {
        for (var fields = bindings.fields(); fields.hasNext();) {
            var field = fields.next();
            if (field.getKey().equals("targets")) {
                for (var ref : field.getValue()) requireTenantBinding(ref,access,connections,creating);
            } else requireTenantBinding(field.getValue(),access,connections,creating);
        }
    }

    private static void requireTenantBinding(JsonNode ref,TenantDirectory.ConnectionAccess access,
                                             ConnectionRegistry connections,boolean creating) throws IOException {
        var id = ref.path("id").textValue();
        if (!access.owns(id)) throw new SecurityException("FORBIDDEN");
        var entry = connections.jdbcBinding(id,ref.path("revision").textValue());
        if (!access.ownsTrust(entry) || creating && (!access.canBind(entry) || !ConnectionRegistry.tenantNetworkProduct(entry.product())))
            throw new SecurityException("FORBIDDEN");
    }

    synchronized TenantInFlight.Permit reserveTenantWork(AccessControl.Principal actor,String tenant,TenantDirectory.Quota quota) {
        if (tenant == null) return null;
        var state = accounts();
        AccountDirectory.current(state,actor);
        var policy = state.tenants.get(tenant);
        if (ratisAccess != null && policy != null && quota != null && policy.quotas().containsKey(quota))
            throw new Conflict("TENANT_LOCAL_REQUIRED");
        if (policy == null || policy.status() != TenantDirectory.Status.ACTIVE) throw new SecurityException("FORBIDDEN");
        return tenantInFlight.reserve(tenant,quota,quota == null ? null : policy.quotas().get(quota));
    }

    static void requireTenantTaskCount(AccountDirectory.State state,String tenant,String id) {
        var limit = state.tenants.get(tenant).quotas().get(TenantDirectory.Quota.TASKS);
        if (limit == null) return;
        var owned = new TenantOwnership(state.tenantOwners)
                .restrict(tenant,TenantOwnership.Kind.TASK,AccountGrants.ResourceScope.ALL);
        if (!owned.contains(id)) TenantDirectory.Quota.TASKS.check(limit,owned.ids().size()+1L);
    }

    // Called under the same monitor that appends PENDING and commits its outcome.
    // A slot belongs to a task, never to an attempt. No counter survives a failed start.
    private void requireTenantTaskCapacity(String tenant,String taskId) {
        var limit = registry.accounts.tenants.get(tenant).quotas().get(TenantDirectory.Quota.CONCURRENT_TASKS);
        if (limit == null) return;
        var owned = new TenantOwnership(registry.accounts.tenantOwners)
                .restrict(tenant,TenantOwnership.Kind.TASK,AccountGrants.ResourceScope.ALL);
        long required = 1;
        for (String id : owned.ids()) {
            var entry = entries.get(id);
            var worker = entry == null ? null : entry.worker;
            boolean reserved = reservesTenantSlot(registry.tasks.get(id)) || worker != null && worker.alive();
            if (reserved && id.equals(taskId)) return;
            if (reserved) required++;
        }
        TenantDirectory.Quota.CONCURRENT_TASKS.check(limit,required);
    }

    static boolean reservesTenantSlot(Control state) {
        return state != null && ("RUNNING".equals(state.desired) || state.operations.stream().anyMatch(op ->
                "PENDING".equals(op.status) && TenantTaskSlots.starts(op.action)));
    }

    private void requireTenantEndpoints(String id,TenantDirectory.ConnectionAccess access,
                                        ConnectionRegistry connections) throws Exception {
        var saved = document(require(id).config);
        var template = ConnectionTaskBindings.referenceTemplate(saved);
        requireTenantBindings(template.path(ConnectionTaskBindings.METADATA),access,connections,false);
        var resolved = ConnectionTaskBindings.materializeReferences(template,null,connections);
        ConnectionTaskBindings.requireSameEndpoints(saved,resolved);
    }

    private boolean tuningAvailable(Entry e,Control c) {
        return (config.cluster == null || ratisManagedAccess()) && "STOPPED".equals(c.desired)
                && c.archivedAt == null && (e.worker == null || !e.worker.alive());
    }

    private static Map<String,Number> taskTuning(PipelineConfig pipeline) {
        return Map.of("chunkSize",pipeline.chunkSize,"pollIntervalMillis",pipeline.pollIntervalMillis,
                "journalMaxBytes",pipeline.journal.maxBytes);
    }

    private void requireTenantTaskAdmin(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                        String id,ConnectionRegistry connections) throws Exception {
        if (!localTenantOperations()) throw new Conflict("TENANT_LOCAL_REQUIRED");
        requireOwnerAdmin(actor,session,id,connections);
    }

    private void requireOwnerAdmin(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                   String id,ConnectionRegistry connections) throws Exception {
        ensureOpen();
        var access = ownerTaskAccess(actor,session,id,true);
        if (!access.roles().contains(TenantDirectory.Role.TENANT_ADMIN.name())) throw new SecurityException("FORBIDDEN");
        requireTenantEndpoints(id,access,connections);
    }

    private static JsonNode tenantDocument(JsonNode input,JsonNode pins,ConnectionRegistry connections) throws IOException {
        if (input == null || !input.isObject() || input.toString().contains("${") || input.path("journal").has("path"))
            throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
        if (input.path("source").hasNonNull("brokerCa"))
            throw new IllegalArgumentException("CONNECTION_TASK_INLINE_ENDPOINT");
        for (var target : input.path("targets"))
            if (target.path("messaging").hasNonNull("tlsTrustCertsFilePath"))
                throw new IllegalArgumentException("CONNECTION_TASK_INLINE_ENDPOINT");
        return ConnectionTaskBindings.materializeReferences(input,pins,connections);
    }

    private JsonNode editableDocument(String id,JsonNode input,String revision,ConnectionRegistry connections) throws Exception {
        if (revision == null) throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
        var draft = input.path("config");
        var saved = document(require(id).config);
        if (!draft.path(ConnectionTaskBindings.METADATA).equals(saved.path(ConnectionTaskBindings.METADATA)))
            throw new SecurityException("FORBIDDEN");
        var resolved = tenantDocument(draft,null,connections);
        ConnectionTaskBindings.requireSameEndpoints(saved,resolved);
        return documents.redact(resolved,id,revision);
    }

    private void requireTenantBindingEditor(AccessControl.Principal actor,TenantDirectory.SessionScope session,String id) {
        var access = ownerTaskAccess(actor,session,id,true);
        if (!access.administrator() || tenantTaskBindings(require(id).config.pipeline,
                new TenantOwnership(accounts().tenantOwners),session.tenant()) == null) throw new SecurityException("FORBIDDEN");
    }

    synchronized Map<String,Object> tenantBindingEditor(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                                        String id) throws Exception {
        requireTenantBindingEditor(actor,session,id);
        return Map.of("revision",registry.tasks.get(id).revision,"config",
                ConnectionTaskBindings.referenceTemplate(document(require(id).config)));
    }

    synchronized Map<String,Object> tenantRebind(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            String id,JsonNode body,boolean preview,String request,ConnectionRegistry connections) throws Exception {
        if (!localTenantOperations()) throw new Conflict("TENANT_LOCAL_REQUIRED");
        return rebindAtOwner(actor,session,id,body,preview,request,connections,null);
    }

    private Map<String,Object> rebindAtOwner(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            String id,JsonNode body,boolean preview,String request,ConnectionRegistry connections,TaskRequest routed) throws Exception {
        requireTenantBindingEditor(actor,session,id);
        String revision=body.path("expectedRevision").textValue();
        var patch=body.path("bindings");
        if (body.size()!=2 || revision==null || !patch.isObject() || patch.isEmpty())
            throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
        if (!revision.equals(registry.tasks.get(id).revision)) throw new Conflict("REVISION_CHANGED");
        var access=ownerTaskAccess(actor,session,id,true);
        requireTenantBindings(patch,access,connections,true);
        var resolved=ConnectionTaskBindings.rebind(document(require(id).config),patch,connections);
        var template=ConnectionTaskBindings.referenceTemplate(resolved);
        requireTenantBindings(template.path(ConnectionTaskBindings.METADATA),access,connections,false);
        ConnectionTaskBindings.requireSameEndpoints(resolved,tenantDocument(template,null,connections));
        if (preview) return comparison(require(id),candidate(id,resolved,revision));
        if ("ARCHIVED".equals(registry.tasks.get(id).desired)) throw new Conflict("CONFIG_STOP_REQUIRED");
        if (routed==null) updateConfiguration(id,resolved,revision,request,actor);
        else commitConfiguration(id,candidate(id,resolved,revision),revision,request,ownerReceiptSignature(routed),actor,"EDIT_CONFIG");
        return Map.of("taskId",id,"revision",registry.tasks.get(id).revision);
    }

    // Only the new target may introduce another pin. Existing pins are revised separately.
    Map<String,Object> tenantTopology(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            String id,JsonNode body,String action,String request,ConnectionRegistry connections) throws Exception {
        if (!localTenantOperations()) throw new Conflict("TENANT_LOCAL_REQUIRED");
        return topologyAtOwner(actor,session,id,body,action,request,connections,0,false);
    }

    Map<String,Object> sharedTenantTopology(AccessControl.Principal actor,TaskRequest request,
            ConnectionRegistry connections,long deadline) throws Exception {
        request.validate();
        requireSharedTaskAdmin(actor,request.taskId);
        boolean preview=request.kind==TaskRequest.Kind.CONFIG_PREVIEW;
        if (!preview && request.kind!=TaskRequest.Kind.TARGET_ADDITION) throw new SecurityException("FORBIDDEN");
        var body=Model.JSON.createObjectNode().put("expectedRevision",request.revision);
        body.set("config",request.document);
        if (!preview) body.put("approval",request.reference).put("confirmOffline",true);
        return topologyAtOwner(actor,actor.tenantScope,request.taskId,body,preview?"validate":"target-addition",
                request.requestId,connections,deadline,true);
    }

    private Map<String,Object> topologyAtOwner(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            String id,JsonNode body,String action,String request,ConnectionRegistry connections,long deadline,boolean clustered) throws Exception {
        String revision=body.path("expectedRevision").textValue();
        var draft=body.path("config");
        JsonNode resolved;
        synchronized(this) {
            requireOwnerAdmin(actor,session,id,connections);
            if (revision==null || !draft.isObject() || body.size()!=("target-addition".equals(action)?4:2))
                throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
            if (!revision.equals(registry.tasks.get(id).revision)) throw new Conflict("REVISION_CHANGED");
            if ("ARCHIVED".equals(registry.tasks.get(id).desired)) throw new Conflict("CONFIG_STOP_REQUIRED");
            if ("route-cutover".equals(action)) {
                var change=TaskRequest.of(TaskRequest.Kind.ROUTE_CUTOVER,id);
                change.document=editableDocument(id,body,revision,connections);
                change.requestId=request;
                change.revision=revision;
                stageAuthorizedRouteCutover(change,actor,session);
                return Map.of("taskId",id,"revision",revision);
            }
            var pins=draft.path(ConnectionTaskBindings.METADATA);
            var previous=require(id).config.pipeline.connectionBindings;
            if (pins.equals(previous) && "validate".equals(action))
                resolved=editableDocument(id,body,revision,connections);
            else {
                var targets=draft.path("targets");
                if (!targets.isArray() || targets.size()!=require(id).config.pipeline.targets.size()+1
                        || !pins.path("targets").isObject()) throw new Conflict("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
                var added=targets.get(targets.size()-1).path("id").textValue();
                var existing=pins.deepCopy();
                if (added==null || ((com.fasterxml.jackson.databind.node.ObjectNode)existing.path("targets")).remove(added)==null
                        || !existing.equals(previous)) throw new SecurityException("FORBIDDEN");
                requireTenantBinding(pins.path("targets").path(added),ownerTaskAccess(actor,session,id,true),connections,true);
                resolved=tenantDocument(draft,null,connections);
                if ("target-addition".equals(action)) {
                    if (!body.path("confirmOffline").isBoolean() || !body.path("confirmOffline").booleanValue())
                        throw new Conflict("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED");
                    stageAuthorizedTargetAddition(id,resolved,revision,body.path("approval").textValue(),request,actor,clustered,session,draft);
                    return Map.of("taskId",id,"revision",revision);
                }
            }
        }
        var result=previewConfiguration(id,resolved,revision,actor,deadline,session);
        synchronized(this) { requireOwnerAdmin(actor,session,id,connections); }
        return result;
    }

    synchronized void requireSharedTaskAdmin(AccessControl.Principal actor,String id) {
        var scope=actor.tenantScope;
        if (!ratisManagedAccess() || scope==null) throw new SecurityException("FORBIDDEN");
        var state=accounts();
        var member=resourceMembership(state,actor,scope.login(),scope.tenant(),scope.revision());
        if (!member.administers() || !member.tasks(new TenantOwnership(state.tenantOwners)).canControl(actor,id,false))
            throw new SecurityException("FORBIDDEN");
    }

    synchronized Map<String,Object> sharedTenantConfiguration(AccessControl.Principal actor,TaskRequest request,
                                                            ConnectionRegistry connections) throws Exception {
        String id=request.taskId;
        requireSharedTaskAdmin(actor,id);
        request.validate();
        if (request.tuning() || (request.kind!=TaskRequest.Kind.CONFIG_PREVIEW && request.kind!=TaskRequest.Kind.CONFIG_UPDATE))
            throw new SecurityException("FORBIDDEN");
        if (request.document.size()==1 && request.document.has("bindings")) {
            var input=Model.JSON.createObjectNode().put("expectedRevision",request.revision);
            input.set("bindings",request.document.get("bindings"));
            return rebindAtOwner(actor,actor.tenantScope,id,input,request.kind==TaskRequest.Kind.CONFIG_PREVIEW,
                    request.requestId,connections,request);
        }
        requireOwnerAdmin(actor,actor.tenantScope,id,connections);
        var state=registry.tasks.get(id);
        if (!state.revision.equals(request.revision)) throw new Conflict("REVISION_CHANGED");
        var input=Model.JSON.createObjectNode().set("config",request.document);
        var redacted=editableDocument(id,input,request.revision,connections);
        var proposed=candidate(id,redacted,request.revision);
        if (request.kind==TaskRequest.Kind.CONFIG_PREVIEW) return comparison(require(id),proposed);
        if ("ARCHIVED".equals(state.desired)) throw new Conflict("CONFIG_STOP_REQUIRED");
        // Receipts bind the submitted references, never the owner's resolved credentials.
        requestId(request.requestId);
        String signature=ownerReceiptSignature(request);
        if (replay(request.requestId,signature,actor)==null)
            commitConfiguration(id,proposed,request.revision,request.requestId,signature,actor,"EDIT_CONFIG");
        return Map.of("taskId",id,"revision",registry.tasks.get(id).revision);
    }

    synchronized Map<String,Object> editTenantConfiguration(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            String id,JsonNode input,boolean preview,String request,ConnectionRegistry connections) throws Exception {
        requireTenantTaskAdmin(actor,session,id,connections);
        var current = registry.tasks.get(id);
        String revision = input.path("expectedRevision").textValue();
        if (revision == null || input.size()!=2) throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
        if (input.has("reference")) {
            String reference = input.path("reference").textValue();
            var prior = resolveReference(id,current,reference);
            var previous = parseTask(prior.yaml);
            var config = document(previous);
            var saved = document(require(id).config);
            if (!config.path(ConnectionTaskBindings.METADATA).equals(saved.path(ConnectionTaskBindings.METADATA)))
                throw new Conflict("CONNECTION_REVISION_CHANGED");
            ConnectionTaskBindings.requireSameEndpoints(saved,config);
            if (preview) return previewRestoreConfiguration(id,reference,revision);
            if ("ARCHIVED".equals(current.desired)) throw new Conflict("CONFIG_STOP_REQUIRED");
            restoreConfiguration(id,reference,revision,request,actor);
            return Map.of("taskId",id,"revision",registry.tasks.get(id).revision);
        }
        var redacted = editableDocument(id,input,revision,connections);
        if (preview) return comparison(require(id),candidate(id,redacted,revision));
        if ("ARCHIVED".equals(current.desired)) throw new Conflict("CONFIG_STOP_REQUIRED");
        updateConfiguration(id,redacted,revision,request,actor);
        return Map.of("taskId",id,"revision",registry.tasks.get(id).revision);
    }

    synchronized Map<String,Object> tenantConfiguration(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                                       String id,String cursor,ConnectionRegistry connections) throws Exception {
        requireOwnerAdmin(actor,session,id,connections);
        var result = configurationHistory(id,cursor);
        if (cursor == null) {
            result.put("revision",registry.tasks.get(id).revision);
            var config = Model.JSON.valueToTree(configuration(id).get("config"));
            result.put("config",ConnectionTaskBindings.referenceTemplate(config));
            result.put("yaml",ConfigurationDocuments.referenceYaml(config,connections));
        }
        return result;
    }

    Map<String,Object> tenantRecovery(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                     TaskRequest request,ConnectionRegistry connections) throws Exception {
        return tenantRecovery(actor,session,request,connections,false);
    }

    Map<String,Object> tenantRecovery(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                     TaskRequest request,ConnectionRegistry connections,boolean quick) throws Exception {
        String id = request.taskId;
        synchronized (this) {
            if (request.ddlApproval() && !localTenantOperations()) {
                if (!request.tenantCommand()) throw new Conflict("RATIS_COMMAND_NOT_SUPPORTED");
                requireSharedTaskAdmin(actor,id);
            }
            requireOwnerAdmin(actor,session,id,connections);
            request.validate();
            if (request.ddlApproval()) {
                if (require(id).replayBusy()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
                command(id,request.action,request.revision,request.requestId,request.errorCount,null,actor,
                        null,null,null,null,null,null,null,request.captureDigest(),null,session);
                return Map.of("taskId",id,"action",request.action,"revision",registry.tasks.get(id).revision);
            }
        }
        Map<String,Object> result = switch (request.kind) {
            case STRUCTURE -> databaseStructure(request,actor,session,connections);
            case CAPTURE_RECOVERY -> captureRecovery(id,actor,session,connections,quick);
            case CAPTURE_EXCLUSIONS -> captureExclusions(id,request.cursor,request.limit,actor,session,connections);
            case SOURCE_DDL_REVIEW -> quick ? pollDdlReview(request,actor,session,connections)
                    : reviewNativeDdl(request,actor,session,connections);
            default -> throw new SecurityException("FORBIDDEN");
        };
        synchronized (this) { requireOwnerAdmin(actor,session,id,connections); }
        return result;
    }

    synchronized Map<String,Object> tenantTaskTuning(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                                     TaskRequest request,ConnectionRegistry connections) throws Exception {
        var id = request.taskId;
        var access = ownerTaskAccess(actor,session,id,true);
        request.validate();
        if (!request.tuning()) throw new SecurityException("FORBIDDEN");
        if (!tuningAvailable(require(id),registry.tasks.get(id))) throw new Conflict("CONFIG_STOP_REQUIRED");
        requireTenantEndpoints(id,access,connections);
        tuneConfiguration(request,actor);
        var state = registry.tasks.get(id);
        return Map.of("taskId",id,"revision",state.revision,"desired",state.desired);
    }

    private static final Set<String> TENANT_REVIEWS=Set.of("VALIDATE","VALIDATE_RETRY","VALIDATE_CANCEL",
            "REPAIR_PLAN","REPAIR_EXECUTE","REPAIR_CANCEL","FAILURE_REVIEW","CONFIRM_COMMIT",
            "SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","COMPENSATION_PLAN","COMPENSATION_EXECUTE",
            "GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","GAP_VERIFY_CANCEL","RECOVERY_CANCEL","CAPTURE_RETAIN","CAPTURE_EXCLUDE");

    static boolean tenantReviewAction(String action) { return action!=null && TENANT_REVIEWS.contains(action); }

    Map<String,Object> tenantValidation(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            TaskRequest request,ConnectionRegistry connections) throws Exception {
        String id=request.taskId;
        synchronized(this) {
            requireOwnerAdmin(actor,session,id,connections);
            request.validate();
            switch(request.kind) {
                case VALIDATION_REPORT: return validationReport(id,request.reportId,actor);
                case VALIDATION_DIFFERENCES: return readValidationDifferences(id,request.reportId,request.target,
                        request.tableId,request.after,request.limit,request.identityHash,actor,null);
                case REPAIR_PLAN: return readRepairPlan(id,request.reportId,request.planId,actor);
                case VALIDATION_REPORTS: break;
                default: throw new SecurityException("FORBIDDEN");
            }
        }
        var page=validationReports(id,request.cursor,request.limit,actor);
        synchronized(this) { requireOwnerAdmin(actor,session,id,connections); }
        return page;
    }

    synchronized Map<String,Object> tenantTaskAction(AccessControl.Principal actor, TenantDirectory.SessionScope session,
                                                     TaskRequest request, ConnectionRegistry connections) throws Exception {
        String id = request.taskId;
        boolean archival = request.tenantArchival();
        if (!localTenantOperations() && !request.routineControl() && !archival && !request.tenantValidationCommand()) throw new SecurityException("FORBIDDEN");
        var access = ownerTaskAccess(actor,session,id,true);
        if (archival) {
            if (!access.administrator()) throw new SecurityException("FORBIDDEN");
        } else if (tenantReviewAction(request.action)) {
            requireOwnerAdmin(actor,session,id,connections);
        } else if (!request.routineControl()) throw new SecurityException("FORBIDDEN");
        if ("RESUME_TARGET".equals(request.action) && !access.administrator())
            throw new SecurityException("FORBIDDEN");
        request.validate();
        var current = registry.tasks.get(id);
        var signature = ownerReceiptSignature(request);
        if (replay(request.requestId,signature,actor) != null)
            return Map.of("taskId",id,"action",request.action,"revision",current.revision,"desired",current.desired);
        if (!current.revision.equals(request.revision)) throw new Conflict("REVISION_CHANGED");
        if (require(id).ratisHandoff) throw new Conflict("TASK_BUSY");
        // PAUSE and STOP quiesce the existing worker even if a connection changed or was archived.
        // Starting work still requires the pinned revisions. Never rebind on a control request.
        if (!archival && !"STOP".equals(request.action) && !"PAUSE".equals(request.action))
            requireTenantEndpoints(id,access,connections);
        if (localTenantOperations() && TenantTaskSlots.starts(request.action))
            requireTenantTaskCapacity(session.tenant(),id);
        if (archival) applyArchival(id,request.action,request.requestId,signature,actor,require(id),current);
        else if (request.recoveryCancel()) cancelAuthorizedRecovery(request,actor);
        else if (tenantReviewAction(request.action) || "RESUME_TARGET".equals(request.action))
            command(id,request.action,request.revision,request.requestId,request.errorCount,request.subscriptionId,actor,
                    request.validation,request.repair,request.commit,request.skip,request.gap,request.compensation,
                    request.correction,request.captureDigest(),request.captureExclusion,session);
        else command(id,request.action,request.revision,request.requestId,request.errorCount,null,actor);
        var state = registry.tasks.get(id);
        return Map.of("taskId",id,"action",request.action,"revision",state.revision,"desired",state.desired);
    }

    synchronized Map<String,Object> tenantTaskCleanup(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                                      TaskRequest request) throws IOException {
        ensureOpen();
        tenantTaskAccess(actor,session,request.taskId,true);
        if (request.kind != TaskRequest.Kind.DIAGNOSTICS_CLEANUP
                || !requireLocalMembership(accounts(),actor,session.login(),session.tenant(),session.revision())
                .administers()) throw new SecurityException("FORBIDDEN");
        request.validate();
        return pruneTaskDiagnostics(request);
    }

    Map<String,Object> tenantTaskTelemetry(AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                           TaskRequest request,ConnectionRegistry connections) throws Exception {
        var access = tenantTaskAccess(actor,session,request.taskId,false);
        boolean admin = access.roles().contains(TenantDirectory.Role.TENANT_ADMIN.name());
        request.validate();
        var page = switch (request.kind) {
            case TASK_METRICS -> taskWorkspaceHistory(request,actor);
            case DIAGNOSTICS -> {
                if (!request.decodeProgress) yield workerDiagnostics(request,actor,admin);
                if (!admin) throw new SecurityException("FORBIDDEN");
                yield decodeProgress(request.taskId,actor,access,connections);
            }
            default -> throw new SecurityException("FORBIDDEN");
        };
        if (admin && request.kind == TaskRequest.Kind.DIAGNOSTICS && !request.decodeProgress && request.cursor.isEmpty()) {
            synchronized (this) {
                var entry = require(request.taskId);
                page.put("taskId", request.taskId);
                page.put("sourceProduct", entry.config.sourceType());
                page.put("workerState", entry.workerState);
                if (entry.statusAvailable) page.put("status",tenantTaskStatus(entry,true));
            }
        }
        tenantTaskAccess(actor,session,request.taskId,false);
        return page;
    }

    synchronized AccessControl.Principal tenantActor(AccessControl.Principal actor,String tenant,TenantDirectory.Login login) {
        var state = accounts();
        AccountDirectory.current(state,actor);
        return tenantActor(state,actor,tenant,login);
    }

    private AccessControl.Principal tenantActor(AccountDirectory.State state,AccessControl.Principal actor,
                                                 String tenant,TenantDirectory.Login login) {
        if (state.formatVersion != AccountDirectory.TENANT_FORMAT) return actor.tenantMember();
        var member = TenantDirectory.membership(state,actor.id,login,tenant);
        if (member == null) throw new SecurityException("FORBIDDEN");
        return taskCreatorGrants(state,new AccessControl.Principal(actor.id,PlatformConfig.Role.MEMBER,null,
                actor.authorizationRevision,actor.nodeIds,member.grants(),actor.displayName,actor.browserSecurityRevision,
                actor.auditDisplayName,true,new TenantDirectory.SessionScope(tenant,login,
                        AccountDirectory.tenantRevision(state,tenant,actor.id,login))));
    }

    synchronized Map<String,Object> tenantSession(AccessControl.Principal actor, TenantDirectory.Login login,
                                                   String id, String revision) {
        var state = accounts();
        AccountDirectory.current(state,actor);
        var member = TenantDirectory.membership(state,actor.id,login,id);
        if (member == null) throw new SecurityException("FORBIDDEN");
        String current = AccountDirectory.tenantRevision(state,id,actor.id,login);
        if (revision != null && !revision.equals(current)) throw new Conflict("AUTHORIZATION_CHANGED");
        return Map.of("revision",current,"tenant",member);
    }

    synchronized Map<String,Object> tenantDirectory(AccessControl.Principal actor, TenantDirectory.Login login,
                                                     boolean platform) {
        var state = accounts();
        AccountDirectory.current(state, actor);
        if (platform && !actor.administers()) throw new SecurityException("FORBIDDEN");
        return Map.of("revision",state.revision,"tenants",platform ? Map.copyOf(state.tenants)
                : TenantDirectory.choices(state,actor.id,login));
    }

    synchronized Map<String,Object> accountView(AccessControl.Principal actor){
        AccountDirectory.State state=accounts();
        AccountDirectory.current(state,actor);
        if (actor == null || !actor.managesAccountMemberships()) throw new SecurityException("FORBIDDEN");
        Map<String,Object> view=AccountDirectory.viewFor(state, actor);
        if (!actor.administers()) return view;
        view.put("authority",sharedAccess==null&&ratisAccess==null?"LOCAL":"SHARED");
        if (config.cluster != null && config.cluster.ratis != null && !config.ratisManagedAccess())
            view.put("ratisLocalAccess", true);
        return accountProfile(view);
    }
    private Map<String,Object> accountProfile(Map<String,Object> view){
        if (Boolean.TRUE.equals(view.get("membershipsOnly"))) return view;
        if (localTenantOperations() && registry.accounts != null && !registry.accounts.tenants.isEmpty()) {
            // A suspended policy fences new requests before the last worker has actually stopped.
            var draining = new TreeSet<String>();
            registry.accounts.tenants.forEach((id,policy) -> {
                if (policy.status() == TenantDirectory.Status.SUSPENDED && tenantInFlight.busy(id)) draining.add(id);
            });
            for (var assignment : registry.accounts.tenantOwners) {
                if (assignment.resource().kind() != TenantOwnership.Kind.TASK
                        || registry.accounts.tenants.get(assignment.tenant()).status() != TenantDirectory.Status.SUSPENDED) continue;
                String id = assignment.resource().id();
                var control = registry.tasks.get(id);
                if (control != null && !Set.of("ARCHIVED","DELETED").contains(control.desired)
                        && drainingTask(entries.get(id),control)) draining.add(assignment.tenant());
            }
            view.put("drainingTenants",draining);
        }
        if ("SHARED".equals(view.get("authority")) && view.get("tenantsWithTasks") instanceof Collection<?> ids && !ids.isEmpty()) {
            var state = accounts();
            var draining = new TreeSet<String>();
            for (var item : ids) {
                String id = (String)item;
                var tenant = state.tenants.get(id);
                if (tenant != null && tenant.status() == TenantDirectory.Status.SUSPENDED
                        && !(ratisAccess != null ? ratisAccess.drained(state,id) : sharedAccess.drained(state,id)))
                    draining.add(id);
            }
            view.put("drainingTenants",draining);
        }
        if (ratisAccess != null) view.put("passwordManagement",true);
        var oidcBlockers = new ArrayList<String>();
        if (ratisAccess == null && localOidc == null) oidcBlockers.add("RATIS_MANAGED_ACCOUNTS");
        if (localOidc != null && !"MANAGED".equals(view.get("mode")))
            oidcBlockers.add("LOCAL_MANAGED_ACCOUNTS");
        if (!config.sessions.enabled) oidcBlockers.add("BROWSER_SESSIONS");
        if (!OidcBrowserLogin.validBrowserOrigin(oidcSessions(), localOidc != null)) oidcBlockers.add("HTTPS_PUBLIC_ORIGIN");
        view.put("oidcConfiguration",oidcBlockers.isEmpty());
        view.put("oidcConfigurationBlockers",oidcBlockers);
        if (config.oidc != null) view.put("oidcDeploymentEnabled",true);
        String issuer = externalIdentityIssuer();
        if (issuer != null) view.put("externalIdentityIssuer",issuer);
        var provider = oidcProvider();
        if ("MANAGED".equals(view.get("mode")) && organizationRecoveryEnabled(provider))
            view.put("organizationLoginRecoveryAvailable", true);
        return view;
    }

    RatisManagedAccess.Provider ratisProvider() {
        return ratisAccess == null ? null : ratisAccess.provider();
    }

    Map<String,Object> configureRatisProvider(com.fasterxml.jackson.databind.JsonNode body,String request,
                                              AccessControl.Principal actor) throws Exception {
        if (ratisAccess == null) throw new Conflict("RATIS_MANAGED_ACCESS_REQUIRED");
        return withOidcRoutes(ratisAccess.configureProvider(body,request,actor,config.sessions));
    }

    Map<String,Object> ratisProviderView() {
        return withOidcRoutes(RatisManagedAccess.providerView(ratisProvider()));
    }

    private Map<String,Object> withOidcRoutes(Map<String,Object> view) {
        var address = config.sessions.publicAddress();
        if (address != null) {
            view.put("callbackUrl",address.publicUrl(OidcBrowserLogin.CALLBACK));
            view.put("backChannelLogoutUrl",address.publicUrl(OidcBrowserLogin.BACK_CHANNEL_LOGOUT));
        }
        return view;
    }

    PlatformConfig.Sessions oidcSessions() {
        var configured = config.sessions;
        if (localOidc == null || configured.secureCookie || configured.publicOrigin != null || config.port == 0)
            return configured;
        var loopback = new PlatformConfig.Sessions();
        loopback.enabled = configured.enabled;
        loopback.secureCookie = false;
        loopback.publicOrigin = "http://127.0.0.1:" + config.port;
        return loopback;
    }

    LocalOidcSettings localOidcSettings() {
        return localOidc;
    }

    synchronized RatisManagedAccess.Provider oidcProvider() {
        if (localOidc == null) return ratisProvider();
        try {
            return localOidc.read(registry.localOidcProfile);
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    synchronized Map<String,Object> oidcProviderView(AccessControl.Principal actor) {
        AccountDirectory.current(accounts(), actor);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        return configuredOidcView();
    }

    private Map<String,Object> configuredOidcView() {
        var view = RatisManagedAccess.providerView(oidcProvider());
        view.put("supportsBackChannelLogout", localOidc == null);
        var address = oidcSessions().publicAddress();
        if (address != null) {
            view.put("callbackUrl", address.publicUrl(OidcBrowserLogin.CALLBACK));
            if (localOidc == null) view.put("backChannelLogoutUrl", address.publicUrl(OidcBrowserLogin.BACK_CHANNEL_LOGOUT));
        }
        return view;
    }

    synchronized Map<String,Object> configureLocalOidc(com.fasterxml.jackson.databind.JsonNode body, String request,
                                                      AccessControl.Principal actor) throws Exception {
        if (localOidc == null) throw new Conflict("RATIS_MANAGED_ACCESS_REQUIRED");
        var state = accounts();
        AccountDirectory.current(state, actor);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        if (!state.managed) throw new Conflict("ACCOUNT_MANAGEMENT_NOT_ENABLED");
        var origin = oidcSessions();
        if (!OidcBrowserLogin.validBrowserOrigin(origin, true) || !body.isObject()
                || !body.has("expectedRevision") || !body.path("enabled").isBoolean()
                || !(body.path("expectedRevision").isNull() || body.path("expectedRevision").isTextual())
                || request == null || !request.matches("[A-Za-z0-9_-]{8,128}"))
            throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        var previous = oidcProvider();
        var cipher = localOidc.cipher(true);
        String signature = cipher.signature(actor.id + "\n" + Model.JSON.writeValueAsString(body));
        if (previous != null && request.equals(previous.requestId())) {
            if (!signature.equals(previous.fingerprint())) throw new Conflict("REQUEST_ID_REUSED");
            return oidcProviderView(actor);
        }
        if (!Objects.equals(previous == null ? null : previous.revision(), body.path("expectedRevision").textValue()))
            throw new Conflict("OIDC_PROFILE_REVISION_CHANGED");
        boolean enabled = body.path("enabled").booleanValue();
        var prior = previous == null ? null : previous.settings();
        if (!enabled && body.size() != 2 || enabled && body.path("backChannelLogout").asBoolean())
            throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
        var settings = enabled ? RatisManagedAccess.providerSettings(body, prior, origin, true) : prior;
        var profile = new RatisManagedAccess.Provider(UUID.randomUUID().toString(), enabled, settings, request, signature);

        flushAudit();
        verifyAccessAnchor();
        Registry next = copy();
        next.localOidcProfile = localOidc.seal(profile);
        next.accounts.revision = UUID.randomUUID().toString();
        next.accounts.browserSecurityRevision = null;
        next.accounts.version++;
        var event = AccountDirectory.event(next.accounts, "OIDC_PROFILE", null, actor);
        event.clientRequestHash = AccountDirectory.hash(request);
        next.auditOutbox.add(event);
        persist(next);
        localOidc.resetAttempts();
        flushAudit();
        verifyAccessAnchor();
        return configuredOidcView();
    }

    private String externalIdentityIssuer() {
        if (config.oidc != null) return config.oidc.issuer;
        var provider = oidcProvider();
        return provider != null && provider.enabled() ? provider.settings().issuer : null;
    }

    synchronized Map<String, Object> sessionRevocationView(AccessControl.Principal supplied) {
        var actor = currentPrincipal(supplied);
        if (!actor.revokesBrowserSessions()) throw new SecurityException("FORBIDDEN");
        var state = accounts();
        return Map.of("revision", state.revision, "editable", state.managed);
    }

    synchronized Map<String,Object> mutateAccounts(String action,String id,com.fasterxml.jackson.databind.JsonNode body,String request,AccessControl.Principal actor)throws Exception{
        return applyAccountMutation(action, id, body, request, actor, config.cluster == null);
    }

    synchronized Map<String, Object> mutateAccounts(String action, String id, JsonNode body, String request,
                                                    AccessControl.Principal actor, NodeDirectory nodes) throws Exception {
        var state = accounts();
        boolean newRequest = !state.requests.containsKey(request);
        boolean needsCurrentNodes = AccountDirectory.preservesBrowserSessions(state, action, id, body);
        boolean scopedCredentials = newRequest && (needsCurrentNodes || Set.of("CREATE", AccountDirectory.RECOVER_ORGANIZATION_LOGIN).contains(action)
                || AccountDirectory.changesAccountCredentials(state, action, id, body)) && nodes.browserPermissionRolloutReady();
        if (newRequest && needsCurrentNodes && !scopedCredentials)
            throw new Conflict("ACCOUNT_PERMISSION_ROLLOUT_BLOCKED");
        return applyAccountMutation(action, id, body, request, actor, scopedCredentials);
    }

    synchronized AccessControl.Principal administratorAfterAccountMutation(AccessControl.Principal before, Object revision) {
        var state = accounts();
        if (!before.administers() || !state.revision.equals(revision)) return null;
        var user = state.users.get(before.id);
        if (user == null || !user.enabled || user.deleted || user.role != PlatformConfig.Role.ADMIN) return null;
        var after = AccountDirectory.principal(state, user);
        if (!Objects.equals(before.taskIds, after.taskIds) || !Objects.equals(before.nodeIds, after.nodeIds))
            return null;
        for (var permission : AccountGrants.Permission.values()) {
            if (!before.grants.scope(permission).equals(after.grants.scope(permission))) return null;
        }
        return after;
    }

    private boolean organizationRecoveryEnabled(RatisManagedAccess.Provider provider) {
        return provider != null && provider.enabled() && provider.settings().enrollOnFirstSignIn
                && OidcBrowserLogin.validBrowserOrigin(oidcSessions(), localOidc != null);
    }

    private Map<String, Object> applyAccountMutation(String action, String id, JsonNode body, String request,
                                                     AccessControl.Principal actor, boolean scopedCredentials) throws Exception {
        // A local activation forks the credential revision on just one load-balanced entry.
        if ("ACTIVATE".equals(action) && config.cluster != null && config.cluster.ratis != null)
            throw new Conflict("RATIS_SHARED_ACCOUNT_REQUIRED");
        if (AccountDirectory.RECOVER_ORGANIZATION_LOGIN.equals(action)) {
            if (!currentPrincipal(actor).administers()) throw new SecurityException("FORBIDDEN");
            var provider = oidcProvider();
            if (!organizationRecoveryEnabled(provider))
                throw new Conflict("ACCOUNT_ORGANIZATION_RECOVERY_UNAVAILABLE");
            if (!provider.settings().issuer.equals(body.path("issuer").textValue()))
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED");
        }
        if(("EXTERNAL_BIND".equals(action)||"EXTERNAL_REVOKE".equals(action))&&sharedAccess==null&&ratisAccess==null&&localOidc==null)
            throw new Conflict("SHARED_ACCESS_REQUIRED");
        if ("EXTERNAL_BIND".equals(action)) {
            String issuer = externalIdentityIssuer();
            if (issuer == null || !issuer.equals(body.path("issuer").textValue())) {
                throw new IllegalArgumentException("ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED");
            }
        }
        flushAudit();
        if (ratisAccess != null) return accountProfile(ratisAccess.mutate(action, id, body, request, actor, scopedCredentials));
        if (sharedAccess != null)
            return accountProfile(sharedAccess.mutate(action, id, body, request, actor, scopedCredentials));
        if (body.hasNonNull("nodeIds")) throw new IllegalArgumentException("ACCOUNT_NODE_SCOPE_SHARED_REQUIRED");
        verifyAccessAnchor();
        AccountDirectory.Change change = AccountDirectory.mutate(accounts(), action, id, body, request,
                actor, null, scopedCredentials);
        if (!change.replayed) {
            Registry next = copy();
            next.version = 2;
            next.accounts = change.state;
            if (TenantDirectory.SAVE.equals(action)) transitionTenantTasks(next,id);
            next.auditOutbox.add(change.audit);
            persist(next);
            flushAudit();
            verifyAccessAnchor();
        }
        Map<String,Object> result=AccountDirectory.mutationView(change.state, actor, action);result.put("replayed",change.replayed);result.put("subjectId",change.userId);return accountProfile(result);
    }
    private static boolean drainingTask(Entry entry, Control control) {
        return entry == null || entry.worker != null || entry.permit || entry.replayBusy()
                || "RUNNING".equals(control.desired) || control.operations.stream().anyMatch(op -> "PENDING".equals(op.status));
    }

    // Commit the admission fence and stop intent together. The reconciler drains accepted work.
    private void transitionTenantTasks(Registry next,String tenant) throws Exception {
        var prior = registry.accounts.tenants.get(tenant);
        var status = next.accounts.tenants.get(tenant).status();
        if (prior == null || prior.status() == status) return;
        if (prior.status() == TenantDirectory.Status.SUSPENDED && tenantInFlight.busy(tenant))
            throw new Conflict("TENANT_DRAIN_PENDING");
        var owners = new TenantOwnership(next.accounts.tenantOwners);
        for (var assignment : next.accounts.tenantOwners) {
            if (!assignment.tenant().equals(tenant) || assignment.resource().kind() != TenantOwnership.Kind.TASK) continue;
            String id = assignment.resource().id();
            var control = next.tasks.get(id);
            if (control == null) throw new Conflict("TENANT_TASK_UNAVAILABLE");
            if ("DELETED".equals(control.desired) || "ARCHIVED".equals(control.desired)) continue;
            if (status == TenantDirectory.Status.SUSPENDED) {
                if ("RUNNING".equals(control.desired)) control.desired = "STOPPED";
                continue;
            }
            var entry = entries.get(id);
            if (entry == null || entry.projectionPending || !entry.config.fingerprint().equals(control.fingerprint))
                throw new Conflict("TENANT_TASK_UNAVAILABLE");
            if (drainingTask(entry,control)) throw new Conflict("TENANT_DRAIN_PENDING");
            if (status == TenantDirectory.Status.ACTIVE) {
                var bindings = entry.config.pipeline.connectionBindings;
                if (bindings != null && bindings.findValuesAsText("id").stream()
                        .anyMatch(ref -> !owners.owns(tenant,TenantOwnership.Kind.CONNECTION,ref)))
                    throw new Conflict("TENANT_TASK_UNAVAILABLE");
                if (entry.stoppedTenantVersion != prior.version())
                    throw new Conflict("TENANT_CHECKPOINT_UNVERIFIED");
            }
        }
    }

    private TenantDirectory.Tenant inactiveOwner(String id) {
        if (registry.accounts == null) return null;
        for (var assignment : registry.accounts.tenantOwners) {
            if (assignment.resource().kind() == TenantOwnership.Kind.TASK && assignment.resource().id().equals(id)) {
                var tenant = registry.accounts.tenants.get(assignment.tenant());
                return tenant.status() == TenantDirectory.Status.ACTIVE ? null : tenant;
            }
        }
        return null;
    }

    private void acknowledgeTenantStop(String id, Entry entry, String tenant, TenantDirectory.Tenant policy,
                                       AccountDirectory.State directory, Map<String,Object> status,
                                       ControlStore.Lease generation, String stopRevision) throws Exception {
        if (entry.stoppedTenantVersion != policy.version() || Boolean.TRUE.equals(status.get("hasOpenGaps")))
            throw new Conflict("TENANT_CHECKPOINT_UNVERIFIED");
        var owner = new TenantOwnership(directory.tenantOwners);
        var bindings = entry.config.pipeline.connectionBindings;
        if (bindings != null && bindings.findValuesAsText("id").stream()
                .anyMatch(ref -> !owner.owns(tenant,TenantOwnership.Kind.CONNECTION,ref)))
            throw new Conflict("TENANT_TASK_UNAVAILABLE");
        var digest = AuditStore.hash(Model.JSON.writeValueAsString(Arrays.asList(status.get("captured_sequence"),
                status.get("covered_sequence"),status.get("sourcePosition"))));
        TenantDrain.Proof proof;
        synchronized (this) {
            var control = registry.tasks.get(id);
            if (closed || entries.get(id) != entry || control == null || entry.ratisHandoff || entry.projectionPending
                    || !Objects.equals(stopRevision,control.revision) || !ownerWorkerLease.permitsStart(generation)
                    || drainingTask(entry,control) || !entry.config.fingerprint().equals(control.fingerprint))
                throw new Conflict("TENANT_DRAIN_PENDING");
            proof = new TenantDrain.Proof(tenant,policy.version(),id,nodeId(),control.fingerprint,control.revision,digest,generation.epoch,generation.incarnation);
        }
        if (ratisAccess != null) ratisAccess.acknowledgeStop(proof);
        else sharedAccess.acknowledgeStop(proof);
    }

    private static boolean verifiedCheckpoint(Map<String,Object> status) {
        try {
            long captured = Long.parseLong(String.valueOf(status.get("captured_sequence")));
            long covered = Long.parseLong(String.valueOf(status.get("covered_sequence")));
            return covered >= 0 && covered <= captured && (captured == 0 || status.get("sourcePosition") != null);
        } catch (NumberFormatException unavailable) {
            return false;
        }
    }

    public static void recoverAccess(PlatformConfig config,String id)throws Exception{
        if (config.ratisManagedAccess()) throw new Conflict("RATIS_SHARED_ACCOUNT_RECOVERY_REQUIRED");
        try(TaskService service=new TaskService(config,new TaskBackend.Database(),TaskWorker.Jvm::new,false)){service.recoverAccount(id);}
    }
    public static void recoverRatisAccess(PlatformConfig config, String id, String code, String password) throws Exception {
        if (!config.ratisManagedAccess() || config.cluster.ratis.recoveryCodeSha256 == null
                || !Files.isRegularFile(Path.of(config.dataDirectory).resolve("ratis-managed-access"), LinkOption.NOFOLLOW_LINKS)) {
            throw new Conflict("RATIS_SHARED_ACCOUNT_RECOVERY_REQUIRED");
        }
        try (TaskService local = new TaskService(config,new TaskBackend.Database(),TaskWorker.Jvm::new,false);
             RatisNodeDirectory nodes = new RatisNodeDirectory(config.cluster, Path.of(config.dataDirectory));
             RatisTaskCommands commands = new RatisTaskCommands(local, nodes, () -> { throw new ControlStore.Fenced(); },
                     config.cluster, local.ownerDirectoryIdentity())) {
            var authority = new RatisManagedAccess(nodes.controlStore(), commands, config.cluster);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    authority.recover(code,id,password);
                    return;
                } catch (ControlStore.Unavailable unavailable) {
                    if (System.nanoTime() >= deadline) throw unavailable;
                    Thread.sleep(150);
                }
            }
        }
    }

    private synchronized void recoverAccount(String id)throws Exception{
        AccountDirectory.User seed=configuredAccounts.users.get(id);if(seed==null||seed.role!=PlatformConfig.Role.ADMIN)throw new IllegalArgumentException("ACCOUNT_RECOVERY_ADMIN_REQUIRED");
        if(sharedAccess!=null){sharedAccess.recover(id,seed);return;}
        flushAudit();verifyAccessAnchor();AccountDirectory.State current=accounts(),state=Model.JSON.readValue(Model.JSON.writeValueAsBytes(current),AccountDirectory.State.class);state.managed=true;if(state.identity==null)state.identity=UUID.randomUUID().toString();state.version=current.version+1;state.revision=UUID.randomUUID().toString();state.browserSecurityRevision=null;AccountDirectory.User restored=Model.JSON.readValue(Model.JSON.writeValueAsBytes(seed),AccountDirectory.User.class);restored.enabled=true;restored.deleted=false;restored.updatedAt=Instant.now().toString();state.users.put(id,restored);AccountDirectory.validate(state);
        Registry next=copy();next.version=2;next.accounts=state;AuditStore.Event event=AccountDirectory.event(state,"RECOVER",id,null);event.actorId="offline-recovery";next.auditOutbox.add(event);persist(next);flushAudit();verifyAccessAnchor();
    }
    String nodeId(){return config.cluster==null?null:config.cluster.nodeId;}
    synchronized void bindWorkspaceMetricsNodeId(String nodeId) {
        if (workspaceMetricsNodeId == null) workspaceMetricsNodeId = nodeId;
        recordManagementStart();
    }
    synchronized String workspaceMetricsNodeId() { return workspaceMetricsNodeId; }
    synchronized void bindTaskWorkspaceMetrics(TaskWorkspaceMetrics.Authority authority) {
        ensureOpen();
        if (workspaceMetrics == null) workspaceMetrics = new WorkspaceMetrics(workspaceMetricsDirectory);
        taskWorkspaceMetrics = new TaskWorkspaceMetrics(workspaceMetrics, authority, Clock.systemUTC());
    }
    synchronized WorkspaceMetrics workspaceMetrics() {
        ensureOpen();
        return workspaceMetrics;
    }
    synchronized HistoricalMetrics.Subject workspaceMetricsSubject(String taskId, String subscriptionId) {
        ensureOpen();
        Entry entry = require(taskId);
        if (subscriptionId != null && entry.config.pipeline.targets.stream().noneMatch(target -> target.id.equals(subscriptionId))) {
            throw new NoSuchElementException("SUBSCRIPTION_NOT_FOUND");
        }
        HistoricalMetrics.Subject flow = entry.workspaceMetricsSubject;
        if (!entry.statusAvailable || flow == null || retiredOwners.contains(taskId)) return null;
        return subscriptionId == null ? flow : HistoricalMetrics.Subject.subscription(taskId, subscriptionId, flow.generation());
    }
    private HistoricalMetrics.Subject workspaceMetricsSubject(TaskRequest request, WorkspaceMetrics.Metric metric) {
        if (!metric.workerProcess()) return workspaceMetricsSubject(request.taskId, request.subscriptionId);
        require(request.taskId);
        if (retiredOwners.contains(request.taskId)) return null;
        return WorkspaceMetrics.workerSubject(request.taskId);
    }
    Map<String, Object> taskWorkspaceHistory(TaskRequest request, AccessControl.Principal supplied) {
        request.validate();
        if (request.kind != TaskRequest.Kind.TASK_METRICS) throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        HistoricalMetrics.Subject subject;
        WorkspaceMetrics metrics;
        String revision, executor;
        var metric = WorkspaceMetrics.Metric.named(request.subscriptionId == null ? HistoricalMetrics.Scope.DATA_FLOW
                : HistoricalMetrics.Scope.SUBSCRIPTION, request.workspaceMetric);
        synchronized (this) {
            var actor = currentPrincipal(supplied);
            executor = workspaceMetricsNodeId();
            if (!actor.task(request.taskId) || executor == null || !actor.node(executor))
                throw new NoSuchElementException("TASK_NOT_FOUND");
            subject = workspaceMetricsSubject(request, metric);
            metrics = workspaceMetrics();
            if (subject == null || metrics == null) throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
            revision = registry.tasks.get(request.taskId).revision;
        }
        Map<String, Object> history;
        var scoped = taskWorkspaceMetrics;
        boolean delivery = metric == WorkspaceMetrics.Metric.DELIVERY_MILLIS;
        var proof = scoped == null || delivery ? null : workspaceHistoryProof(scoped, request.taskId);
        var series = proof == null ? subject : WorkspaceMetrics.assignedSubject(subject, proof.assignment().id());
        try {
            if (request.workspacePriorAssignment == null) {
                history = new LinkedHashMap<>(metrics.history(series, metric, request.limit));
            } else {
                if (proof == null || request.workspaceOwnerRevision == null || proof.assignment().id().equals(request.workspacePriorAssignment))
                    throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
                history = new LinkedHashMap<>(Map.of("priorPartition", WorkspaceMetrics.assignmentPartition(subject, request.workspacePriorAssignment)));
            }
        } catch (IOException | SQLException unavailable) {
            throw new Conflict("WORKSPACE_METRICS_UNAVAILABLE");
        }
        if (scoped != null && !delivery && !Objects.equals(proof, workspaceHistoryProof(scoped, request.taskId))) {
            throw new Conflict("REVISION_CHANGED");
        }
        synchronized (this) {
            currentPrincipal(supplied);
            require(request.taskId);
            if (!revision.equals(registry.tasks.get(request.taskId).revision)
                    || !subject.equals(workspaceMetricsSubject(request, metric))) {
                throw new Conflict("REVISION_CHANGED");
            }
        }
        history.put("nodeId", executor);
        if (request.workspaceOwnerRevision != null || scoped != null) {
            history.put("coverage", "OWNER_LOCAL");
            history.put("partial", true);
            history.put("taskRevision", revision);
            history.put("seriesProvenance", delivery ? "LOCAL_DELIVERY" : proof == null ? "LEGACY_UNBOUND" : "OWNER_ASSIGNMENT");
        }
        return history;
    }

    Map<String, Object> priorTaskWorkspaceHistory(TaskRequest request, AccessControl.Principal supplied) {
        request.validate();
        if (request.kind != TaskRequest.Kind.TASK_METRICS_FRAGMENT) throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        var actor = currentPrincipal(supplied);
        String executor = workspaceMetricsNodeId();
        if (executor == null || !actor.task(request.taskId) || !actor.node(executor)
                || !request.workspaceNodeCollector.validFor(executor)) throw new NoSuchElementException("TASK_NOT_FOUND");
        var metrics = workspaceMetrics();
        if (metrics == null) throw new Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        var logical = request.subscriptionId == null ? HistoricalMetrics.Subject.dataFlow(request.taskId)
                : HistoricalMetrics.Subject.subscription(request.taskId, request.subscriptionId);
        var series = WorkspaceMetrics.partitionSubject(logical, request.workspacePartition);
        try {
            var metric = WorkspaceMetrics.Metric.named(series.scope(), request.workspaceMetric);
            var history = new LinkedHashMap<>(metrics.history(series, metric, request.limit));
            currentPrincipal(actor);
            history.put("nodeId", executor);
            history.put("coverage", "PRIOR_ASSIGNMENT");
            history.put("assignmentId", request.workspacePriorAssignment.toString());
            history.put("partial", true);
            return history;
        } catch (IOException | SQLException unavailable) {
            throw new Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        }
    }
    private static TaskWorkspaceMetrics.Proof workspaceHistoryProof(TaskWorkspaceMetrics scoped, String taskId) {
        try { return scoped.current(taskId); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new Conflict("WORKSPACE_METRICS_UNAVAILABLE");
        } catch (Exception unavailable) {
            throw new Conflict("WORKSPACE_METRICS_UNAVAILABLE");
        }
    }
    Map<String, Object> nodeWorkspaceHistory(TaskRequest request, AccessControl.Principal supplied) {
        request.validate();
        if (request.kind != TaskRequest.Kind.NODE_METRICS) throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        var actor = currentPrincipal(supplied);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        String executor = workspaceMetricsNodeId();
        if (!request.taskId.equals(executor) || !actor.node(executor))
            throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
        var metrics = workspaceMetrics();
        if (metrics == null) throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
        try {
            var metric = WorkspaceMetrics.Metric.named(HistoricalMetrics.Scope.NODE, request.workspaceMetric);
            var history = metrics.nodeHistory(executor, metric, request.limit);
            currentPrincipal(actor);
            return history;
        } catch (IOException | SQLException unavailable) {
            throw new Conflict("WORKSPACE_METRICS_UNAVAILABLE");
        }
    }
    boolean skipRecoveryEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoverySkip;}
    boolean commitRecoveryEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoveryCommit;}
    boolean failureReviewEnabled(){return config.cluster==null||!config.cluster.sharedTasks||config.cluster.recoveryReview;}
    String nodeRole(){return config.cluster==null?"CONTROLLER_WORKER":config.cluster.roleName();}
    boolean nodeAllowed(AccessControl.Principal actor){return actor==null||actor.node(nodeId());}
    synchronized AccessControl.Principal restoreWorkspaceParticipant(String id,String revision,
            TenantDirectory.SessionScope scope) {
        var state=accounts();
        var user=state.users.get(id);
        if (user==null || !user.enabled || user.deleted || !Objects.equals(state.revision,revision))
            throw new SecurityException("FORBIDDEN");
        var principal=AccountDirectory.principal(state,user);
        if (scope!=null) principal=tenantActor(state,principal,scope.tenant(),scope.login());
        return workspaceActor(principal,scope);
    }

    synchronized AccessControl.Principal currentPrincipal(AccessControl.Principal supplied){
        if(supplied==null||supplied.authorizationRevision==null)throw new SecurityException("FORBIDDEN");
        AccountDirectory.State state=accounts();AccountDirectory.current(state,supplied);AccountDirectory.User user=state.users.get(supplied.id);
        if(user==null||!user.enabled||user.deleted)throw new SecurityException("FORBIDDEN");
        var current = AccountDirectory.principal(state,user);
        // Rebuild grants from the current membership, never from the platform account alone.
        var scope = supplied.tenantScope;
        if (scope != null) {
            var refreshed = tenantActor(state,current,scope.tenant(),scope.login());
            if (!scope.equals(refreshed.tenantScope)) throw new Conflict("AUTHORIZATION_CHANGED");
            return supplied.writeScope == null ? refreshed : workspaceActor(refreshed,supplied.writeScope);
        }
        return taskCreatorGrants(state, supplied.administers() ? current : current.tenantMember());
    }
    synchronized AccessControl.Principal taskCommandPrincipal(String id, String role, String proof, TaskRequest request) {
        var state = accounts();
        var actor = TaskCommandAuthorization.resolve(state, id, role, proof, request);
        if (actor == null) throw new SecurityException("FORBIDDEN");
        return taskCreatorGrants(state, actor);
    }
    private void currentActor(AccessControl.Principal actor){AccountDirectory.current(accounts(),actor);if(!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");}
    private static void requestId(String id) {
        if (id==null || !id.matches("[A-Za-z0-9_-]{8,128}")) throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
    }
    private Receipt replay(String id,String signature,AccessControl.Principal actor) {
        Receipt receipt=registry.requests.get(id);
        if(receipt!=null && !receipt.signature.equals(signature))throw new Conflict("REQUEST_ID_REUSED");
        if(receipt!=null&&receipt.actorId!=null&&(actor==null||!receipt.actorId.equals(actor.id)||!Objects.equals(receipt.actorRole,actor.role.name())))throw new Conflict("REQUEST_IDENTITY_CHANGED");return receipt;
    }
    private void receipt(Registry next,String request,String task,String signature,AccessControl.Principal actor) {
        Receipt value=new Receipt(task,signature);if(actor!=null){value.actorId=actor.id;value.actorRole=actor.role.name();}next.requests.put(request,value);
        Set<String> staged=new HashSet<>();
        if(next.requests.size()>500)for(Control control:next.tasks.values())for(Operation op:control.operations)
            if((TARGET_ADDITION.equals(op.action)||ROUTE_CUTOVER.equals(op.action))&&"PENDING".equals(op.status))staged.add(op.id);
        Iterator<String> requests=next.requests.keySet().iterator();while(next.requests.size()>500&&requests.hasNext()){String id=requests.next();if(!ownerRequests.contains(id)&&!staged.contains(id))requests.remove();}
    }
    private static String actionSignature(String id,String action,String revision,long errorCount,String subscription,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction,String captureDigest,CaptureExclusionRequest captureExclusion)throws Exception{
        // Jackson may restore Set fields as HashSet; receipt inspection must match command admission's sorted sets.
        if(validation!=null){validation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(validation),ValidationRequest.class);validation.validate("VALIDATE_RETRY".equals(action));}
        if(repair!=null){repair=Model.JSON.readValue(Model.JSON.writeValueAsBytes(repair),RepairRequest.class);repair.validate("REPAIR_EXECUTE".equals(action));}
        if(commit!=null)commit.validate();
        if(skip!=null)skip.validate(action);
        if(compensation!=null)compensation.validate(action);
        if(correction!=null)correction.validate(false,true);
        if(gap!=null)gap.validate("GAP_VERIFY_EXECUTE".equals(action));
        return Codec.sha256(id+"\n"+action+"\n"+revision+"\n"+errorCount+(subscription==null?"":"\n"+subscription)+(validation==null?"":"\n"+Codec.encode(validation))+(repair==null?"":"\n"+Codec.encode(repair))+(commit==null?"":"\n"+Codec.encode(commit))+(skip==null?"":"\n"+Codec.encode(skip))+(gap==null?"":"\n"+Codec.encode(gap))+(compensation==null?"":"\n"+Codec.encode(compensation))+(correction==null?"":"\n"+Codec.encode(correction))+(captureDigest==null?"":"\n"+captureDigest)+(captureExclusion==null?"":"\n"+Codec.encode(captureExclusion)));
    }
    private static String configurationSignature(String id,String revision,com.fasterxml.jackson.databind.JsonNode document)throws Exception{return Codec.sha256("EDIT_CONFIG\n"+id+"\n"+revision+"\n"+Model.JSON.writeValueAsString(document));}
    private static String routeCutoverSignature(TaskRequest request)throws Exception{
        String scope=ROUTE_CUTOVER+"\n"+configurationSignature(request.taskId,request.revision,request.document);
        if(request.crossDatabaseRouteApproval!=null)
            scope+="\n"+Codec.sha256(request.crossDatabaseRouteApproval.document())+"\n"
                    +request.crossDatabaseRouteApproval.documentSha256()+"\n"+request.reference;
        return Codec.sha256(scope);
    }
    private String crossDatabaseRouteProof(String task,String revision,com.fasterxml.jackson.databind.JsonNode draft,
                                           AccessControl.Principal actor,String sha256)throws Exception {
        return documents.signature("cross-database-route-review\n"+configurationSignature(task,revision,draft)
                +"\n"+actor.id+"\n"+actor.authorizationRevision+"\n"+sha256);
    }

    private static String managedRekeySignature(TaskRequest request)throws Exception {
        return Codec.sha256(MANAGED_REKEY+"\n"+configurationSignature(request.taskId,request.revision,request.document)+"\n"
                +Model.JSON.writeValueAsString(request.managedRekeyApproval)+"\n"+request.reference+"\n"+request.ownerNodeId);
    }

    private String managedRekeyProof(TaskRequest request,AccessControl.Principal actor,
                                      ManagedRekeyBinding.Review review,String planDigest)throws Exception {
        return documents.signature(LegacyJdbcOperations.name("managedRekeyProofDomain", "managed-rekey-v1")+"\n"+configurationSignature(request.taskId,request.revision,request.document)
                +"\n"+actor.id+"\n"+actor.authorizationRevision+"\n"+request.ownerNodeId+"\n"
                +Model.JSON.writeValueAsString(review)+"\n"+planDigest);
    }
    private static String restoreSignature(String id,String revision,String reference)throws Exception{return Codec.sha256("RESTORE_CONFIG\n"+id+"\n"+revision+"\n"+reference);}
    static final class OwnerReceipt {
        final String phase,code;
        final MessageReceiptReview.Observation messageReceiptReview;
        OwnerReceipt(String phase,String code){this(phase,code,null);}
        OwnerReceipt(String phase,String code,MessageReceiptReview.Observation messageReceiptReview){
            this.phase=phase;this.code=code;this.messageReceiptReview=messageReceiptReview;
        }
    }
    synchronized void pinOwnerRequest(String id){ensureOpen();requestId(id);if(!ownerRequests.contains(id)&&ownerRequests.size()>=config.maxTasks*2)throw new Conflict("OWNER_RECEIPT_CAPACITY");ownerRequests.add(id);}
    synchronized void releaseOwnerRequest(String id){ownerRequests.remove(id);}
    synchronized TaskRequest prepareOwnerRequest(TaskRequest supplied)throws Exception{
        ensureOpen();TaskRequest request=supplied.snapshot();if(!request.mutation())throw new IllegalArgumentException("OWNER_MUTATION_REQUIRED");
        if(request.kind!=TaskRequest.Kind.CREATE){require(request.taskId);request.revision=registry.tasks.get(request.taskId).revision;}return request;
    }
    synchronized TaskDefinition currentResourceDefinition(String taskId){return require(taskId).config;}
    record RatisConfiguration(String taskId,Map<String,Object> view,String recoveryYaml,String desired,String realm) {}
    synchronized boolean automaticFailover(String taskId) {
        var local = entries.get(taskId);
        return local != null && !deleted(taskId) && local.config.pipeline.journal.automaticFailover;
    }

    synchronized RatisConfiguration ratisConfiguration(String taskId) throws Exception {
        var definition = require(taskId).config;
        return new RatisConfiguration(taskId,configuration(taskId),
                definition.pipeline.journal.replicateLocalJournal ? definition.workerYaml : null,
                registry.tasks.get(taskId).desired,
                definition.pipeline.journal.automaticFailover ? config.dataReplicaWorker.realm() : null);
    }

    RatisDataArchiveCommand.WorkerProfile dataReplicaWorker() {
        return config.cluster != null && config.cluster.executes() ? config.dataReplicaWorker : null;
    }

    synchronized TaskDefinition recoveryCandidate(String id,String retainedYaml,String reservation) throws Exception {
        if(closed || config.cluster==null || !config.cluster.executes() || deleted(id)) return null;
        var yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory());
        var definition=(com.fasterxml.jackson.databind.node.ObjectNode)WorkerSecretReferences.taskDocument(retainedYaml);
        definition.put("nodeId",config.cluster.nodeId);
        ((com.fasterxml.jackson.databind.node.ObjectNode)definition.path("journal")).remove("path");
        var candidate=parseTask(yaml.writeValueAsString(definition));
        if(!id.equals(candidate.jobId)||!candidate.pipeline.journal.automaticFailover)return null;
        WorkerSecretReferences.permitted(candidate.workerYaml,config.workerSecretReferences);
        var existing=entries.get(id);
        var state=registry.tasks.get(id);
        if(existing!=null){
            if(reservation!=null&&reservation.equals(state.automaticRecovery))return candidate;
            if(existing.busy.get()||existing.worker!=null&&existing.worker.alive()
                    ||state.operations.stream().anyMatch(operation->"PENDING".equals(operation.status))
                    ||!document(candidate).equals(document(existing.config)))return null;
        }else if(Files.exists(configurationFile(id+".yml"),LinkOption.NOFOLLOW_LINKS))return null;
        if(slots.availablePermits()==0)return null;
        validateTask(candidate,existing==null?null:id);
        return candidate;
    }

    synchronized RatisConfiguration recoverAutomaticTask(TaskDefinition candidate,String reservation) throws Exception {
        ensureOpen();
        String id=candidate.jobId;
        var present=entries.get(id);
        var state=registry.tasks.get(id);
        if(state!=null&&reservation.equals(state.automaticRecovery))return ratisConfiguration(id);
        if(recoveryCandidate(id,candidate.workerYaml,reservation)==null)throw new Conflict("AUTOMATIC_FAILOVER_CANDIDATE_CHANGED");
        if(present!=null)stop(present);
        String file=present==null?id+".yml":present.configurationFile.getFileName().toString();
        var version=versions.create(id,candidate.workerYaml,"AUTOMATIC_FAILOVER",reservation,null,
                state==null?null:state.configurationVersion,state==null?null:state.configurationHash);
        Registry next=copy();
        var recovered=next.tasks.computeIfAbsent(id,ignored->new Control());
        recovered.automaticRecovery=reservation;
        recovered.desired="RUNNING";
        recovered.revision=UUID.randomUUID().toString();
        recovered.configurationVersion=version.version.id;
        recovered.configurationHash=version.hash;
        recovered.configurationFile=file;
        recovered.fingerprint=candidate.fingerprint();
        persist(next);
        var replacement=new Entry(version.document,configurationFile(file),candidate);
        entries.put(id,replacement);
        project(replacement);
        return ratisConfiguration(id);
    }
    synchronized TaskDefinition ownerResources(TaskRequest request)throws Exception{
        if (request.tuning()) throw new Conflict("TASK_TUNING_PROFILE_UNSUPPORTED");
        String yaml;if(request.kind==TaskRequest.Kind.CREATE)yaml=request.yaml;else if(request.kind==TaskRequest.Kind.CONFIG_UPDATE)yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).writeValueAsString(request.document);else return null;
        TaskDefinition definition=parseTask(yaml);definition.validate();return definition;
    }
    synchronized OwnerReceipt ownerReceipt(TaskRequest supplied,String actorId,String actorRole)throws Exception{
        ensureOpen();TaskRequest request=supplied.snapshot();Receipt receipt=registry.requests.get(request.requestId);if(receipt==null)return null;
        String signature=ownerReceiptSignature(request);
        if(!Objects.equals(signature,receipt.signature)||!Objects.equals(request.taskId,receipt.taskId)||!Objects.equals(actorId,receipt.actorId)||!Objects.equals(actorRole,receipt.actorRole))throw new Conflict("OWNER_RECEIPT_MISMATCH");
        if (!TaskRequest.DELETE_ARCHIVED_TASK.equals(request.action) || !deleted(request.taskId)) require(request.taskId);
        return ownerOutcome(request.taskId,request.requestId,request.kind);
    }
    static String ownerReceiptSignature(TaskRequest request)throws Exception{
        return switch(request.kind){
            case CREATE->request.delegatedCreation == null ? Codec.sha256("CREATE\n"+request.yaml)
                    : delegatedTaskSignature(request.delegatedCreation);
            case CONFIG_UPDATE->request.tuning() ? tuningSignature(request) : configurationSignature(request.taskId,request.revision,request.document);
            case ROUTE_CUTOVER->routeCutoverSignature(request);
            case MANAGED_REKEY->managedRekeySignature(request);
            case TARGET_ADDITION->targetAdditionSignature(request.taskId,request.revision,request.document,request.reference);
            case RESTORE->restoreSignature(request.taskId,request.revision,request.reference);
            case ACTION->{
                if(request.recoveryCancel())yield recoveryCancelSignature(request);
                if(request.validationMaintenance())yield validationMaintenanceSignature(request);
                yield actionSignature(request.taskId,request.action,request.revision,request.errorCount,request.subscriptionId,request.validation,request.repair,request.commit,request.skip,request.gap,request.compensation,request.correction,request.captureDigest(),request.captureExclusion);
            }
            default->throw new IllegalArgumentException("OWNER_MUTATION_REQUIRED");
        };
    }
    private OwnerReceipt ownerOutcome(String task,String request,TaskRequest.Kind kind){
        if(kind==TaskRequest.Kind.CREATE)return new OwnerReceipt("SUCCEEDED","TASK_CREATED");
        if(kind==TaskRequest.Kind.CONFIG_UPDATE||kind==TaskRequest.Kind.RESTORE)return new OwnerReceipt("SUCCEEDED","CONFIG_UPDATED");
        for(Operation operation:registry.tasks.get(task).operations)if(request.equals(operation.id))return new OwnerReceipt(
                "PENDING".equals(operation.status)?"ACCEPTED":operation.status,
                operation.code==null?"LOCAL_OPERATION_ACCEPTED":operation.code,operation.messageReceiptReview);
        return new OwnerReceipt("UNKNOWN","OWNER_OPERATION_EVIDENCE_REQUIRED");
    }

    synchronized Map<String, Object> ownerFailureSummary(String task, String request) {
        require(task);
        for (var operation : registry.tasks.get(task).operations) {
            if (!request.equals(operation.id) || !"FAILURE_REVIEW".equals(operation.action)
                    || !"SUCCEEDED".equals(operation.status)) continue;
            var summary = new LinkedHashMap<>(operation.result);
            summary.remove("code");
            summary.remove("checkpointObservation");
            summary.remove("checkpointProblem");
            if (operation.failureEvidenceId != null && operation.failureEvidenceId.equals(summary.get("id"))
                    && task.equals(summary.get("taskId")) && summary.get("hash") instanceof String hash
                    && hash.matches("[a-f0-9]{64}")) return summary;
        }
        throw new Conflict("FAILURE_EVIDENCE_NOT_FOUND");
    }
    public synchronized Map<String,Object> create(String yaml,String request) throws Exception {
        return create(yaml,request,null);
    }
    synchronized Map<String,Object> create(String yaml,String request,AccessControl.Principal actor) throws Exception {
        return createWithReservation(yaml, request, actor, null);
    }
    synchronized Map<String,Object> createWithReservation(String yaml, String request, AccessControl.Principal actor,
                                                           java.util.function.Consumer<TaskDefinition> reserve) throws Exception {
        if(config.cluster!=null&&!config.cluster.executes())throw new Conflict("OWNER_ROLE_REQUIRED");
        currentActor(actor);
        ensureOpen();requestId(request);
        String signature=Codec.sha256("CREATE\n"+yaml);Receipt previous=replay(request,signature,actor);
        if(previous!=null&&entries.containsKey(previous.taskId))return view(previous.taskId);
        return createReserved(yaml, request, signature, actor, reserve, null, null);
    }

    synchronized Map<String, Object> createDelegated(DelegatedTaskCreation request, String id,
                                                     AccessControl.Principal supplied, ConnectionRegistry connections) throws Exception {
        var actor = currentPrincipal(supplied);
        if (config.cluster != null) throw new SecurityException("FORBIDDEN");
        return createDelegatedWithReservation(request, id, actor, connections, null);
    }

    synchronized Map<String, Object> createDelegatedWithReservation(DelegatedTaskCreation request, String id,
            AccessControl.Principal supplied, ConnectionRegistry connections,
            java.util.function.Consumer<TaskDefinition> reserve) throws Exception {
        var actor = currentPrincipal(supplied);
        if (config.cluster != null && (ratisTaskCreators == null || reserve == null || !config.cluster.executes())
                || !nodeAllowed(actor) || !actor.grants.allows(AccountGrants.Permission.TASK_CREATE))
            throw new SecurityException("FORBIDDEN");
        currentActor(actor);
        ensureOpen();
        requestId(id);
        String signature = delegatedTaskSignature(request);
        var previous = replay(id, signature, actor);
        String creator = queryReaderKey(actor);
        if (previous != null && entries.containsKey(previous.taskId)) {
            if (!creator.equals(registry.tasks.get(previous.taskId).creatorGrant)) throw new SecurityException("FORBIDDEN");
            return view(previous.taskId);
        }
        String yaml = request.materialize(connections, actor.grants.scope(AccountGrants.Permission.CONNECTION_USE));
        return createReserved(yaml, id, signature, actor, reserve, creator, null);
    }

    private static String delegatedTaskSignature(DelegatedTaskCreation request) throws Exception {
        return Codec.sha256("DELEGATED_CREATE\n" + Model.JSON.writeValueAsString(request));
    }

    synchronized String appliedTaskCreator(String id) {
        return registry.tasks.get(id).creatorGrant;
    }

    synchronized Map<String, Object> revokeTaskCreator(String id, String expected,
                                                      AccessControl.Principal supplied) throws IOException {
        if (config.cluster != null || !currentPrincipal(supplied).administers()) throw new SecurityException("FORBIDDEN");
        var state = registry.tasks.get(id);
        if (state == null || state.deletedAt != null) throw new NoSuchElementException("TASK_NOT_FOUND");
        if (!state.revision.equals(expected)) throw new Conflict("TASK_REVISION_CHANGED");
        if (state.creatorGrant != null) {
            var next = copy();
            next.tasks.get(id).creatorGrant = null;
            persist(next);
        }
        return view(id);
    }

    private Map<String, Object> createReserved(String yaml, String request, String signature, AccessControl.Principal actor,
                                               java.util.function.Consumer<TaskDefinition> reserve, String creatorGrant, String tenant) throws Exception {
        TaskDefinition task=parseTask(yaml);
        if (deleted(task.jobId)) throw new Conflict("TASK_EXISTS");
        for (var target : task.pipeline.targets) {
            if (target.fixedMessageAppend())
                throw new Conflict(BrokerMessageBindings.physicalTopicProfile(target.productId()).codes().appendRequiresActiveTask());
        }
        validateTask(task,null);
        Path path=Paths.get(config.tasksDirectory).resolve(task.jobId+".yml").toAbsolutePath();
        if(Files.exists(path))throw new Conflict("CONFIG_FILE_EXISTS");
        if (reserve != null) {
            if (task.workerYaml.getBytes(StandardCharsets.UTF_8).length > 1024 * 1024) throw new IllegalArgumentException("CONFIG_TOO_LARGE");
            reserve.accept(task);
        }
        Control state=new Control();state.fingerprint=task.fingerprint();if(actor!=null){state.createdBy=actor.id;state.createdRole=actor.role.name();state.createdAt=Instant.now().toString();}
        state.pendingFidelity = task.pipeline.fidelityPlan == null && task.pipeline.requiresNativePlan();
        state.creatorGrant = creatorGrant;
        Registry next=copy();next.tasks.put(task.jobId,state);receipt(next,request,task.jobId,signature,actor);
        if (tenant != null) bindTenantResource(next,actor,tenant,new TenantOwnership.Resource(TenantOwnership.Kind.TASK,task.jobId));
        ConfigurationVersions.Stored stored=versions.create(task.jobId,task.workerYaml,"CREATE",request,actor,null,null);state.configurationVersion=stored.version.id;state.configurationHash=stored.hash;state.configurationFile=path.getFileName().toString();
        // The durable pointer is authoritative, including a crash before either projection is written.
        persist(next);Entry entry=new Entry(stored.document,path,task);entries.put(task.jobId,entry);project(entry);return view(task.jobId);
    }
    Map<String,Object> automaticPlacementProbe(TaskRequest request,AccessControl.Principal actor)throws Exception{
        TaskDefinition candidate;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(!request.placementProbe()||actor==null||!actor.administers()||!actor.task(request.taskId)
                    ||!actor.node(nodeId())||!nodeId().equals(request.ownerNodeId)||!request.identityHash.equals(AuditStore.hash(request.yaml)))
                throw new SecurityException("FORBIDDEN");
            candidate=parseTask(request.yaml);
            if(!candidate.jobId.equals(request.taskId)||!AutomaticPlacement.applies(document(candidate)))
                throw new Conflict("PLACEMENT_PROBE_INVALID");
            validateTask(candidate,null);
            if(!Files.notExists(configurationFile(candidate.jobId+".yml"),LinkOption.NOFOLLOW_LINKS))
                throw new Conflict("PLACEMENT_LOCAL_CONFIGURATION_PRESENT");
        }
        AutomaticPlacement.requireWorker(candidate.pipeline,TaskWorker.Jvm.environment(
                config.workerEnvironment(),request.yaml,config.protectedEnvironment,config.workerSecretReferences));
        WorkerJdbcTrust.withFiles(managedFiles, () -> {
            AutomaticPlacement.probeJournal(candidate.pipeline);
            AutomaticPlacement.probeConnectors(candidate.pipeline);
            return null;
        });
        return AutomaticPlacement.receipt(request);
    }
    private com.fasterxml.jackson.databind.JsonNode document(TaskDefinition task)throws Exception{return new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).readTree(task.workerYaml);}
    synchronized Map<String,Object> configuration(String id) throws Exception {
        var blocked = deleted(id) ? null : unavailableConnectors.get(id);
        Entry entry = blocked == null ? require(id) : null;
        Control state = registry.tasks.get(id);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("revision", state.revision);
        result.put("configurationVersion", state.configurationVersion);
        result.put("config", documents.redact(blocked == null ? document(entry.config) : blocked.document(), id, state.revision));
        if (blocked != null) {
            result.put("readOnly", true);
            result.put("problem", blocked.code());
        } else if (managedRekeyConfigured(entry.config)) result.put(LegacyJdbcOperations.property("managedRekeyAvailable"), true);
        return result;
    }

    private boolean managedRekeyConfigured(TaskDefinition task) {
        if(ratisManagedRekeyAdmission==null||config.workerSecretReferences==null||task.pipeline.targets.size()!=1)return false;
        var target=task.pipeline.targets.getFirst();
        try {
            if (!HashRekeyMaintenance.supportsManagedRoute(task.pipeline.effectiveSourceType(),target)) return false;
            var original=WorkerSecretReferences.taskDocument(task.workerYaml);
            String password=original.path("journal").path("password").asText();
            if(!password.matches("\\$\\{[A-Za-z_][A-Za-z0-9_]{0,127}}"))return false;
            var selection=new ManagedRekeyBinding.Selection(task.pipeline.journal.username,password.substring(2,password.length()-1));
            ManagedRekeyBinding.bind(task.jobId,task.workerYaml,task.workerYaml,selection,
                    config.workerSecretReferences,config.workerEnvironment());
            return true;
        }catch(Exception unsupported){return false;}
    }
    Map<String, Object> backupRatisNode(String directory, long appliedIndex, TaskRequest request) throws IOException {
        return request.nodeRecoveryRecipient == null
                ? RatisNodeRecoveryBundle.create(config, directory, appliedIndex, request.backupKey)
                : RatisNodeRecoveryBundle.createForRecipient(config, directory, appliedIndex, request.nodeRecoveryRecipient);
    }

    Map<String, String> workerEnvironment() {
        return config.workerEnvironment();
    }

    void requireIndependentBackupKey(String backupKey) {
        if (backupKey.equals(config.cluster.ratis.commandKey)) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BACKUP_KEY_REUSED");
        }
    }

    synchronized Map<String, Object> backupConfiguration(String id, String revision, String key,
                                                         AccessControl.Principal actor) throws Exception {
        ensureOpen();
        currentActor(actor);
        if (!actor.administers() || !actor.task(id)) throw new SecurityException("FORBIDDEN");
        Entry entry = require(id);
        if (!registry.tasks.get(id).revision.equals(revision)) throw new Conflict("REVISION_CHANGED");
        var backup = TaskConfigurationBackup.create(id, entry.config.workerYaml, key);
        var event = new AuditStore.Event();
        event.kind = "CONFIGURATION_BACKUP";
        event.action = "EXPORT_TASK_CONFIGURATION";
        event.taskId = id;
        event.actor(actor);
        event.status = "RESPONSE_PREPARED";
        appendAudit(event);
        return backup;
    }

    private TaskDefinition candidate(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision)throws Exception{
        Entry entry = require(id);
        if (!registry.tasks.get(id).revision.equals(revision)) throw new Conflict("REVISION_CHANGED");
        var restored = documents.restore(supplied,document(entry.config),id,revision);
        String yaml = new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory())
                .writeValueAsString(restored);
        TaskDefinition candidate = parseTask(yaml);
        if (!id.equals(candidate.jobId)) throw new Conflict("CONFIG_TASK_ID_CHANGED");
        var pinned = entry.config.pipeline.fidelityPlan;
        if (pinned != null && !pinned.equals(candidate.pipeline.fidelityPlan)) throw new Conflict("FIDELITY_PLAN_CHANGED");
        validateTask(candidate,id);
        return candidate;
    }
    private Map<String,Object> comparison(Entry entry,TaskDefinition next)throws Exception{ManagedWriterDeclaration.requireUnchanged(entry.config.workerYaml,next.workerYaml);if(entry.config.pipeline.journal.automaticFailover!=next.pipeline.journal.automaticFailover)throw new Conflict("AUTOMATIC_FAILOVER_PROFILE_IMMUTABLE");Map<String,Object> result=new LinkedHashMap<>();boolean firstPin = registry.tasks.get(entry.config.jobId).pendingFidelity
                && entry.config.pipeline.fidelityPlan == null && next.pipeline.fidelityPlan != null
                && next.pipeline.requiresNativePlan();
        boolean identity=!entry.config.fingerprint().equals(firstPin ? next.pipeline.fingerprintBeforePinning() : next.fingerprint()),storage=!entry.config.stateIdentity().equals(next.stateIdentity());result.put("migrationRequired",identity||storage);result.put("stateStoreChanged",storage);result.put("changedPaths",ConfigurationDocuments.changes(document(entry.config),document(next)));return result;}
    Map<String,Object> previewConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision)throws Exception{
        return previewConfiguration(id,supplied,revision,null);
    }
    Map<String,Object> previewConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision,
                                             AccessControl.Principal actor)throws Exception{
        return previewConfiguration(id,supplied,revision,actor,0);
    }

    Map<String,Object> previewConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision,
                                             AccessControl.Principal actor,long ownerDeadlineNanos)throws Exception{
        return previewConfiguration(id,supplied,revision,actor,ownerDeadlineNanos,null);
    }

    private Map<String,Object> previewConfiguration(String id,JsonNode supplied,String revision,
            AccessControl.Principal actor,long ownerDeadlineNanos,TenantDirectory.SessionScope session)throws Exception{
        var suppliedTargets = supplied == null ? null : supplied.path("targets");
        if (suppliedTargets != null && suppliedTargets.isArray() && !suppliedTargets.isEmpty()) {
            var last = suppliedTargets.get(suppliedTargets.size() - 1);
            var profile = BrokerMessageBindings.physicalTopicProfile(last);
            var readiness = profile != null && profile.requested(last)
                    ? previewFixedMessageTopic(id, supplied, revision, actor, ownerDeadlineNanos, profile,session) : null;
            if(readiness!=null)return readiness;
        }
        boolean standalone=config.cluster==null;
        TaskDefinition original,next;
        String targetId,configurationHash,configurationVersion,authority;
        Map<String,Object> preview;
        synchronized(this){
            ensureOpen();
            next=candidate(id,supplied,revision);
            Entry entry=require(id);
            original=entry.config;
            Control state=registry.tasks.get(id);
            preview=comparison(entry,next);
            var paths=(List<?>)preview.get("changedPaths");
            if(paths.stream().anyMatch(path->path.toString().matches("/targets/[0-9]+/tableRoutes(?:/.*)?"))){
                String blocker=routeCutoverBlocker(state,entry,next);
                if(blocker==null)preview.put("routeCutoverAvailable",true);
                else preview.put("routeCutoverBlocker",blocker);
            }
            targetId=appendedTarget(original,next);
            if(targetId==null)return preview;
            requireTargetAdditionAdmin(id,actor,session);
            if(!standalone&&ownerDeadlineNanos==0){
                preview.put("targetAdditionReview",Map.of("status","UNSUPPORTED","targetId",targetId,
                        "code","TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE"));
                return preview;
            }
            String blocker=targetAdditionReviewBlocker(state,entry);
            if(blocker!=null){
                preview.put("targetAdditionReview",Map.of("status","BLOCKED","targetId",targetId,"code",blocker));
                return preview;
            }
            configurationVersion=state.configurationVersion;
            configurationHash=state.configurationHash;
            authority=accounts().revision;
        }
        if(!targetAdditionReads.tryAcquire()){
            preview.put("targetAdditionReview",Map.of("status","BLOCKED","targetId",targetId,
                    "code","TARGET_ADDITION_REVIEW_BUSY"));
            return preview;
        }
        try{
            PreparedMessageTargets.OwnerAuthority preparedAuthority=null;
            if(!standalone){
                try{preparedAuthority=preparedAdditionAuthority(next);}
                catch(IllegalStateException unavailable){
                    preview.put("targetAdditionReview",Map.of("status","BLOCKED","targetId",targetId,
                            "code",unavailable.getMessage(),"readOnly",true));
                    return preview;
                }
            }
            var checked=standalone?OfflineTargetAddition.approvalPreview(original.pipeline,next.pipeline)
                    :OfflineTargetAddition.ownerReview(original.pipeline,next.pipeline,ownerDeadlineNanos,preparedAuthority);
            var review=checked.review();
            synchronized(this){
                ensureOpen();
                requireTargetAdditionAdmin(id,actor,session);
                if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");
                Entry entry=require(id);
                Control state=registry.tasks.get(id);
                if(!revision.equals(state.revision)||entry.config!=original
                        ||!Objects.equals(configurationVersion,state.configurationVersion)
                        ||!Objects.equals(configurationHash,state.configurationHash))
                    throw new Conflict("REVISION_CHANGED");
                String blocker=targetAdditionReviewBlocker(state,entry);
                if(blocker!=null)throw new Conflict(blocker);
                var details=new LinkedHashMap<String,Object>();
                details.put("status",review.code().endsWith("_UNSUPPORTED")?"UNSUPPORTED":review.status().name());
                details.put("targetId",targetId);
                details.put("code",review.code());
                details.put("nextAction",review.nextAction());
                if(!standalone)details.put("readOnly",true);
                if(review.observedStartSequence()!=null)
                    details.put("observedStartSequence",review.observedStartSequence().toString());
                if(checked.cutSha256()!=null&&(standalone||ratisTargetAdditionSupported(next)))
                    details.put(standalone?"approval":"clusterApproval",
                            targetAdditionApproval(id,revision,supplied,actor,authority,checked.cutSha256(),!standalone));
                preview.put("targetAdditionReview",details);
                return preview;
            }
        }finally{
            targetAdditionReads.release();
        }
    }

    private Map<String,Object> previewFixedMessageTopic(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision,
                                                      AccessControl.Principal actor,long deadline,
                                                      BrokerMessageBindings.PhysicalTopic profile,TenantDirectory.SessionScope session)throws Exception{
        TaskDefinition original,candidate;
        PublicationOwnership.Topic topic;
        String targetId,version,hash,authority;
        synchronized(this){
            ensureOpen();
            var entry=require(id);
            original=entry.config;
            var targets=supplied.path("targets");
            if(targets.size()!=original.pipeline.targets.size()+1)return null;
            requireTargetAdditionAdmin(id,actor,session);
            var state=registry.tasks.get(id);
            if(!revision.equals(state.revision))throw new Conflict("REVISION_CHANGED");
            var last=targets.get(targets.size()-1);
            targetId=last.path("id").asText();
            if(!targetId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
                throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
            if(!strictFixedMessageRoutes()||deadline==0)
                return Map.of(profile.previewKey(),fixedTopicResult(profile,targetId,profile.codes().clusterRequired()));
            String blocker=targetAdditionReviewBlocker(state,entry);
            if(blocker!=null)return Map.of(profile.previewKey(),fixedTopicResult(profile,targetId,blocker));

            var restored=documents.restore(supplied,document(original),id,revision);
            var newTarget=restored.path("targets").get(targets.size()-1);
            var options = profile.previewOptions(newTarget);
            if (options == null)
                return Map.of(profile.previewKey(), fixedTopicResult(profile, targetId, profile.codes().invalidPreview()));
            try{
                topic=Model.JSON.treeToValue(options.path(profile.identityField()),PublicationOwnership.Topic.class);
            }catch(com.fasterxml.jackson.core.JsonProcessingException invalid){
                return Map.of(profile.previewKey(),fixedTopicResult(profile,targetId,profile.codes().invalidPreview()));
            }
            profile.preparePreviewOptions(options);
            String yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory())
                    .writeValueAsString(restored);
            candidate=parseTask(yaml);
            if(!id.equals(candidate.jobId)||!targetId.equals(appendedTarget(original,candidate)))
                throw new Conflict("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
            version=state.configurationVersion;
            hash=state.configurationHash;
            authority=accounts().revision;
        }
        if(!targetAdditionReads.tryAcquire())
            return Map.of(profile.previewKey(),fixedTopicResult(profile,targetId,"TARGET_ADDITION_REVIEW_BUSY"));
        try{
            long brokerReserve=TimeUnit.MILLISECONDS.toNanos(250);
            var cut=OfflineTargetAddition.ownerReview(original.pipeline,candidate.pipeline,deadline-brokerReserve);
            var observed=cut.cutSha256()==null?null
                    :profile.inspect(candidate.pipeline.targets.getLast(),topic,deadline-brokerReserve);
            synchronized(this){
                ensureOpen();
                requireTargetAdditionAdmin(id,actor,session);
                if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");
                var entry=require(id);
                var state=registry.tasks.get(id);
                if(!revision.equals(state.revision)||entry.config!=original||!Objects.equals(version,state.configurationVersion)
                        ||!Objects.equals(hash,state.configurationHash))throw new Conflict("REVISION_CHANGED");
                String blocker=targetAdditionReviewBlocker(state,entry);
                if(blocker!=null)throw new Conflict(blocker);
                var result=fixedTopicResult(profile,targetId,observed==null?cut.review().code():observed.code());
                if(observed==null)result.put("nextAction",cut.review().nextAction());
                else{
                    result.put("observedStartSequence",Long.toString(cut.review().observedStartSequence()));
                    result.put("sourceCutSha256",cut.cutSha256());
                    if(observed.earliestOffset()!=null)result.put("earliestOffset",Long.toString(observed.earliestOffset()));
                    if(observed.latestOffset()!=null)result.put("latestOffset",Long.toString(observed.latestOffset()));
                    if(profile.codes().observed().equals(observed.code())
                            &&candidate.pipeline.targets.getLast().fixedMessageAppend()&&ratisTargetAdditionSupported(candidate))
                        result.put("ownerApproval",targetAdditionApproval(id,revision,supplied,actor,authority,cut.cutSha256(),true));
                }
                return Map.of(profile.previewKey(),result);
            }
        }finally{
            targetAdditionReads.release();
        }
    }

    private static Map<String,Object> fixedTopicResult(BrokerMessageBindings.PhysicalTopic profile, String targetId, String code){
        var result=new LinkedHashMap<String,Object>();
        result.put("targetId",targetId);
        result.put("status","BLOCKED");
        result.put("code",code);
        result.put("readOnly",true);
        result.put("nextAction",profile.action(code));
        return result;
    }

    private void requireTargetAdditionAdmin(String id,AccessControl.Principal actor,TenantDirectory.SessionScope session){
        if (session!=null) {
            requireTenantBindingEditor(actor,session,id);
            return;
        }
        if(actor==null||!actor.administers()||!actor.task(id))throw new SecurityException("FORBIDDEN");
        currentActor(actor);
    }
    private static String targetAdditionReviewBlocker(Control state,Entry entry){
        if(!"STOPPED".equals(state.desired)||entry.worker!=null)return "TARGET_ADDITION_STOP_WORKER_REQUIRED";
        return state.operations.stream().anyMatch(op->"PENDING".equals(op.status))?"TASK_BUSY":null;
    }
    private static String appendedTarget(TaskDefinition original,TaskDefinition next){
        var before=original.pipeline.targets;
        var after=next.pipeline.targets;
        if(after.size()!=before.size()+1)return null;
        for(int i=0;i<before.size();i++)if(!before.get(i).id.equals(after.get(i).id))return null;
        return after.getLast().id;
    }

    private String targetAdditionApproval(String id,String revision,com.fasterxml.jackson.databind.JsonNode supplied,
                                          AccessControl.Principal actor,String authority,String approvedCut,boolean clustered)throws Exception{
        String scope=clustered?"ratis.":"";
        return scope+approvedCut+"."+documents.signature(scope+TARGET_ADDITION+"\n"+configurationSignature(id,revision,supplied)
                +"\n"+actor.id+"\n"+authority+"\n"+approvedCut);
    }

    private static String targetAdditionSignature(String id,String revision,com.fasterxml.jackson.databind.JsonNode supplied,
                                                   String approval)throws Exception{
        return Codec.sha256(TARGET_ADDITION+"\n"+configurationSignature(id,revision,supplied)+"\n"+approval);
    }

    private boolean ratisTargetAdditionSupported(TaskDefinition candidate){
        var target=candidate.pipeline.targets.getLast();
        String preparedOwner = PreparedMessageTargets.ownerNode(target);
        return config.cluster!=null&&config.cluster.executes()&&ratisTargetAdditionAdmission!=null
                &&stoppedMaintenanceAvailable()&&OfflineTargetAddition.supportsOwnerApply(target)
                &&(preparedOwner==null||preparedOwner.equals(config.cluster.nodeId))
                &&(!target.fixedMessageAppend()||strictFixedMessageRoutes()&&config.publicationOwnershipEvidence&&publicationGrantIssuer!=null);
    }

    private PreparedMessageTargets.OwnerAuthority preparedAdditionAuthority(TaskDefinition candidate)throws IOException{
        var target=candidate.pipeline.targets.getLast();
        if(PreparedMessageTargets.ownerNode(target)==null)return null;
        return PreparedMessageTargets.ownerAuthority(target,config.cluster.nodeId,ownerDirectoryIdentity());
    }

    synchronized Map<String,Object> stageTargetAddition(String id,com.fasterxml.jackson.databind.JsonNode supplied,
            String revision,String approval,String request,AccessControl.Principal actor)throws Exception{
        return stageTargetAddition(id,supplied,revision,approval,request,actor,false);
    }

    synchronized Map<String,Object> stageRatisTargetAddition(TaskRequest request,AccessControl.Principal actor)throws Exception{
        if(request.kind!=TaskRequest.Kind.TARGET_ADDITION)throw new IllegalArgumentException("TARGET_ADDITION_REQUEST_INVALID");
        return stageTargetAddition(request.taskId,request.document,request.revision,request.reference,request.requestId,actor,true);
    }

    private Map<String,Object> stageTargetAddition(String id,com.fasterxml.jackson.databind.JsonNode supplied,
            String revision,String approval,String request,AccessControl.Principal actor,boolean clustered)throws Exception{
        ensureOpen();
        requireTargetAdditionAdmin(id,actor,null);
        return stageAuthorizedTargetAddition(id,supplied,revision,approval,request,actor,clustered,null,supplied);
    }

    private Map<String,Object> stageAuthorizedTargetAddition(String id,JsonNode supplied,String revision,
            String approval,String request,AccessControl.Principal actor,boolean clustered,TenantDirectory.SessionScope session,JsonNode submitted)throws Exception{
        if(clustered?(config.cluster==null||ratisTargetAdditionAdmission==null):config.cluster!=null)
            throw new Conflict("TARGET_ADDITION_CONSOLE_STANDALONE_REQUIRED");
        requestId(request);
        if(approval==null||!approval.matches((clustered?"ratis\\.":"")+"[a-f0-9]{64}\\.[a-f0-9]{64}"))
            throw new Conflict("TARGET_ADDITION_APPROVAL_INVALID");
        String signature=targetAdditionSignature(id,revision,clustered?submitted:supplied,approval);
        if(replay(request,signature,actor)!=null)return view(id);
        var entry=require(id);
        var current=registry.tasks.get(id);
        if(!current.revision.equals(revision))throw new Conflict("REVISION_CHANGED");
        String blocker=targetAdditionReviewBlocker(current,entry);
        if(blocker!=null)throw new Conflict(blocker);
        int offset=clustered?6:0;
        String approvedCut=approval.substring(offset,offset+64),authority=accounts().revision;
        String expected=targetAdditionApproval(id,revision,supplied,actor,authority,approvedCut,clustered);
        if(!MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),approval.getBytes(StandardCharsets.US_ASCII)))
            throw new Conflict("TARGET_ADDITION_APPROVAL_INVALID");
        var candidate=candidate(id,supplied,revision);
        if(appendedTarget(entry.config,candidate)==null)throw new Conflict("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        if(clustered&&!ratisTargetAdditionSupported(candidate))throw new Conflict("TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED");
        Registry next=copy();
        Control state=next.tasks.get(id);
        if(state.configurationVersion==null){
            var baseline=versions.create(id,entry.config.workerYaml,"IMPORT_BASELINE",null,null,null,null);
            state.configurationVersion=baseline.version.id;
            state.configurationHash=baseline.hash;
            state.configurationFile=entry.configurationFile.getFileName().toString();
        }else versions.read(id,state.configurationVersion,state.configurationHash);
        var staged=versions.create(id,candidate.workerYaml,TARGET_ADDITION,request,actor,state.configurationVersion,state.configurationHash);
        var operation=new Operation();
        operation.id=request;
        operation.action=TARGET_ADDITION;
        operation.actorId=actor.id;
        operation.actorRole=actor.role.name();
        operation.tenantSession=session;
        operation.failureActorRevision=authority;
        operation.targetAddition=new TargetAdditionStage(staged.version.id,staged.hash,approvedCut,revision,clustered);
        state.operations.add(operation);
        while(state.operations.size()>40)state.operations.remove(0);
        state.revision=UUID.randomUUID().toString();
        receipt(next,request,id,signature,actor);
        persist(next);
        return view(id);
    }

    private void applyTargetAddition(String id,Entry entry,Operation pending)throws Exception{
        if(System.currentTimeMillis()<entry.targetAdditionRetryAt)return;
        var stage=pending.targetAddition;
        ConfigurationVersions.Stored staged;
        synchronized(this){
            if(closed||entries.get(id)!=entry)return;
            var state=registry.tasks.get(id);
            var receipt=registry.requests.get(pending.id);
            if(stage==null||receipt==null||!id.equals(receipt.taskId)||!Objects.equals(pending.actorId,receipt.actorId)
                    ||!Objects.equals(pending.actorRole,receipt.actorRole)||!"STOPPED".equals(state.desired)||entry.worker!=null
                    ||stage.clustered!=(config.cluster!=null))
                throw new Conflict("TARGET_ADDITION_STAGED_CONFIG_CHANGED");
            staged=versions.read(id,stage.version,stage.hash);
            if(!TARGET_ADDITION.equals(staged.version.action)||!pending.id.equals(staged.version.requestId)
                    ||!Objects.equals(pending.actorId,staged.version.actorId)||!Objects.equals(pending.actorRole,staged.version.actorRole)
                    ||!Objects.equals(state.configurationVersion,staged.version.parent)
                    ||!Objects.equals(state.configurationHash,staged.version.parentHash))
                throw new Conflict("TARGET_ADDITION_STAGED_CONFIG_CHANGED");
        }
        var candidate=parseTask(staged.yaml);
        var lease=stage.clustered&&ratisTargetAdditionAdmission!=null?ownerWorkerLease.launchGeneration():null;
        if(stage.clustered&&lease==null)return;
        var original=new AtomicBoolean();
        OfflineTargetAddition.Result applied=null;
        String code;
        try{
            if(stage.clustered){
                applied=OfflineTargetAddition.applyOwnerReviewed(entry.config.pipeline,candidate.pipeline,stage.approvedCut,
                        ()->{
                            authorizeStoppedMaintenance(id,entry,pending,"TARGET_ADDITION_STOP_WORKER_REQUIRED");
                            requireRatisTargetAddition(entry,candidate,pending,lease);
                        },()->original.set(true),preparedAdditionAuthority(candidate));
                // Reconfirm the same request reservation before publishing, including recovery after an ambiguous commit.
                requireRatisTargetAddition(entry,candidate,pending,lease);
            }else{
                applied=OfflineTargetAddition.applyReviewed(entry.config.pipeline,candidate.pipeline,stage.approvedCut,
                        stoppedMaintenanceAuthority(id,entry,pending,"TARGET_ADDITION_STOP_WORKER_REQUIRED"),
                        ()->original.set(true));
            }
            code=applied.code();
        }catch(Exception failure){
            if(applied!=null||!original.get()||failure instanceof OfflineTargetAddition.CommitUncertain
                    ||failure instanceof ControlStore.Fenced||failure instanceof ControlStore.Expired||failure instanceof ControlStore.Unavailable
                    ||retryPreparedAddition(candidate,failure)
                    ||failure instanceof SQLException sql&&sql.getSQLState()!=null&&sql.getSQLState().startsWith("08")){
                recheckTargetAddition(entry);
                return;
            }
            code=safeCode(failure);
        }
        synchronized(this){
            if(closed||entries.get(id)!=entry)return;
            if(stage.clustered&&!ownerWorkerLease.permitsStart(lease))return;
            Registry next=copy();
            Control state=next.tasks.get(id);
            var op=state.operations.stream().filter(o->o.id.equals(pending.id)&&"PENDING".equals(o.status)).findFirst().orElseThrow();
            op.status=applied==null?"FAILED":"SUCCEEDED";
            op.code=code;
            op.finishedAt=Instant.now().toString();
            if(applied==null){persist(next);return;}
            op.result.put("targetId",applied.targetId());
            op.result.put("startSequence",Long.toString(applied.startSequence()));
            state.configurationVersion=staged.version.id;
            state.configurationHash=staged.hash;
            state.fingerprint=candidate.fingerprint();
            try{persist(next);}
            catch(IOException unavailable){recheckTargetAddition(entry);return;}
            entry.config.transferLocalJournalTo(candidate);
            Entry replacement=new Entry(staged.document,entry.configurationFile,candidate);
            entries.put(id,replacement);
            project(replacement);
        }
    }
    private void requireRatisTargetAddition(Entry entry,TaskDefinition candidate,Operation pending,ControlStore.Lease lease){
        if(!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
        ratisTargetAdditionAdmission.require(entry.config,candidate,pending.id,lease);
        if(!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
    }
    private static boolean retryPreparedAddition(TaskDefinition candidate,Exception failure){
        var target=candidate.pipeline.targets.getLast();
        if(PreparedMessageTargets.ownerNode(target)==null)return false;
        return failure instanceof IOException||failure instanceof java.util.concurrent.TimeoutException
                ||PreparedMessageTargets.retryable(target,safeCode(failure));
    }
    private static void recheckTargetAddition(Entry entry){
        entry.targetAdditionRetryAt=System.currentTimeMillis()+5000;
        entry.problem="TARGET_ADDITION_RECHECK_PENDING";
    }
    private String routeCutoverBlocker(Control current,Entry entry,TaskDefinition candidate)throws Exception{
        if (!stoppedMaintenanceAvailable()) return "ROUTE_CUTOVER_PROFILE_UNSUPPORTED";
        if (!"STOPPED".equals(current.desired) || entry.worker != null) return "ROUTE_CUTOVER_STOP_WORKER_REQUIRED";
        if (current.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) return "TASK_BUSY";
        if (!entry.config.stateIdentity().equals(candidate.stateIdentity())) return "ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED";
        String blocker = RouteCutover.managedBlocker(entry.config.pipeline, candidate.pipeline);
        if (blocker != null) return blocker;
        var before=document(entry.config);var after=document(candidate);
        for(var target:before.path("targets"))((com.fasterxml.jackson.databind.node.ObjectNode)target).remove("tableRoutes");
        for(var target:after.path("targets"))((com.fasterxml.jackson.databind.node.ObjectNode)target).remove("tableRoutes");
        return before.equals(after) ? null : "ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED";
    }

    synchronized Map<String,Object> stageRouteCutover(TaskRequest input,AccessControl.Principal actor)throws Exception{
        if(actor==null||!actor.administers()||!actor.task(input.taskId))throw new SecurityException("FORBIDDEN");
        return stageAuthorizedRouteCutover(input,actor,null);
    }

    private Map<String,Object> stageAuthorizedRouteCutover(TaskRequest input,AccessControl.Principal actor,TenantDirectory.SessionScope session)throws Exception{
        String id=input.taskId, revision=input.revision, request=input.requestId;
        var supplied=input.document;
        currentActor(actor);ensureOpen();requestId(request);
        String signature=routeCutoverSignature(input);
        if(replay(request,signature,actor)!=null)return view(id);
        var candidate=candidate(id,supplied,revision);var entry=require(id);
        var current=registry.tasks.get(id);
        var approval=input.crossDatabaseRouteApproval;
        RouteApproval plan=null;
        if(approval==null){
            if(routeCutoverBlocker(current,entry,candidate)!=null)throw new Conflict("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
        }else{
            if(!crossDatabaseRouteAvailable())throw new Conflict("CROSS_DATABASE_ROUTE_MANAGED_LOCATION_UNSUPPORTED");
            if(config.cluster!=null&&!ownerRequests.contains(request))throw new Conflict("CROSS_DATABASE_ROUTE_MANAGED_OWNER_REQUIRED");
            stoppedCrossDatabaseRoute(id,revision,actor);
            String proof=crossDatabaseRouteProof(id,revision,supplied,actor,approval.documentSha256());
            if(!java.security.MessageDigest.isEqual(proof.getBytes(StandardCharsets.US_ASCII),input.reference.getBytes(StandardCharsets.US_ASCII)))
                throw new Conflict("CROSS_DATABASE_ROUTE_APPROVAL_CHANGED");
            plan=validateRouteApproval(entry.config,candidate,approval);
        }
        Registry next=copy();Control state=next.tasks.get(id);
        if(state.configurationVersion==null){
            var baseline=versions.create(id,entry.config.workerYaml,"IMPORT_BASELINE",null,null,null,null);
            state.configurationVersion=baseline.version.id;state.configurationHash=baseline.hash;
            state.configurationFile=entry.configurationFile.getFileName().toString();
        }
        var staged=versions.create(id,candidate.workerYaml,ROUTE_CUTOVER,request,actor,state.configurationVersion,state.configurationHash);
        Operation op=new Operation();op.id=request;op.action=ROUTE_CUTOVER;op.actorId=actor.id;op.actorRole=actor.role.name();
        op.tenantSession=session;
        op.failureActorRevision=accounts().revision;op.routeCutoverVersion=staged.version.id;op.routeCutoverHash=staged.hash;
        op.crossDatabaseRoute=approval;
        if(approval!=null&&ratisCrossDatabaseRouteCoordinator!=null){
            var lease=ownerWorkerLease.launchGeneration();
            if(lease==null)throw new ControlStore.Fenced();
            // Retain the approved configurations before the operation can be accepted or start native work.
            try(var coordinator=ratisCrossDatabaseRouteCoordinator.open(entry.config,candidate,request,op.failureActorRevision,approval,lease)){
                op.crossDatabaseRouteRatisDecision=Boolean.TRUE;
            }
        }
        if(plan!=null)op.result=crossDatabaseRouteSummary(plan.operation(),approval.documentSha256(),plan.sequence());
        state.operations.add(op);while(state.operations.size()>40)state.operations.remove(0);
        state.revision=UUID.randomUUID().toString();receipt(next,request,id,signature,actor);persist(next);
        return view(id);
    }

    synchronized Map<String,Object> stageManagedRekey(TaskRequest request,AccessControl.Principal actor)throws Exception {
        ensureOpen();currentActor(actor);requestId(request.requestId);
        if(actor==null||!actor.administers()||!actor.task(request.taskId))throw new SecurityException("FORBIDDEN");
        var signature=managedRekeySignature(request);
        if(replay(request.requestId,signature,actor)!=null)return view(request.taskId);
        if(!ownerRequests.contains(request.requestId))throw new Conflict(LegacyJdbcOperations.rekeyCode("OWNER_REQUIRED"));
        String id=request.taskId;
        var original=stoppedManagedRekey(request,actor);
        var draft=candidate(id,request.document,request.revision);
        var approval=request.managedRekeyApproval;
        var expected=managedRekeyProof(request,actor,approval.review(),approval.approval().sha256());
        if(!java.security.MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),request.reference.getBytes(StandardCharsets.US_ASCII)))
            throw new Conflict(LegacyJdbcOperations.rekeyCode("APPROVAL_CHANGED"));
        var maintenance=managedRekeyProfile(original,draft,approval.review()).maintenanceUrl();
        var verified=HashRekeyMaintenance.validateManaged(original.pipeline,draft.pipeline,maintenance,request.requestId,approval.approval());
        var lease=ownerWorkerLease.launchGeneration();
        if(lease==null)throw new ControlStore.Fenced();
        var actorRevision=accounts().revision;
        ratisManagedRekeyEscrow.retain(original,draft,request,actorRevision,lease);
        var entry=require(id);
        Registry next=copy();Control state=next.tasks.get(id);
        if(state.configurationVersion==null){
            var baseline=versions.create(id,entry.config.workerYaml,"IMPORT_BASELINE",null,null,null,null);
            state.configurationVersion=baseline.version.id;state.configurationHash=baseline.hash;
            state.configurationFile=entry.configurationFile.getFileName().toString();
        }
        var staged=versions.create(id,draft.workerYaml,MANAGED_REKEY,request.requestId,actor,state.configurationVersion,state.configurationHash);
        state.operations.add(pendingManagedRekey(request,actor,verified,staged,actorRevision));
        while(state.operations.size()>40)state.operations.remove(0);
        state.revision=UUID.randomUUID().toString();
        receipt(next,request.requestId,id,signature,actor);persist(next);
        return view(id);
    }

    private static Operation pendingManagedRekey(TaskRequest request,AccessControl.Principal actor,
                                                 HashRekeyMaintenance.ManagementPlan approved,
                                                 ConfigurationVersions.Stored staged,String actorRevision) {
        var pending=new Operation();pending.id=request.requestId;pending.action=MANAGED_REKEY;
        pending.actorId=actor.id;pending.actorRole=actor.role.name();pending.failureActorRevision=actorRevision;
        pending.routeCutoverVersion=staged.version.id;pending.routeCutoverHash=staged.hash;
        pending.managedRekey=request.managedRekeyApproval;
        pending.result=Map.of("operation",approved.operation(),"documentSha256",approved.sha256(),"sequence",approved.sequence());
        return pending;
    }

    record CrossDatabaseRouteRecoveryConfiguration(String originalYaml,String candidateYaml,String actorRevision) {}
    private record RecoveredRoute(TaskDefinition original,TaskDefinition candidate,Path file,RouteApproval plan) {}
    private record RouteApproval(UUID operation,long sequence) {}

    private boolean bucketExpansionRatisAvailable(){
        return config.cluster!=null&&ratisCrossDatabaseRouteCoordinator!=null
                &&config.cluster.leaseMillis>config.cluster.heartbeatMillis+6000;
    }

    private RouteApproval validateRouteApproval(TaskDefinition original,TaskDefinition candidate,
                                                CrossDatabaseRoutePlan.Approval approval)throws Exception{
        if(BucketExpansion.managedProfile(approval)){
            if(!bucketExpansionRatisAvailable())throw new Conflict("BUCKET_EXPANSION_RATIS_REQUIRED");
            var plan=BucketExpansion.readManaged(original.pipeline,candidate.pipeline,approval);
            return new RouteApproval(plan.operationId(),plan.review().sequence());
        }
        var plan=CrossDatabaseRouteExecution.validateManagedPlan(original.pipeline,candidate.pipeline,approval);
        return new RouteApproval(plan.operationId(),plan.review().cut().sequence());
    }

    synchronized boolean canRecoverCrossDatabaseRoute(TaskRequest request,CrossDatabaseRouteRecoveryConfiguration saved,
                                                       PlatformConfig.Role actorRole) {
        try {
            prepareRecoveredRoute(request,saved,actorRole);
            return true;
        } catch (Exception unavailable) {
            return false;
        }
    }

    /** Rebuilds only the approved offline operation from the majority-retained configurations. */
    synchronized void recoverCrossDatabaseRoute(TaskRequest input,CrossDatabaseRouteRecoveryConfiguration saved,
                                                 String actorId,PlatformConfig.Role actorRole)throws Exception{
        ensureOpen();
        String id=input.taskId,request=input.requestId;
        OwnerReceipt existing=ownerReceipt(input,actorId,actorRole.name());
        if(existing!=null)return;
        var recovered=prepareRecoveredRoute(input,saved,actorRole);
        var original=recovered.original();
        var candidate=recovered.candidate();
        var plan=recovered.plan();
        pinOwnerRequest(request);
        var baseline=versions.create(id,original.workerYaml,"ROUTE_CUTOVER_RECOVERY",request,null,null,null);
        var actor=new AccessControl.Principal(actorId,actorRole,null,saved.actorRevision());
        var staged=versions.create(id,candidate.workerYaml,ROUTE_CUTOVER,request,actor,baseline.version.id,baseline.hash);
        Registry next=copy();Control state=new Control();
        state.configurationVersion=baseline.version.id;state.configurationHash=baseline.hash;
        state.configurationFile=recovered.file().getFileName().toString();state.fingerprint=original.fingerprint();
        var pending=new Operation();
        pending.id=request;pending.action=ROUTE_CUTOVER;pending.actorId=actorId;pending.actorRole=actorRole.name();
        pending.failureActorRevision=saved.actorRevision();pending.routeCutoverVersion=staged.version.id;pending.routeCutoverHash=staged.hash;
        pending.crossDatabaseRoute=input.crossDatabaseRouteApproval;pending.crossDatabaseRouteRatisDecision=Boolean.TRUE;
        pending.result=crossDatabaseRouteSummary(plan.operation(),input.crossDatabaseRouteApproval.documentSha256(),plan.sequence());
        state.operations.add(pending);next.tasks.put(id,state);
        receipt(next,request,id,routeCutoverSignature(input),actor);
        persist(next);
        var replacement=new Entry(baseline.document,recovered.file(),original);
        entries.put(id,replacement);project(replacement);
    }

    private RecoveredRoute prepareRecoveredRoute(TaskRequest input,CrossDatabaseRouteRecoveryConfiguration saved,
                                                 PlatformConfig.Role actorRole)throws Exception {
        ensureOpen();
        String id=input.taskId;
        if(config.cluster==null||!config.cluster.executes()||ratisCrossDatabaseRouteCoordinator==null
                ||input.kind!=TaskRequest.Kind.ROUTE_CUTOVER||input.crossDatabaseRouteApproval==null
                ||actorRole!=PlatformConfig.Role.ADMIN||saved.actorRevision()==null)
            throw new Conflict("CROSS_DATABASE_ROUTE_RECOVERY_PROFILE_UNSUPPORTED");
        Path file=configurationFile(id+".yml");
        if(registry.tasks.containsKey(id)||entries.containsKey(id)||Files.exists(file,LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("CROSS_DATABASE_ROUTE_RECIPIENT_TASK_EXISTS");
        if(!ownerRequests.contains(input.requestId)&&ownerRequests.size()>=config.maxTasks*2)
            throw new Conflict("OWNER_RECEIPT_CAPACITY");
        TaskDefinition original=parseTask(saved.originalYaml()),candidate=parseTask(saved.candidateYaml());
        if(!id.equals(original.jobId)||!id.equals(candidate.jobId))
            throw new Conflict("CROSS_DATABASE_ROUTE_RECOVERY_IDENTITY_CHANGED");
        validateTask(original,null);validateTask(candidate,null);
        WorkerSecretReferences.permitted(original.workerYaml,config.workerSecretReferences);
        WorkerSecretReferences.permitted(candidate.workerYaml,config.workerSecretReferences);
        var plan=validateRouteApproval(original,candidate,input.crossDatabaseRouteApproval);
        return new RecoveredRoute(original,candidate,file,plan);
    }

    private record RecoveredManagedRekey(TaskDefinition original,TaskDefinition candidate,Path file,
                                          HashRekeyMaintenance.ManagementPlan plan) {}

    synchronized boolean canRecoverManagedRekey(TaskRequest request,CrossDatabaseRouteRecoveryConfiguration saved,
                                                 PlatformConfig.Role actorRole) {
        try { prepareRecoveredManagedRekey(request,saved,actorRole);return true; }
        catch(Exception unavailable){return false;}
    }

    synchronized void recoverManagedRekey(TaskRequest request,CrossDatabaseRouteRecoveryConfiguration saved,
                                           String actorId,PlatformConfig.Role actorRole)throws Exception {
        ensureOpen();
        if(ownerReceipt(request,actorId,actorRole.name())!=null)return;
        var recovered=prepareRecoveredManagedRekey(request,saved,actorRole);
        String id=request.taskId;
        pinOwnerRequest(request.requestId);
        var baseline=versions.create(id,recovered.original().workerYaml,LegacyJdbcOperations.name("managedRekeyRecovery", "MANAGED_REKEY_RECOVERY"),request.requestId,null,null,null);
        var actor=new AccessControl.Principal(actorId,actorRole,null,saved.actorRevision());
        var staged=versions.create(id,recovered.candidate().workerYaml,MANAGED_REKEY,request.requestId,actor,baseline.version.id,baseline.hash);
        Registry next=copy();Control state=new Control();
        state.configurationVersion=baseline.version.id;state.configurationHash=baseline.hash;
        state.configurationFile=recovered.file().getFileName().toString();state.fingerprint=recovered.original().fingerprint();
        state.operations.add(pendingManagedRekey(request,actor,recovered.plan(),staged,saved.actorRevision()));
        next.tasks.put(id,state);
        receipt(next,request.requestId,id,managedRekeySignature(request),actor);persist(next);
        var replacement=new Entry(baseline.document,recovered.file(),recovered.original());
        entries.put(id,replacement);project(replacement);
    }

    private RecoveredManagedRekey prepareRecoveredManagedRekey(TaskRequest request,CrossDatabaseRouteRecoveryConfiguration saved,
                                                                PlatformConfig.Role actorRole)throws Exception {
        ensureOpen();
        if(config.cluster==null||!config.cluster.executes()||ratisManagedRekeyAdmission==null||ratisManagedRekeyEscrow==null
                ||request.kind!=TaskRequest.Kind.MANAGED_REKEY||request.managedRekeyApproval==null
                ||actorRole!=PlatformConfig.Role.ADMIN||saved.actorRevision()==null)throw new Conflict(LegacyJdbcOperations.rekeyCode("RATIS_REQUIRED"));
        String id=request.taskId;
        Path file=configurationFile(id+".yml");
        if(registry.tasks.containsKey(id)||entries.containsKey(id)||Files.exists(file,LinkOption.NOFOLLOW_LINKS))
            throw new Conflict(LegacyJdbcOperations.rekeyCode("RECIPIENT_TASK_EXISTS"));
        if(!ownerRequests.contains(request.requestId)&&ownerRequests.size()>=config.maxTasks*2)throw new Conflict("OWNER_RECEIPT_CAPACITY");
        var original=parseTask(saved.originalYaml());var draft=parseTask(saved.candidateYaml());
        if(!id.equals(original.jobId)||!id.equals(draft.jobId))throw new Conflict(LegacyJdbcOperations.rekeyCode("APPROVAL_CHANGED"));
        validateTask(original,null);validateTask(draft,null);
        var approval=request.managedRekeyApproval;
        var profile=managedRekeyProfile(original,draft,approval.review());
        var verified=HashRekeyMaintenance.validateManaged(original.pipeline,draft.pipeline,profile.maintenanceUrl(),
                request.requestId,approval.approval());
        return new RecoveredManagedRekey(original,draft,file,verified);
    }

    private void applyManagedRekey(String id,Entry entry,Operation pending)throws Exception {
        if(System.currentTimeMillis()<entry.routeCutoverRetryAt)return;
        if(pending.managedRekey==null||ratisManagedRekeyAdmission==null)throw new Conflict(LegacyJdbcOperations.rekeyCode("RATIS_REQUIRED"));
        var staged=versions.read(id,pending.routeCutoverVersion,pending.routeCutoverHash);
        var candidate=parseTask(staged.yaml);
        var lease=ownerWorkerLease.launchGeneration();
        if(lease==null)return;
        runAdmittedMaintenance(id,entry,pending,staged,candidate,lease,ratisManagedRekeyAdmission,
                LegacyJdbcOperations.rekeyCode("STOP_WORKER_REQUIRED"),LegacyJdbcOperations.rekeyCode("RECHECK_PENDING"),(authority,pristine)->{
                    var profile=managedRekeyProfile(entry.config,candidate,pending.managedRekey.review());
                    var result=HashRekeyMaintenance.applyManaged(entry.config.pipeline,candidate.pipeline,profile.maintenanceUrl(),
                            pending.id,pending.managedRekey.approval(),authority,pristine);
                    String code=String.valueOf(result.get("code"));
                    return new MaintenanceOutcome(code,LegacyJdbcOperations.rekeyCode("APPLIED").equals(code)?result:null);
                });
    }

    private void applyRouteCutover(String id,Entry entry,Operation pending)throws Exception{
        if(System.currentTimeMillis()<entry.routeCutoverRetryAt)return;
        ConfigurationVersions.Stored staged=versions.read(id,pending.routeCutoverVersion,pending.routeCutoverHash);
        TaskDefinition candidate=parseTask(staged.yaml);
        var lease = config.cluster==null ? null : ownerWorkerLease.launchGeneration();
        if(config.cluster!=null&&lease==null)return;
        if(pending.crossDatabaseRoute!=null){
            applyCrossDatabaseRoute(id,entry,pending,staged,candidate,lease);
            return;
        }
        var original = new AtomicBoolean();
        Map<String,Object> applied=null;String code;
        try {
            applied=RouteCutover.apply(entry.config.pipeline,candidate.pipeline,
                    stoppedMaintenanceAuthority(id,entry,pending,"ROUTE_CUTOVER_STOP_WORKER_REQUIRED",candidate,lease),
                    ()->original.set(true));
            if(config.cluster!=null&&!ownerWorkerLease.permitsStart(lease))return;
            code=String.valueOf(applied.get("code"));
        } catch(Exception failure){
            // An earlier attempt can have committed the new route. Preserve both claims until the original layout is proved.
            if(config.cluster!=null&&!original.get()
                    ||failure instanceof ControlStore.Fenced||failure instanceof ControlStore.Expired||failure instanceof ControlStore.Unavailable
                    ||failure instanceof RouteCutover.CommitUncertain
                    ||failure instanceof SQLException sql&&sql.getSQLState()!=null&&sql.getSQLState().startsWith("08")){
                entry.routeCutoverRetryAt=System.currentTimeMillis()+5000;
                entry.problem="ROUTE_CUTOVER_RECHECK_PENDING";
                return;
            }
            code=safeCode(failure);
        }
        completeRouteCutover(id,entry,pending,staged,candidate,applied,code,lease);
    }

    private boolean crossDatabaseRouteAvailable(){
        return config.cluster==null||ratisCrossDatabaseRouteAdmission!=null;
    }

    @FunctionalInterface
    private interface AdmittedMaintenance {
        MaintenanceOutcome execute(java.util.function.Consumer<Boolean> authority,
                                   java.util.function.Consumer<Boolean> pristine) throws Exception;
    }

    private record MaintenanceOutcome(String code, Map<String,Object> applied) {}

    private void runAdmittedMaintenance(String id,Entry entry,Operation pending,ConfigurationVersions.Stored staged,
                                        TaskDefinition candidate,ControlStore.Lease lease,RatisTaskAdmission admission,
                                        String stopCode,String retryCode,AdmittedMaintenance operation)throws Exception {
        var pristine=new AtomicBoolean();
        java.util.function.Consumer<Boolean> authority=recovering->{
            if(recovering)requireStoppedMaintenance(id,entry,pending,stopCode);
            else authorizeStoppedMaintenance(id,entry,pending,stopCode);
            if(config.cluster==null)return;
            if(admission==null||!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
            admission.require(entry.config,candidate,pending.id,lease);
            if(!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
        };
        MaintenanceOutcome outcome;
        try{
            outcome=operation.execute(authority,pristine::set);
            authority.accept(true);
        }catch(Exception failure){
            if(!pristine.get()||failure instanceof ControlStore.Fenced||failure instanceof ControlStore.Expired
                    ||failure instanceof ControlStore.Unavailable){
                entry.routeCutoverRetryAt=System.currentTimeMillis()+5000;
                entry.problem=retryCode;
                return;
            }
            outcome=new MaintenanceOutcome(safeCode(failure),null);
        }
        completeRouteCutover(id,entry,pending,staged,candidate,outcome.applied(),outcome.code(),lease);
    }

    private void applyCrossDatabaseRoute(String id,Entry entry,Operation pending,ConfigurationVersions.Stored staged,
                                        TaskDefinition candidate,ControlStore.Lease lease)throws Exception{
        runAdmittedMaintenance(id,entry,pending,staged,candidate,lease,ratisCrossDatabaseRouteAdmission,
                "CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED","CROSS_DATABASE_ROUTE_RECHECK_PENDING",(authority,pristine)->{
                    if(BucketExpansion.managedProfile(pending.crossDatabaseRoute)){
                        if(!Boolean.TRUE.equals(pending.crossDatabaseRouteRatisDecision)||!bucketExpansionRatisAvailable())
                            throw new ControlStore.Fenced();
                        var approval=BucketExpansion.readManaged(entry.config.pipeline,candidate.pipeline,pending.crossDatabaseRoute);
                        var state=ratisCrossDatabaseRouteCoordinator.open(entry.config,candidate,pending.id,pending.failureActorRevision,
                                pending.crossDatabaseRoute,lease);
                        var expansion=BucketExpansion.executeManaged(entry.config.pipeline,candidate.pipeline,
                                new BucketExpansion.ManagedApproval(approval.operationId(),approval.review().reviewSha256(),true),
                                state,()-> {
                                    try{authority.accept(state.read("intent")!=null);}
                                    catch(IOException unavailable){throw new ControlStore.Unavailable(unavailable);}
                                },step->{},pristine);
                        String code=expansion.code();
                        boolean succeeded=Set.of("BUCKET_EXPANSION_APPLIED","BUCKET_EXPANSION_ALREADY_APPLIED").contains(code);
                        return new MaintenanceOutcome(code,succeeded?crossDatabaseRouteSummary(expansion.operationId(),
                                pending.crossDatabaseRoute.documentSha256(),expansion.sequence()):null);
                    }
                    CrossDatabaseRouteExecution.Result result;
                    if(Boolean.TRUE.equals(pending.crossDatabaseRouteRatisDecision)){
                        if(ratisCrossDatabaseRouteCoordinator==null)throw new ControlStore.Fenced();
                        var state=ratisCrossDatabaseRouteCoordinator.open(entry.config,candidate,pending.id,pending.failureActorRevision,
                                pending.crossDatabaseRoute,lease);
                        result=CrossDatabaseRouteExecution.executeManaged(entry.config.pipeline,candidate.pipeline,
                                pending.crossDatabaseRoute,state,authority,pristine);
                    }else{
                        Path state=statePath.getParent().toRealPath().resolve(LegacyJdbcOperations.name("routeCutoverStateDirectory", "route-cutovers"));
                        try{Files.createDirectory(state,java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                                java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));}
                        catch(FileAlreadyExistsException present){/* The native coordinator verifies ownership and permissions. */}
                        result=CrossDatabaseRouteExecution.executeManaged(entry.config.pipeline,candidate.pipeline,
                                pending.crossDatabaseRoute,state,authority,pristine);
                    }
                    String code=result.state();
                    return new MaintenanceOutcome(code,"CROSS_DATABASE_ROUTE_APPLIED".equals(code)
                            ?crossDatabaseRouteSummary(result.operationId(),result.documentSha256(),result.sequence()):null);
                });
    }

    private static Map<String,Object> crossDatabaseRouteSummary(UUID operation,String documentSha256,long sequence){
        return Map.of("operationId",operation,"documentSha256",documentSha256,"sequence",sequence);
    }

    private synchronized void completeRouteCutover(String id,Entry entry,Operation pending,ConfigurationVersions.Stored staged,
                                                     TaskDefinition candidate,Map<String,Object> applied,String code,
                                                     ControlStore.Lease lease)throws Exception{
        if(closed||entries.get(id)!=entry||config.cluster!=null&&!ownerWorkerLease.permitsStart(lease))return;
        Registry next=copy();Control state=next.tasks.get(id);
        Operation op=state.operations.stream().filter(o->o.id.equals(pending.id)&&"PENDING".equals(o.status)).findFirst().orElseThrow();
        op.status=applied==null?"FAILED":"SUCCEEDED";op.code=code;op.finishedAt=Instant.now().toString();
        op.crossDatabaseRoute=null;
        op.crossDatabaseRouteRatisDecision=null;
        op.managedRekey=null;
        if(applied==null){persist(next);return;}
        op.result=applied;state.configurationVersion=staged.version.id;state.configurationHash=staged.hash;
        state.fingerprint=candidate.fingerprint();
        persist(next);
        Entry replacement=new Entry(staged.document,entry.configurationFile,candidate);
        entries.put(id,replacement);project(replacement);
    }
    synchronized Map<String,Object> updateConfiguration(String id,com.fasterxml.jackson.databind.JsonNode supplied,String revision,String request,AccessControl.Principal actor)throws Exception{
        currentActor(actor);
        ensureOpen();requestId(request);String signature=configurationSignature(id,revision,supplied);if(replay(request,signature,actor)!=null)return view(id);TaskDefinition next=candidate(id,supplied,revision);return commitConfiguration(id,next,revision,request,signature,actor,"EDIT_CONFIG");
    }
    private static String tuningSignature(TaskRequest request) throws Exception {
        return Codec.sha256("TASK_TUNING\n" + configurationSignature(request.taskId, request.revision, request.document));
    }

    synchronized Map<String, Object> tuneConfiguration(TaskRequest request, AccessControl.Principal supplied) throws Exception {
        ensureOpen();
        request.validate();
        if (!request.tuning() || config.cluster != null && !ratisManagedAccess())
            throw new Conflict("TASK_TUNING_PROFILE_UNSUPPORTED");
        var actor = currentPrincipal(supplied);
        if (!actor.operatesTask(request.taskId) || !nodeAllowed(actor)) throw new SecurityException("FORBIDDEN");
        requestId(request.requestId);
        String id = request.taskId;
        String signature = tuningSignature(request);
        if (replay(request.requestId, signature, actor) != null) return view(id);
        if (registry.tasks.get(id) == null || !registry.tasks.get(id).revision.equals(request.revision))
            throw new Conflict("REVISION_CHANGED");
        var saved = require(id);
        var draft = (com.fasterxml.jackson.databind.node.ObjectNode)
                documents.redact(document(saved.config), id, request.revision);
        var values = request.document;
        if (values.has("chunkSize")) draft.set("chunkSize", values.get("chunkSize"));
        if (values.has("pollIntervalMillis")) draft.set("pollIntervalMillis", values.get("pollIntervalMillis"));
        if (values.has("journalMaxBytes")) {
            var journal = draft.get("journal") instanceof com.fasterxml.jackson.databind.node.ObjectNode object
                    ? object : draft.putObject("journal");
            journal.set("maxBytes", values.get("journalMaxBytes"));
        }
        return commitConfiguration(id, candidate(id, draft, request.revision), request.revision,
                request.requestId, signature, actor, "TASK_TUNING");
    }

    private Map<String,Object> commitConfiguration(String id,TaskDefinition candidate,String revision,String request,String signature,AccessControl.Principal actor,String action)throws Exception{
        Entry entry=require(id);Control current=registry.tasks.get(id);if(!current.revision.equals(revision))throw new Conflict("REVISION_CHANGED");if(current.operations.stream().anyMatch(o->"PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");if("RUNNING".equals(current.desired)||entry.worker!=null&&entry.worker.alive())throw new Conflict("CONFIG_STOP_REQUIRED");
        if (config.cluster != null) {
            String refusal = io.github.rivomesh.cdc.MessageDestinationReservations.routeChange(entry.config.pipeline, candidate.pipeline);
            if (refusal != null) throw new Conflict(refusal);
        }
        Map<String,Object> differences=comparison(entry,candidate);if(Boolean.TRUE.equals(differences.get("migrationRequired")))throw new Conflict("CONFIG_MIGRATION_REQUIRED");if(!entry.busy.compareAndSet(false,true))throw new Conflict("TASK_BUSY");
        try{
            if (strictFixedMessageRoutes()) {
                PublicationHistoryEnrollments.requireUnchangedRoutes(entry.config.workerYaml, candidate.workerYaml);
                if (!noticeReservations(entry.config).equals(noticeReservations(candidate))) {
                    throw new Conflict(MessageRecoveryV1.NOTICE_RESERVATION_CREATE_ONLY);
                }
            }
            if(current.configurationVersion!=null)versions.read(id,current.configurationVersion,current.configurationHash);stop(entry);entry.config.closeLocalJournal();String parent=current.configurationVersion,parentHash=current.configurationHash;if(parent==null){ConfigurationVersions.Stored baseline=versions.create(id,entry.config.workerYaml,"IMPORT_BASELINE",null,null,null,null);parent=baseline.version.id;parentHash=baseline.hash;}
            ConfigurationVersions.Stored stored=versions.create(id,candidate.workerYaml,action,request,actor,parent,parentHash);Registry next=copy();Control state=next.tasks.get(id);state.revision=UUID.randomUUID().toString();state.configurationVersion=stored.version.id;state.configurationHash=stored.hash;state.configurationFile=entry.configurationFile.getFileName().toString();
            if (state.pendingFidelity && candidate.pipeline.fidelityPlan!=null) {
                state.pendingFidelity=false;
                state.fingerprint=candidate.fingerprint();
            }
            Operation op=new Operation();op.id=request;op.action=action;op.status="SUCCEEDED";op.code="CONFIG_UPDATED";op.finishedAt=Instant.now().toString();op.result=differences;if(actor!=null){op.actorId=actor.id;op.actorRole=actor.role.name();}state.operations.add(op);while(state.operations.size()>40)state.operations.remove(0);receipt(next,request,id,signature,actor);persist(next);Entry replacement=new Entry(stored.document,entry.configurationFile,candidate);replacement.database=entry.database;replacement.observedAt=entry.observedAt;replacement.statusAvailable=entry.statusAvailable;replacement.problem=entry.problem;entries.put(id,replacement);project(replacement);return view(id);
        }finally{if(entries.get(id)==entry)entry.busy.set(false);}
    }
    private static Map<String, MessageNoticePlanning.TopicReservation> noticeReservations(TaskDefinition task) {
        Map<String, MessageNoticePlanning.TopicReservation> reservations = new TreeMap<>();
        for (var target : task.pipeline.targets) {
            if (!target.physicalMessageTarget() || target.messaging.recoveryNotice == null) continue;
            var notice = target.messaging.recoveryNotice;
            reservations.put(target.id, new MessageNoticePlanning.TopicReservation(notice.reservationId, task.jobId,
                    target.id, notice.controlTopic, notice.clusterSha256, notice.topicId));
        }
        return reservations;
    }

    private String reference(String id,Control state,ConfigurationVersions.Stored stored){return stored.version.id+"."+documents.signature("history\n"+id+"\n"+state.configurationVersion+"\n"+stored.version.id+"\n"+stored.hash);}
    private ConfigurationVersions.Stored resolveReference(String id,Control state,String reference)throws Exception{
        if(reference==null||reference.length()!=101||reference.charAt(36)!='.')throw new Conflict("CONFIG_HISTORY_CHANGED");ConfigurationVersions.Stored stored=versions.read(id,reference.substring(0,36),null);String expected=reference(id,state,stored);if(!MessageDigest.isEqual(reference.getBytes(StandardCharsets.US_ASCII),expected.getBytes(StandardCharsets.US_ASCII)))throw new Conflict("CONFIG_HISTORY_CHANGED");return stored;
    }
    synchronized Map<String,Object> configurationHistory(String id,String cursor)throws Exception{
        require(id);Control state=registry.tasks.get(id);Map<String,Object> result=new LinkedHashMap<>();List<Map<String,Object>> items=new ArrayList<>();result.put("versions",items);if(state.configurationVersion==null)return result;ConfigurationVersions.Stored stored=cursor==null?versions.read(id,state.configurationVersion,state.configurationHash):resolveReference(id,state,cursor);Set<String> seen=new HashSet<>();
        for(int i=0;stored!=null&&i<20;i++){if(!seen.add(stored.version.id))throw new IOException("CONFIG_VERSION_CORRUPT");ConfigurationVersions.Version v=stored.version;Map<String,Object> item=new LinkedHashMap<>();item.put("version",v.id);item.put("reference",reference(id,state,stored));item.put("createdAt",v.createdAt);item.put("action",v.action);item.put("actorId",v.actorId);item.put("actorRole",v.actorRole);items.add(item);stored=v.parent==null?null:versions.read(id,v.parent,v.parentHash);}
        if(stored!=null)result.put("nextCursor",reference(id,state,stored));return result;
    }
    synchronized Map<String,Object> previewRestoreConfiguration(String id,String selected,String revision)throws Exception{ensureOpen();Entry entry=require(id);Control state=registry.tasks.get(id);if(!state.revision.equals(revision))throw new Conflict("REVISION_CHANGED");ConfigurationVersions.Stored stored=resolveReference(id,state,selected);TaskDefinition candidate=parseTask(stored.yaml);validateTask(candidate,id);return comparison(entry,candidate);}
    synchronized Map<String,Object> restoreConfiguration(String id,String selected,String revision,String request,AccessControl.Principal actor)throws Exception{
        currentActor(actor);
        ensureOpen();requestId(request);String signature=restoreSignature(id,revision,selected);if(replay(request,signature,actor)!=null)return view(id);require(id);Control state=registry.tasks.get(id);if(!state.revision.equals(revision))throw new Conflict("REVISION_CHANGED");ConfigurationVersions.Stored stored=resolveReference(id,state,selected);TaskDefinition candidate=parseTask(stored.yaml);if(!id.equals(candidate.jobId))throw new Conflict("CONFIG_TASK_ID_CHANGED");validateTask(candidate,id);return commitConfiguration(id,candidate,revision,request,signature,actor,"RESTORE_CONFIG");
    }
    private static String recoveryCancelSignature(TaskRequest request)throws Exception{
        return Codec.sha256("RECOVERY_CANCEL\n"+request.taskId+"\n"+request.revision+"\n"+request.reference);
    }
    synchronized Map<String,Object> cancelRecovery(TaskRequest supplied,AccessControl.Principal actor)throws Exception{
        ensureOpen();
        TaskRequest request=supplied.snapshot();
        if(!request.recoveryCancel())throw new IllegalArgumentException("ACTION_INVALID");
        currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(request.taskId))throw new SecurityException("FORBIDDEN");
        return cancelAuthorizedRecovery(request,actor);
    }

    private Map<String,Object> cancelAuthorizedRecovery(TaskRequest request,AccessControl.Principal actor)throws Exception {
        if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
        String signature=recoveryCancelSignature(request);
        if(replay(request.requestId,signature,actor)!=null)return view(request.taskId);
        require(request.taskId);
        Registry next=copy();
        Control task=next.tasks.get(request.taskId);
        if(!task.revision.equals(request.revision))throw new Conflict("REVISION_CHANGED");
        Operation parent=task.operations.stream().filter(op->request.reference.equals(op.id)&&TaskRequest.cancellableRecovery(op.action))
                .findFirst().orElseThrow(()->new Conflict("CANCEL_SCOPE_CHANGED"));
        if(parent.cancelRequested)throw new Conflict("CANCEL_ALREADY_REQUESTED");
        boolean running="PENDING".equals(parent.status);
        parent.cancelRequested=running;
        Operation cancel=new Operation();
        cancel.id=request.requestId;
        cancel.action=request.action;
        cancel.status="SUCCEEDED";
        cancel.code=running?"RECOVERY_CANCEL_REQUESTED":"PARENT_ALREADY_TERMINAL";
        cancel.actorId=actor.id;
        cancel.actorRole=actor.role.name();
        cancel.finishedAt=Instant.now().toString();
        cancel.result.put("subjectId",parent.id);
        task.operations.add(cancel);
        while(task.operations.size()>40)task.operations.remove(0);
        task.revision=UUID.randomUUID().toString();
        receipt(next,request.requestId,request.taskId,signature,actor);
        persist(next);
        AtomicBoolean cancellation=recoveryCancellations.get(request.taskId);
        if(running&&cancellation!=null)cancellation.set(true);
        return view(request.taskId);
    }
    public synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount) throws Exception {
        return command(id,action,revision,request,errorCount,null);
    }
    public synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,compensation,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,compensation,correction,null,null);
    }
    synchronized Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,
                                            AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,
                                            SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction,
                                            String captureDigest,CaptureExclusionRequest captureExclusion) throws Exception {
        return command(id,action,revision,request,errorCount,subscription,actor,validation,repair,commit,skip,gap,
                compensation,correction,captureDigest,captureExclusion,null);
    }

    private Map<String,Object> command(String id,String action,String revision,String request,long errorCount,String subscription,
                                            AccessControl.Principal actor,ValidationRequest validation,RepairRequest repair,CommitRequest commit,
                                            SkipRequest skip,GapVerificationRequest gap,CompensationRequest compensation,CorrectionRequest correction,
                                            String captureDigest,CaptureExclusionRequest captureExclusion,
                                            TenantDirectory.SessionScope tenantSession) throws Exception {
        currentActor(actor);
        if (actor != null && config.cluster == null && actor.managedNavigation() && !currentPrincipal(actor).operatesTask(id))
            throw new SecurityException("FORBIDDEN");
        ensureOpen();requestId(request);
        if (inactiveOwner(id) != null) throw new Conflict("TENANT_INACTIVE");
        boolean authorizedAdmin=actor!=null && (tenantSession==null ? actor.administers()
                : tenantReviewAction(action) || SourceDdlRoutes.forAction(action)!=null);
        boolean correcting="CORRECTION_EXECUTE".equals(action);
        boolean migratingJournal=TaskRequest.journalMigration(action);
        var topologyAction = SourceCaptureRecovery.topologyAction(action);
        boolean acceptingTopologyRisk = topologyAction != null;
        if (acceptingTopologyRisk && (actor == null || !authorizedAdmin || !actor.task(id)))
            throw new SecurityException("FORBIDDEN");
        if(migratingJournal&&(actor==null||!authorizedAdmin||!actor.task(id)))throw new SecurityException("FORBIDDEN");
        if(correcting){
            if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
            if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(correction==null)throw new IllegalArgumentException("CORRECTION_APPROVAL_REQUIRED");
            correction=Model.JSON.readValue(Model.JSON.writeValueAsBytes(correction),CorrectionRequest.class);
            correction.validate(false,true);
        }else if(correction!=null)throw new IllegalArgumentException("CORRECTION_ACTION_REQUIRED");
        boolean compensating=CompensationRequest.handles(action);
        if (compensating) {
            if (!skipRecoveryEnabled()) throw new Conflict("SKIP_DISABLED");
            if (actor==null||!authorizedAdmin||!actor.task(id)) throw new SecurityException("FORBIDDEN");
            if (compensation==null) throw new IllegalArgumentException("COMPENSATION_APPROVAL_INVALID");
            compensation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(compensation),CompensationRequest.class);
            compensation.validate(action);
        } else if (compensation!=null) throw new IllegalArgumentException("COMPENSATION_ACTION_REQUIRED");
        boolean gapping=Arrays.asList("GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE").contains(action);
        if(gapping||"GAP_VERIFY_CANCEL".equals(action)){if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        if(gapping){if(gap==null)throw new IllegalArgumentException("GAP_VERIFICATION_REQUEST_INVALID");gap=Model.JSON.readValue(Model.JSON.writeValueAsBytes(gap),GapVerificationRequest.class);gap.validate("GAP_VERIFY_EXECUTE".equals(action));}else if(gap!=null)throw new IllegalArgumentException("GAP_VERIFICATION_ACTION_REQUIRED");
        boolean retaining="CAPTURE_RETAIN".equals(action);
        if(retaining){
            if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null||captureDigest==null||!captureDigest.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("CAPTURE_EVIDENCE_REQUEST_INVALID");
        }
        var sourceDdl = SourceDdlRoutes.forAction(action);
        if(sourceDdl!=null){
            if(actor==null||!authorizedAdmin||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null)throw new IllegalArgumentException(sourceDdl.invalidRequest());
            sourceDdl.validateApproval(captureDigest,request);
        }
        boolean excluding="CAPTURE_EXCLUDE".equals(action);
        if(excluding){
            if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");
            if(errorCount<0||subscription!=null||captureExclusion==null)
                throw new IllegalArgumentException("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
            captureExclusion.validate();
        }else if(captureExclusion!=null)throw new IllegalArgumentException("CAPTURE_EXCLUSION_ACTION_REQUIRED");
        boolean reviewing="FAILURE_REVIEW".equals(action);
        boolean messageReceiptReview=TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION.equals(action);
        if(messageReceiptReview){
            if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");
            boolean routedByRatis = config.cluster != null && config.cluster.ratis != null
                    && config.cluster.ratis.commandKey != null && ownerRequests.contains(request);
            if(config.cluster==null||!config.cluster.sharedTasks&&!routedByRatis)throw new Conflict("GLOBAL_RECOVERY_RECEIPTS_REQUIRED");
            if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
            TaskRequest.validateMessageReceiptScope(revision,subscription,errorCount);
        }
        boolean confirming="CONFIRM_COMMIT".equals(action);
        boolean skipping=Arrays.asList("SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL").contains(action);
        if(skipping){if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");if(skip==null)throw new IllegalArgumentException("SKIP_REQUEST_INVALID");skip=Model.JSON.readValue(Model.JSON.writeValueAsBytes(skip),SkipRequest.class);skip.validate(action);}
        else if(skip!=null)throw new IllegalArgumentException("SKIP_ACTION_REQUIRED");
        if(confirming){if(!commitRecoveryEnabled())throw new Conflict("FAILURE_ACK_DISABLED");if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");if(commit==null)throw new IllegalArgumentException("FAILURE_ACK_REQUEST_INVALID");commit=Model.JSON.readValue(Model.JSON.writeValueAsBytes(commit),CommitRequest.class);commit.validate();}
        else if(commit!=null)throw new IllegalArgumentException("FAILURE_ACK_ACTION_REQUIRED");
        if(reviewing){if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        boolean repairing=Arrays.asList("REPAIR_PLAN","REPAIR_EXECUTE").contains(action);
        if(repairing||"REPAIR_CANCEL".equals(action)){if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");}
        if(repairing){if(repair==null)throw new IllegalArgumentException("REPAIR_OPTIONS_REQUIRED");repair=Model.JSON.readValue(Model.JSON.writeValueAsBytes(repair),RepairRequest.class);repair.validate("REPAIR_EXECUTE".equals(action));}
        else if(repair!=null)throw new IllegalArgumentException("REPAIR_ACTION_REQUIRED");
        boolean validating=Arrays.asList("VALIDATE","VALIDATE_RETRY").contains(action);
        if(!TaskRequest.archivalAction(action)&&!correcting&&!compensating&&!messageReceiptReview&&sourceDdl==null&&!migratingJournal&&!acceptingTopologyRisk&&!Arrays.asList("START","STOP","PAUSE","RESUME","CHECK","RESUME_TARGET","VALIDATE","VALIDATE_RETRY","VALIDATE_CANCEL","REPAIR_PLAN","REPAIR_EXECUTE","REPAIR_CANCEL","FAILURE_REVIEW","CAPTURE_RETAIN","CAPTURE_EXCLUDE","CONFIRM_COMMIT","SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","GAP_VERIFY_CANCEL").contains(action))throw new IllegalArgumentException("ACTION_INVALID");
        if("VALIDATE_CANCEL".equals(action)&&(actor==null||!authorizedAdmin||!actor.task(id)))throw new SecurityException("FORBIDDEN");
        if(validating){if(actor==null||!authorizedAdmin||!actor.task(id))throw new SecurityException("FORBIDDEN");if(validation==null)throw new IllegalArgumentException("VALIDATION_OPTIONS_REQUIRED");validation=Model.JSON.readValue(Model.JSON.writeValueAsBytes(validation),ValidationRequest.class);validation.validate("VALIDATE_RETRY".equals(action));}
        else if(validation!=null)throw new IllegalArgumentException("VALIDATION_ACTION_REQUIRED");
        String signature=actionSignature(id,action,revision,errorCount,subscription,validation,repair,commit,skip,gap,compensation,correction,captureDigest,captureExclusion);
        if (replay(request, signature, actor) != null) {
            if (TaskRequest.DELETE_ARCHIVED_TASK.equals(action) && deleted(id)) return deletedTaskView(id);
            return view(id);
        }
        Entry e=require(id);
        if ("RESUME".equals(action) && e.replayBusy()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
        if (e.ratisHandoff) throw new Conflict("TASK_BUSY");
        Control current=registry.tasks.get(id);
        if(!current.revision.equals(revision))throw new Conflict("REVISION_CHANGED");
        if (TaskRequest.archivalAction(action)) {
            return updateArchival(id, action, request, signature, actor, e, current);
        }
        if ("ARCHIVED".equals(current.desired)) throw new Conflict("TASK_ARCHIVED");
        if (current.pendingFidelity && Set.of("START","RESUME","RESUME_TARGET").contains(action))
            throw new Conflict("FIDELITY_PLAN_REQUIRED");
        if("GAP_VERIFY_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.gap!=null).findFirst().orElseThrow(()->new Conflict("GAP_VERIFICATION_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("GAP_VERIFICATION_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="GAP_VERIFICATION_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("subjectId",pending.gapPlanId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if("REPAIR_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.repair!=null).findFirst().orElseThrow(()->new Conflict("REPAIR_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("REPAIR_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="REPAIR_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("subjectId",pending.repair.planId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if("VALIDATE_CANCEL".equals(action)){
            Registry next=copy();Control state=next.tasks.get(id);Operation pending=state.operations.stream().filter(o->"PENDING".equals(o.status)&&o.validation!=null).findFirst().orElseThrow(()->new Conflict("VALIDATION_NOT_RUNNING"));if(pending.cancelRequested)throw new Conflict("VALIDATION_CANCEL_ALREADY_REQUESTED");pending.cancelRequested=true;state.revision=UUID.randomUUID().toString();
            Operation cancel=new Operation();cancel.id=request;cancel.action=action;cancel.status="SUCCEEDED";cancel.code="VALIDATION_CANCEL_REQUESTED";cancel.finishedAt=Instant.now().toString();cancel.actorId=actor.id;cancel.actorRole=actor.role.name();cancel.result.put("reportId",pending.validation.reportId);cancel.result.put("subjectId",pending.validation.reportId);state.operations.add(cancel);receipt(next,request,id,signature,actor);persist(next);Thread thread=operationThreads.get(id);if(thread!=null)thread.interrupt();return view(id);
        }
        if(current.operations.stream().anyMatch(o -> "PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");
        if (acceptingTopologyRisk && (!e.config.pipeline.effectiveSourceType().equals(topologyAction.product())
                || !e.statusAvailable || !topologyPermissionFailure(e,errorCount)))
            throw new Conflict(topologyAction.staleCode());
        if(migratingJournal){
            if(!stoppedMaintenanceAvailable()||!action.equals(journalMigrationAction(e.config.pipeline)))
                throw new Conflict("JOURNAL_OBJECT_MIGRATION_PROFILE_UNSUPPORTED");
            if(!"STOPPED".equals(current.desired)||e.worker!=null)
                throw new Conflict("JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED");
        }
        if(validating&&"VALIDATE".equals(action)){
            if (!supportsCommonCut(e.config.pipeline)) throw new Conflict("SOURCE_CONSISTENT_READ_UNSUPPORTED");
            Set<String> allowed=new HashSet<>();
            for(PipelineConfig.Target target:e.config.pipeline.targets)
                if(target.product.jdbcSink())allowed.add(target.id);
            if(!allowed.containsAll(validation.targets))throw new Conflict("VALIDATION_TARGET_PROTOCOL_UNSUPPORTED");
            if(e.worker==null||!e.worker.alive()||!"RUNNING".equals(current.desired))throw new Conflict("VALIDATION_WORKER_REQUIRED");
            validation.reportId=UUID.randomUUID().toString();
        }
        if(repairing){
            if("REPAIR_EXECUTE".equals(action)&&!"PAUSED".equals(current.desired))throw new Conflict("REPAIR_REQUIRES_PAUSED");
            if("REPAIR_PLAN".equals(action))repair.planId=UUID.randomUUID().toString();
        }
        if((reviewing||confirming||skipping||gapping||compensating||correcting||Arrays.asList("RESUME","RESUME_TARGET").contains(action))&&errorCount<0)throw new IllegalArgumentException("ERROR_GENERATION_REQUIRED");
        if((reviewing||confirming||skipping||gapping||compensating||correcting||"RESUME_TARGET".equals(action))&&(subscription==null||e.config.pipeline.targets.stream().noneMatch(t->t.id.equals(subscription))))throw new IllegalArgumentException("SUBSCRIPTION_REQUIRED");
        if(confirming&&!"PAUSED".equals(current.desired))throw new Conflict("FAILURE_ACK_REQUIRES_PIPELINE_PAUSED");
        if(skipping&&!"PAUSED".equals(current.desired))throw new Conflict("SKIP_REQUIRES_PIPELINE_PAUSED");
        if(correcting&&!"PAUSED".equals(current.desired))throw new Conflict("CORRECTION_REQUIRES_PIPELINE_PAUSED");
        if(compensating&&!"PAUSED".equals(current.desired))throw new Conflict("COMPENSATION_REQUIRES_PIPELINE_PAUSED");
        if(gapping&&!"PAUSED".equals(current.desired))throw new Conflict("SKIP_REQUIRES_PIPELINE_PAUSED");
        if(messageReceiptReview){
            if(e.config.pipeline.targets.stream().noneMatch(t->t.id.equals(subscription)&&t.physicalMessageTarget()))
                throw new Conflict(MessageRecoveryV1.RECOVERY_TARGET_UNSUPPORTED);
            if(!"PAUSED".equals(current.desired))throw new Conflict(MessageRecoveryV1.RECOVERY_REQUIRES_PIPELINE_PAUSED);
        }
        Registry next=copy();Control state=next.tasks.get(id);state.revision=UUID.randomUUID().toString();
        Operation op=new Operation();op.id=request;op.action=action;op.errorCount=errorCount;op.subscriptionId=subscription;op.validation=validation;op.repair=repair;op.commit=commit;op.skip=skip;op.gap=gap;op.compensation=compensation;op.correction=correction;if(actor!=null){op.actorId=actor.id;op.actorRole=actor.role.name();}state.operations.add(op);
        if(tenantSession!=null) {
            op.tenantSession=tenantSession;
            op.failureActorRevision=accounts().revision;
        }
        if(migratingJournal)op.failureActorRevision=accounts().revision;
        if(acceptingTopologyRisk)op.failureActorRevision=accounts().revision;
        if(retaining||excluding){
            var nativeScope = excluding ? captureExclusion.nativeScope() : null;
            if (nativeScope != null) {
                if (!nativeScope.eligible().test(e.config.pipeline)) throw new Conflict(nativeScope.unavailableCode());
            } else if (!e.config.pipeline.supportsRetainedTransactionReview()) {
                var archive = DatabaseSources.retainedArchive(e.config.pipeline.effectiveSourceType());
                throw new Conflict(archive == null
                        ? DatabaseSources.defaultV1Error("archiveUnavailable", "SOURCE_RETAINED_ARCHIVE_UNAVAILABLE")
                        : archive.unavailableCode());
            }
            op.captureBoundaryHash=captureDigest;op.captureExclusion=captureExclusion;op.failureActorRevision=accounts().revision;
        }
        if(sourceDdl!=null){
            if (sourceDdl.providerOwned()) {
                if (!SourceDdlRecovery.supports(e.config.pipeline, sourceDdl.action()))
                    throw new Conflict(SourceDdlRecovery.unsupportedCodeForAction(sourceDdl.action()));
            } else {
                var workflow = SourceSchemaWorkflows.forAction(sourceDdl.action());
                if (!workflow.supports(e.config.pipeline)) throw new Conflict(workflow.unsupportedCode());
            }
            op.sourceDdlPlan(sourceDdl.planProperty(),captureDigest);
            op.failureActorRevision=accounts().revision;
        }
        if(reviewing){op.failureEvidenceId=UUID.randomUUID().toString();op.failureActorRevision=accounts().revision;op.result.put("configurationRevision",revision);}
        if(messageReceiptReview)op.failureActorRevision=accounts().revision;
        if(correcting){op.failureEvidenceId=correction.evidenceId;op.failureActorRevision=accounts().revision;}
        if(compensating){op.failureEvidenceId=compensation.evidenceId;op.failureActorRevision=accounts().revision;}
        if(confirming){op.failureEvidenceId=commit.evidenceId;op.failureActorRevision=accounts().revision;}
        if(gapping){op.gapPlanId="GAP_VERIFY_PLAN".equals(action)?request:gap.planId;op.failureActorRevision=accounts().revision;}
        if(skipping){op.skipPlanId="SKIP_TRANSACTION".equals(action)?request:skip.planId;op.failureActorRevision=accounts().revision;if("SKIP_TRANSACTION".equals(action))op.failureEvidenceId=skip.evidenceId;}
        while(state.operations.size()>40)state.operations.remove(0);
        if("STOP".equals(action))state.desired="STOPPED";
        if("PAUSE".equals(action))state.desired="PAUSED";
        if ("STOP".equals(action) || "PAUSE".equals(action)) state.topologyRisk=null;
        receipt(next,request,id,signature,actor);persist(next);
        if(acceptingTopologyRisk || Arrays.asList("START","RESUME","RESUME_TARGET").contains(action)){e.exits=0;e.retryAt=0;}
        if("START".equals(action)&&e.sourceStartBlocked){
            e.sourceStartBlocked=false;e.workerDiagnostic=null;
        }
        return view(id);
    }
    private Map<String,Object> updateArchival(String id, String action, String request, String signature,
                                              AccessControl.Principal actor, Entry entry, Control current) throws Exception {
        if (actor == null || !actor.administers() || !actor.task(id) || !nodeAllowed(actor)) {
            throw new SecurityException("FORBIDDEN");
        }
        return applyArchival(id,action,request,signature,actor,entry,current);
    }

    private Map<String,Object> applyArchival(String id,String action,String request,String signature,
                                              AccessControl.Principal actor,Entry entry,Control current) throws Exception {
        boolean archive = TaskRequest.ARCHIVE_TASK.equals(action);
        boolean delete = TaskRequest.DELETE_ARCHIVED_TASK.equals(action);
        if (archive && (!"STOPPED".equals(current.desired) || entry.worker != null)) {
            throw new Conflict("TASK_ARCHIVE_STOP_REQUIRED");
        }
        if (!archive && !"ARCHIVED".equals(current.desired)) throw new Conflict("TASK_NOT_ARCHIVED");
        if (current.operations.stream().anyMatch(op -> "PENDING".equals(op.status))) {
            throw new Conflict("OPERATION_PENDING");
        }

        Registry next = copy();
        Control state = next.tasks.get(id);
        String time = Instant.now().toString();
        state.revision = UUID.randomUUID().toString();
        if (archive) {
            state.desired = "ARCHIVED";
            state.archivedAt = time;
            state.archivedBy = actor.id;
        } else if (delete) {
            state.desired = "DELETED";
            state.deletedAt = time;
        } else {
            state.desired = "STOPPED";
            state.archivedAt = null;
            state.archivedBy = null;
        }

        Operation op = new Operation();
        op.id = request;
        op.action = action;
        op.status = "SUCCEEDED";
        op.code = switch (action) {
            case TaskRequest.ARCHIVE_TASK -> "TASK_ARCHIVED";
            case TaskRequest.DELETE_ARCHIVED_TASK -> "TASK_DELETED";
            default -> "TASK_ARCHIVE_RESTORED";
        };
        op.finishedAt = time;
        op.actorId = actor.id;
        op.actorRole = actor.role.name();
        state.operations.add(op);
        while (state.operations.size() > 40) state.operations.remove(0);
        receipt(next, request, id, signature, actor);
        persist(next);
        return delete ? deletedTaskView(id) : view(id);
    }

    private boolean deleted(String id) {
        Control state = registry.tasks.get(id);
        return state != null && "DELETED".equals(state.desired);
    }

    private Map<String,Object> deletedTaskView(String id) {
        Control state = registry.tasks.get(id);
        return Map.of("id", id, "revision", state.revision, "desired", state.desired, "deletedAt", state.deletedAt);
    }

    // The existing worker observation cycle publishes one immutable snapshot for all tabs.
    record ConsoleTask(boolean failed, List<?> fields) {}
    private volatile Map<String, ConsoleTask> consoleSnapshot = Map.of();

    Map<String, ConsoleTask> consoleSnapshot() { return consoleSnapshot; }

    private void publishConsoleSnapshot() {
        var next = new HashMap<String, ConsoleTask>();
        entries.forEach((id, entry) -> {
            if (deleted(id)) return;
            var task = registry.tasks.get(id);
            var db = entry.database;
            var op = task.operations.isEmpty() ? null : task.operations.getLast();
            boolean failed = task.archivedAt == null && ("ERROR".equals(db.get("run_state"))
                    || "CRASH_LOOP".equals(entry.workerState) || "START_BLOCKED".equals(entry.workerState));
            next.put(id, new ConsoleTask(failed, Arrays.asList(task.revision, task.desired, task.archivedAt, entry.workerState, entry.schemaReplay,
                    entry.problem, entry.statusAvailable, op == null ? null : op.id, op == null ? null : op.status,
                    db.get("run_state"), db.get("phase"), db.get("error_code"), db.get("applied_sequence"),
                    db.get("captured_sequence"), db.get("snapshot_rows"), db.get("completed_tables"),
                    db.get("pending_transactions"), db.get("snapshotAcknowledgments"), db.get("snapshotAcknowledgedRows"))));
        });
        unavailableConnectors.forEach((id, entry) -> {
            if (!deleted(id)) next.put(id, new ConsoleTask(false, List.of()));
        });
        if (!next.equals(consoleSnapshot)) consoleSnapshot = Map.copyOf(next);
    }

    // Persist the fence before lease recovery and before dispatching work on each owner.
    synchronized void stopInactiveTenants(AccountDirectory.State state) throws IOException {
        Registry next = null;
        for (var assignment : state.tenantOwners) {
            if (assignment.resource().kind() != TenantOwnership.Kind.TASK) continue;
            var owner = state.tenants.get(assignment.tenant());
            if (owner != null && owner.status() == TenantDirectory.Status.ACTIVE) continue;
            String id = assignment.resource().id();
            var control = registry.tasks.get(id);
            if (control == null || !"RUNNING".equals(control.desired)) continue;
            if (next == null) next = copy();
            next.tasks.get(id).desired = "STOPPED";
        }
        if (next != null) persist(next);
    }

    private void schedule() {
        List<Map.Entry<String,Entry>> tasks;
        synchronized(this){if(closed)return;try{flushAudit();}catch(AuditStore.Unavailable ignored){}tasks=entries.entrySet().stream().filter(task->!deleted(task.getKey())).toList();
            publishConsoleSnapshot();
        }
        observeWorkspaceNode();
        final AccountDirectory.State shared;
        try {
            shared = !tasks.isEmpty() && (sharedAccess != null || config.ratisManagedAccess())
                    ? accounts() : null;
            if (shared != null) stopInactiveTenants(shared);
        } catch (Exception unavailable) {
            for (var task : tasks) task.getValue().problem = safeCode(unavailable);
            return;
        }
        for(Map.Entry<String,Entry> task:tasks)if(task.getValue().busy.compareAndSet(false,true)) {
            try {
                boolean validation, replay;
                synchronized(this){
                    Control control = registry.tasks.get(task.getKey());
                    if (control == null) { task.getValue().busy.set(false); continue; }
                    replay = "RUNNING".equals(control.desired) && automaticSchemaReplayDue(task.getValue())
                            && control.operations.stream().noneMatch(o -> "PENDING".equals(o.status));
                    validation=control.operations.stream().anyMatch(o->"PENDING".equals(o.status)&&(TaskRequest.journalMigration(o.action)||SourceDdlRoutes.forAction(o.action)!=null||Arrays.asList("VALIDATE","VALIDATE_RETRY","REPAIR_PLAN","REPAIR_EXECUTE","FAILURE_REVIEW","CAPTURE_RETAIN","CAPTURE_EXCLUDE",ROUTE_CUTOVER,MANAGED_REKEY,TARGET_ADDITION,"CONFIRM_COMMIT","SKIP_TRANSACTION","SKIP_RETRY","SKIP_RECOVER","SKIP_CANCEL","GAP_VERIFY_PLAN","GAP_VERIFY_EXECUTE","COMPENSATION_PLAN","COMPENSATION_EXECUTE","CORRECTION_EXECUTE",ValidationArchive.COPY,ValidationArchive.RESTORE,ValidationArchive.RECLAIM,TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION).contains(o.action)));}
                executorFor(validation,replay).execute(() -> {
                try {
                    WorkerJdbcTrust.withFiles(managedFiles, () -> {
                        reconcile(task.getKey(), task.getValue(),shared,replay);
                        return null;
                    });
                }
                catch(Exception e){task.getValue().problem=safeCode(e);}
                finally{task.getValue().busy.set(false);}
            }); } catch(RejectedExecutionException e){task.getValue().busy.set(false);}
        }
    }
    ExecutorService executorFor(boolean validation, boolean replay) {
        return validation ? validations : replay ? automaticReplays : controls;
    }

    private void observeWorkspaceNode() {
        WorkspaceMetrics metrics = workspaceMetrics;
        String id = workspaceMetricsNodeId;
        if (closed || metrics == null || id == null) return;
        try { metrics.observeLocalNode(id, managementRole(), nodeObservations()); }
        catch (RuntimeException unavailable) { /* Optional telemetry does not affect Worker scheduling. */ }
    }

    private ProcessRole managementRole() {
        return "AGENT".equals(nodeRole()) ? ProcessRole.AGENT : ProcessRole.CONTROLLER;
    }

    private void recordManagementStart() {
        if (workspaceMetrics != null && workspaceMetricsNodeId != null && managementStartRecorded.compareAndSet(false, true)) {
            recordManagementLifecycle(ProcessEvent.START_ATTEMPT);
        }
    }

    void recordManagementReady() {
        recordManagementStart();
        recordManagementLifecycle(ProcessEvent.READY);
    }

    void recordManagementStartFailure() { recordManagementLifecycle(ProcessEvent.START_FAILED); }

    private void recordManagementLifecycle(ProcessEvent event) {
        var metrics = workspaceMetrics;
        String node = workspaceMetricsNodeId;
        if (metrics == null || node == null) return;
        try { metrics.observeLifecycle(new Lifecycle(node, managementRole(), null, null, managementAttempt, event, Instant.now(), null)); }
        catch (RuntimeException unavailable) { /* Optional telemetry. */ }
    }

    private HistoricalMetrics.Subject workerRuntimeSubject(String taskId) {
        var scoped = taskWorkspaceMetrics;
        var subject = WorkspaceMetrics.workerSubject(taskId);
        if (scoped == null) return subject;
        try {
            var proof = scoped.current(taskId);
            return proof == null ? subject : WorkspaceMetrics.assignedSubject(subject, proof.assignment().id());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception unavailable) {
            return null;
        }
    }

    private void recordWorkerLifecycle(Entry entry, ProcessEvent event, Instant time, Integer exitCode) {
        var metrics = workspaceMetrics;
        var runtime = entry.workerRuntime;
        String node = workspaceMetricsNodeId;
        if (metrics == null || runtime == null || node == null) return;
        try {
            String partition = runtime.subject == null ? null : runtime.subject.generation();
            metrics.observeLifecycle(new Lifecycle(node, ProcessRole.WORKER, entry.config.jobId, partition, runtime.attempt,
                    event, time, exitCode));
        } catch (RuntimeException unavailable) { /* Optional telemetry. */ }
    }

    private void observeWorkerRuntime(Entry entry) {
        var metrics = workspaceMetrics;
        var runtime = entry.workerRuntime;
        if (metrics == null || runtime == null || entry.worker == null) return;
        try {
            Instant readyAt = entry.worker.readyAt();
            if (!runtime.readyRecorded && readyAt != null) {
                recordWorkerLifecycle(entry, ProcessEvent.READY, readyAt, null);
                runtime.readyRecorded = true;
            }
            metrics.observeWorker(runtime.subject, entry.worker.jvmSample());
        } catch (RuntimeException unavailable) { /* Optional telemetry. */ }
    }
    private void reconcile(String id,Entry entry,AccountDirectory.State shared, boolean replay) throws Exception {
        // Paused/status/CLI access must not repeatedly replace embedded automatic-server endpoints.
        synchronized(this){if(closed||deleted(id))return;}
        entry.waitingForWorkerSlot=false;
        Operation pending;String desired;
        synchronized(this){Control c=registry.tasks.get(id);desired=c.desired;pending=c.operations.stream().filter(o -> "PENDING".equals(o.status)).findFirst().orElse(null);}
        // A newly submitted command must run on its own executor on the next poll.
        if (replay && (pending != null || !"RUNNING".equals(desired))) return;
        if(pending!=null&&TARGET_ADDITION.equals(pending.action)){
            applyTargetAddition(id,entry,pending);
            return;
        }
        if(pending!=null&&MANAGED_REKEY.equals(pending.action)){
            applyManagedRekey(id,entry,pending);
            return;
        }
        if(pending!=null&&ROUTE_CUTOVER.equals(pending.action)){
            applyRouteCutover(id,entry,pending);
            return;
        }
        if(pending==null||!TaskRequest.MIGRATE_LOCAL_JOURNAL.equals(pending.action))entry.config.holdExistingLocalJournal();
        if(entry.projectionPending)project(entry);
        if(pending!=null) {
            String code="OK";Map<String,Object> result=new LinkedHashMap<>();Exception failure=null;
            var pendingTopology = SourceCaptureRecovery.topologyAction(pending.action);
            MessageReceiptReview.Observation messageReceiptReview=null;
            boolean cancellableRecovery=TaskRequest.cancellableRecovery(pending.action);
            boolean recoveryCancelled=false;
            AtomicBoolean cancellation=new AtomicBoolean();
            try {
                if (!"STOP".equals(pending.action) && ratisTaskAdmission != null) {
                    if (!ownerWorkerLease.permitsStart()) return;
                    if (!"CHECK".equals(pending.action) && !confirmRatisTask(entry)) return;
                }
                if(cancellableRecovery){
                    synchronized(this){
                        if(closed)return;
                        recoveryCancelled=registry.tasks.get(id).operations.stream()
                                .anyMatch(op->pending.id.equals(op.id)&&op.cancelRequested);
                        if(recoveryCancelled&&System.currentTimeMillis()<entry.recoveryReceiptRetryAt)return;
                        recoveryCancellations.put(id,cancellation);
                    }
                }
                var ddl = SourceDdlRoutes.forAction(pending.action);
                if(recoveryCancelled){
                    result="COMPENSATION_PLAN".equals(pending.action)?null:backend.recoveryReceipt(entry.config,
                            failureEvidenceDirectory(id),failureEvidenceScope(id),pending);
                    code=result==null?"RECOVERY_CANCELLED":String.valueOf(result.get("code"));
                } else if (TaskRequest.journalMigration(pending.action)
                        && !TaskRequest.MIGRATE_LOCAL_JOURNAL.equals(pending.action)) {
                    var authorize = stoppedMaintenanceAuthority(id,entry,pending,"JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED");
                    var migration = JournalObjectMigration.managedProfile(entry.config.pipeline);
                    if (migration == null || !migration.action().equals(pending.action))
                        throw new Conflict("JOURNAL_OBJECT_MIGRATION_PROFILE_UNSUPPORTED");
                    var migrated = JournalObjectMigration.migrateManaged(entry.config.pipeline, authorize);
                    result = Model.JSON.convertValue(migrated,new com.fasterxml.jackson.core.type.TypeReference<>() {});
                    code = migration.code("APPLIED");
                } else if (TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION.equals(pending.action)) {
                    synchronized(this){authorizeMessageReceiptReview(id,pending);}
                    messageReceiptReview=backend.reviewMessageReceipts(entry.config,pending.subscriptionId,pending.errorCount);
                    if(messageReceiptReview==null||!messageReceiptReview.matches(pending.subscriptionId,pending.errorCount))
                        throw new Conflict(MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID);
                    code=MessageReceiptReview.VERIFIED;
                } else if (ddl != null) {
                    String approvalHash=pending.ddlPlanHash();
                    if (ddl.providerOwned()) {
                        authorizePendingAdmin(id,pending);
                        result=SourceDdlRecovery.approveForAction(entry.config.pipeline,pending.action,pending.errorCount,
                                approvalHash,pending.id,()->authorizePendingAdmin(id,pending));
                        code=SourceDdlRecovery.approvedCode(entry.config.pipeline);
                    } else {
                        var workflow = SourceSchemaWorkflows.forAction(ddl.action());
                        if (workflow.authorizeBeforeStop()) authorizePendingAdmin(id,pending);
                        stop(entry);
                        result=workflow.apply(entry.config.pipeline,pending.errorCount,approvalHash,pending.id,
                                ()->authorizePendingAdmin(id,pending));
                        code=workflow.appliedCode();
                    }
                } else if (pendingTopology != null) {
                    resumeWithTopologyRisk(id, entry, pending, pendingTopology);
                    code = pendingTopology.acceptedCode();
                } else switch(pending.action) {
                    case "CHECK": {
                        var worker = entry.worker;
                        boolean live = worker != null && worker.alive();
                        result = live || entry.database.get("run_state") != null
                                ? backend.checkInitialized(entry.config, live)
                                : backend.check(entry.config);
                        break;
                    }
                    case TaskRequest.MIGRATE_LOCAL_JOURNAL:
                        entry.config.closeLocalJournal();
                        var local=LocalJournalNamespaceMigration.migrateManaged(entry.config.pipeline,pending.id,
                                stoppedMaintenanceAuthority(id,entry,pending,"JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED"));
                        result=Model.JSON.convertValue(local,new com.fasterxml.jackson.core.type.TypeReference<>() {});
                        code="LOCAL_JOURNAL_MIGRATION_APPLIED";break;
                    case "CAPTURE_RETAIN":
                        if(pending.actorId==null||pending.captureBoundaryHash==null)
                            throw new Conflict("CAPTURE_EVIDENCE_REQUEST_INVALID");
                        result=CaptureRecoveryReview.retain(entry.config.pipeline,captureEvidenceDirectory(id),
                                pending.errorCount,pending.captureBoundaryHash,captureReceiptOwner(id),()->authorizePendingAdmin(id,pending));
                        code="CAPTURE_EVIDENCE_RETAINED";break;
                    case "CAPTURE_EXCLUDE":
                        if(pending.actorId==null||pending.captureExclusion==null)
                            throw new Conflict("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
                        stop(entry);
                        CaptureExclusionRequest approval=pending.captureExclusion;
                        var nativeScope = approval.nativeScope();
                        if (nativeScope != null) {
                            result = nativeScope.apply().approve(entry.config.pipeline, new io.github.rivomesh.api.SourceCaptureRecoveryProvider.Approval(
                                    pending.errorCount, approval.planHash, approval.resumeCsn, pending.id, pending.actorId,
                                    approval.reason, () -> authorizePendingAdmin(id,pending)));
                            code = nativeScope.appliedCode();
                        } else {
                            result=CaptureRecoveryReview.exclude(entry.config.pipeline,captureEvidenceDirectory(id),
                                    pending.errorCount,approval.boundaryHash,approval.archiveSha256,approval.planHash,
                                    pending.id,pending.actorId,approval.reason,()->authorizePendingAdmin(id,pending));
                            code="CAPTURE_TRANSACTION_EXCLUDED";
                        }
                        break;
                    case ValidationRetention.ACTION:
                        synchronized(this){
                            authorizeValidationMaintenance(pending);
                            ValidationRetention.review(reports(id),pending.validationRetention,pending.id,pending.actorId,
                                    config.validationRetentionMinimumDays);
                        }
                        code="VALIDATION_RETENTION_REVIEWED";break;
                    case ValidationArchive.COPY:case ValidationArchive.RESTORE:case ValidationArchive.RECLAIM:
                        ValidationArchive.Scope scope;
                        synchronized(this){
                            authorizeValidationMaintenance(pending);
                            scope=validationArchiveScope(id,pending.validationArchive.reportId(),!ValidationArchive.COPY.equals(pending.action));
                            if(ValidationArchive.RECLAIM.equals(pending.action))requireArchiveReclaim(id,pending.id);
                        }
                        ValidationArchive.Seal archived=ValidationArchive.execute(validationArchiveRoot(),reports(id),scope,pending.validationArchive,
                                pending.action,pending.id,pending.actorId,()->auditArchiveReclaim(id,pending));
                        result=Map.of("archiveId",archived.archiveId(),"hash",ValidationArchive.digest(archived));
                        code=switch(pending.action){
                            case ValidationArchive.COPY->"VALIDATION_ARCHIVE_SEALED";
                            case ValidationArchive.RESTORE->"VALIDATION_ARCHIVE_RESTORED";
                            default->"VALIDATION_ARCHIVE_RECLAIMED";
                        };
                        break;
                    case "VALIDATE":case "VALIDATE_RETRY":
                        if(pending.tenantSession!=null)authorizePendingAdmin(id,pending);
                        synchronized(this){if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("VALIDATION_CANCELLED");operationThreads.put(id,Thread.currentThread());}
                        if(pending.validation==null)throw new Conflict("VALIDATION_OPTIONS_REQUIRED");
                        if("VALIDATE".equals(pending.action)&&!Files.exists(reports(id).resolve(pending.validation.reportId))&&(entry.worker==null||!entry.worker.alive()))throw new Conflict("VALIDATION_WORKER_REQUIRED");
                        result=backend.validateRows(entry.config,reports(id),pending.validation,"VALIDATE_RETRY".equals(pending.action));code=String.valueOf(result.get("code"));break;
                    case "REPAIR_PLAN":case "REPAIR_EXECUTE":
                        if(pending.tenantSession!=null)authorizePendingAdmin(id,pending);
                        synchronized(this){if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("REPAIR_CANCELLED");operationThreads.put(id,Thread.currentThread());}
                        if(pending.repair==null||pending.actorId==null)throw new Conflict("REPAIR_OPTIONS_REQUIRED");
                        result=backend.repair(entry.config,reports(id),pending.repair,"REPAIR_EXECUTE".equals(pending.action),pending.actorId,pending.id,pending.createdAt);code=String.valueOf(result.get("code"));break;
                    case "GAP_VERIFY_PLAN":case "GAP_VERIFY_EXECUTE":
                        if(pending.gap==null||pending.actorId==null||pending.gapPlanId==null)throw new Conflict("GAP_VERIFICATION_REQUEST_INVALID");
                        synchronized(this){authorizePendingAdmin(id,pending);if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");if(registry.tasks.get(id).operations.stream().anyMatch(o->o.id.equals(pending.id)&&o.cancelRequested))throw new Conflict("GAP_VERIFICATION_CANCELLED_CHECK_RECEIPT");operationThreads.put(id,Thread.currentThread());}
                        result=backend.gapVerification(entry.config,reports(id),pending.gap,"GAP_VERIFY_EXECUTE".equals(pending.action),pending.id,pending.actorId,pending.createdAt,pending.subscriptionId,pending.errorCount);code=String.valueOf(result.get("code"));break;
                    case "SKIP_TRANSACTION":case "SKIP_RETRY":case "SKIP_RECOVER":case "SKIP_CANCEL":
                        if(pending.skip==null||pending.actorId==null||pending.skipPlanId==null)throw new Conflict("SKIP_REQUEST_INVALID");
                        synchronized(this){authorizePendingAdmin(id,pending);if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");}
                        result=backend.skip(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.action,pending.skip,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount);code=String.valueOf(result.get("code"));break;
                    case "CORRECTION_EXECUTE":
                        if(pending.correction==null||pending.actorId==null)throw new Conflict("CORRECTION_APPROVAL_REQUIRED");
                        synchronized(this){
                            authorizePendingAdmin(id,pending);
                            if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");
                        }
                        result=backend.correction(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),
                                pending.correction,false,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount,cancellation::get);
                        code=String.valueOf(result.get("code"));break;
                    case "COMPENSATION_PLAN":case "COMPENSATION_EXECUTE":
                        if (pending.compensation==null||pending.actorId==null) throw new Conflict("COMPENSATION_APPROVAL_INVALID");
                        synchronized(this){
                            authorizePendingAdmin(id,pending);
                            if (!skipRecoveryEnabled()) throw new Conflict("SKIP_DISABLED");
                        }
                        result=backend.compensate(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.action,pending.compensation,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount,cancellation::get);
                        code=String.valueOf(result.get("code"));break;
                    case "CONFIRM_COMMIT":
                        if(pending.commit==null||pending.actorId==null)throw new Conflict("FAILURE_ACK_REQUEST_INVALID");
                        synchronized(this){authorizePendingAdmin(id,pending);if(!commitRecoveryEnabled())throw new Conflict("FAILURE_ACK_DISABLED");}
                        result=backend.confirmCommit(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.commit,pending.id,pending.actorId,pending.subscriptionId,pending.errorCount);code="FAILURE_ACK_CONFIRMED";break;
                    case "FAILURE_REVIEW":
                        if(pending.failureEvidenceId==null||pending.actorId==null)throw new Conflict("FAILURE_REVIEW_OPTIONS_REQUIRED");
                        synchronized(this){authorizePendingAdmin(id,pending);}
                        result=backend.reviewFailure(entry.config,failureEvidenceDirectory(id),failureEvidenceScope(id),pending.failureEvidenceId,pending.id,String.valueOf(pending.result.get("configurationRevision")),pending.actorId,pending.subscriptionId,pending.errorCount);code="FAILURE_EVIDENCE_READY";break;
                    case "STOP":stop(entry);code="LOCAL_STOPPED";break;
                    case "PAUSE":
                        stop(entry);
                        if(backend.status(entry.config).isEmpty())code="LOCAL_PAUSED_NOT_INITIALIZED";
                        else {result=backend.pause(entry.config);code="SHARED_PAUSED";if(result.containsKey("targetFences")&&((Map<?,?>)result.get("targetFences")).values().stream().anyMatch(v->String.valueOf(v).startsWith("UNCONFIRMED")))code="PAUSE_PENDING_TARGET_FENCE";}break;
                    case "RESUME":backend.resume(entry.config,pending.errorCount);code="RESUME_REQUESTED";break;
                    case "RESUME_TARGET":
                        if(pending.tenantSession!=null)authorizePendingAdmin(id,pending);
                        backend.subscription(entry.config,pending.subscriptionId,pending.action,pending.errorCount);result.put("pipelineState",backend.status(entry.config).get("run_state"));code="TARGET_RESUME_REQUESTED";break;
                    case "START":
                        var startStatus=backend.status(entry.config);
                        Object runState=startStatus.get("run_state");
                        String maintenance=TargetDataMaintenance.activeError(runState,startStatus.get("errorCode"));
                        if(maintenance!=null)throw new Conflict(maintenance);
                        if(Arrays.asList("PAUSED","ERROR").contains(runState))throw new Conflict("TASK_PAUSED_USE_RESUME");
                        code="START_REQUESTED";break;
                    default:throw new Conflict("ACTION_INVALID");
                }
            }catch(Exception e){
                failure=e;code=safeCode(e);
                WorkerDiagnostics.recordFailure(logDirectory.resolve(id+".log"),"CONTROL_ACTION",code,pending.subscriptionId,e);
            }
            finally{if(pending.validation!=null||pending.repair!=null||pending.gap!=null){operationThreads.remove(id,Thread.currentThread());Thread.interrupted();}}
            synchronized(this) {
                if(cancellableRecovery)recoveryCancellations.remove(id);
                if(TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION.equals(pending.action)){
                    if(closed)return;
                    if(failure==null)try{authorizeMessageReceiptReview(id,pending);}
                    catch(Conflict changed){failure=changed;code=changed.getMessage();}
                }
                if(closed&&failure!=null&&(cancellableRecovery||SourceDdlRoutes.forAction(pending.action)!=null||Arrays.asList("CAPTURE_RETAIN","CAPTURE_EXCLUDE",
                        ValidationRetention.ACTION,ValidationArchive.COPY,ValidationArchive.RESTORE,ValidationArchive.RECLAIM).contains(pending.action)))return;
                Registry next=copy();
                Control state=next.tasks.get(id);
                Operation op=state.operations.stream().filter(o -> o.id.equals(pending.id)).findFirst().get();
                if(cancellableRecovery&&op.cancelRequested&&failure!=null){
                    if(recoveryCancelled)entry.recoveryReceiptRetryAt=System.currentTimeMillis()+5000;
                    if(!"RECOVERY_CANCEL_RESOLVING".equals(op.code)){
                        op.code="RECOVERY_CANCEL_RESOLVING";
                        persist(next);
                    }
                    return;
                }
                op.status=failure==null?"SUCCEEDED":"FAILED";op.correction=null;op.code=code;
                op.messageReceiptReview=failure==null?messageReceiptReview:null;
                op.result=result==null?new LinkedHashMap<>():result;op.finishedAt=Instant.now().toString();
                if ("CHECK".equals(op.action)) {
                    op.result = new LinkedHashMap<>(op.result);
                    op.result.put("checkExecution", Map.of("nodeId", Objects.toString(workspaceMetricsNodeId(), "local"),
                            "observedAt", op.finishedAt));
                    if (entry.worker == null && "RUNNING".equals(state.desired)
                            && JdbcEndpointProfiles.blocksSnapshotStart(code)) {
                        entry.workerDiagnostic = new TaskWorker.Diagnostic(Phase.SOURCE_CONNECT, code);
                        entry.sourceStartBlocked = true;
                    }
                }
                if(cancellableRecovery){
                    entry.recoveryReceiptRetryAt=0;
                    if(op.cancelRequested&&(result==null||"COMPENSATION_PLAN".equals(op.action))){
                        op.status="CANCELLED";
                        op.code="RECOVERY_CANCELLED";
                        op.result=new LinkedHashMap<>();
                    }
                }else if(op.cancelRequested){op.status="FAILED";op.code=op.gap!=null?"GAP_VERIFICATION_CANCELLED_CHECK_RECEIPT":op.repair==null?"VALIDATION_CANCELLED":"REPAIR_CANCELLED";}
                if(Arrays.asList("VALIDATE","VALIDATE_RETRY","REPAIR_EXECUTE").contains(op.action))state.desired="PAUSED";
                if(failure==null&&(SourceDdlRoutes.forAction(op.action)!=null||"CAPTURE_EXCLUDE".equals(op.action))) {
                    var nativeScope = op.captureExclusion == null ? null : op.captureExclusion.nativeScope();
                    boolean resumeAfterApply = nativeScope != null && nativeScope.resumeAfterApply();
                    state.desired = resumeAfterApply ? "RUNNING" : "PAUSED";
                    if (resumeAfterApply) {
                        entry.exits = 0;
                        entry.retryAt = 0;
                        entry.sourceStartBlocked = false;
                        entry.workerDiagnostic = null;
                    }
                }
                if(failure==null&&Arrays.asList("START","RESUME").contains(op.action))state.desired="RUNNING";
                if (failure == null && SourceCaptureRecovery.topologyAction(op.action) != null) {
                    state.topologyRisk=new TopologyRiskAcceptance(topologyRiskProjection(entry),op.finishedAt);
                    state.desired="RUNNING";
                    entry.sourceStartBlocked=false;
                    entry.workerDiagnostic=null;
                }
                if(failure==null&&"RESUME_TARGET".equals(op.action)&&"RUNNING".equals(result.get("pipelineState"))&&!"PAUSED".equals(state.desired))state.desired="RUNNING";
                if (inactiveOwner(id) != null && "RUNNING".equals(state.desired)) state.desired = "STOPPED";
                persist(next);desired=state.desired;
            }
        }
        TenantDirectory.Tenant inactive;
        String tenant = shared == null ? null : TenantExecution.owner(shared,id);
        if (shared != null) {
            var policy = tenant == null ? null : shared.tenants.get(tenant);
            if (policy == null && (tenant != null || shared.tenants.containsKey(TenantOwnership.DEFAULT))) {
                stop(entry);
                throw new Conflict("TENANT_TASK_UNAVAILABLE");
            }
            inactive = policy != null && policy.status() != TenantDirectory.Status.ACTIVE ? policy : null;
        } else {
            synchronized (this) { inactive = inactiveOwner(id); }
        }
        if (inactive != null) {
            stop(entry);
            if ("PAUSED".equals(desired)) entry.workerState = "PAUSED";
            if (inactive.status() == TenantDirectory.Status.ARCHIVED) return;
        }
        try {
            var scoped = taskWorkspaceMetrics;
            TaskWorkspaceMetrics.Capture capture = null;
            var previousSubject = entry.workspaceMetricsSubject;
            if (scoped != null && !closed && previousSubject != null) {
                try { capture = scoped.prepare(id, previousSubject.generation()); }
                catch (RuntimeException unavailable) { /* Optional telemetry does not affect task status. */ }
            }
            var generation = inactive != null && shared != null && ownerWorkerLease != null
                    ? ownerWorkerLease.launchGeneration() : null;
            String stopRevision = null;
            if (inactive != null && shared != null) {
                if (generation == null) throw new Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
                synchronized (this) { stopRevision = registry.tasks.get(id).revision; }
            }
            Map<String,Object> rawStatus = backend.status(entry.config);
            if (inactive != null) {
                entry.stoppedTenantVersion = verifiedCheckpoint(rawStatus) ? inactive.version() : -1;
                if (shared != null) acknowledgeTenantStop(id,entry,tenant,inactive,shared,rawStatus,generation,stopRevision);
            }
            WorkspaceMetrics metrics = workspaceMetrics;
            HistoricalMetrics.Subject subject = null;
            if (metrics != null) {
                try { subject = WorkspaceMetrics.taskSubject(id, rawStatus); }
                catch (RuntimeException unavailable) { /* Optional telemetry does not affect task status. */ }
            }
            Map<String,Object> database=publicStatus(rawStatus,entry.config);
            TaskWorker current=entry.worker;
            if(current!=null)entry.workerDiagnostic=current.diagnostic();
            TaskWorker.Diagnostic diagnostic=entry.workerDiagnostic;
            if(diagnostic!=null&&"RUNNING".equals(desired)&&!database.containsKey("error_stage")){
                database.put("worker_error_stage",diagnostic.phase.name());
                database.put("worker_error_code",diagnostic.code);
            }
            Instant observedAt = Instant.now();
            entry.database=database;entry.observedAt=observedAt.toString();entry.workspaceMetricsSubject=subject;entry.statusAvailable=true;
            if (subject != null && !closed) {
                try {
                    if (scoped == null) metrics.observeTask(id, observedAt, rawStatus);
                    else {
                        scoped.accept(capture, observedAt, rawStatus);
                        metrics.observeLocalDelivery(id, observedAt, rawStatus);
                    }
                }
                catch (RuntimeException unavailable) { /* Optional telemetry does not affect task status. */ }
            }
            if(entry.database.isEmpty()&&!Arrays.asList("CRASH_LOOP","BACKOFF").contains(entry.workerState))entry.problem="NOT_INITIALIZED";
            else if(!Arrays.asList("CRASH_LOOP","BACKOFF").contains(entry.workerState))entry.problem=null;
        }catch(Exception e){
            String code = safeCode(e);
            if (entry.statusAvailable || !Objects.equals(entry.problem,code))
                WorkerDiagnostics.recordFailure(logDirectory.resolve(id+".log"),"STATUS_READ",code,null,e);
            entry.stoppedTenantVersion = -1;
            entry.problem=code;entry.statusAvailable=false;entry.workspaceMetricsSubject=null;
            TaskWorker current=entry.worker;
            if(current!=null)entry.workerDiagnostic=current.diagnostic();
        }
        synchronized (this) { if (inactive != null || inactiveOwner(id) != null) return; }
        reconcileWorker(id, entry, desired, replay);
    }
    private void reconcileWorker(String id, Entry entry, String desired, boolean replay) throws Exception {
        // Release the idle Worker before any replay tries to lock the durable journal cut.
        if ("RUNNING".equals(desired) && "ERROR".equals(entry.database.get("run_state"))) {
            if (entry.worker != null || entry.permit) stop(entry);
            entry.workerState = "ERROR";
            if (replay && automaticSchemaReplayDue(entry)) automaticallyReplaySchema(id,entry);
            return;
        }
        if(!"RUNNING".equals(desired)){stop(entry);entry.workerState="PAUSED".equals(desired)?"PAUSED":"STOPPED";}
        else if(!closed) {
            OwnerWorkerLease workerLease=managedWorkerLease(entry);
            synchronized(entry){if(entry.worker!=null&&!entry.worker.alive()) {
                boolean fenced=workerLease!=null&&workerLease.retired(entry.worker);
                int exitCode = entry.worker.exitCode();
                observeWorkerRuntime(entry);
                recordWorkerLifecycle(entry, ProcessEvent.EXITED, Instant.now(), exitCode);
                entry.workerRestartSubject = fenced || entry.workerRuntime == null ? null : entry.workerRuntime.subject;
                entry.workerRuntime = null;
                entry.problem="WORKER_EXIT_"+exitCode;entry.workerDiagnostic=entry.worker.diagnostic();entry.worker=null;
                if (!fenced && exitCode != 0) WorkerDiagnostics.supervisorEvent(logDirectory.resolve(id+".log"),
                        WorkerDiagnostics.Event.WORKER_EXITED, exitCode);
                if(entry.permit){slots.release();entry.permit=false;}
                entry.sourceStartBlocked=!fenced&&exitCode!=0&&entry.workerDiagnostic!=null
                        &&entry.workerDiagnostic.phase==Phase.SOURCE_CONNECT
                        &&JdbcEndpointProfiles.blocksSnapshotStart(entry.workerDiagnostic.code);
                if(fenced){entry.retryAt=0;entry.exits=0;}
                else if(!entry.sourceStartBlocked)
                    entry.retryAt=System.currentTimeMillis()+Math.min(60000,1000L<<Math.min(entry.exits++,6));
            }}
            boolean snapshotCompleted=entry.worker==null&&entry.config.pipeline.onlySnapshots()
                    &&"SNAPSHOT_DONE".equals(entry.database.get("phase"));
            if(!snapshotCompleted&&entry.worker==null&&!entry.sourceStartBlocked&&entry.exits<5&&System.currentTimeMillis()>=entry.retryAt
                    &&(workerLease==null||workerLease.permitsExecution())) {
                if (ratisTaskAdmission != null) {
                    try {
                        if (!confirmRatisTask(entry) || !ratisWorkerStartAllowed.test(id)) {
                            entry.workerState = "QUEUED";
                            return;
                        }
                    } catch (ControlStore.Unavailable unavailable) {
                        entry.workerState = "QUEUED";
                        entry.problem = unavailable.getMessage();
                        return;
                    } catch (Conflict denied) {
                        entry.workerState = "QUEUED";
                        entry.problem = denied.getMessage();
                        entry.retryAt = System.currentTimeMillis() + 5000;
                        return;
                    }
                }
                HistoricalMetrics.Subject runtimeSubject = workerRuntimeSubject(id);
                try {synchronized(this){if(!closed&&!ownerStartBlocks.contains(id)&&!retiredOwners.contains(id)&&(registry.tasks.get(id).recipientImport==null||registry.tasks.get(id).recipientStart!=null)&&"RUNNING".equals(registry.tasks.get(id).desired))synchronized(entry){
                    if(slots.tryAcquire()){
                        entry.permit=true;
                        try{
                            Control committed=registry.tasks.get(id);
                            if (committed.pendingFidelity) throw new Conflict("FIDELITY_PLAN_REQUIRED");
                            if(committed.configurationVersion!=null)versions.read(id,committed.configurationVersion,committed.configurationHash);
                            else PrivateFiles.write(entry.path,entry.config.workerYaml.getBytes(StandardCharsets.UTF_8));
                            if(!entry.config.pipeline.publicationHistoryFromFirstSend)entry.config.holdLocalJournal();
                            Path log=logDirectory.resolve(id+".log");
                            String yaml = entry.config.workerYaml;
                            var trust = WorkerJdbcTrust.prepare(WorkerSecretReferences.taskDocument(yaml),
                                    yaml.getBytes(StandardCharsets.UTF_8), managedFiles);
                            OwnerWorkerLease.PreparedStart<PublicationOwnership.Grant> start = grant -> {
                                entry.workerRuntime = new WorkerRuntime(runtimeSubject);
                                recordWorkerLifecycle(entry, ProcessEvent.START_ATTEMPT, Instant.now(), null);
                                var topologyRisk = SourceCaptureRecovery.topologyRisk(entry.config.pipeline);
                                var capturePermit = topologyRisk != null && topologyRiskActive(entry,committed)
                                        ? topologyRisk.workerPermit(id) : null;
                                boolean restarting = entry.exits > 0;
                                if (restarting) WorkerDiagnostics.supervisorEvent(log, WorkerDiagnostics.Event.WORKER_RESTARTING, null);
                                return workers.start(entry.path,log,config.workerHeapMiB,
                                        new TaskWorker.LaunchOptions(PublicationHistoryEnrollments.workerGrant(grant),
                                                capturePermit, restarting, trust));
                            };
                            entry.worker=workerLease==null?start.start(publicationGrant(entry))
                                    :workerLease.prepareAndLaunch(()->publicationGrant(entry), start);
                            if(entry.worker==null){slots.release();entry.permit=false;}
                            else {
                                entry.workerState="RUNNING";
                                if (runtimeSubject != null && runtimeSubject.equals(entry.workerRestartSubject)) {
                                    recordWorkerLifecycle(entry, ProcessEvent.RESTARTED, Instant.now(), null);
                                }
                                entry.workerRestartSubject = null;
                            }
                        }
                        catch(Exception e){recordWorkerLifecycle(entry, ProcessEvent.START_FAILED, Instant.now(), null);entry.workerRuntime=null;slots.release();entry.permit=false;try{entry.config.closeLocalJournal();}catch(Exception close){e.addSuppressed(close);}throw e;}
                    }else entry.waitingForWorkerSlot=true;
                }}}
                catch(Exception e){
                    entry.exits++;entry.retryAt=System.currentTimeMillis()+5000;entry.problem=safeCode(e);
                    WorkerDiagnostics.supervisorEvent(logDirectory.resolve(id+".log"), WorkerDiagnostics.Event.WORKER_START_FAILED, null);
                    WorkerDiagnostics.recordFailure(logDirectory.resolve(id+".log"),"WORKER_START",entry.problem,null,e);
                }
            }
            if (entry.worker == null && "RATIS_TASK_OWNER_MISMATCH".equals(entry.problem)) return;
            synchronized (entry) { observeWorkerRuntime(entry); }
            if(entry.worker==null){synchronized(this){
                if(snapshotCompleted){entry.workerState="SNAPSHOT_DONE";entry.problem=null;entry.workerDiagnostic=null;}
                else if(workerLease!=null&&workerLease.executionHold()!=null)entry.workerState="EXECUTION_HELD";
                else if(entry.sourceStartBlocked)entry.workerState="START_BLOCKED";
                else entry.workerState=ownerStartBlocks.contains(id)?"OWNER_COMMAND_PENDING":entry.exits>=5?"CRASH_LOOP":System.currentTimeMillis()<entry.retryAt?"BACKOFF":"QUEUED";
            }}
        }
    }
    private static boolean topologyPermissionFailure(Entry entry, long generation) {
        var risk = SourceCaptureRecovery.topologyRisk(entry.config.pipeline);
        return risk != null && risk.permissionFailure(entry.database, generation);
    }

    private static String topologyRiskProjection(Entry entry) {
        return Codec.sha256(entry.config.workerYaml);
    }

    private static boolean topologyRiskActive(Entry entry,Control control) {
        return control.topologyRisk != null && entry.config.pipeline.supportsIncompleteTopologyApproval()
                && topologyRiskProjection(entry).equals(control.topologyRisk.projectionHash());
    }

    private void resumeWithTopologyRisk(String id, Entry entry, Operation pending,
                                        io.github.rivomesh.api.SourceCaptureRecoveryProvider.TopologyAction action) throws Exception {
        var risk = SourceCaptureRecovery.topologyRisk(entry.config.pipeline);
        if (risk == null || !action.product().equals(entry.config.pipeline.effectiveSourceType()))
            throw new Conflict(action.staleCode());
        stop(entry);
        var status=backend.status(entry.config);
        boolean alreadyResumed="RUNNING".equals(status.get("run_state")) && status.get("error_code")==null
                && status.get("error_count") instanceof Number generation && generation.longValue()==pending.errorCount;
        if (!alreadyResumed && !risk.permissionFailure(status,pending.errorCount))
            throw new Conflict(risk.staleApprovalCode());
        synchronized (this) {
            var access=accounts();
            var actor=access.users.get(pending.actorId);
            if (closed || !Objects.equals(pending.failureActorRevision,access.revision)
                    || actor == null || !actor.enabled || actor.deleted || actor.role != PlatformConfig.Role.ADMIN)
                throw new SecurityException("FORBIDDEN");
            if (entries.get(id)!=entry || retiredOwners.contains(id)
                    || registry.tasks.get(id).operations.stream().noneMatch(op -> op.id.equals(pending.id) && "PENDING".equals(op.status)))
                throw new Conflict(risk.staleApprovalCode());
        }
        if (!alreadyResumed) backend.resume(entry.config,pending.errorCount);
    }

    private static boolean automaticSchemaReplayDue(Entry entry) {
        var status = entry.database;
        return entry.statusAvailable && "ERROR".equals(status.get("run_state"))
                && status.get("error_count") instanceof Number generation
                && (generation.longValue() != entry.schemaReplayGeneration
                    || entry.schemaReplayAttempts < 3 && System.currentTimeMillis() >= entry.schemaReplayRetryAt)
                && automaticReplayPolicy(entry) != null;
    }

    private static SourceSchemaWorkflows.AutomaticReplay automaticReplayPolicy(Entry entry) {
        var workflow = SourceSchemaWorkflows.forTask(entry.config.pipeline);
        return workflow == null ? null : workflow.automatic(entry.config.pipeline, (String) entry.database.get("error_code"));
    }

    private void automaticallyReplaySchema(String id, Entry entry) {
        var policy = automaticReplayPolicy(entry);
        if (policy == null) return;
        var workflow = SourceSchemaWorkflows.forTask(entry.config.pipeline);
        long generation = ((Number)entry.database.get("error_count")).longValue();
        String revision;
        synchronized (this) { revision = registry.tasks.get(id).revision; }
        Runnable authorize = () -> requireAutomaticSchemaReplay(id,entry,revision,policy.deferredCode());
        if (entry.schemaReplayGeneration != generation) {
            entry.schemaReplayAttempts = 0;
            entry.schemaReplayGeneration = generation;
        }
        Path log = logDirectory.resolve(id+".log");
        long started = System.currentTimeMillis();
        int replayAttempt = entry.schemaReplayAttempts + 1;
        var stages = new java.util.ArrayList<Map<String,Object>>();
        java.util.function.BiConsumer<String,Integer> progress = (stage, attempt) -> {
            stages.add(Map.of("stage",stage,"start",System.currentTimeMillis()));
            entry.schemaReplay = Map.of("state","ACTIVE","stage",stage,"startedAt",started,"attempt",Math.max(replayAttempt,attempt),
                    "stages",List.copyOf(stages));
        };
        progress.accept("CHECK_POSITION",0);
        try {
            authorize.run();
            String state = workflow.replay(entry.config.pipeline,generation,authorize,progress);
            entry.schemaReplayAttempts = 3;
            entry.exits = 0;
            entry.retryAt = 0;
            entry.sourceStartBlocked = false;
            WorkerDiagnostics.productEvent(log, "OUTSIDE_SCOPE".equals(state)
                    ? policy.outsideScopeEvent() : policy.replayedEvent(), null);
        } catch (Exception failure) {
            String code = safeCode(failure);
            boolean deferred = policy.deferredCode().equals(code);
            if (!deferred) {
                entry.schemaReplayAttempts = temporarySchemaReplayFailure(failure) ? entry.schemaReplayAttempts+1 : 3;
                WorkerDiagnostics.productEvent(log, policy.blockedEvent(), code);
                WorkerDiagnostics.recordFailure(log,"DDL",code,null,failure);
            }
            entry.schemaReplayRetryAt = System.currentTimeMillis() + 5000L * (1L << entry.schemaReplayAttempts);
            if (!deferred) entry.schemaReplay = Map.of("state",entry.schemaReplayAttempts < 3 ? "WAITING" : "BLOCKED",
                    "code",code,"retryAt",entry.schemaReplayRetryAt,"stages",List.copyOf(stages),"finishedAt",System.currentTimeMillis());
        } finally {
            if (entry.replayBusy()) entry.schemaReplay = Map.of();
        }
    }

    private void requireAutomaticSchemaReplay(String id, Entry entry, String revision, String deferredCode) {
        synchronized (this) {
            Control control = registry.tasks.get(id);
            if (closed || control == null || entries.get(id) != entry || deleted(id)
                    || !revision.equals(control.revision) || !"RUNNING".equals(control.desired)
                    || entry.projectionPending || retiredOwners.contains(id) || ownerStartBlocks.contains(id)
                    || control.recipientImport != null && control.recipientStart == null
                    || control.operations.stream().anyMatch(operation -> "PENDING".equals(operation.status)))
                throw new Conflict(deferredCode);
        }
        OwnerWorkerLease lease = managedWorkerLease(entry);
        if (lease != null && !lease.permitsExecution()
                || ratisTaskAdmission != null && (!ratisWorkerStartAllowed.test(id) || !confirmRatisTask(entry)))
            throw new Conflict(deferredCode);
    }

    private static boolean temporarySchemaReplayFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof JdbcJournal.Busy || cause instanceof ControlStore.Unavailable) return true;
            if (cause instanceof SQLException sql && sql.getSQLState() != null
                    && sql.getSQLState().matches("(?:08|40|53)[A-Z0-9]{3}|55P03|HYT00")) return true;
        }
        return false;
    }

    private void stop(Entry e) throws Exception {
        synchronized(e){
            if(e.worker!=null){
                e.worker.stop();
                if(e.worker.alive())throw new Conflict("WORKER_STOP_UNCONFIRMED");
                OwnerWorkerLease workerLease=managedWorkerLease(e);
                if(workerLease!=null)workerLease.retired(e.worker);
                observeWorkerRuntime(e);
                Integer exitCode = null;
                try { exitCode = e.worker.exitCode(); }
                catch (RuntimeException unavailable) { /* The exited process may not report a code. */ }
                recordWorkerLifecycle(e, ProcessEvent.EXITED, Instant.now(), exitCode);
                e.workerRuntime=null;
                e.worker=null;
            }
            e.workerRestartSubject=null;
            if(e.permit){slots.release();e.permit=false;}
            e.workerState="STOPPED";
        }
    }
    private static Map<String,Object> publicStatus(Map<String,Object> db,TaskDefinition config) {
        Map<String,Object> out=new LinkedHashMap<>();
        for(String key:Arrays.asList("phase","run_state","node_id","source_address","capture_gtid","capture_lsn","capture_scn","required_gtid","applied_sequence","covered_sequence","captured_sequence","updated_at","error_code","error_stage","error_sqlstate","error_vendor","error_table","error_sequence","error_gtid","error_count","pending_transactions","table_count","epoch","lastSequence","pendingBytes","snapshotBytes","identityBytes","maxBytes","completed_tables","snapshot_rows","sourcePosition","dataFormat","hasGaps","gapCount","gapCountLimited","openGapCount","verifiedGapCount","hasOpenGaps","hasSourceExclusions"))
            if(db.containsKey(key))out.put(key,db.get(key));
        for (String key : LegacyJdbcOperations.statusFields())
            if (db.containsKey(key)) out.put(key, db.get(key));
        Object captureLease=db.get("captureLeaseState");
        if(Arrays.asList("CLAIMED","EXPIRED","UNCLAIMED").contains(captureLease))
            out.put("captureLeaseState",captureLease);
        if(db.get("normalizedSequence") instanceof Number sequence)
            out.put("normalized_sequence",Long.toString(sequence.longValue()));
        if(db.get("gapsBySubscription") instanceof Map){
            Map<?,?> observed=(Map<?,?>)db.get("gapsBySubscription");Map<String,Long> counts=new LinkedHashMap<>();
            for(io.github.rivomesh.PipelineConfig.Target target:config.pipeline.targets){Object count=observed.get(target.id);if(count instanceof Number&&((Number)count).longValue()>=0&&((Number)count).longValue()<=1001)counts.put(target.id,((Number)count).longValue());}
            out.put("gapsBySubscription",counts);
        }
        if(db.containsKey("tables")) {
            List<Map<String,Object>> rows=new ArrayList<>();
            for(Object item:(List<?>)db.get("tables")) {
                Map<?,?> row=(Map<?,?>)item;Map<String,Object> safe=new LinkedHashMap<>();
                for(String key:Arrays.asList("table","copiedRows","done"))safe.put(key,row.get(key));rows.add(safe);
            }out.put("tables",rows);
        }
        for (String key : List.of("snapshotAcknowledgments", "snapshotAcknowledgedRows")) {
            if (!(db.get(key) instanceof Map<?,?> observed)) continue;
            Map<String,Object> counts = new LinkedHashMap<>();
            for (PipelineConfig.Target target : config.pipeline.targets) {
                if (observed.get(target.id) instanceof Long count && count >= 0)
                    counts.put(target.id, key.equals("snapshotAcknowledgedRows") ? count.toString() : count);
            }
            out.put(key, counts);
        }
        if(db.containsKey("subscriptions"))out.put("subscriptions",Model.JSON.valueToTree(db.get("subscriptions")));
        if(!db.isEmpty()&&!out.containsKey("sourcePosition")) {
            var provider=DatabaseSources.find(config.pipeline.effectiveSourceType());
            var position=provider==null?null:provider.legacyStatusPosition(config.source.clusterId,db);
            if(position!=null)out.put("sourcePosition",position);
        }return out;
    }
    synchronized List<ControlStore.Task> nodeObservations(){
        List<ControlStore.Task> result=new ArrayList<>();
        for(Map.Entry<String,Entry> item:entries.entrySet()){
            if(deleted(item.getKey()))continue;
            Control control=registry.tasks.get(item.getKey());ControlStore.Task task=new ControlStore.Task();task.id=item.getKey();task.revision=control.revision;task.desired=control.desired;task.workerState=item.getValue().workerState;task.observedAt=item.getValue().observedAt;result.add(task);
        }return result;
    }
    public synchronized Map<String,Object> list() {return list(null);}
    synchronized Map<String,Object> list(AccessControl.Principal actor) {
        Map<String,Object> result=new LinkedHashMap<>();List<Map<String,Object>> tasks=new ArrayList<>();
        if (nodeAllowed(actor)) {
            for (String id : entries.keySet()) if (!deleted(id) && (actor == null || actor.task(id))) tasks.add(view(id));
            for (String id : unavailableConnectors.keySet())
                if (!deleted(id) && (actor == null || actor.task(id))) tasks.add(view(id));
        }
        result.put("tasks", tasks);
        result.put("invalidConfigs", actor != null && (actor.scoped() || !nodeAllowed(actor)) ? Collections.emptyList() : new ArrayList<>(invalid));
        return result;
    }
    private static void addSchemaStatus(Map<String,Object> row,Entry e,Control c) {
        var schemaWorkflow = SourceSchemaWorkflows.forTask(e.config.pipeline);
        if (schemaWorkflow != null) row.putAll(schemaWorkflow.taskPolicy(e.config.pipeline));
        var replay = e.schemaReplay;
        if (!replay.isEmpty() && "RUNNING".equals(c.desired) && "ERROR".equals(e.database.get("run_state"))
                && e.database.get("error_count") instanceof Number count && count.longValue() == e.schemaReplayGeneration)
            row.put("schemaReplay",replay);
    }

    public synchronized Map<String,Object> view(String id) {
        var blocked = unavailableConnectors.get(id);
        if (blocked != null && !deleted(id)) return unavailableConnectorView(id, blocked);
        Entry e=require(id);Control c=registry.tasks.get(id);Map<String,Object> row=new LinkedHashMap<>();
        row.put("id",id);row.put("revision",c.revision);row.put("configurationVersion",c.configurationVersion);row.put("configurationProjectionPending",e.projectionPending);row.put("desired",c.desired);row.put("workerState",e.workerState);
        if(c.pendingFidelity)row.put("pendingFidelity",true);
        if(c.createdBy!=null){row.put("createdBy",c.createdBy);row.put("createdRole",c.createdRole);row.put("createdAt",c.createdAt);}
        if (config.cluster == null && c.creatorGrant != null) row.put("creatorAccessActive", true);
        if (c.archivedAt != null) {
            row.put("archivedAt", c.archivedAt);
            row.put("archivedBy", c.archivedBy);
        }
        row.put("sourceDatabase",e.config.databases());row.put("sourceCluster",e.config.source.clusterId);row.put("formatVersion",PipelineConfig.FORMAT_VERSION);
        row.put("targetSchema",e.config.targetSchema);row.put("targetType",e.config.targetType);row.put("status",e.database);row.put("observedAt",e.observedAt);row.put("problem",e.problem);
        row.put("targetCount",e.config.pipeline.targets.size());row.put("destinations",e.config.destinations((String)e.database.get("generation")));
        row.put("statusAvailable",e.statusAvailable);
        if (tuningAvailable(e,c)) row.put("tuning",taskTuning(e.config.pipeline));
        row.put("workerSlotOccupied",e.permit);
        if("QUEUED".equals(e.workerState)&&e.waitingForWorkerSlot)
            row.put("workerCapacity",Map.of("limit",config.maxRunningTasks,"available",0));
        if("BACKOFF".equals(e.workerState)&&e.retryAt>0)row.put("workerRetryAt",Instant.ofEpochMilli(e.retryAt).toString());
        if(stoppedMaintenanceAvailable()&&"STOPPED".equals(c.desired)&&e.worker==null){
            String migrationAction=journalMigrationAction(e.config.pipeline);
            if(migrationAction!=null&&("JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED".equals(e.problem)
                    ||TaskRequest.MIGRATE_LOCAL_JOURNAL.equals(migrationAction)&&"JOURNAL_NAMESPACE_MIGRATION_REQUIRED".equals(e.problem)))
                row.put("journalMigrationAction",migrationAction);
        }
        row.put("captureLeaseState",e.statusAvailable?e.database.getOrDefault("captureLeaseState","UNKNOWN"):"UNKNOWN");
        if (ratisTaskAdmission != null && e.config.pipeline.journal.splitStoreHandoff) {
            row.put("ratisHandoff", true);
        }
        row.put("sourceType",e.config.sourceType());
        row.put("commonCutSupported",supportsCommonCut(e.config.pipeline));
        addSchemaStatus(row,e,c);
        var topologyAction = SourceCaptureRecovery.topologyActionForProduct(e.config.pipeline.effectiveSourceType());
        if (topologyAction != null && topologyRiskActive(e,c)) row.put(topologyAction.acceptedAtKey(),c.topologyRisk.acceptedAt());
        var topologyRisk = SourceCaptureRecovery.topologyRisk(e.config.pipeline);
        if (topologyAction != null && topologyRisk != null && e.statusAvailable
                && !"ARCHIVED".equals(c.desired) && e.database.get("error_count") instanceof Number generation
                && topologyRisk.permissionFailure(e.database, generation.longValue())) {
            row.put(topologyAction.scopeKey(), topologyRisk.scope(e.database));
        }
        // Copy operation views: serialization must never race a later request mutating controller state.
        com.fasterxml.jackson.databind.node.ArrayNode operations=Model.JSON.valueToTree(c.operations);
        for(com.fasterxml.jackson.databind.JsonNode operation:operations)
            ((com.fasterxml.jackson.databind.node.ObjectNode)operation).remove(List.of("correction","validationRetention","validationArchive",MessageRecoveryV1.REVIEW_PROPERTY,"targetAddition","crossDatabaseRoute","crossDatabaseRouteRatisDecision",LegacyJdbcOperations.property("managedRekey")));
        TaskWorker.Diagnostic startup=e.workerDiagnostic;
        if(startup!=null&&!e.statusAvailable&&"RUNNING".equals(c.desired)){
            row.put("workerErrorStage",startup.phase.name());
            row.put("workerErrorCode",startup.code);
        }
        row.put("operations",operations);return row;
    }
    private Entry require(String id) {
        Entry entry = entries.get(id);
        if (entry != null && !deleted(id)) return entry;
        UnavailableConnector blocked = unavailableConnectors.get(id);
        if (blocked != null && !deleted(id)) throw new Conflict(blocked.code());
        throw new NoSuchElementException("TASK_NOT_FOUND");
    }
    Map<String,Object> handoffProbe(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> originalEvidence=null;
        SharedHandoffEvidence.ReceiptPlan closedReceipts=null;
        SharedHandoffEvidence.Failures failureArchive=null;
        RetainedCaptureArchive.Owner rawCaptureOwner=null;
        RetainedCaptureArchive rawCaptureArchive=null;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
            if(config.cluster==null||!config.cluster.sharedTasks)throw new Conflict("GLOBAL_HANDOFF_REQUIRED");
            if(request.kind==TaskRequest.Kind.HANDOFF_EVIDENCE_PROBE){
                Entry entry=require(request.taskId);Control task=registry.tasks.get(request.taskId);
                if(!"STOPPED".equals(task.desired)||!"STOPPED".equals(entry.workerState)
                        ||task.operations.stream().anyMatch(op->"PENDING".equals(op.status)))
                    throw new Conflict("HANDOFF_ORIGINAL_WORKER_CHANGED");
                Map<String,String> inventory=handoffOriginInventory(request.taskId);
                long receipts=registry.requests.values().stream().filter(receipt->request.taskId.equals(receipt.taskId)).count();
                originalEvidence=new LinkedHashMap<>(Map.of("state","REFUSED","code","ORIGINAL_PRIVATE_EVIDENCE_CUSTODY_UNPROVEN",
                        "originInventory",inventory,"retainedReceipts",receipts));
                if(config.cluster.handoffEvidenceRoot!=null){
                    verifyHandoffEvidenceScope(request,true);
                    closedReceipts=collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts);
                    if(!"ABSENT".equals(inventory.get("failureEvidence")))
                        failureArchive=new SharedHandoffEvidence.Failures(failureEvidenceDirectory(request.taskId),
                                failureEvidenceScope(request.taskId));
                    if(!"ABSENT".equals(inventory.get("sourceEvidence"))){
                        rawCaptureOwner=captureReceiptOwner(request.taskId);
                        rawCaptureArchive=io.github.rivomesh.cdc.DatabaseSources.retainedArchive(entry.config.pipeline.effectiveSourceType());
                    }
                }
            }else{
                if(entries.containsKey(request.taskId))throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
                if(request.kind==TaskRequest.Kind.HANDOFF_CUSTODY_PROBE)verifyHandoffEvidenceScope(request,false);
            }
        }
        Path archiveRoot=config.cluster.handoffEvidenceRoot==null?null:Path.of(config.cluster.handoffEvidenceRoot);
        if(originalEvidence!=null){
            if(closedReceipts!=null){
                if(closedReceipts.refusal()!=null)originalEvidence.put("closedReceipts",Map.of("state","REFUSED","code",closedReceipts.refusal()));
                try{
                    SharedHandoffEvidence.Archive archive=SharedHandoffEvidence.export(archiveRoot,request.handoffEvidenceScope,
                            reports(request.taskId),closedReceipts.receipts(),failureArchive);
                    if(archive.reports()>0)originalEvidence.put("shareableReports",Map.of("state","ARCHIVED","archive",archive));
                    if(archive.closedReceipts()>0)originalEvidence.put("closedReceipts",Map.of("state","ARCHIVED","archive",archive));
                    if(archive.failureRecords()>0)originalEvidence.put("historicalFailureEvidence",Map.of("state","ARCHIVED","archive",archive));
                    if(HandoffRecoveryInventory.receiptsOnly(archive)){
                        var complete=offlineHandoffInventory(request,actor,archive);
                        if(complete!=null&&complete.originInventory().equals(originalEvidence.get("originInventory")))
                            originalEvidence.put("offlineRecoveryInventory",complete);
                    }
                }catch(Exception failed){
                    originalEvidence.put("shareableReports",archiveRefusal(failed));
                    if(!closedReceipts.receipts().isEmpty())originalEvidence.put("closedReceipts",archiveRefusal(failed));
                    if(failureArchive!=null)originalEvidence.put("historicalFailureEvidence",archiveRefusal(failed));
                }
            }
            if(rawCaptureOwner!=null){
                try{
                    SharedHandoffEvidence.Archive archive=SharedHandoffEvidence.exportCapture(archiveRoot,
                            request.handoffEvidenceScope,captureEvidenceDirectory(request.taskId),rawCaptureOwner,rawCaptureArchive);
                    originalEvidence.put("rawCaptureEvidence",Map.of("state","ARCHIVED","archive",archive));
                }catch(Exception failed){originalEvidence.put("rawCaptureEvidence",archiveRefusal(failed));}
            }
            return originalEvidence;
        }
        if(request.kind==TaskRequest.Kind.HANDOFF_CUSTODY_PROBE){
            try{
                SharedHandoffEvidence.verify(archiveRoot,request.handoffEvidenceScope,request.handoffArchive);
                return Map.of("state","VERIFIED","archive",request.handoffArchive);
            }catch(Exception failed){return archiveRefusal(failed);}
        }
        if(request.kind!=TaskRequest.Kind.HANDOFF_CANDIDATE_PROBE||request.yaml==null||request.handoffCut==null)
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        try{
            TaskDefinition definition=parseTask(request.yaml,Paths.get(config.tasksDirectory),request.ownerNodeId);
            if(!request.taskId.equals(definition.jobId))
                throw new Conflict("HANDOFF_CONFIGURATION_CHANGED");
            return Map.of("state","VERIFIED","cut",definition.pipeline.verifyHandoffCut(request.handoffCut));
        }catch(io.github.rivomesh.cdc.JdbcJournal.Busy active){
            return Map.of("state","REFUSED","code","HANDOFF_JOURNAL_LEASE_ACTIVE");
        }catch(Exception failure){
            String code=safeCode(failure);
            if(code==null||!code.matches("(HANDOFF|WRITER_ASSIGNMENT|JOURNAL|SOURCE|SINK)_[A-Z0-9_]{1,90}"))
                code="HANDOFF_CANDIDATE_ACCESS_UNVERIFIED";
            return Map.of("state","REFUSED","code",code);
        }
    }
    Map<String,Object> stageHandoffEvidence(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffStaging.Binding binding=request.handoffStaging;
        RawCaptureHandoffStaging.Binding raw=request.handoffRawStaging;
        ControlCipher guard;
        Path shared;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(raw!=null&&(!binding.preparation().equals(raw.preparation())||!binding.evidence().equals(raw.evidence())
                    ||!binding.candidate().equals(raw.candidate())||!binding.scope().equals(raw.scope())))
                throw new Conflict("HANDOFF_RAW_STAGING_SCOPE_CHANGED");
            if(config.cluster.handoffEvidenceRoot==null)throw new Conflict("HANDOFF_ARCHIVE_DISABLED");
            shared=Path.of(config.cluster.handoffEvidenceRoot);
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        Map<String,Object> staged=new LinkedHashMap<>(HandoffStaging.stage(statePath.getParent(),shared,binding,guard));
        RawCaptureHandoffStaging.Receipt rawReceipt=raw==null?null:RawCaptureHandoffStaging.stage(statePath.getParent(),shared,raw,guard);
        if(rawReceipt!=null)staged.put("rawCapture",rawReceipt);
        synchronized(this){
            ensureOpen();currentActor(actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_EVIDENCE_STAGED";
            event.taskId=request.taskId;event.subjectId=binding.preparation();event.actor(actor);
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=binding.archive().sha256();
            event.status="STAGED";appendAudit(event);
            if(rawReceipt!=null){
                AuditStore.Event capture=new AuditStore.Event();capture.kind="MANAGED_HANDOFF_RAW_CAPTURE_STAGED";
                capture.taskId=request.taskId;capture.subjectId=binding.preparation();capture.actor(actor);capture.clientRequestHash=event.clientRequestHash;
                capture.operationHash=rawReceipt.stagedSealSha256();capture.status="STAGED";appendAudit(capture);
            }
        }
        return staged;
    }
    Map<String,Object> prepareHandoffCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        if(request.kind!=TaskRequest.Kind.HANDOFF_READINESS_RPC||plan==null||request.yaml==null)
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        ControlCipher guard;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(!Objects.equals(plan.actor(),actor.id)||!Objects.equals(plan.actorRevision(),actor.authorizationRevision))
                throw new Conflict("AUTHORIZATION_CHANGED");
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        }
        HandoffCandidateAdmission.Ready ready=HandoffCandidateAdmission.prepare(statePath.getParent(),
                request.handoffStaging,plan,request.yaml,guard,successor->{
                    synchronized(this){
                        requireCandidateHandoffScope(request,actor);
                        TaskDefinition task=parseTask(successor);
                        if(!request.taskId.equals(task.jobId))throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
                        validateTask(task,null);
                        if(Files.exists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
                            throw new Conflict("CONFIG_FILE_EXISTS");
                    }
                });
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_CANDIDATE_READY";
            event.taskId=request.taskId;event.subjectId=ready.preparation();event.actor(actor);
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=ready.configurationSha256();
            event.status=ready.desired();appendAudit(event);
        }
        return Model.JSON.convertValue(ready,Map.class);
    }
    io.github.rivomesh.cdc.JournalWriterAssignment.CutProof recheckPreparedHandoff(
            TaskRequest request,AccessControl.Principal actor,ManagedHandoff.CandidateAdmission admission)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        ControlCipher guard;
        TaskDefinition original;
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            if(plan==null||!plan.actor().equals(actor.id)||!plan.actorRevision().equals(actor.authorizationRevision))
                throw new Conflict("AUTHORIZATION_CHANGED");
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
            original=parseTask(request.yaml,Paths.get(config.tasksDirectory),plan.evidence().original().node());
            if(!request.taskId.equals(original.jobId))
                throw new Conflict("HANDOFF_CONFIGURATION_CHANGED");
        }
        var signed=new HandoffCandidateAdmission.Ready(admission.preparation(),admission.binding(),admission.desired(),
                admission.configurationSha256(),admission.stagingSha256(),admission.rawCapture());
        var staged=HandoffCandidateAdmission.verifyPrepared(statePath.getParent(),plan,guard,signed);
        synchronized(this){
            requireCandidateHandoffScope(request,actor);
            validateTask(parseTask(staged.successorYaml()),null);
            if(Files.exists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
                throw new Conflict("CONFIG_FILE_EXISTS");
        }
        var cut=plan.evidence().cut();
        return original.pipeline.verifyHandoffCut(new io.github.rivomesh.cdc.JournalWriterAssignment.ExpectedCut(
                Long.parseLong(cut.epoch()),Long.parseLong(cut.sequence()),cut.checkpointSha256()));
    }

    private void requireCandidateHandoffScope(TaskRequest request,AccessControl.Principal actor){
        HandoffStaging.Binding binding=request.handoffStaging;
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||registry.globalTaskIdentity==null)
            throw new Conflict("GLOBAL_HANDOFF_REQUIRED");
        if(binding==null||!request.reference.equals(binding.preparation())||!request.identityHash.equals(binding.evidence())
                ||!request.taskId.equals(binding.scope().task())||!request.revision.equals(binding.scope().revision())
                ||!config.cluster.id.equals(binding.scope().cluster())||!nodeId().equals(binding.candidate().node())
                ||!Objects.equals(registry.ownerDirectoryIdentity,binding.candidate().directory()))
            throw new Conflict("HANDOFF_STAGING_SCOPE_CHANGED");
        if(entries.containsKey(request.taskId)||registry.tasks.containsKey(request.taskId)
                ||!Files.notExists(reports(request.taskId),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
    }
    Map<String,Object> prepareOfflineHandoffCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        HandoffPreparations.Plan plan=request.handoffPreparation;
        ControlCipher guard;
        TaskDefinition original;
        SharedHandoffEvidence.Scope scope;
        synchronized(this){
            requireOfflineCandidate(request,actor);
            var evidence=plan.evidence();
            scope=new SharedHandoffEvidence.Scope(config.cluster.id,plan.task(),evidence.assessment(),evidence.revision(),
                    evidence.configuration(),evidence.original().directory(),evidence.candidate().directory());
            guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
            original=parseTask(request.yaml,Paths.get(config.tasksDirectory),evidence.original().node());
            if(!request.taskId.equals(original.jobId))
                throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
        }
        original.pipeline.verifyOriginalFreeze(plan.writerFreeze().cut(),plan.writerFreeze().fence());
        HandoffCandidateAdmission.Ready ready=HandoffCandidateAdmission.prepareFrozen(statePath.getParent(),scope,plan,
                request.yaml,guard,successor->{
                    synchronized(this){
                        requireOfflineCandidate(request,actor);
                        TaskDefinition task=parseTask(successor);
                        if(!request.taskId.equals(task.jobId))throw new Conflict("HANDOFF_CANDIDATE_CONFIGURATION_CHANGED");
                        validateTask(task,null);
                    }
                });
        synchronized(this){
            requireOfflineCandidate(request,actor);
            AuditStore.Event event=new AuditStore.Event();event.kind="MANAGED_HANDOFF_OFFLINE_CANDIDATE_READY";
            event.taskId=request.taskId;event.subjectId=plan.id();event.actor(actor);
            event.clientRequestHash=AuditStore.hash(request.requestId);event.operationHash=ready.configurationSha256();
            event.status=ready.desired();appendAudit(event);
        }
        return Model.JSON.convertValue(ready,Map.class);
    }

    private void requireOfflineCandidate(TaskRequest request,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);
        var plan=request.handoffPreparation;
        if(!request.offlineReadyRpc()||!Boolean.TRUE.equals(request.confirmOriginalUnavailable)
                ||plan==null||request.yaml==null||plan.writerFreeze()==null||plan.writerFreeze().offlineCommit()!=null
                ||!"ORIGINAL_FROZEN".equals(plan.phase())||!plan.id().equals(request.reference)||!plan.task().equals(request.taskId)
                ||!plan.evidence().revision().equals(request.revision)||!plan.evidence().proof().equals(request.identityHash)
                ||!plan.writerFreeze().manifestSha256().equals(request.handoffInventorySha256))
            throw new Conflict("HANDOFF_OFFLINE_COMMIT_FREEZE_REQUIRED");
        var evidence=plan.evidence();
        if(!actor.administers()||!actor.task(request.taskId)||!actor.node(evidence.original().node())
                ||!actor.node(evidence.candidate().node()))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||registry.globalTaskIdentity==null
                ||!nodeId().equals(evidence.candidate().node())
                ||!evidence.candidate().directory().equals(registry.ownerDirectoryIdentity))
            throw new Conflict("HANDOFF_OFFLINE_CANDIDATE_CHANGED");
        if(entries.containsKey(request.taskId)||registry.tasks.containsKey(request.taskId)
                ||!Files.notExists(reports(request.taskId),LinkOption.NOFOLLOW_LINKS)
                ||!Files.notExists(configurationFile(request.taskId+".yml"),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("CANDIDATE_TASK_ALREADY_PRESENT");
    }

    Map<String,Object> verifyOriginalFreeze(TaskRequest request,AccessControl.Principal actor)throws Exception{
        boolean cancelling=request.kind==TaskRequest.Kind.HANDOFF_CANCEL_FREEZE_RPC;
        HandoffPreparations.Plan plan=request.handoffPreparation;
        if(!request.originalFreezeRpc()||plan==null||request.yaml==null||!request.reference.equals(plan.id())
                ||!request.taskId.equals(plan.task()))
            throw new IllegalArgumentException("HANDOFF_ORIGINAL_FREEZE_REQUEST_INVALID");
        HandoffRecoveryInventory.ReceiptOnly inventory=cancelling
                ?plan.writerFreeze()==null?null:plan.writerFreeze().inventory()
                :request.handoffStaging==null?null:request.handoffStaging.offlineInventory();
        if(inventory==null)throw new Conflict("HANDOFF_OFFLINE_INVENTORY_UNVERIFIED");
        TaskDefinition active;
        synchronized(this){
            active=parseTask(request.yaml);
            requireOriginalFreezeInventory(request,actor,plan,active,inventory);
        }
        io.github.rivomesh.cdc.JournalWriterAssignment.CutProof checked;
        if(cancelling){
            checked=plan.writerFreeze().cut();
            active.pipeline.verifyOriginalFreeze(checked,plan.writerFreeze().fence());
        }else{
            var cut=plan.evidence().cut();
            checked=active.pipeline.verifyHandoffCut(new io.github.rivomesh.cdc.JournalWriterAssignment.ExpectedCut(
                    Long.parseLong(cut.epoch()),Long.parseLong(cut.sequence()),cut.checkpointSha256()));
        }
        synchronized(this){
            requireOriginalFreezeInventory(request,actor,plan,active,inventory);
        }
        return Map.of("cut",checked,"receiptPayloadSha256",inventory.receiptPayloadSha256());
    }

    private void requireOriginalFreezeInventory(TaskRequest request,AccessControl.Principal actor,HandoffPreparations.Plan plan,
                                                TaskDefinition active,HandoffRecoveryInventory.ReceiptOnly inventory)throws Exception{
        ensureOpen();currentActor(actor);
        var evidence=plan.evidence();
        if(!actor.administers()||!actor.task(request.taskId)||!actor.node(evidence.original().node())
                ||!actor.node(evidence.candidate().node()))throw new SecurityException("FORBIDDEN");
        if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()
                ||!evidence.original().node().equals(nodeId())
                ||!evidence.original().directory().equals(registry.ownerDirectoryIdentity)
                ||!request.revision.equals(evidence.revision())||!request.identityHash.equals(evidence.proof()))
            throw new Conflict("HANDOFF_ORIGINAL_FREEZE_CHANGED");
        var scope=new SharedHandoffEvidence.Scope(config.cluster.id,plan.task(),evidence.assessment(),evidence.revision(),
                evidence.configuration(),evidence.original().directory(),evidence.candidate().directory());
        inventory.requireScope(scope);
        Entry entry=require(request.taskId);
        Control task=registry.tasks.get(request.taskId);
        var yaml=new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory());
        if(!quietOriginal(entry,task)||task.recipientImport!=null
                ||!yaml.readTree(entry.config.workerYaml).equals(yaml.readTree(active.workerYaml))
                ||!inventory.originInventory().equals(handoffOriginInventory(request.taskId)))
            throw new Conflict("HANDOFF_ORIGINAL_FREEZE_CHANGED");
        inventory.requireReceipts(collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts));
    }

    private static boolean quietOriginal(Entry entry,Control task){
        return "STOPPED".equals(task.desired)&&"STOPPED".equals(entry.workerState)&&!entry.projectionPending
                &&(entry.worker==null||!entry.worker.alive())
                &&task.operations.stream().noneMatch(operation->"PENDING".equals(operation.status));
    }

    private synchronized HandoffRecoveryInventory.ReceiptOnly offlineHandoffInventory(
            TaskRequest request,AccessControl.Principal actor,SharedHandoffEvidence.Archive archive)throws Exception{
        ensureOpen();currentActor(actor);verifyHandoffEvidenceScope(request,true);
        Entry entry=require(request.taskId);
        Control task=registry.tasks.get(request.taskId);
        if(!quietOriginal(entry,task))return null;
        return HandoffRecoveryInventory.observe(request.handoffEvidenceScope,handoffOriginInventory(request.taskId),
                task.recipientImport!=null,collectClosedHandoffReceipts(request.taskId,request.handoffClosedReceipts),archive);
    }

    private Map<String,String> handoffOriginInventory(String task){
        return Map.of("validationReports",privateDirectoryState(reports(task)),
                "failureEvidence",privateDirectoryState(failureEvidenceDirectory(task)),
                "sourceEvidence",privateDirectoryState(captureEvidenceDirectory(task)));
    }

    private SharedHandoffEvidence.ReceiptPlan collectClosedHandoffReceipts(String task,SharedHandoffEvidence.ReceiptPlan plan){
        if(plan==null)return new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
        if(plan.refusal()!=null)return plan;
        Set<String> verified=new HashSet<>();
        for(SharedHandoffEvidence.ClosedReceipt expected:plan.receipts()){
            Receipt local=registry.requests.get(expected.request());
            OwnerReceipt actual=ownerOutcome(task,expected.request(),expected.kind());
            if(local==null||!task.equals(local.taskId)||!expected.signature().equals(local.signature)
                    ||!expected.actor().equals(local.actorId)||!expected.role().equals(local.actorRole)
                    ||!expected.phase().equals(actual.phase)||!expected.code().equals(actual.code)||!verified.add(expected.request()))
                return new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
        }
        long actual=registry.requests.entrySet().stream().filter(row->task.equals(row.getValue().taskId)).count();
        return actual==verified.size()?plan:new SharedHandoffEvidence.ReceiptPlan(List.of(),"HANDOFF_CLOSED_RECEIPT_UNPROVEN");
    }
    private void verifyHandoffEvidenceScope(TaskRequest request,boolean original){
        SharedHandoffEvidence.Scope scope=request.handoffEvidenceScope;
        if(scope==null||!config.cluster.id.equals(scope.cluster())||!request.taskId.equals(scope.task())
                ||!request.reference.equals(scope.assessment())||!request.revision.equals(scope.revision())
                ||!Objects.equals(registry.ownerDirectoryIdentity,original?scope.originalDirectory():scope.candidateDirectory()))
            throw new Conflict("HANDOFF_ARCHIVE_SCOPE_CHANGED");
    }
    private static Map<String,Object> archiveRefusal(Exception failure){
        String code=safeCode(failure);
        if(code==null||!code.matches("HANDOFF_[A-Z0-9_]{1,90}"))code="HANDOFF_ARCHIVE_UNAVAILABLE";
        return Map.of("state","REFUSED","code",code);
    }
    private static String privateDirectoryState(Path directory){
        for(Path path=directory;path!=null;path=path.getParent())if(Files.isSymbolicLink(path))return "UNSAFE";
        if(Files.isDirectory(directory,LinkOption.NOFOLLOW_LINKS))return "PRESENT";
        return Files.notExists(directory,LinkOption.NOFOLLOW_LINKS)?"ABSENT":"UNKNOWN";
    }
    Map<String,Object> databaseStructure(TaskRequest request, AccessControl.Principal actor) throws Exception {
        return databaseStructure(request,actor,null,null);
    }

    private Map<String,Object> databaseStructure(TaskRequest request, AccessControl.Principal actor,
                                                 TenantDirectory.SessionScope session,ConnectionRegistry connections) throws Exception {
        if (!structureReads.tryAcquire()) throw new Conflict("STRUCTURE_READ_BUSY");
        try {
            TaskDefinition definition;
            String authority;
            synchronized (this) {
                definition = requireStructureScope(request, actor,session,connections);
                authority = accounts().revision;
            }
            Map<String,Object> result;
            try {
                result = io.github.rivomesh.DatabaseStructure.read(definition.pipeline, request.structure);
            } catch (IllegalArgumentException | IllegalStateException rejected) {
                if (rejected.getMessage() != null && rejected.getMessage().matches("STRUCTURE_[A-Z_]+"))
                    throw new Conflict(rejected.getMessage());
                throw rejected;
            }
            synchronized (this) {
                if (requireStructureScope(request, actor,session,connections) != definition) throw new Conflict("REVISION_CHANGED");
                if (!Objects.equals(authority, accounts().revision)) throw new SecurityException("FORBIDDEN");
                result.put("revision", request.revision);
                result.put("ownerNodeId", nodeId());
                return result;
            }
        } finally {
            structureReads.release();
        }
    }

    private TaskDefinition requireStructureScope(TaskRequest request, AccessControl.Principal actor,
                                                 TenantDirectory.SessionScope session,ConnectionRegistry connections) throws Exception {
        ensureOpen();
        currentActor(actor);
        if (session != null) requireOwnerAdmin(actor,session,request.taskId,connections);
        else if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        if (!actor.task(request.taskId) || !nodeAllowed(actor)) throw new NoSuchElementException("TASK_NOT_FOUND");
        Entry entry = require(request.taskId);
        if (!registry.tasks.get(request.taskId).revision.equals(request.revision)) throw new Conflict("REVISION_CHANGED");
        return entry.config;
    }

    // Heartbeats must not wait on the task service monitor or write raw exception messages.
    final WorkerDiagnostics.ControlEvents controlEvents = new WorkerDiagnostics.ControlEvents();

    synchronized Map<String,Object> nodeDiagnostics(TaskRequest request, AccessControl.Principal supplied) throws IOException {
        ensureOpen();
        request.validate();
        var actor=currentPrincipal(supplied);
        String node=Objects.toString(workspaceMetricsNodeId(),"local");
        if (!actor.administers() || !actor.node(node)) throw new SecurityException("FORBIDDEN");
        if (!node.equals(request.taskId)) throw new Conflict("DIAGNOSTICS_NODE_UNAVAILABLE");
        if (!diagnosticReads.take(System.nanoTime())) throw new Conflict("DIAGNOSTICS_RATE_LIMITED");
        Map<String,Object> result;
        if (request.kind==TaskRequest.Kind.NODE_DIAGNOSTICS_CLEANUP) {
            if (actor.taskIds!=null) throw new SecurityException("FORBIDDEN");
            Instant cutoff=WorkerDiagnostics.cleanupCutoff(request.diagnosticSince);
            result=new LinkedHashMap<>(Map.of("removedSegments",WorkerDiagnostics.pruneNode(logDirectory,cutoff)));
        } else {
            result=WorkerDiagnostics.nodePage(logDirectory,request.cursor,request.limit,request.diagnosticTaskId,
                    request.diagnosticSince,actor::task);
            if (request.diagnosticTaskId==null && request.diagnosticSince==null && request.cursor.isEmpty())
                result.put("controlEvents",controlEvents.snapshot());
        }
        result.put("nodeId",node);
        result.put("coverage","NODE_LOCAL");
        return result;
    }

    synchronized Map<String,Object> cleanupTaskDiagnostics(TaskRequest request, AccessControl.Principal supplied) throws IOException {
        ensureOpen();
        request.validate();
        var actor=currentPrincipal(supplied);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        if (!actor.task(request.taskId) || !nodeAllowed(actor)) throw new NoSuchElementException("TASK_NOT_FOUND");
        require(request.taskId);
        return pruneTaskDiagnostics(request);
    }

    private Map<String,Object> pruneTaskDiagnostics(TaskRequest request) throws IOException {
        Instant cutoff=WorkerDiagnostics.cleanupCutoff(request.diagnosticSince);
        return Map.of("removedSegments",WorkerDiagnostics.pruneTask(logDirectory.resolve(request.taskId+".log"),cutoff));
    }

    Map<String,Object> decodeProgress(String id, AccessControl.Principal actor) throws Exception {
        return decodeProgress(id,actor,null,null);
    }

    private Map<String,Object> decodeProgress(String id, AccessControl.Principal actor,
                                             TenantDirectory.ConnectionAccess access, ConnectionRegistry connections) throws Exception {
        Entry entry;
        synchronized (this) {
            ensureOpen();
            currentActor(actor);
            if (access != null) requireTenantEndpoints(id,access,connections);
            else if (!actor.administers()) throw new SecurityException("FORBIDDEN");
            if (!actor.task(id) || !nodeAllowed(actor)) throw new NoSuchElementException("TASK_NOT_FOUND");
            if (!diagnosticReads.take(System.nanoTime())) throw new Conflict("DIAGNOSTICS_RATE_LIMITED");
            entry = require(id);
        }
        var result = entry.progressSample.read(progressChecks, () ->
                WorkerJdbcTrust.withFiles(managedFiles, () -> SourceCaptureRecovery.decodeProgress(entry.config.pipeline)));
        synchronized (this) {
            ensureOpen();
            currentActor(actor);
            if (entry != require(id) || !nodeAllowed(actor)) throw new Conflict("SOURCE_REVIEW_STALE");
            return result;
        }
    }

    Map<String,Object> workerDiagnostics(TaskRequest request,AccessControl.Principal actor)throws Exception{
        return workerDiagnostics(request,actor,actor.administers());
    }

    private synchronized Map<String,Object> workerDiagnostics(TaskRequest request,AccessControl.Principal actor,
                                                              boolean technical)throws Exception{
        String id=request.taskId,subscription=request.subscriptionId;
        ensureOpen();
        currentActor(actor);
        if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
        Entry entry=require(id);
        if(subscription!=null&&entry.config.pipeline.targets.stream().noneMatch(target->subscription.equals(target.id)))
            throw new Conflict("DIAGNOSTICS_TARGET_UNKNOWN");
        if(!diagnosticReads.take(System.nanoTime()))throw new Conflict("DIAGNOSTICS_RATE_LIMITED");
        Map<String,Object> result=WorkerDiagnostics.page(logDirectory.resolve(id+".log"),request.cursor,
                request.limit,subscription,request.diagnosticCategory,request.diagnosticSince,technical);
        if (technical && request.cursor.isEmpty()) {
            Instant earliest=WorkerDiagnostics.validatePage(request.cursor,request.limit,subscription,
                    request.diagnosticCategory,request.diagnosticSince);
            Set<String> targets=subscription==null ? Set.of() : Set.of(subscription);
            result.put("failureContexts",WorkerDiagnostics.failureContexts(logDirectory.resolve(id+".log"),targets).stream()
                    .filter(item -> Objects.equals(subscription,item.path("subscriptionId").textValue()))
                    .filter(item -> request.diagnosticCategory==null || request.diagnosticCategory.equals(item.path("phase").asText()))
                    .filter(item -> earliest==null || !Instant.parse(item.path("at").asText()).isBefore(earliest))
                    .limit(6).toList());
        }
        if (technical && subscription == null && actor.administers())
            result.put("sourceEndpoints", io.github.rivomesh.SourceConnectionDiagnostics.endpoints(entry.config.pipeline));
        result.put("ownerNodeId",Objects.toString(workspaceMetricsNodeId(),"local"));
        return result;
    }

    Map<String,Object> taskDiagnosticBundle(TaskRequest request,AccessControl.Principal actor) throws Exception {
        var bundle=readTaskDiagnosticBundle(request,actor);
        if (Boolean.TRUE.equals(bundle.get("statusAvailable")) && bundle.get("status") instanceof Map<?,?> status) {
            var diagnostic = SourceCaptureRecovery.diagnosticReview((String) bundle.get("sourceProduct"), status);
            if (diagnostic != null) {
                try {
                    var review = captureRecovery(request.taskId,actor);
                    if (Objects.equals(status.get("error_count"),review.get("errorGeneration")))
                        diagnostic.copy(review, bundle);
                } catch (SecurityException | InterruptedException interrupted) {
                    throw interrupted;
                } catch (Conflict conflict) {
                    if ("AUTHORIZATION_CHANGED".equals(conflict.getMessage())) throw conflict;
                    diagnostic.unavailable(bundle);
                } catch (Exception unavailable) {
                    diagnostic.unavailable(bundle);
                }
            }
        }
        return bundle;
    }

    private synchronized Map<String,Object> readTaskDiagnosticBundle(TaskRequest request,AccessControl.Principal actor) throws Exception {
        String id = request.taskId;
        ensureOpen();
        currentActor(actor);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        if (!actor.task(id) || !nodeAllowed(actor)) throw new NoSuchElementException("TASK_NOT_FOUND");
        Entry entry = require(id);
        if (!diagnosticReads.take(System.nanoTime())) throw new Conflict("DIAGNOSTICS_RATE_LIMITED");
        var control = registry.tasks.get(id);
        var targets = new LinkedHashMap<String,Object>();
        var subscriptions = new LinkedHashMap<String,com.fasterxml.jackson.databind.JsonNode>();
        for (var delivery : Model.JSON.valueToTree(entry.database.get("subscriptions")))
            subscriptions.put(delivery.path("id").asText(),delivery);
        for (var target : entry.config.pipeline.targets) {
            var summary = new LinkedHashMap<String,Object>();
            summary.put("product",target.productId());
            var delivery = subscriptions.get(target.id);
            if (delivery != null) {
                for (String key : List.of("acknowledged","appliedSequence","coveredSequence","errorSequence","backlog","pendingTransactions")) {
                    String count = delivery.path(key).asText();
                    if (count.matches("[0-9]{1,19}")) summary.put(key,count);
                }
                String code = WorkerDiagnostics.publicCode(delivery.path("errorCode").textValue());
                if (code != null) summary.put("errorCode",code);
            }
            targets.put(target.id,summary);
        }
        var status = new LinkedHashMap<String,Object>();
        for (String key : List.of("phase","run_state","error_stage","worker_error_stage","normalized_sequence",
                "lastSequence","captured_sequence","applied_sequence","covered_sequence","error_count",
                "error_sequence","pending_transactions","snapshot_rows","completed_tables","table_count","captureLeaseState"))
            if (entry.database.containsKey(key)) status.put(key,entry.database.get(key));
        for (String key : List.of("error_code","worker_error_code")) {
            String code = WorkerDiagnostics.publicCode((String)entry.database.get(key));
            if (code != null) status.put(key,code);
        }
        var position = Model.JSON.valueToTree(entry.database.get("sourcePosition")).path("payload");
        var checkpoint = new LinkedHashMap<String,String>();
        for (String key : List.of("lsn","commitLsn","readLsn","csn","scn","position")) {
            String value = position.path(key).asText();
            if (value.matches("[0-9]{1,30}|[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}")) checkpoint.put(key,value);
        }
        var operations = control.operations.reversed().stream().limit(25).map(operation -> {
            var item = new LinkedHashMap<String,String>();
            item.put("action",operation.action);
            item.put("status",operation.status);
            item.put("createdAt",operation.createdAt);
            if (operation.finishedAt != null) item.put("finishedAt",operation.finishedAt);
            String code = WorkerDiagnostics.publicCode(operation.code);
            if (code != null) item.put("code",code);
            return item;
        }).toList();
        var bundle = new LinkedHashMap<>(WorkerDiagnostics.bundleEvents(logDirectory.resolve(id+".log"),targets.keySet()));
        bundle.put("formatVersion",1);
        bundle.put("taskId",id);
        bundle.put("ownerNodeId",Objects.toString(workspaceMetricsNodeId(),"local"));
        bundle.put("exportedAt",Instant.now().toString());
        bundle.put("runtimeVersion",NodeDirectory.version());
        bundle.put("artifactSha256",NodeDirectory.artifact());
        bundle.put("statusAvailable",entry.statusAvailable);
        bundle.put("statusObservedAt",entry.observedAt);
        bundle.put("desired",control.desired);
        bundle.put("workerState",entry.workerState);
        bundle.put("sourceProduct",entry.config.pipeline.effectiveSourceType());
        bundle.put("sourceEndpoints",io.github.rivomesh.SourceConnectionDiagnostics.endpoints(entry.config.pipeline));
        bundle.put("journalMode",entry.config.pipeline.journal.mode);
        bundle.put("status",status);
        bundle.put("checkpoint",checkpoint);
        var topologyAction = SourceCaptureRecovery.topologyActionForProduct(entry.config.pipeline.effectiveSourceType());
        if (topologyAction != null && topologyRiskActive(entry,control))
            bundle.put(topologyAction.acceptedAtKey(),control.topologyRisk.acceptedAt());
        bundle.put("targets",targets);
        bundle.put("operations",operations);
        return bundle;
    }

    private record ReviewKey(String actor, TenantDirectory.SessionScope session, String revision,
                             String action, long generation, TaskDefinition definition) {}
    private record ReviewJob(ReviewKey key, CompletableFuture<Map<String,Object>> result) {}
    private final Map<String,ReviewJob> ddlReviews = new HashMap<>();
    private final ExecutorService reviewThreads = new ThreadPoolExecutor(0,2,15,TimeUnit.SECONDS,
            new SynchronousQueue<>(),daemon("rivomesh-ddl-review"));

    // Clients poll the same authenticated request. A second request must not open another CN slot.
    private synchronized Map<String,Object> pollDdlReview(TaskRequest request, AccessControl.Principal actor,
            TenantDirectory.SessionScope session, ConnectionRegistry connections) throws Exception {
        ensureOpen();
        currentActor(actor);
        requireOwnerAdmin(actor,session,request.taskId,connections);
        requireDdlRevision(request);
        var entry=require(request.taskId);
        if(entry.replayBusy()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
        var key=new ReviewKey(actor.id,session,request.revision,request.kindWire(),request.errorCount,entry.config);
        var job=ddlReviews.get(request.taskId);
        if(job!=null && !key.equals(job.key())) {
            if(!job.result().isDone()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
            job=null;
        }
        if(job==null) {
            var created=new ReviewJob(key,new CompletableFuture<>());
            try {
                reviewThreads.execute(()->{
                    try {
                        created.result().complete(WorkerJdbcTrust.withFiles(managedFiles,
                                ()->reviewNativeDdl(request,actor,session,connections)));
                    } catch(Exception error) {
                        created.result().completeExceptionally(error);
                    } finally {
                        synchronized(TaskService.this) {
                            if(!scheduler.isShutdown()) scheduler.schedule(()->{
                                synchronized(TaskService.this){ddlReviews.remove(request.taskId,created);}
                            },30,TimeUnit.SECONDS);
                        }
                    }
                });
            } catch(RejectedExecutionException busy) {throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");}
            ddlReviews.put(request.taskId,created);
        } else if(job.result().isDone()) {
            ddlReviews.remove(request.taskId);
            try {return job.result().get();}
            catch(ExecutionException failed) {
                if(failed.getCause() instanceof Exception cause) throw cause;
                throw failed;
            }
        }
        return Map.of("reviewPending",true);
    }

    Map<String,Object> reviewNativeDdl(TaskRequest request,AccessControl.Principal actor)throws Exception{
        return reviewNativeDdl(request,actor,null,null);
    }

    private Map<String,Object> reviewNativeDdl(TaskRequest request,AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                               ConnectionRegistry connections) throws Exception {
        var route=request.ddlRoute();
        if (route == null) throw new IllegalArgumentException("SOURCE_DDL_REVIEW_UNAVAILABLE");
        TaskDefinition definition;
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(session!=null) requireOwnerAdmin(actor,session,request.taskId,connections);
            else if(!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(request.taskId)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            var entry = require(request.taskId);
            if (entry.replayBusy()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
            definition=entry.config;
            requireDdlRevision(request);
        }
        Map<String,Object> reviewed;
        try {
            reviewed=route.providerOwned()
                    ? SourceDdlRecovery.reviewForAction(definition.pipeline,route.action(),request.errorCount)
                    : SourceSchemaWorkflows.forAction(route.action()).review(definition.pipeline,request.errorCount);
        }
        catch(IllegalStateException rejected){
            if(rejected.getMessage()!=null&&(route.publicError(rejected.getMessage())
                    || SourceDdlRecovery.isFailure(definition.pipeline, rejected.getMessage())))
                throw new Conflict(rejected.getMessage());
            throw rejected;
        }
        synchronized(this){
            ensureOpen();currentActor(actor);
            requireDdlRevision(request);
            if(definition!=require(request.taskId).config)throw new Conflict("REVISION_CHANGED");
        }
        return reviewed;
    }

    private void requireDdlRevision(TaskRequest request){
        if(!Objects.equals(registry.tasks.get(request.taskId).revision,request.revision))
            throw new Conflict("REVISION_CHANGED");
    }

    Map<String,Object> captureRecovery(String id,AccessControl.Principal actor)throws Exception{
        return captureRecovery(id,actor,null,null,false);
    }

    private Map<String,Object> captureRecovery(String id,AccessControl.Principal actor,TenantDirectory.SessionScope session,
                                               ConnectionRegistry connections,boolean quick) throws Exception {
        TaskDefinition definition;String revision;
        synchronized(this){
            ensureOpen();currentActor(actor);if(session!=null) requireOwnerAdmin(actor,session,id,connections);
            else if(!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
            var entry = require(id);
            if (entry.replayBusy()) throw new Conflict("SCHEMA_REPLAY_IN_PROGRESS");
            definition=entry.config;revision=registry.tasks.get(id).revision;
        }
        Map<String,Object> result;
        try{result=quick ? CaptureRecoveryReview.summary(definition.pipeline) : CaptureRecoveryReview.inspect(definition.pipeline);}
        catch(IllegalStateException failure){
            String code=failure.getMessage();
            // A new local task has no checkpoint until the first Worker opens its journal.
            if ("JOURNAL_NOT_INITIALIZED".equals(code)) throw new Conflict("SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR");
            if("SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR".equals(code)||"SOURCE_REVIEW_STALE".equals(code))throw new Conflict(code);
            throw failure;
        }
        synchronized(this){
            ensureOpen();currentActor(actor);
            if(definition!=require(id).config||!revision.equals(registry.tasks.get(id).revision))
                throw new Conflict("SOURCE_REVIEW_STALE");
        }
        return result;
    }
    Map<String,Object> captureExclusions(String id,String after,int limit,AccessControl.Principal actor)throws Exception{
        return captureExclusions(id,after,limit,actor,null,null);
    }
    private Map<String,Object> captureExclusions(String id,String after,int limit,AccessControl.Principal actor,
            TenantDirectory.SessionScope session,ConnectionRegistry connections)throws Exception{
        TaskDefinition definition;
        String revision;
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(session!=null)requireOwnerAdmin(actor,session,id,connections);
            else if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
            if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(id).config;
            revision=registry.tasks.get(id).revision;
        }
        Map<String,Object> page;
        try(io.github.rivomesh.cdc.JdbcJournal journal=new io.github.rivomesh.cdc.JdbcJournal(definition.pipeline.existingJournalSettings())){
            journal.verifyIdentity(definition.pipeline.fingerprint(),definition.pipeline.subscribers());
            page=journal.captureExclusions(after,limit);
        }
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(!revision.equals(registry.tasks.get(id).revision))throw new Conflict("SOURCE_REVIEW_STALE");
        }
        return page;
    }
    private synchronized Void authorizePendingAdmin(String id, Operation pending) {
        if (pending.tenantSession == null) return authorizeCapture(pending);
        ensureOpen();
        var state = accounts();
        var scope = pending.tenantSession;
        var user = state.users.get(pending.actorId);
        if (user == null || !user.enabled || user.deleted) throw new SecurityException("FORBIDDEN");
        var member = TenantDirectory.membership(state,pending.actorId,scope.login(),scope.tenant());
        if (!Objects.equals(state.revision,pending.failureActorRevision) || member == null || !member.administers()
                || !new TenantOwnership(state.tenantOwners).owns(scope.tenant(),TenantOwnership.Kind.TASK,id))
            throw new SecurityException("FORBIDDEN");
        return null;
    }

    private synchronized Void authorizeCapture(Operation pending) {
        ensureOpen();
        AccountDirectory.State directory=accounts();
        AccountDirectory.User user=directory.users.get(pending.actorId);
        if(!Objects.equals(directory.revision,pending.failureActorRevision)||user==null
                ||!user.enabled||user.deleted||user.role!=PlatformConfig.Role.ADMIN)
            throw new SecurityException("FORBIDDEN");
        return null;
    }
    private RetainedCaptureArchive.Owner captureReceiptOwner(String id)throws Exception{
        if(config.cluster==null||!config.cluster.sharedTasks)return null;
        return new RetainedCaptureArchive.Owner(id,config.cluster.nodeId,ownerDirectoryIdentity());
    }
    private Path captureEvidenceDirectory(String id){
        return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("capture-evidence").resolve(id);
    }
    private Path reports(String id){return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("validations").resolve(id);}
    private Path reportsForRead(String id,String report,AccessControl.Principal actor,HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        Control task=registry.tasks.get(id);
        Path live=reports(id);
        if(authorized==null)return live;
        if(task.recipientImport==null)throw new Conflict("HANDOFF_ADOPTED_SCOPE_CHANGED");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        boolean started=task.recipientStart!=null;
        if(!started&&!Files.notExists(live,LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
        Path adopted;
        try{
            adopted=HandoffEvidenceAdoption.reports(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                    authorized.committedRevision(),task.recipientImport,guard,report,actor::node,authorized);
        }catch(NoSuchElementException missing){
            if(started&&(report==null||Files.isDirectory(live.resolve(report),LinkOption.NOFOLLOW_LINKS)))return live;
            throw missing;
        }
        if(adopted==null)throw new Conflict("HANDOFF_ADOPTED_CUSTODY_UNAVAILABLE");
        if(report!=null&&!Files.notExists(live.resolve(report),LinkOption.NOFOLLOW_LINKS))throw new Conflict("HANDOFF_ADOPTED_PATH_OCCUPIED");
        return adopted;
    }
    synchronized Map<String,Object> adoptedHandoffReceipt(String id,String request,AccessControl.Principal actor,
                                                        HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        var receipt=HandoffEvidenceAdoption.receipt(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,request,actor::node,authorized);
        if(receipt==null)throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        return Map.of("id",receipt.request(),"status",receipt.phase(),"code",receipt.code(),"actorRole",receipt.role());
    }
    synchronized Map<String,Object> adoptedRawHistory(String id,AccessControl.Principal actor,
                                                      HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("HANDOFF_RAW_HISTORY_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        return HandoffEvidenceAdoption.rawHistory(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,actor::node,authorized);
    }
    synchronized Map<String,Object> adoptedFailureHistory(String id,AccessControl.Principal actor,
                                                          HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(!actor.administers()||!actor.task(id)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        require(id);
        Control task=registry.tasks.get(id);
        if(authorized==null||task.recipientImport==null)throw new NoSuchElementException("HANDOFF_FAILURE_HISTORY_NOT_FOUND");
        ControlCipher guard=new ControlCipher(config.cluster.taskKey,config.cluster.id,registry.globalTaskIdentity);
        return HandoffEvidenceAdoption.failureHistory(statePath.getParent(),id,nodeId(),registry.ownerDirectoryIdentity,
                authorized.committedRevision(),task.recipientImport,guard,actor::node,authorized);
    }
    private Path failureEvidenceDirectory(String id){return Paths.get(config.dataDirectory).toAbsolutePath().normalize().resolve("failure-evidence").resolve(id);}
    private io.github.rivomesh.recovery.FailureEvidence.Scope failureEvidenceScope(String id)throws Exception{
        io.github.rivomesh.recovery.FailureEvidence.Scope scope=new io.github.rivomesh.recovery.FailureEvidence.Scope();scope.taskId=id;scope.ownerNodeId=nodeId()==null?"local":nodeId();scope.ownerDirectoryId=ownerDirectoryIdentity();return scope;
    }
    synchronized Map<String,Object> failureEvidence(String id,String evidence,String view,int from,int limit,AccessControl.Principal actor)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");require(id);
        return readFailureEvidence(id,evidence,view,from,limit,actor);
    }
    private Map<String,Object> readFailureEvidence(String id,String evidence,String view,int from,int limit,AccessControl.Principal actor)throws Exception{
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");io.github.rivomesh.recovery.FailureEvidence.uuid(evidence);
        if(view!=null&&!Arrays.asList("RAW","NORMALIZED").contains(view))throw new IllegalArgumentException("FAILURE_EVIDENCE_PAGE_INVALID");
        Map<String,Object> result=backend.failureEvidence(failureEvidenceDirectory(id),failureEvidenceScope(id),evidence,view,from,limit);
        AuditStore.Event event=new AuditStore.Event();event.kind=view==null?"FAILURE_EVIDENCE_SUMMARY_READ":"FAILURE_EVIDENCE_EVENTS_READ";event.action=view==null?"READ_FAILURE_SUMMARY":"READ_FAILURE_EVENTS";event.taskId=id;event.subjectId=evidence;event.operationHash=String.valueOf(result.get("hash"));event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    Map<String,Object> reviewDestinationReceipt(TaskRequest request,AccessControl.Principal actor)throws Exception{
        TaskDefinition definition;
        synchronized(this){
            definition=destinationReceiptTask(request,actor).config;
        }
        Map<String,Object> result;
        try{
            result=backend.reviewDestinationReceipt(definition,request.subscriptionId,request.errorCount);
        }catch(io.github.rivomesh.SyncFailure refused){
            if (BrokerMessageBindings.receiptReviewError(refused.code, true)) throw new Conflict(refused.code);
            throw refused;
        }catch(IllegalStateException|IllegalArgumentException invalid){
            String code=invalid.getMessage();
            if (code != null && (code.matches("DESTINATION_RECEIPT_[A-Z_]{3,100}") || BrokerMessageBindings.receiptReviewError(code, false)
                    || TargetRecoveryCompatibility.matchesError(code)
                    || io.github.rivomesh.cdc.AnalyticalTargetV1.profiles().stream().anyMatch(profile ->
                    profile.receiptErrorPrefix() != null && code.startsWith(profile.receiptErrorPrefix())
                            && code.substring(profile.receiptErrorPrefix().length()).matches("[A-Z_]{3,100}"))
                    || io.github.rivomesh.cdc.CatalogSnapshots.catalogProducts().stream().anyMatch(product ->
                    code.startsWith(product + "_") && code.substring(product.length() + 1).matches("[A-Z_]{3,100}"))
                    || io.github.rivomesh.cdc.MessageConnectorV1.providerCatalogProducts().stream().anyMatch(product ->
                    code.matches(product + "_[A-Z_]{3,100}"))))
                throw new Conflict(code);
            throw invalid;
        }
        synchronized(this){
            if(destinationReceiptTask(request,actor).config!=definition)throw new Conflict("REVISION_CHANGED");
            AuditStore.Event audit=new AuditStore.Event();
            audit.kind="DESTINATION_RECEIPT_READ";audit.action="READ_DESTINATION_RECEIPT";audit.taskId=request.taskId;
            audit.subjectId=request.subscriptionId;audit.actor(actor);
            audit.operationHash=(String)result.get("nativeReceiptSha256");audit.status="RESPONSE_PREPARED";
            appendAudit(audit);
        }
        return result;
    }

    private Entry destinationReceiptTask(TaskRequest request,AccessControl.Principal actor){
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(request.taskId)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        Entry entry=require(request.taskId);
        Control control=registry.tasks.get(request.taskId);
        if(!request.revision.equals(control.revision))throw new Conflict("REVISION_CHANGED");
        if(!"PAUSED".equals(control.desired))throw new Conflict("DESTINATION_RECEIPT_REQUIRES_PIPELINE_PAUSED");
        if(entry.config.pipeline.targets.stream().noneMatch(
                target->request.subscriptionId.equals(target.id)&&io.github.rivomesh.cdc.DestinationReceiptReview.supports(target)))
            throw new Conflict("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
        return entry;
    }

    record RecoveryState(TaskDefinition definition,Path path,String revision,String configurationVersion,
                         String desired,boolean operationPending) {}

    synchronized RecoveryState recoveryState(String task) {
        Entry entry=require(task);
        Control control=registry.tasks.get(task);
        return new RecoveryState(entry.config,entry.path,control.revision,control.configurationVersion,
                control.desired,control.operations.stream().anyMatch(op->"PENDING".equals(op.status)));
    }

    synchronized void requireRecoveryController(AccessControl.Principal actor,String task) {
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers()||!actor.task(task)||!nodeAllowed(actor))throw new SecurityException("FORBIDDEN");
    }

    Map<String,Object> planMessageNotice(TaskRequest request,AccessControl.Principal actor)throws Exception {
        return messageRecovery.planMessageNotice(request,actor);
    }

    MessageNoticePlanning.DispatchReceipt dispatchMessageNotice(DurableMessageRecovery.MessageNoticePreflight retained,
            AccessControl.Principal actor,MessageNoticePlanning.DispatchFence fence)throws Exception {
        return messageRecovery.dispatchMessageNotice(retained,actor,fence);
    }

    Map<String,Object> probeMessageNoticeCatalog(MessageNoticeCatalog.Selection selection,AccessControl.Principal actor)throws Exception {
        return messageRecovery.probeMessageNoticeCatalog(selection,actor);
    }

    Map<String,Object> reviewPublicationReceipt(TaskRequest request,AccessControl.Principal actor,String authority,
                                                  ControlCipher cipher)throws Exception {
        return messageRecovery.reviewPublicationReceipt(request,actor,authority,cipher);
    }

    TaskDefinition noticeConfiguration(TaskRequest request,AccessControl.Principal actor)throws IOException {
        return messageRecovery.configuration(request,actor);
    }

    Map<String,Object> tenantRecoveryRead(AccessControl.Principal actor,TenantDirectory.SessionScope session,
            TaskRequest request,ConnectionRegistry connections) throws Exception {
        var id=request.taskId;
        synchronized(this) {
            requireOwnerAdmin(actor,session,id,connections);
            request.validate();
            if (request.kind==TaskRequest.Kind.FAILURE_EVIDENCE_SUMMARY)
                return readFailureEvidence(id,request.reference,null,0,1,actor);
            if (request.kind==TaskRequest.Kind.FAILURE_EVIDENCE_EVENTS)
                return readFailureEvidence(id,request.reference,request.action,Integer.parseInt(request.cursor),request.limit,actor);
        }
        return switch(request.kind) {
            case SKIP_PLAN -> skipPlan(id,request.reference,"NATIVE".equals(request.action),actor,session);
            case GAP_VERIFICATION -> gapVerificationPlan(id,request.reference,actor,session);
            case GAPS,SKIP_PLANS -> recoveryPage(id,request.target,request.cursor,request.limit,
                    request.kind==TaskRequest.Kind.GAPS,actor,session);
            default -> throw new SecurityException("FORBIDDEN");
        };
    }

    private Entry recoveryRead(String id,AccessControl.Principal actor,TenantDirectory.SessionScope session)throws Exception {
        if (session==null) return recoveryRead(id,actor);
        if (!ownerTaskAccess(actor,session,id,true).administrator() || tenantTaskBindings(require(id).config.pipeline,
                new TenantOwnership(accounts().tenantOwners),session.tenant()) == null) throw new SecurityException("FORBIDDEN");
        if (!skipRecoveryEnabled()) throw new Conflict("SKIP_DISABLED");
        return require(id);
    }
    private Entry recoveryRead(String id,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");if(!skipRecoveryEnabled())throw new Conflict("SKIP_DISABLED");return require(id);
    }
    Map<String,Object> correctionPreview(TaskRequest request,AccessControl.Principal actor)throws Exception{
        String id=request.taskId,authority;
        TaskDefinition definition;
        io.github.rivomesh.recovery.FailureEvidence.Scope scope;
        synchronized(this){
            definition=recoveryRead(id,actor).config;
            Control task=registry.tasks.get(id);
            if(!task.revision.equals(request.revision))throw new Conflict("REVISION_CHANGED");
            if(!"PAUSED".equals(task.desired))throw new Conflict("CORRECTION_REQUIRES_PIPELINE_PAUSED");
            if(task.operations.stream().anyMatch(o->"PENDING".equals(o.status)))throw new Conflict("OPERATION_PENDING");
            authority=accounts().revision;
            scope=failureEvidenceScope(id);
        }
        boolean schema=request.kind==TaskRequest.Kind.CORRECTION_SCHEMA;
        Map<String,Object> result;
        try{
            result=backend.correction(definition,failureEvidenceDirectory(id),scope,request.correction,
                    schema,null,actor.id,request.subscriptionId,request.errorCount,()->false);
        }catch(IllegalArgumentException|IllegalStateException failure){
            String safe=safeCode(failure);
            if(safe.startsWith("CORRECTION_")||safe.startsWith("COMPENSATION_")||safe.startsWith("FAILURE_")
                    ||safe.startsWith("REPAIR_")||safe.startsWith("SINK_")||"ERROR_GENERATION_CHANGED".equals(safe))
                throw new Conflict(safe);
            throw failure;
        }
        synchronized(this){
            if(recoveryRead(id,actor).config!=definition||!registry.tasks.get(id).revision.equals(request.revision))
                throw new Conflict("REVISION_CHANGED");
            if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="CORRECTION_REVIEW";
            event.action=schema?"READ_CORRECTION_SCHEMA":"READ_CORRECTION_PREVIEW";
            event.taskId=id;event.subjectId=request.correction.evidenceId;
            event.operationHash=String.valueOf(result.getOrDefault("hash",request.correction.evidenceHash));
            event.actor(actor);event.status="RESPONSE_PREPARED";
            appendAudit(event);return result;
        }
    }
    Map<String,Object> skipPlan(String id,String plan,boolean nativeProof,AccessControl.Principal actor)throws Exception{
        return skipPlan(id,plan,nativeProof,actor,null);
    }
    private Map<String,Object> skipPlan(String id,String plan,boolean nativeProof,AccessControl.Principal actor,TenantDirectory.SessionScope session)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor,session).config;authority=accounts().revision;}
        Map<String,Object> result=backend.skipPlan(definition,plan,nativeProof);
        synchronized(this){if(recoveryRead(id,actor,session).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind="SKIP_PLAN_READ";event.action=nativeProof?"READ_SKIP_NATIVE_PROOF":"READ_SKIP_PLAN";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("planHash"));event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> gapVerificationPlan(String id,String plan,AccessControl.Principal actor)throws Exception{
        return gapVerificationPlan(id,plan,actor,null);
    }
    private Map<String,Object> gapVerificationPlan(String id,String plan,AccessControl.Principal actor,TenantDirectory.SessionScope session)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor,session).config;authority=accounts().revision;}
        Map<String,Object> result=backend.gapVerificationPlan(definition,plan);
        synchronized(this){if(recoveryRead(id,actor,session).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind="GAP_VERIFICATION_READ";event.action="READ_GAP_VERIFICATION";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("hash"));event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> recoveryPage(String id,String subscription,String cursor,int limit,boolean gaps,AccessControl.Principal actor)throws Exception{
        return recoveryPage(id,subscription,cursor,limit,gaps,actor,null);
    }
    private Map<String,Object> recoveryPage(String id,String subscription,String cursor,int limit,boolean gaps,AccessControl.Principal actor,TenantDirectory.SessionScope session)throws Exception{
        TaskDefinition definition;String authority;
        synchronized(this){definition=recoveryRead(id,actor,session).config;authority=accounts().revision;}
        Map<String,Object> result=backend.recoveryPage(definition,subscription,cursor,limit,gaps);
        synchronized(this){if(recoveryRead(id,actor,session).config!=definition)throw new Conflict("REVISION_CHANGED");if(!Objects.equals(authority,accounts().revision))throw new SecurityException("FORBIDDEN");AuditStore.Event event=new AuditStore.Event();event.kind=gaps?"DATA_GAPS_READ":"SKIP_PLANS_READ";event.action=gaps?"READ_DATA_GAPS":"READ_SKIP_PLANS";event.taskId=id;event.subjectId=subscription;event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;}
    }
    Map<String,Object> validationReports(String id,String after,int limit,AccessControl.Principal actor)throws Exception{
        return validationReports(id,after,limit,actor,null);
    }
    Map<String,Object> validationReports(String id,String after,int limit,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        TaskDefinition definition;
        Path workspace,live=null;
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(actor==null||!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
            definition=require(id).config;
            workspace=reportsForRead(id,null,actor,authorized);
            if(!workspace.equals(reports(id))&&registry.tasks.get(id).recipientStart!=null)live=reports(id);
        }
        Map<String,Object> page=io.github.rivomesh.validation.ValidationStore.catalog(workspace,live,after,limit);
        synchronized(this){
            ensureOpen();
            currentActor(actor);
            if(definition!=require(id).config)throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind="VALIDATION_CATALOG_READ";event.action="READ_VALIDATION_CATALOG";event.taskId=id;
            event.actor(actor);event.status="RESPONSE_PREPARED";
            appendAudit(event);
        }
        return page;
    }
    Map<String,Object> validationReport(String id,String reportId,AccessControl.Principal actor)throws Exception{
        return validationReport(id,reportId,actor,null);
    }
    synchronized Map<String,Object> validationReport(String id,String reportId,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        currentActor(actor);if(actor==null||!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");Entry entry=require(id);
        if(reportId==null||!UUID.fromString(reportId).toString().equals(reportId))throw new IllegalArgumentException("VALIDATION_ID_INVALID");Map<String,Object> result=backend.validationReport(entry.config,reportsForRead(id,reportId,actor,authorized),reportId);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_REPORT_READ";event.action="READ_VALIDATION_REPORT";event.taskId=id;event.subjectId=reportId;event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    synchronized Map<String,Object> validationStorage(String id,String reportId,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
        if(!actor.task(id)||!nodeAllowed(actor))throw new NoSuchElementException("TASK_NOT_FOUND");
        require(id);
        Map<String,Object> result;
        try{
            Path workspace=reportsForRead(id,reportId,actor,authorized);
            result=io.github.rivomesh.validation.ValidationStore.storage(workspace,reportId);
            if(!workspace.equals(reports(id)))result.put("adoptedReadOnly",true);
            ValidationRetention.Review retained=ValidationRetention.observe(workspace,reportId);
            if(config.validationRetentionMinimumDays>0||retained!=null)result.put("retentionMinimumDays",config.validationRetentionMinimumDays);
            if(retained!=null)result.put("retention",retained);
            if(workspace.equals(reports(id))&&validationArchiveRoot()!=null)result.put("archiveEnabled",true);
            if(workspace.equals(reports(id))&&config.validationArchiveReclaim)result.put("reclaimEnabled",true);
            ValidationArchive.Seal archive=ValidationArchive.observe(workspace.resolve(reportId),reportId);
            if(archive!=null){
                ValidationArchive.Scope scope=validationArchiveScope(id,reportId,true);
                if(!scope.equals(archive.scope()))throw new Conflict("VALIDATION_ARCHIVE_SCOPE_INVALID");
                result.put("archive",Map.of("id",archive.archiveId(),"archivedAt",archive.archivedAt(),
                        "actorId",archive.actorId(),"sha256",ValidationArchive.digest(archive),
                        "bytes",archive.files().values().stream().mapToLong(ValidationArchive.FileSeal::bytes).sum()));
            }
        }
        catch(io.github.rivomesh.SyncFailure unavailable){throw new Conflict(unavailable.code);}
        AuditStore.Event event=new AuditStore.Event();
        event.kind="VALIDATION_STORAGE_READ";event.action="READ_VALIDATION_STORAGE";event.taskId=id;event.subjectId=reportId;
        event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);
        return result;
    }
    private Path validationArchiveRoot(){return config.validationArchiveDirectory==null?null:Paths.get(config.validationArchiveDirectory);}
    private ValidationArchive.Scope validationArchiveScope(String task,String report,boolean existing)throws Exception{
        if(existing&&!Files.isRegularFile(statePath.getParent().resolve("owner-directory-id"),LinkOption.NOFOLLOW_LINKS))
            throw new Conflict("OWNER_DIRECTORY_REQUIRED");
        return new ValidationArchive.Scope(task,ownerDirectoryIdentity(),report);
    }
    private void authorizeValidationMaintenance(Operation pending){
        AccountDirectory.State access=accounts();AccountDirectory.User user=access.users.get(pending.actorId);
        if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled
                ||user.deleted||user.role!=PlatformConfig.Role.ADMIN)throw new Conflict("FORBIDDEN");
    }
    private static String journalMigrationAction(PipelineConfig pipeline){
        if(LocalJournalNamespaceMigration.supportsManaged(pipeline))return TaskRequest.MIGRATE_LOCAL_JOURNAL;
        var migration = JournalObjectMigration.managedProfile(pipeline);
        if (migration != null) return migration.action();
        return null;
    }
    private boolean stoppedMaintenanceAvailable() {
        return config.cluster==null||config.cluster.ratis!=null&&config.cluster.ratis.commandKey!=null&&ratisTaskAdmission!=null;
    }
    private Runnable stoppedMaintenanceAuthority(String task,Entry entry,Operation pending,String conflict) {
        final ControlStore.Lease lease = config.cluster==null ? null : ownerWorkerLease.launchGeneration();
        return stoppedMaintenanceAuthority(task,entry,pending,conflict,null,lease);
    }
    private Runnable stoppedMaintenanceAuthority(String task,Entry entry,Operation pending,String conflict,
                                                  TaskDefinition proposed,ControlStore.Lease lease) {
        return () -> {
            authorizeStoppedMaintenance(task,entry,pending,conflict);
            if(config.cluster==null)return;
            if(!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
            ratisTaskAdmission.require(entry.config,proposed,proposed==null?null:pending.id,lease);
            if(!ownerWorkerLease.permitsStart(lease))throw new ControlStore.Fenced();
        };
    }
    private synchronized void authorizeStoppedMaintenance(String task,Entry entry,Operation pending,String conflict){
        if (pending.tenantSession!=null) {
            if (!Set.of(TARGET_ADDITION,ROUTE_CUTOVER).contains(pending.action)
                    || config.cluster!=null && (!TARGET_ADDITION.equals(pending.action) || pending.targetAddition==null
                    || !pending.targetAddition.clustered || !ratisManagedAccess()
                    || !config.cluster.servesTenant(nodeId(),pending.tenantSession.tenant())))
                throw new Conflict("FORBIDDEN");
            authorizePendingAdmin(task,pending);
        } else authorizeValidationMaintenance(pending);
        var user=accounts().users.get(pending.actorId);
        if(user.taskIds!=null&&!user.taskIds.contains(task)||user.nodeIds!=null&&!user.nodeIds.contains(nodeId()))
            throw new Conflict("FORBIDDEN");
        requireStoppedMaintenance(task,entry,pending,conflict);
    }
    private synchronized void requireStoppedMaintenance(String task,Entry entry,Operation pending,String conflict){
        var state=registry.tasks.get(task);
        if(closed||!stoppedMaintenanceAvailable()||entries.get(task)!=entry||state==null||!"STOPPED".equals(state.desired)
                ||entry.worker!=null||state.operations.stream().noneMatch(op->op.id.equals(pending.id)&&"PENDING".equals(op.status)))
            throw new Conflict(conflict);
    }
    private void authorizeMessageReceiptReview(String task,Operation pending){
        if(!failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        AccountDirectory.State access=accounts();
        AccountDirectory.User user=access.users.get(pending.actorId);
        if(!Objects.equals(pending.failureActorRevision,access.revision)||user==null||!user.enabled||user.deleted
                ||user.role!=PlatformConfig.Role.ADMIN||user.taskIds!=null&&!user.taskIds.contains(task)
                ||user.nodeIds!=null&&!user.nodeIds.contains(nodeId()))
            throw new Conflict("FORBIDDEN");
        if(!"PAUSED".equals(registry.tasks.get(task).desired))
            throw new Conflict(MessageRecoveryV1.RECOVERY_REQUIRES_PIPELINE_PAUSED);
    }
    private void requireArchiveReclaim(String taskId,String currentRequest){
        if(!config.validationArchiveReclaim)throw new Conflict("VALIDATION_ARCHIVE_RECLAIM_DISABLED");
        Entry entry=require(taskId);
        Control task=registry.tasks.get(taskId);
        TaskWorker worker=entry.worker;
        if(!"STOPPED".equals(task.desired)||(worker!=null&&worker.alive()))
            throw new Conflict("VALIDATION_ARCHIVE_RECLAIM_REQUIRES_STOPPED");
        if(task.operations.stream().anyMatch(op->"PENDING".equals(op.status)&&!op.id.equals(currentRequest)))
            throw new Conflict("OPERATION_PENDING");
    }
    private synchronized void auditArchiveReclaim(String taskId,Operation pending)throws Exception{
        ensureOpen();
        authorizeValidationMaintenance(pending);
        requireArchiveReclaim(taskId,pending.id);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_ARCHIVE_RECLAIM_APPROVED";
        event.taskId=taskId;event.subjectId=pending.validationArchive.reportId();event.action=pending.action;
        event.actorId=pending.actorId;event.actorRole=pending.actorRole;event.status="APPROVED";
        event.clientRequestHash=AuditStore.hash(pending.id);event.operationHash=pending.validationArchive.expectedArchiveSha256();
        appendAudit(event);
    }
    private static String validationMaintenanceSignature(TaskRequest request)throws Exception{
        return Codec.sha256(request.action+"\n"+request.taskId+"\n"+request.revision+"\n"
                +Model.JSON.writeValueAsString(request.reviewValidationRetention()?request.validationRetention:request.validationArchive));
    }
    synchronized Map<String,Object> validationMaintenance(TaskRequest request,AccessControl.Principal actor)throws Exception{
        ensureOpen();currentActor(actor);
        if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");
        if(!actor.task(request.taskId))throw new NoSuchElementException("TASK_NOT_FOUND");
        String signature=validationMaintenanceSignature(request);
        if(replay(request.requestId,signature,actor)!=null)return view(request.taskId);
        if(request.reviewValidationRetention()){
            if(config.validationRetentionMinimumDays==0)throw new Conflict("VALIDATION_RETENTION_REVIEW_DISABLED");
            if(request.validationRetention.minimumDays()<config.validationRetentionMinimumDays)
                throw new Conflict("VALIDATION_RETENTION_MINIMUM_NOT_MET");
        }else if(validationArchiveRoot()==null)throw new Conflict("VALIDATION_ARCHIVE_DISABLED");
        if(ValidationArchive.RECLAIM.equals(request.action))requireArchiveReclaim(request.taskId,request.requestId);
        require(request.taskId);
        Control current=registry.tasks.get(request.taskId);
        if(!Objects.equals(current.revision,request.revision))throw new Conflict("REVISION_CHANGED");
        if(current.operations.stream().anyMatch(operation->"PENDING".equals(operation.status)))throw new Conflict("OPERATION_PENDING");
        Registry next=copy();Control state=next.tasks.get(request.taskId);
        Operation operation=new Operation();operation.id=request.requestId;operation.action=request.action;
        operation.actorId=actor.id;operation.actorRole=actor.role.name();operation.failureActorRevision=accounts().revision;
        operation.validationRetention=request.validationRetention;operation.validationArchive=request.validationArchive;
        state.operations.add(operation);
        while(state.operations.size()>40)state.operations.remove(0);
        state.revision=UUID.randomUUID().toString();
        receipt(next,request.requestId,request.taskId,signature,actor);
        persist(next);
        return view(request.taskId);
    }
    synchronized Map<String,Object> validationDifferences(String id,String reportId,String target,String table,String after,int limit,String identity,AccessControl.Principal actor,
                                              HandoffEvidenceAdoption.Receipt authorized)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
        return readValidationDifferences(id,reportId,target,table,after,limit,identity,actor,authorized);
    }
    private Map<String,Object> readValidationDifferences(String id,String reportId,String target,String table,String after,
            int limit,String identity,AccessControl.Principal actor,HandoffEvidenceAdoption.Receipt authorized)throws Exception {
        Entry entry=require(id);
        if(reportId==null||!UUID.fromString(reportId).toString().equals(reportId)||target==null||table==null)throw new IllegalArgumentException("VALIDATION_DIFF_SCOPE_INVALID");
        Map<String,Object> result=backend.validationDifferences(entry.config,reportsForRead(id,reportId,actor,authorized),reportId,target,table,after,limit,identity);
        AuditStore.Event event=new AuditStore.Event();event.kind="VALIDATION_DIFFERENCE_READ";event.action=identity==null?"READ_VALIDATION_DIFFERENCES":"READ_VALIDATION_VALUES";event.taskId=id;event.subjectId=reportId;event.operationHash=AuditStore.hash(target+"\n"+table+"\n"+(identity==null?after:identity));event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    synchronized Map<String,Object> repairPlan(String id,String report,String plan,AccessControl.Principal actor)throws Exception{
        currentActor(actor);if(actor==null||!actor.administers())throw new SecurityException("FORBIDDEN");if(!actor.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
        return readRepairPlan(id,report,plan,actor);
    }
    private Map<String,Object> readRepairPlan(String id,String report,String plan,AccessControl.Principal actor)throws Exception {
        if(report==null||plan==null||!UUID.fromString(report).toString().equals(report)||!UUID.fromString(plan).toString().equals(plan))throw new IllegalArgumentException("REPAIR_REQUEST_INVALID");Entry entry=require(id);Map<String,Object> result=backend.repairPlan(entry.config,reports(id),report,plan);
        AuditStore.Event event=new AuditStore.Event();event.kind="REPAIR_PLAN_READ";event.action="READ_REPAIR_PLAN";event.taskId=id;event.subjectId=plan;event.operationHash=String.valueOf(result.get("hash"));event.actor(actor);event.status="RESPONSE_PREPARED";appendAudit(event);return result;
    }
    private void ensureOpen(){if(closed)throw new Conflict("CONTROLLER_STOPPING");}
    public static String safeCode(Throwable error) {
        if(error instanceof Conflict)return error.getMessage();
        String message = error.getMessage();
        if (WorkerJdbcTrust.publicError(message)) return message;
        if (message != null && (error instanceof IllegalStateException || error instanceof IllegalArgumentException)
                && (unavailableConnector(message) || PreparedMessageTargets.publicError(message) || MessageRecoveryV1.publicError(message))) return message;
        if (LocalJournalCheckpointRecovery.missingLob(error)) return LocalJournalCheckpointRecovery.DAMAGED;
        if(error instanceof SyncFailure)return ((SyncFailure)error).code;
        if (error instanceof IllegalArgumentException
                && io.github.rivomesh.cdc.MessageConnectors.configurationCode(error.getMessage()))
            return error.getMessage();
        if ((error instanceof IllegalStateException || error instanceof IllegalArgumentException)
                && (MountedFileWorkspace.errorCode(error.getMessage()) || NativeSnapshotWorkspace.publicCode(error.getMessage())))
            return error.getMessage();
        if ((error instanceof IllegalStateException || error instanceof IllegalArgumentException)
                && io.github.rivomesh.cdc.DatabaseSources.publicDiagnostic(message))
            return message;
        if ((error instanceof IllegalStateException || error instanceof IllegalArgumentException)
                && JournalStores.isMigrationDiagnostic(error.getMessage())) return error.getMessage();
        if ((error instanceof IllegalStateException||error instanceof IllegalArgumentException) && SourceDdlRoutes.publicError(message))
            return message;
        if((error instanceof IllegalStateException||error instanceof IllegalArgumentException)&&error.getMessage()!=null&&(LegacyJdbcOperations.publicError(error.getMessage()) || error.getMessage().matches("(?:VALIDATION|REPAIR|FAILURE|SKIP|SINK|GAP|COMPENSATION|CORRECTION|LOCAL_JOURNAL_MIGRATION|ROUTE_CUTOVER|CROSS_DATABASE_ROUTE|TARGET_ADDITION)_[A-Z0-9_]+")))return error.getMessage();
        if(error instanceof IllegalStateException && JdbcEndpointProfiles.blocksSnapshotStart(error.getMessage()))
            return error.getMessage();
        if(error instanceof TargetDataMaintenance.Active)
            return error.getMessage();
        if (error instanceof IllegalStateException && io.github.rivomesh.cdc.ReceiptMigrations.publicLayoutError(message)) return error.getMessage();
        if("ERROR_GENERATION_CHANGED".equals(error.getMessage()))return "ERROR_GENERATION_CHANGED";
        if ((error instanceof IllegalStateException || error instanceof IllegalArgumentException)
                && io.github.rivomesh.DatabaseSourceV1.publicError(message)) return message;
        if(message!=null&&(error instanceof IllegalStateException||error instanceof IOException)
                &&("SOURCE_REVIEW_STALE".equals(message)||message.matches("CAPTURE_EXCLUSION_[A-Z0-9_]+")||DatabaseSources.publicArchiveDiagnostic(message)))
            return message;
        if(Arrays.asList("CONFIG_VERSION_CORRUPT","CONFIG_VERSION_INVALID","JOURNAL_IDENTITY_MISMATCH","JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED","JOURNAL_NAMESPACE_MIGRATION_REQUIRED","SUBSCRIPTION_MIGRATION_REQUIRED","DESTINATION_ALREADY_OWNED","WORKER_ENVIRONMENT_DENIED").contains(error.getMessage()))return error.getMessage();
        for(Throwable e=error;e!=null;e=e.getCause())if(e instanceof SQLException sql) {
            if(sql instanceof JdbcConnections.DriverFailure)return sql.getMessage();
            return "SQL_"+(sql.getSQLState()==null?"UNKNOWN":sql.getSQLState())+"_"+sql.getErrorCode();
        }
        return error instanceof IllegalArgumentException?"CONFIG_INVALID":error instanceof IOException?"STORAGE_ERROR":"CONTROL_FAILED";
    }
    @Override public void close() throws Exception {
        boolean recovering;
        synchronized(this){
            if(closed)return;
            closed=true;
            recovering=!recoveryCancellations.isEmpty();
            recoveryCancellations.values().forEach(cancellation->cancellation.set(true));
        }
        for(Entry e:entries.values())synchronized(e){if(e.worker!=null)e.worker.requestStop();}
        scheduler.shutdownNow();automaticReplays.shutdownNow();controls.shutdown();progressChecks.shutdownNow();projectionChecks.shutdownNow();reviewThreads.shutdownNow();
        // The recovery thread holds a journal fence, possibly on an embedded store FileChannel.
        if(recovering)validations.shutdown();else validations.shutdownNow();
        boolean terminated=controls.awaitTermination(20,TimeUnit.SECONDS);
        if(!terminated){controls.shutdownNow();terminated=controls.awaitTermination(10,TimeUnit.SECONDS);}
        terminated=automaticReplays.awaitTermination(10,TimeUnit.SECONDS)&&terminated;
        terminated=validations.awaitTermination(10,TimeUnit.SECONDS)&&terminated;
        Exception failure=null;
        for(Entry e:entries.values())try{stop(e);}catch(Exception ex){failure=ex;}
        for(Entry e:entries.values())try{e.config.closeLocalJournal();}catch(Exception ex){failure=ex;}
        var scoped = taskWorkspaceMetrics;
        if (scoped != null) scoped.close();
        WorkspaceMetrics metrics = workspaceMetrics;
        if (metrics != null) {
            recordManagementLifecycle(ProcessEvent.EXITED);
            try { metrics.close(); }
            catch (RuntimeException unavailable) { /* Optional telemetry does not affect controller shutdown. */ }
        }
        if(!terminated)throw new IOException("CONTROL_SHUTDOWN_INCOMPLETE");
        try{flushAudit();AuditStore.Event stopped=new AuditStore.Event();stopped.kind="AGENT".equals(nodeRole())?"AGENT_STOPPED":"CONTROLLER_STOPPED";stopped.status=failure==null?"STOPPED":"STOP_FAILED";appendAudit(stopped);}catch(IOException ex){failure=ex;}
        try{audit.close();}catch(IOException ex){failure=ex;}
        lock.release();lockChannel.close();if(failure!=null)throw failure;
    }
}
