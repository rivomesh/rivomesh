package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Independent registry heartbeat; local task scheduling never holds a network-storage lock. */
final class NodeDirectory implements AutoCloseable {
    private final PlatformConfig config;
    private final TaskService tasks;
    private final ControlStore store;
    private final ControlStore.Node node=new ControlStore.Node();
    private final ScheduledExecutorService heartbeat;
    private final ScheduledExecutorService workerMonitor;
    private final ScheduledExecutorService voterMonitor;
    private ScheduledExecutorService settingsMonitor;
    private RatisNodeSettings settings;
    private volatile String voterProblem;
    private final OwnerWorkerLease workerLease;
    private final RatisExecutionPolicy executionPolicy;
    private final AtomicBoolean closed=new AtomicBoolean();
    private record Confirmation(ControlStore.Lease lease, long startedAt) {}
    private volatile Confirmation confirmation;
    private RatisTaskHandoff handoff;
    private RatisTaskCommands commands;
    private RatisTaskCreatorAccess taskCreators;
    private RatisOwnerQueries ownerQueries;
    private RatisSecurityAudit securityAudit;
    private final RatisOidcState oidcState;
    private final RatisWorkspaceWriteRoutes workspaceWriteRoutes;
    private final ManagedFiles managedFiles;
    private volatile String problem;
    private volatile boolean fenced;
    NodeDirectory(PlatformConfig config,TaskService tasks)throws Exception{
        this.config=config;this.tasks=tasks;
        node.id=config.cluster==null?localId(Paths.get(config.dataDirectory)):config.cluster.nodeId;
        tasks.bindWorkspaceMetricsNodeId(node.id);
        node.incarnation=UUID.randomUUID().toString();node.version=version();node.artifactSha256=artifact();
        node.jvm=System.getProperty("java.runtime.version",System.getProperty("java.version"));node.architecture=System.getProperty("os.arch");
        node.processors=Runtime.getRuntime().availableProcessors();node.heapBytes=Runtime.getRuntime().maxMemory();boolean executes=config.cluster==null||config.cluster.executes();node.taskCapacity=executes?config.maxTasks:0;node.runningCapacity=executes?config.maxRunningTasks:0;
        node.role=config.cluster==null?null:config.cluster.observationRole();
        node.advertiseUrl=config.cluster==null?null:config.cluster.advertiseUrl;
        store = config.cluster == null ? null : config.cluster.ratis == null
                ? new JdbcControlStore(config.cluster)
                : new RatisNodeDirectory(config.cluster, Path.of(config.dataDirectory));
        managedFiles = createManagedFiles();
        tasks.bindManagedFiles(managedFiles);
        workspaceWriteRoutes = store instanceof RatisNodeDirectory ratis && config.ratisManagedAccess()
                ? new RatisWorkspaceWriteRoutes(ratis) : null;
        oidcState = config.ratisManagedAccess()
                ? new RatisOidcState(((RatisNodeDirectory) store).controlStore(), this::requireRatisIdentity)
                : null;
        heartbeat = executor("rivomesh-node-heartbeat");
        workerLease = store instanceof RatisNodeDirectory ? new OwnerWorkerLease(this::currentLease) : null;
        executionPolicy = store instanceof RatisNodeDirectory ratis
                ? new RatisExecutionPolicy(ratis.controlStore(), config.cluster.id) : null;
        if (workerLease != null) workerLease.executionHold(RatisExecutionPolicy.UNKNOWN);
        workerMonitor = workerLease == null ? null : executor("rivomesh-ratis-worker-lease");
        voterMonitor = config.cluster != null && config.cluster.ratis != null && config.cluster.ratis.dynamicVoters
                ? executor("rivomesh-ratis-membership") : null;
    }
    private static ScheduledExecutorService executor(String name) {
        return Executors.newSingleThreadScheduledExecutor(work -> {
            var thread = new Thread(work, name);
            thread.setDaemon(true);
            return thread;
        });
    }
    private static String localId(Path data)throws Exception{
        Path file=data.resolve("node-id");
        if (!Files.notExists(file,LinkOption.NOFOLLOW_LINKS)) return readLocalId(data);
        String id="local-"+UUID.randomUUID();
        PrivateFiles.write(file,id.getBytes(StandardCharsets.US_ASCII));
        return id;
    }
    static String readLocalId(Path data) throws IOException {
        Path file=data.resolve("node-id");
        if (!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)) throw new IOException("NODE_ID_INVALID");
        String id=new String(PrivateFiles.read(file,100),StandardCharsets.US_ASCII).trim();
        if (!id.matches("local-[a-f0-9-]{36}")) throw new IOException("NODE_ID_INVALID");
        return id;
    }
    static String version()throws IOException{
        Properties p=new Properties();try(InputStream in=NodeDirectory.class.getResourceAsStream("/META-INF/maven/io.github.rivomesh/rivomesh-app/pom.properties")){if(in!=null)p.load(in);}return p.getProperty("version","DEVELOPMENT");
    }
    private static String cachedArtifact;
    static synchronized String artifact()throws Exception{
        if(cachedArtifact!=null)return cachedArtifact;
        Path code=Paths.get(NodeDirectory.class.getProtectionDomain().getCodeSource().getLocation().toURI());if(!Files.isRegularFile(code))return cachedArtifact="DEVELOPMENT";
        MessageDigest digest=MessageDigest.getInstance("SHA-256");try(InputStream in=Files.newInputStream(code)){byte[] buffer=new byte[65536];int n;while((n=in.read(buffer))!=-1)digest.update(buffer,0,n);}
        StringBuilder value=new StringBuilder();for(byte b:digest.digest())value.append(String.format(Locale.ROOT,"%02x",b&255));return cachedArtifact=value.toString();
    }
    void start() throws Exception {
        start(null, null, null, null, null);
    }

    void start(RatisOwnerQueries.ConnectionProbe connectionProbe, RatisOwnerQueries.ConnectionBrowse connectionBrowse,
               RatisOwnerQueries.DraftPreflight draftPreflight, RatisOwnerQueries.FilePreview filePreview,
               WorkspaceWrites workspaceWrites) throws Exception {
        if (store == null) return;
        if (workerLease == null) {
            confirmation = register(tasks.nodeObservations());
        } else {
            String directory = tasks.ownerDirectoryIdentity();
            node.ownerDirectoryId = directory;
            var ratis = (RatisNodeDirectory) store;
            handoff = new RatisTaskHandoff(tasks, ratis, this::currentLease, directory, Path.of(config.tasksDirectory));
            if (config.cluster.ratis.commandKey != null) {
                commands = new RatisTaskCommands(tasks, ratis, this::currentLease, config.cluster, directory);
                if (config.ratisManagedAccess()) {
                    var authority = new RatisManagedAccess(ratis.controlStore(), commands, config.cluster);
                    ratis.bindManagedAccess(authority);
                    tasks.bindRatisManagedAccess(authority);
                    taskCreators = new RatisTaskCreatorAccess(ratis.controlStore(), config.cluster.id);
                    tasks.bindRatisTaskCreators(taskCreators);
                    commands.bindDelegatedCreation(connectionRegistry(), taskCreators);
                }
                if (config.publicationOwnershipEvidence) {
                    tasks.bindPublicationGrantIssuer((task, projection) ->
                            commands.messageRecovery().publicationGrant(task, projection, currentLease()));
                }
                ownerQueries = new RatisOwnerQueries(tasks, ratis, commands, directory, this::currentLease, connectionProbe, connectionBrowse, draftPreflight,
                        filePreview, connectionRegistry(), workspaceWrites, routeWorkspaceWrites() ? workspaceWriteRoutes : null);
                tasks.bindRatisTargetAdditionAdmission(commands::admitTargetAddition);
                if (config.cluster.leaseMillis > config.cluster.heartbeatMillis + 6000)
                    tasks.bindRatisCrossDatabaseRouteAdmission(commands::admitCrossDatabaseRoute,commands::crossDatabaseRouteCoordinator);
                    if(commands.supportsManagedRekey())tasks.bindRatisManagedRekey(commands::admitManagedRekey,commands::retainManagedRekey);
                settings = new RatisNodeSettings(config, tasks, ratis, this::currentLease);
                settingsMonitor = executor("rivomesh-ratis-node-settings");
                settingsMonitor.scheduleWithFixedDelay(this::stageSettings, 0, 5, TimeUnit.SECONDS);
                securityAudit = new RatisSecurityAudit(ratis.controlStore(), tasks, commands, this::currentLease,
                        config.cluster.id, directory);
            }
            tasks.bindRatisWorkerLease(workerLease, (task, proposed, operation, lease) -> ratis.admitTask(task.jobId, directory, lease,
                            commands == null ? null : commands.resources(task, proposed, operation)),
                    this::permitsRatisWorkerStart);
            if (config.cluster.executes()) tasks.bindTaskWorkspaceMetrics(task -> taskMetricsAuthority(ratis, directory, task));
            workerMonitor.scheduleWithFixedDelay(this::monitorWorkers, 0,
                    Math.min(250, config.cluster.heartbeatMillis), TimeUnit.MILLISECONDS);
            if(config.cluster.executes())tasks.beginOwnerScheduling();
            if (voterMonitor != null) voterMonitor.scheduleWithFixedDelay(this::advanceVoters, 0, 500, TimeUnit.MILLISECONDS);
        }
        long initialDelay = workerLease == null ? config.cluster.heartbeatMillis : 0;
        heartbeat.scheduleWithFixedDelay(this::beat, initialDelay,
                config.cluster.heartbeatMillis, TimeUnit.MILLISECONDS);
    }

    private TaskWorkspaceMetrics.Proof taskMetricsAuthority(RatisNodeDirectory ratis, String directory, String taskId)
            throws IOException {
        var lease = currentLease();
        var owner = ratis.ownership(taskId, lease).owner();
        if (!owner.nodeId().equals(lease.nodeId) || !owner.directoryId().equals(directory) || owner.placement() != null
                || owner.transfer() != null && !owner.transfer().complete() || !ratis.registered(owner)) {
            throw new ControlStore.Fenced();
        }
        var history = owner.workspaceOwnership();
        return history == null ? null : new TaskWorkspaceMetrics.Proof(history.assignments().getLast(), lease.incarnation, lease.epoch);
    }

    private Confirmation register(List<ControlStore.Task> observations) throws Exception {
        long started = System.nanoTime();
        return new Confirmation(store.register(node, observations), started);
    }

    private Confirmation renew(Confirmation current, List<ControlStore.Task> observations) throws Exception {
        if (current == null) return register(observations);
        long started = System.nanoTime();
        try {
            store.heartbeat(current.lease(), node, observations);
            return new Confirmation(current.lease(), started);
        } catch (ControlStore.Expired expired) {
            return register(observations);
        }
    }

    private void beat() {
        if (closed.get() || fenced) return;
        Confirmation previous = confirmation;
        String priorProblem = problem;
        try {
            if (store instanceof RatisNodeDirectory ratis) ratis.requireVoter();
            tasks.checkAccessAuthority();
            requireTaskCommandPolicy();
            String hold = executionPolicy == null ? null : executionPolicy.read().policy().hold(node.id);
            if (workerLease != null && hold != null) workerLease.executionHold(hold);
            if (workerLease != null) {
                node.executionHold = workerLease.executionHold();
                node.executionQuiescent = workerLease.quiescent();
            }
            Confirmation next = renew(previous, tasks.nodeObservations());
            // A reply can arrive after the earlier deadline, even if the registry kept the same epoch.
            if (workerLease != null && (!live(previous) || previous.lease().epoch != next.lease().epoch))
                workerLease.suspend();
            confirmation = next;
            if (workerLease != null) workerLease.executionHold(hold);
            problem = null;
        } catch (ControlStore.Fenced lost) {
            fenced = true;
            problem = "NODE_REGISTRATION_FENCED";
        } catch (TaskService.Conflict conflict) {
            problem = conflict.getMessage();
            // A restarted Ratis process can have a still-live registration from its prior incarnation.
            fenced = previous != null || workerLease == null
                    || !Set.of("NODE_ID_IN_USE", "CONTROL_VOTER_NOT_ADMITTED").contains(problem);
        } catch (Exception unavailable) {
            problem = "CONTROL_STORE_UNAVAILABLE";
        } finally {
            if (previous==null || !java.util.Objects.equals(priorProblem,problem)
                    || confirmation!=null && previous.lease().epoch!=confirmation.lease().epoch)
                tasks.controlEvents.record("HEARTBEAT",problem,confirmation==null ? null : confirmation.lease().epoch);
        }
    }

    private void stageSettings() {
        try {
            settings.stage();
        } catch (ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired | IOException unavailable) {
            // Staging will retry with the next confirmed lease.
        } catch (RuntimeException invalid) {
            java.util.logging.Logger.getLogger(NodeDirectory.class.getName())
                    .warning("RATIS_SETTINGS_STAGE_FAILED:" + TaskService.safeCode(invalid));
        }
    }

    boolean clusterBrowserEntry() { return settings != null; }

    Map<String,Object> browserEntry(JsonNode input, String requestId, boolean publish, AccessControl.Principal actor) throws IOException {
        if (settings == null) throw new NoSuchElementException("NOT_FOUND");
        return settings.browserEntry(input, requestId, publish, actor);
    }

    String standaloneSettingsNode() {
        return config.cluster == null ? node.id : null;
    }

    Map<String, Object> nodeSettings(String nodeId, AccessControl.Principal actor) throws IOException {
        if (config.cluster == null) return tasks.localNodeSettings(nodeId, actor);
        if (settings == null) throw new NoSuchElementException("NOT_FOUND");
        return settings.status(nodeId, actor);
    }

    Map<String, Object> nodeSettings(String nodeId, JsonNode input, String requestId, boolean publish,
                                     AccessControl.Principal actor) throws IOException {
        if (config.cluster == null) return tasks.changeLocalNodeSettings(nodeId, input, requestId, publish, actor);
        if (settings == null) throw new NoSuchElementException("NOT_FOUND");
        return settings.change(nodeId, input, requestId, publish, actor);
    }

    Map<String, Object> reviewNodeDeployment(String nodeId, JsonNode input, String requestId,
                                             AccessControl.Principal actor) throws IOException {
        if (settings == null) throw new NoSuchElementException("NOT_FOUND");
        return settings.reviewDeployment(nodeId, input, requestId, actor);
    }

    Map<String, Object> reviewNodeCredentials(String nodeId, JsonNode input, AccessControl.Principal actor) throws IOException {
        if (settings == null) throw new NoSuchElementException("NOT_FOUND");
        return settings.reviewCredentials(nodeId, input, actor);
    }

    private void advanceVoters() {
        String priorProblem = voterProblem;
        try {
            currentLease();
            ((RatisNodeDirectory) store).reconcileMembership();
            voterProblem = null;
        } catch (TaskService.Conflict blocked) {
            voterProblem = blocked.getMessage();
        } catch (ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired | IOException unavailable) {
            voterProblem = "CONTROL_VOTER_CHANGE_PENDING";
        } catch (RuntimeException invalid) {
            voterProblem = "CONTROL_VOTER_RECONCILIATION_FAILED";
        } finally {
            if (!java.util.Objects.equals(priorProblem,voterProblem))
                tasks.controlEvents.record("VOTER",voterProblem,null);
        }
    }

    Map<String, Object> voters(AccessControl.Principal actor) throws IOException {
        var ratis = voterAuthority(actor);
        var known = ratis.membership().read();
        if (known == null) throw new ControlStore.Unavailable();
        var state = known.state();
        var result = new LinkedHashMap<String, Object>();
        result.put("revision", Long.toString(known.revision()));
        result.put("voters", state.voters().values());
        result.put("retiredNodeIds", state.retired().values().stream().distinct().filter(id -> !state.voters().containsKey(id)).sorted().toList());
        if (state.pending() != null) {
            result.put("pending", voterReceipt(new RatisVoterMembership.Receipt(state.pending(), "PENDING")));
            if (voterProblem != null) result.put("problem", voterProblem);
        }
        return result;
    }

    Map<String, Object> voterReceipt(String requestId, AccessControl.Principal actor) throws IOException {
        var ratis = voterAuthority(actor);
        var receipt = ratis.membership().receipt(requestId);
        if (receipt == null) throw new NoSuchElementException("NOT_FOUND");
        return voterReceipt(receipt);
    }

    Map<String, Object> changeVoters(JsonNode input, String requestId, AccessControl.Principal actor) throws IOException {
        var ratis = voterAuthority(actor);
        var membership = ratis.membership();
        var action = input.path("action").textValue();
        boolean adding = "JOIN".equals(action);
        if (!input.isObject() || !adding && !"REMOVE".equals(action) || input.size() != (adding ? 6 : 3)
                || !input.path("expectedRevision").isTextual()
                || !input.path("expectedRevision").textValue().matches("[0-9]{1,18}")
                || !input.path("nodeId").isTextual()) {
            throw new IllegalArgumentException("CONTROL_VOTER_CHANGE_INVALID");
        }
        String id = input.path("nodeId").textValue();
        String code = input.path("pairingCode").textValue();
        var candidate = adding ? new RatisVoterMembership.Voter(id, input.path("address").textValue(),
                input.path("certificateSha256").textValue()) : null;
        if (adding && (code == null || !code.matches("[A-Za-z0-9_-]{43}"))) {
            throw new IllegalArgumentException("CONTROL_VOTER_PAIRING_CODE_INVALID");
        }
        var operation = new RatisVoterMembership.Plan(requestId, id, candidate, adding ? AccountDirectory.hash(code) : null, actor.id);
        long revision = Long.parseLong(input.path("expectedRevision").textValue());
        var earlier = membership.receipt(requestId);
        if (earlier == null) {
            var current = membership.read();
            if (current == null || current.revision() != revision) {
                throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_CHANGED");
            }
            if (adding) {
                if (current.state().voters().size() >= config.cluster.maximumNodes) {
                    throw new TaskService.Conflict("NODE_CAPACITY_REACHED");
                }
                RatisPeerPairing.verify(config.cluster, candidate, code);
            } else {
                ratis.requireDrained(id);
            }
        }
        voterAuthority(actor);
        return voterReceipt(membership.stage(revision, operation));
    }

    private RatisNodeDirectory voterAuthority(AccessControl.Principal actor) {
        if (!tasks.currentPrincipal(actor).administers()) throw new SecurityException("FORBIDDEN");
        if (voterMonitor == null) throw new NoSuchElementException("NOT_FOUND");
        currentLease();
        return (RatisNodeDirectory) store;
    }

    private static Map<String, Object> voterReceipt(RatisVoterMembership.Receipt receipt) {
        var plan = receipt.plan();
        return Map.of("requestId", plan.requestId(), "nodeId", plan.voterId(), "status", receipt.status(),
                "action", plan.joining() == null ? "REMOVE" : "JOIN");
    }

    private void monitorWorkers() {
        workerLease.monitor();
        Confirmation current = confirmation;
        if (live(current) && !workerLease.admitted(current.lease())) {
            workerLease.admit(current.lease());
        }
    }

    private boolean live(Confirmation current) {
        return current != null && !closed.get() && !fenced
                && System.nanoTime() - current.startedAt() < TimeUnit.MILLISECONDS.toNanos(config.cluster.leaseMillis);
    }

    boolean ready() {
        return store == null ? !closed.get() : live(confirmation);
    }

    ControlStore.Lease currentLease() {
        Confirmation current = confirmation;
        if (!live(current)) throw new ControlStore.Fenced();
        return current.lease();
    }
    private void requireTaskCommandPolicy() {
        if (!(store instanceof RatisNodeDirectory ratis)) return;
        try {
            if (commands == null) {
                RatisTaskCommands.requireDisabled(ratis.controlStore());
            } else {
                commands.confirmPolicy();
            }
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    private boolean permitsRatisWorkerStart(String taskId) {
        if (tasks.ratisSetupRequired()) return false;
        try {
            if (executionPolicy.read().policy().hold(node.id) != null) return false;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
        if (commands != null) return commands.permitsWorkerStart(taskId);
        requireTaskCommandPolicy();
        return true;
    }

    Map<String, Object> executionPolicy(AccessControl.Principal actor) throws IOException {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (executionPolicy == null) throw new NoSuchElementException("NOT_FOUND");
        return executionPolicy.read().view(principal);
    }

    boolean hasExecutionPolicy() { return executionPolicy != null; }

    Map<String, Object> changeExecutionPolicy(JsonNode input, String request, AccessControl.Principal actor) throws IOException {
        var principal = tasks.currentPrincipal(actor);
        if (executionPolicy == null) throw new NoSuchElementException("NOT_FOUND");
        currentLease();
        return executionPolicy.change(input, request, principal);
    }

    Map<String, Object> routedConfiguration(String task, AccessControl.Principal actor) {
        if (commands == null) return null;
        try {
            return commands.configuration(task, actor);
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Map<String, Object> routedTaskCatalog(String cursor, int limit, AccessControl.Principal actor) {
        if (commands == null) throw new NoSuchElementException("TASK_NOT_FOUND");
        return commands.taskCatalog(cursor, limit, actor);
    }

    record LiveNode(String state, List<ControlStore.Task> tasks) {}
    private volatile Map<String, LiveNode> liveNodes = Map.of();
    private long nextSample = System.nanoTime();

    // Share a single directory scan across streams. Never hold the heartbeat lock during I/O.
    private final Object sampleLock = new Object();
    Map<String, String> consoleNodes(AccessControl.Principal actor, Map<String, TaskService.ConsoleTask> visible) throws Exception {
        return visibleNodeStates(actor,visible,node.id,sampleNodes());
    }

    Map<String,TaskService.ConsoleTask> tenantAlerts(AccessControl.Principal actor,AccountGrants.ResourceScope scope)
            throws Exception {
        if (actor.tenantScope == null || scope.all()) throw new SecurityException("FORBIDDEN");
        var visible = new HashMap<String,TaskService.ConsoleTask>();
        if (!scope.available()) return visible;
        for (var entry : sampleNodes().entrySet()) {
            String id = entry.getKey();
            if (!actor.node(id) || !config.cluster.servesTenant(id,actor.tenantScope.tenant())) continue;
            for (var task : entry.getValue().tasks) {
                if (scope.contains(task.id) && actor.task(task.id))
                    visible.put(task.id,observation(id,entry.getValue(),task));
            }
        }
        return visible;
    }

    private Map<String,LiveNode> sampleNodes() throws Exception {
        synchronized (sampleLock) {
            if (System.nanoTime() - nextSample >= 0) {
                var snapshot = new TreeMap<String, LiveNode>();
                String cursor = "";
                do {
                    var page = store.page(cursor, 50);
                    for (var item : (List<?>) page.get("nodes")) {
                        var row = (Map<?, ?>) item;
                        var tasks = new ArrayList<ControlStore.Task>();
                        if (row.get("tasks") instanceof List<?> entries)
                            for (var entry : entries) if (entry instanceof ControlStore.Task task) tasks.add(task);
                        snapshot.put((String) row.get("id"), new LiveNode((String) row.get("state"), tasks));
                    }
                    cursor = (String) page.get("next");
                } while (cursor != null && !cursor.isEmpty());
                liveNodes = snapshot;
                nextSample = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            }
        }
        return liveNodes;
    }

    static Map<String,String> visibleNodeStates(AccessControl.Principal actor, Map<String,TaskService.ConsoleTask> visible,
                                                 String localId, Map<String,LiveNode> snapshot) {
        if (actor.tenantMode && !actor.administers()) throw new SecurityException("FORBIDDEN");
        var states = new TreeMap<String, String>();
        snapshot.forEach((id, row) -> {
            if (actor.readsNode(id)) states.put(id, row.state);
            if (actor.tenantMode || !actor.readsTasks() || !actor.node(id) || localId.equals(id)) return;
            for (var task : row.tasks) if (actor.task(task.id)) {
                visible.put(task.id,observation(id,row,task));
            }
        });
        return states;
    }

    private static TaskService.ConsoleTask observation(String id,LiveNode row,ControlStore.Task task) {
        boolean failed = "ERROR".equals(task.workerState) || "CRASH_LOOP".equals(task.workerState)
                || "START_BLOCKED".equals(task.workerState);
        return new TaskService.ConsoleTask(failed,Arrays.asList(id,row.state,task.revision,task.desired,task.workerState));
    }

    WorkspaceScalarChanges scalarChanges(String node,ConnectionRegistry registry) {
        // Constructed before start() initializes ownerQueries. Scalar plans use the control store directly.
        if (workspaceWriteRoutes == null || !routeWorkspaceWrites()) return null;
        var cipher=new ControlCipher(config.cluster.ratis.commandKey,config.cluster.id,"workspace-mutations");
        var claims=new WorkspaceClaimStore.Replicated(((RatisNodeDirectory)store).controlStore(),cipher);
        return new WorkspaceScalarChanges(claims,new ReplicatedWorkspacePreviews(claims,this::requireRatisIdentity),node,tasks,registry);
    }

    RatisInbox inbox(ConnectionRegistry connections) {
        if (!workspaceWriteRouting()) return null;
        var cipher = new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "inbox");
        return new RatisInbox(this, connections, ((RatisNodeDirectory) store).controlStore(), cipher, tasks);
    }

    boolean workspaceWriteRouting() {
        return workspaceWriteRoutes != null && ownerQueries != null && routeWorkspaceWrites();
    }

    private boolean routeWorkspaceWrites() {
        return config.cluster.ratis.workspaceWriteRouting || config.cluster.ratis.bootstrapTenant;
    }

    void requireUnroutedWorkspaceWrite(String connection) throws IOException {
        if (workspaceWriteRoutes != null && workspaceWriteOwner(connection) != null)
            throw new TaskService.Conflict("WORKSPACE_WRITE_ROUTING_DISABLED");
    }

    RatisWorkspaceWriteRoutes.Owner workspaceWriteOwner(String connection) throws IOException {
        requireRatisIdentity();
        return workspaceWriteRoutes.owner(connection);
    }

    RatisWorkspaceWriteRoutes.Owner bindWorkspaceWriteOwner(String connection) throws IOException {
        requireRatisIdentity();
        return workspaceWriteRoutes.bind(connection, currentLease());
    }

    void bindReviewedSqlWorkspaceOwner(String connection, AccessControl.Principal actor) throws IOException {
        if (actor.node(node.id)) {
            bindWorkspaceWriteOwner(connection);
            return;
        }
        requireRatisIdentity();
        var ratis = (RatisNodeDirectory) store;
        for (String candidate : actor.nodeIds.stream().sorted().toList()) {
            RatisNodeDirectory.ProbeExecutor expected;
            try {
                if ("AGENT".equals(ratis.liveRecoveryNode(candidate).roleName())) continue;
                expected = ratis.workspaceWriteExecutor(candidate);
            } catch (TaskService.Conflict unavailable) {
                continue;
            }
            workspaceWriteRoutes.bind(connection, expected);
            return;
        }
        throw new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
    }

    boolean workspaceWriteVisible(String connection, AccessControl.Principal actor) {
        try {
            var owner = workspaceWriteOwner(connection);
            return owner == null ? actor.nodeIds == null || !actor.nodeIds.isEmpty() : actor.node(owner.nodeId())
                    && (actor.writeScope == null || config.cluster.servesTenant(owner.nodeId(),actor.writeScope.tenant()));
        } catch (IOException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
    }

    ConnectionRegistry.ProbeGuard localWorkspaceWriteGuard(String connection) throws IOException {
        var owner = workspaceWriteOwner(connection);
        if (owner == null) throw new TaskService.Conflict("WORKSPACE_WRITE_OWNER_REQUIRED");
        if (!owner.nodeId().equals(node.id)) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_LOCAL_REQUIRED");
        ConnectionRegistry.ProbeGuard guard = () -> {
            var lease = currentLease();
            var current = workspaceWriteRoutes.executor(connection);
            if (!node.id.equals(current.nodeId()) || lease.epoch != current.epoch()
                    || !lease.incarnation.equals(current.incarnation()))
                throw new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
        };
        guard.check();
        return guard;
    }

    JsonNode routedWorkspaceWrite(String connection, WorkspaceWriteRequest operation, AccessControl.Principal actor)
            throws Exception {
        return ownerQueries.workspaceWrite(connection, operation, actor);
    }

    java.util.Optional<WorkspaceSqlDetail> routedAuditSqlDetail(long sequence, AccessControl.Principal actor)
            throws AuditStore.Unavailable {
        if (commands == null || ownerQueries == null) return java.util.Optional.empty();
        var origin = commands.workspaceSqlOrigin(sequence, actor);
        return origin == null ? java.util.Optional.empty() : ownerQueries.auditSqlDetail(origin, actor);
    }

    Map<String,Object> routedTaskAuditTimeline(String before, int limit, Map<String,String> filters,
                                               AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (commands == null) throw new NoSuchElementException("NOT_FOUND");
        return commands.auditTimeline(before, limit, filters, actor);
    }

    Map<String, Object> routedTaskAudit(long after, long through, int limit, AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (commands == null) throw new NoSuchElementException("NOT_FOUND");
        return commands.auditPage(after, through, limit, actor);
    }

    Map<String, Object> routeCommand(TaskRequest request, AccessControl.Principal actor) throws Exception {
        if (request.mutation()) requireTaskCommandPolicy();
        if (commands != null) return commands.route(request, actor);
        if (request.ownerNodeId != null) throw new TaskService.Conflict("RATIS_TASK_COMMANDS_REQUIRED");
        return null;
    }

    Map<String, Object> routeOwnerQuery(TaskRequest request, AccessControl.Principal actor) throws Exception {
        if(commands!=null&&request.kind==TaskRequest.Kind.CONFIG_BACKUP){
            try {
                var backup=commands.offlineConfigurationBackup(request,actor);
                if(backup!=null)return backup;
            } catch(IOException failure) {
                throw new ControlStore.Unavailable(failure);
            }
        }
        return ownerQueries == null ? null : ownerQueries.query(request, actor);
    }

    boolean connectionProbesRouted() {
        return store instanceof RatisNodeDirectory && config.cluster.ratis.commandKey != null;
    }

    boolean filePreviewsRouted() {
        return ownerQueries != null;
    }

    com.fasterxml.jackson.databind.JsonNode routeFilePreview(String id, String revision, String sql, String executor,
                                                           AccessControl.Principal actor) throws Exception {
        if (!filePreviewsRouted()) throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_UNAVAILABLE");
        if (delegatedTaskExecutors(actor).stream().noneMatch(node -> executor.equals(node.get("id"))))
            throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_UNAVAILABLE");
        return ownerQueries.filePreview(id, revision, sql, executor, actor);
    }

    JsonNode routeSharedFilePreview(String id, String revision, String sql, String preferred,
                                    AccessControl.Principal actor) throws Exception {
        var eligible = delegatedTaskExecutors(actor).stream().map(row -> (String) row.get("id"))
                .sorted(java.util.Comparator.comparing((String nodeId) -> !nodeId.equals(preferred))
                        .thenComparing(java.util.Comparator.naturalOrder())).toList();
        if (eligible.isEmpty()) throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_UNAVAILABLE");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(RatisOwnerQueries.CONNECTION_PROBE_TIMEOUT_MILLIS);
        boolean timedOut = false;
        for (int index = 0; index < eligible.size(); index++) {
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            int remainingNodes = eligible.size() - index;
            if (remaining < 1) throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_TIMEOUT");
            // Reserve time for a matching mount even when the preferred node stops responding before its lease expires.
            long attemptMillis = remainingNodes == 1 ? remaining : Math.clamp(remaining / remainingNodes, 1, 4_000);
            var executor = eligible.get(index);
            try {
                var result = (com.fasterxml.jackson.databind.node.ObjectNode) ownerQueries.filePreview(
                        id, revision, sql, executor, actor, attemptMillis);
                return result.put("executorNodeId", executor);
            } catch (TaskService.Conflict unavailable) {
                switch (unavailable.getMessage()) {
                    case "FILE_PREVIEW_EXECUTOR_TIMEOUT" -> timedOut = true;
                    case "FILE_PREVIEW_EXECUTOR_UNAVAILABLE", "FILE_PREVIEW_BUSY", "SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE",
                            "SNAPSHOT_FILE_DATASET_ID_MISMATCH", "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED" -> { }
                    default -> throw unavailable;
                }
            }
        }
        throw new TaskService.Conflict(timedOut ? "FILE_PREVIEW_EXECUTOR_TIMEOUT" : "FILE_PREVIEW_SHARED_DATASET_UNAVAILABLE");
    }

    Map<String, Object> routeConnectionProbe(String id, ConnectionRegistry.ProbeRequest request,
                                              AccessControl.Principal actor) throws Exception {
        if (ownerQueries == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        return ownerQueries.probeConnection(id, request, actor);
    }

    Map<String, Object> routeConnectionBrowse(String id, String revision, ConnectionRegistry.Role role, String executor,
                                               ConnectionExplorer.BrowseSelection selection,
                                               AccessControl.Principal actor) throws Exception {
        if (ownerQueries == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        return ownerQueries.browseConnection(id, revision, role, executor, selection, actor);
    }

    boolean executesDraftLocally() {
        return config.cluster == null || config.cluster.executes();
    }

    Map<String, Object> routeDraftPreflight(com.fasterxml.jackson.databind.JsonNode document, String executor,
                                            AccessControl.Principal actor) throws Exception {
        if (ownerQueries == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        return ownerQueries.previewDraft(document, executor, actor);
    }

    boolean supportsDelegatedTaskPlacement() {
        return commands != null && taskCreators != null;
    }

    List<Map<String,Object>> remoteCreatorTasks(AccessControl.Principal actor) throws IOException {
        if (!supportsDelegatedTaskPlacement() || actor.administers()) return List.of();
        var ids = taskCreators.tasks(tasks.queryReaderKey(actor));
        return ids.isEmpty() ? List.of() : ((RatisNodeDirectory) store).taskOverviews(ids, actor, currentLease(), null);
    }

    List<Map<String, Object>> delegatedTaskExecutors(AccessControl.Principal actor) throws Exception {
        var executors = new ArrayList<Map<String, Object>>();
        String cursor = "";
        do {
            var page = store.page(cursor, 50);
            for (Object item : (List<?>) page.get("nodes")) {
                var node = (Map<?, ?>) item;
                String id = (String) node.get("id");
                if (actor.node(id) && "HEALTHY".equals(node.get("state"))
                        && !"CONTROLLER".equals(node.get("role")) && this.node.artifactSha256.equals(node.get("artifactSha256"))) {
                    executors.add(Map.of("id", id));
                }
            }
            cursor = (String) page.get("next");
        } while (cursor != null);
        return executors;
    }

    void admitTenantTask(TaskDefinition task,AccessControl.Principal actor,ConnectionRegistry connections) {
        if (!(store instanceof RatisNodeDirectory ratis) || commands == null) throw new SecurityException("FORBIDDEN");
        var guards = new java.util.LinkedHashMap<String,RatisControlStore.Change>();
        var refs = new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
        task.pipeline.connectionBindings.fields().forEachRemaining(field -> {
            if (field.getKey().equals("targets")) field.getValue().forEach(refs::add);
            else refs.add(field.getValue());
        });
        try {
            for (var pin : refs) {
                var ref = new DelegatedTaskCreation.Reference(pin.required("id").asText(),pin.required("revision").asText());
                var guard = connections.delegatedBindingGuard(ref);
                guards.put(guard.key(),guard);
            }
            ratis.admitTask(task.jobId,tasks.ownerDirectoryIdentity(),currentLease(),commands.resources(task),
                    null,List.copyOf(guards.values()),actor);
        } catch (IOException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
    }

    boolean hasSharedTenantTasks() { return config.ratisManagedAccess(); }

    Map<String,Object> tenantObservation(TaskRequest request,AccessControl.Principal actor,
                                         TenantDirectory.SessionScope session) throws Exception {
        if (ownerQueries == null || session == null || !session.equals(actor.tenantScope))
            throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        var result = ownerQueries.query(request,actor);
        if (result == null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        tasks.currentPrincipal(actor);
        return result;
    }

    List<Map<String,Object>> tenantTaskOverviews(List<String> ids, AccessControl.Principal actor,String tenant)
            throws IOException {
        if (!(store instanceof RatisNodeDirectory ratis)) throw new SecurityException("FORBIDDEN");
        return ids.isEmpty() ? List.of() : ratis.taskOverviews(ids,actor,currentLease(),
                node -> config.cluster.servesTenant(node,tenant));
    }

    RatisTaskCreatorAccess.Grant ratisTaskCreator(String taskId) throws IOException {
        return taskCreators == null ? null : taskCreators.grant(taskId);
    }

    Map<String, Object> revokeRatisTaskCreator(String task, String expected, AccessControl.Principal supplied) throws IOException {
        var actor = tasks.currentPrincipal(supplied);
        if (!actor.administers() || !supportsDelegatedTaskPlacement()) throw new SecurityException("FORBIDDEN");
        currentLease();
        return taskCreators.revoke(task, expected, actor, tasks.guardManagedAccess(actor));
    }

    Map<String, Object> routePlacement(TaskRequest request, AccessControl.Principal actor) throws Exception {
        return commands == null || request.ownerNodeId == null ? null : routeCommand(request, actor);
    }

    ConnectionRegistry connectionRegistry() {
        if (store instanceof RatisNodeDirectory ratis) {
            if (config.cluster.ratis.commandKey == null) return null;
            var cipher = new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "connections");
            return new ConnectionRegistry(null, ratis.controlStore(), cipher, this::requireRatisIdentity, managedFiles);
        }
        Path directory = Path.of(config.dataDirectory).toAbsolutePath().normalize().resolve("connections");
        return new ConnectionRegistry(directory, null, null, () -> {}, managedFiles);
    }

    ManagedFiles managedFiles() { return managedFiles; }

    private ManagedFiles createManagedFiles() {
        if (store instanceof RatisNodeDirectory ratis) {
            if (config.cluster.ratis.commandKey == null) return null;
            var cipher = new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "managed-files");
            return new ManagedFiles(null, ratis.controlStore(), cipher, this::requireRatisIdentity);
        }
        return tasks.managedFiles();
    }

    BrowserSessionPolicy browserSessionPolicy() {
        if (store instanceof RatisNodeDirectory ratis && config.cluster.ratis.commandKey != null)
            return new BrowserSessionPolicy(config.sessions, null, ratis.controlStore(), this::requireRatisIdentity);
        Path file = config.cluster == null || !config.cluster.sharedAccess ?
                Path.of(config.dataDirectory).toAbsolutePath().normalize().resolve("browser-session-policy.json") : null;
        return new BrowserSessionPolicy(config.sessions, file, null, null);
    }

    BrowserSessions.Store browserSessionStore() {
        if (store instanceof RatisNodeDirectory ratis && config.cluster.ratis.commandKey != null) {
            return new RatisBrowserSessions(ratis.controlStore(), tasks, config, this::requireRatisIdentity, oidcState);
        }
        return tasks.sessionStore();
    }

    private void requireRatisIdentity() {
        currentLease();
        requireTaskCommandPolicy();
    }

    RatisOidcState oidcState() {
        return oidcState;
    }

    boolean dynamicVoters() {
        return voterMonitor != null;
    }

    RatisTaskCommands messageCommands() {
        return commands != null && config.cluster.ratis.fixedMessageRoutes ? commands : null;
    }

    boolean ratisTaskRouting() {
        return commands != null;
    }

    Map<String, Object> recoveryReceipt(String task, String request, AccessControl.Principal actor) throws Exception {
        return commands == null ? null : commands.recoveryReceipt(task, request, actor);
    }

    Map<String, Object> commandReceipt(String task, String request, AccessControl.Principal actor) throws Exception {
        if (commands == null) throw new NoSuchElementException("TASK_NOT_FOUND");
        return commands.receipt(task, request, actor);
    }

    Map<String, Object> ratisHandoffStatus(String taskId, AccessControl.Principal actor) throws Exception {
        if (handoff == null) throw new NoSuchElementException("TASK_NOT_FOUND");
        return handoff.status(taskId, actor);
    }

    Map<String, Object> ratisHandoff(String taskId, RatisTaskHandoff.Request request, String requestId,
                                     AccessControl.Principal actor, boolean execute) throws Exception {
        if (handoff == null) throw new NoSuchElementException("TASK_NOT_FOUND");
        if (!execute) return handoff.plan(taskId, request, actor);
        Map<String, Object> completed = handoff.execute(taskId, request, requestId, actor);
        if (commands != null) commands.invalidateConfiguration(taskId);
        return completed;
    }

    Map<String,Object> page(String after,int limit)throws Exception{
        if (store != null) {
            Map<String, Object> page = store.page(after, limit);
            Confirmation current = confirmation;
            page.put("localNodeId", node.id);
            page.put("localNodeEpoch", current == null ? null : current.lease().epoch);
            page.put("localProblem", problem);
            if (commands != null) page.put("ratisTaskCommands", true);
            if (ownerQueries != null) page.put("ratisNodeMetrics", true);
            return page;
        }
        if(after==null||!after.isEmpty()||limit<1||limit>50)throw new IllegalArgumentException("NODE_CURSOR_INVALID");
        Map<String,Object> row=new LinkedHashMap<>();row.put("id",node.id);row.put("epoch",1L);row.put("state","HEALTHY");row.put("role","CONTROLLER_WORKER");row.put("version",node.version);row.put("artifactSha256",node.artifactSha256);row.put("jvm",node.jvm);row.put("architecture",node.architecture);row.put("processors",node.processors);row.put("heapBytes",node.heapBytes);row.put("taskCapacity",node.taskCapacity);row.put("runningCapacity",node.runningCapacity);row.put("lastHeartbeat",Instant.now().toString());row.put("leaseExpiresAt",null);row.put("tasks",tasks.nodeObservations());
        Map<String,Object> page=new LinkedHashMap<>();page.put("clusterId",null);page.put("mode","STANDALONE");page.put("localNodeId",node.id);page.put("observedAt",Instant.now().toString());page.put("nodes",Collections.singletonList(row));page.put("next",null);page.put("taskControlScope","LOCAL");return page;
    }
    boolean browserPermissionRolloutReady() throws Exception {
        if (config.cluster == null || !config.cluster.sharedAccess && !config.ratisManagedAccess()) return true;
        var expected = new HashSet<>(config.cluster.authorizationMigrationNodes);
        String cursor = "";
        var observed = new HashSet<String>();
        do {
            var page = store.page(cursor, 50);
            if (cursor.isEmpty() && expected.isEmpty() && page.get("voterConfiguration") instanceof Map<?, ?> voters
                    && voters.get("members") instanceof List<?> members)
                for (Object member : members) expected.add((String) member);
            for (var item : (List<?>) page.get("nodes")) {
                var row = (Map<?, ?>) item;
                String id = (String) row.get("id");
                if ("AGENT".equals(row.get("role"))) {
                    observed.add(id);
                    continue;
                }
                if (!node.artifactSha256.equals(row.get("artifactSha256"))) {
                    // Keep stopped controllers in the check unless the configured rollout roster retired them.
                    if (expected.isEmpty() || expected.contains(id) || "HEALTHY".equals(row.get("state"))) return false;
                } else {
                    observed.add(id);
                }
            }
            cursor = (String) page.get("next");
        } while (cursor != null);
        return observed.contains(node.id) && observed.containsAll(expected);
    }

    Map<String,Object> readablePage(String after, int limit, AccessControl.Principal actor) throws Exception {
        boolean platform = actor.administers() && actor.tenantMode;
        if (actor.administers() && !platform) return page(after, limit);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("NODE_CURSOR_INVALID");
        var visible = new java.util.ArrayList<Map<String,Object>>();
        var result = new LinkedHashMap<String,Object>();
        String cursor = after;
        do {
            var source = page(cursor, limit);
            result.put("mode", source.get("mode"));
            if (platform) {
                for (var key : java.util.List.of("observedAt","clusterId","controlBackend","localNodeId","localNodeEpoch","ratisNodeMetrics"))
                    if (source.containsKey(key)) result.put(key,source.get(key));
                if (source.get("raft") instanceof Map<?,?> raft) {
                    var quorum = new LinkedHashMap<String,Object>();
                    for (var key : java.util.List.of("voters","requiredQuorum","transport"))
                        if (raft.containsKey(key)) quorum.put(key,raft.get(key));
                    result.put("raft",quorum);
                }
            }
            for (Object raw : (java.util.List<?>) source.get("nodes")) {
                var row = (Map<?,?>) raw;
                String id = (String) row.get("id");
                if (!actor.readsNode(id)) continue;
                if (visible.size() == limit) {
                    result.put("nodes", visible);
                    result.put("next", visible.getLast().get("id"));
                    return result;
                }
                var projected = new LinkedHashMap<String,Object>();
                for (var field : java.util.List.of("id", "role", "state", "version", "lastHeartbeat",
                        "taskCapacity", "runningCapacity", "architecture", "processors")) {
                    if (row.containsKey(field)) projected.put(field, row.get(field));
                }
                if (platform) {
                    for (var key : java.util.List.of("epoch","leaseExpiresAt","jvm","heapBytes"))
                        if (row.containsKey(key)) projected.put(key,row.get(key));
                    if (row.get("tasks") instanceof java.util.List<?> tasks && "HEALTHY".equals(row.get("state"))) {
                        projected.put("taskCount",tasks.size());
                        projected.put("runningWorkers",tasks.stream().filter(t -> t instanceof ControlStore.Task task
                                && "RUNNING".equals(task.workerState)).count());
                    }
                }
                if ((config.cluster == null || settings != null) && actor.managesNodeRuntime(id))
                    projected.put("runtimeSettings", true);
                visible.add(projected);
            }
            cursor = (String) source.get("next");
        } while (cursor != null);
        result.put("nodes", visible);
        result.put("next", null);
        return result;
    }

    public void close(){
        if (!closed.compareAndSet(false, true)) return;
        if (securityAudit != null) securityAudit.close();
        if (ownerQueries != null) ownerQueries.close();
        if (commands != null) commands.close();
        if (workerLease != null) {
            workerMonitor.shutdownNow();
            workerLease.suspend();
        }
        if (voterMonitor != null) voterMonitor.shutdownNow();
        if (settingsMonitor != null) settingsMonitor.shutdownNow();
        heartbeat.shutdownNow();
        try {
            heartbeat.awaitTermination(6, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        if (store != null) {
            try {
                Confirmation current = confirmation;
                if (current != null) store.stopped(current.lease());
            } catch (Exception ignored) {
                // A registration expires if graceful marking cannot be committed.
            }
            store.close();
        }
    }
}
