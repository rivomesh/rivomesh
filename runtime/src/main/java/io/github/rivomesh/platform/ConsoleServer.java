package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.SourceCaptureRecovery;

import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.cdc.MessageConnectorV1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.sun.net.httpserver.*;
import io.github.rivomesh.Model;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/** Java 8 console with explicit Bearer authentication and revocable browser sessions. */
public final class ConsoleServer implements AutoCloseable {
    private final HttpServer server;
    private final ExecutorService executor;
    private final TaskService tasks;
    private final TaskControlPlane control;
    private final NodeDirectory nodes;
    private final GlobalControl global;
    private final PlatformConfig.Sessions sessionConfig;
    private final BrowserSessions sessions;
    private final BrowserSessionPolicy browserSessionPolicy;
    private final ConnectionRegistry connections;
    private final ConnectionExplorer connectionExplorer;
    private final WorkspaceWrites workspaceWrites;
    private final ConnectionMetrics connectionMetrics;
    private final ConnectionQueryApi connectionQuery;
    private final NativeSqlWorkspace sqlWorkspace = new NativeSqlWorkspace();
    private final OidcBrowserLogin oidc;
    private final ControlCipher ratisOidcCipher;
    private final java.net.http.HttpClient oidcTransport;
    private record OidcContext(OidcBrowserLogin client, String revision) {}
    private final boolean agentOnly;
    private static final class AuditScope {final AuditStore.Event begin;boolean done;AuditScope(AuditStore.Event begin){this.begin=begin;}}
    private record SqlExecutionKey(String actor,String connection,String executionId) {}
    private final java.util.concurrent.ConcurrentMap<SqlExecutionKey,NativeSqlWorkspace.Cancellation> activeSql =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final ThreadLocal<AuditScope> auditScope=new ThreadLocal<>();
    private final java.util.concurrent.atomic.AtomicBoolean closed=new java.util.concurrent.atomic.AtomicBoolean();
    public ConsoleServer(PlatformConfig config,TaskService tasks) throws Exception {this(config,tasks,null);}
    ConsoleServer(PlatformConfig config,TaskService tasks,TaskControlPlane control) throws Exception {
        this(config,tasks,control,null);
    }
    ConsoleServer(PlatformConfig config,TaskService tasks,TaskControlPlane control,java.net.http.HttpClient oidcTransport) throws Exception {
        this(config, tasks, control, oidcTransport, java.time.Clock.systemUTC());
    }

    ConsoleServer(PlatformConfig config, TaskService tasks, TaskControlPlane control,
                  java.net.http.HttpClient oidcTransport, java.time.Clock sessionClock) throws Exception {
        this.tasks=tasks;
        oidc=config.oidc==null?null:new OidcBrowserLogin(config,tasks.sharedAccess(),oidcTransport,java.time.Clock.systemUTC());
        agentOnly=config.cluster!=null&&config.cluster.role==ClusterConfig.Role.AGENT;
        sessionConfig=config.sessions;
        ratisOidcCipher = config.ratisManagedAccess()
                ? new ControlCipher(config.cluster.ratis.commandKey,config.cluster.id,"ratis-oidc-browser") : null;
        this.oidcTransport = ratisOidcCipher != null && oidcTransport == null
                ? java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(4))
                    .followRedirects(java.net.http.HttpClient.Redirect.NEVER).build() : oidcTransport;
        server=HttpServer.create(new InetSocketAddress(config.bind,config.port),32);
        executor=new ThreadPoolExecutor(2,8,30,TimeUnit.SECONDS,new ArrayBlockingQueue<>(64),r->{Thread t=new Thread(r,"rivomesh-http");t.setDaemon(true);return t;},new ThreadPoolExecutor.CallerRunsPolicy());
        server.setExecutor(executor);server.createContext("/",this::handle);
        NodeDirectory selected = null;
        GlobalControl shared = null;
        BrowserSessions browser = null;
        try {
            selected = new NodeDirectory(config, tasks);
            if (config.cluster != null && config.cluster.sharedTasks) {
                if (control != null) throw new IllegalArgumentException("GLOBAL_CONTROL_FACTORY_REQUIRED");
                shared = new GlobalControl(config, tasks, selected);
            }
            browserSessionPolicy = agentOnly ? null : selected.browserSessionPolicy();
            connections = agentOnly && !selected.connectionProbesRouted() ? null : selected.connectionRegistry();
            connectionExplorer = connections == null ? null : new ConnectionExplorer();
            connectionMetrics = connections == null ? null :
                    new ConnectionMetrics(java.nio.file.Path.of(config.dataDirectory).resolve("telemetry"));
            var queryCa = config.workspaceQueryTrust.sharedCertificate();
            connectionQuery = agentOnly || connections == null
                    ? null : new ConnectionQueryApi(new ConnectionQueryProfiles(
                    java.nio.file.Path.of(config.dataDirectory).resolve("query-profiles"), tasks.workspaceMetricsNodeId(),
                    connections, queryCa, config.workspaceQueryTrust.stores()),
                    tasks.workspaceMetricsNodeId(), tasks::recordConnectionQuery);
            browser = agentOnly ? null :
                    new BrowserSessions(sessionConfig, selected.browserSessionStore(), sessionClock, browserSessionPolicy);
            nodes = selected;
            global = shared;
            this.control = control != null ? control : shared != null ? shared.plane : new LocalTaskPlane(tasks);
            sessions = browser;
            String executorId = Objects.toString(tasks.workspaceMetricsNodeId(), "local");
            workspaceWrites = agentOnly || connections == null || queryCa == null || !java.nio.file.Files.isRegularFile(queryCa)
                    ? null : new WorkspaceWrites(java.nio.file.Path.of(config.dataDirectory).resolve("workspace-writes"),
                    executorId, queryCa, connections, (id, login, password) -> {
                        if (connectionQuery != null) connectionQuery.requireDistinctWriter(id, login, password);
                    }, proof -> {
                        var current = tasks.currentPrincipal(new AccessControl.Principal(proof.id(),
                                PlatformConfig.Role.ADMIN, null, proof.authorizationRevision()));
                        if (!current.administers() || !current.node(executorId)) throw new SecurityException("FORBIDDEN");
                    }, tasks::recordWorkspaceWrite);
        } catch (Exception failure) {
            if (browser != null) browser.close();
            if (shared != null) shared.close();
            if (selected != null) selected.close();
            server.stop(0);
            executor.shutdownNow();
            throw failure;
        }
    }
    public void start() throws Exception {
        try {
            nodes.start(this::probeSavedConnection, this::browseSavedConnection, this::previewRoutedDraft);
            if (global != null) global.start();
            server.start();
            tasks.recordManagementReady();
        } catch (Exception failure) {
            tasks.recordManagementStartFailure();
            close();
            throw failure;
        }
    }
    public int port(){return server.getAddress().getPort();}
    private void handle(HttpExchange exchange) throws IOException {
        try {
            Headers headers=exchange.getResponseHeaders();
            headers.set("X-Content-Type-Options","nosniff");headers.set("X-Frame-Options","DENY");
            headers.set("Cache-Control","no-store");headers.set("Referrer-Policy","no-referrer");
            headers.set("Content-Security-Policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
            String path=exchange.getRequestURI().getPath(),method=exchange.getRequestMethod();
            if((path.equals("/healthz")||path.equals("/readyz"))&&method.equals("GET")){boolean ready=!path.equals("/readyz")||nodes.ready()&&tasks.accessReady()&&(global==null||global.ready());json(exchange,ready?200:503,Collections.singletonMap("status",ready?"UP":"CONTROL_STORE_UNAVAILABLE"));return;}
            if(agentOnly){error(exchange,404,"AGENT_PROBE_ONLY");return;}
            if(path.equals(OidcBrowserLogin.ROOT+"available")&&method.equals("GET")){
                var provider = tasks.ratisProvider();
                json(exchange,200,Map.of("enabled",oidc!=null||provider!=null&&provider.enabled()));return;
            }
            if(path.equals(OidcBrowserLogin.START)||path.equals(OidcBrowserLogin.CALLBACK)){
                oidcLogin(exchange,path,method);return;
            }
            if(path.equals(OidcBrowserLogin.BACK_CHANNEL_LOGOUT)){
                oidcLogout(exchange,method);return;
            }
            if(!path.startsWith("/api/")) {
                if(!method.equals("GET")){error(exchange,405,"METHOD_NOT_ALLOWED");return;}
                if (path.startsWith("/brand/connections/")) {
                    var legacyLogo = io.github.rivomesh.cdc.NativeSnapshots.legacyLogoAt(path);
                    if (legacyLogo == null) legacyLogo = MessageConnectorV1.logoAt(path);
                    if (legacyLogo == null) legacyLogo = StatefulTargets.legacyLogoAt(path);
                    if (legacyLogo == null) legacyLogo = io.github.rivomesh.cdc.CatalogSnapshots.legacyLogoAt(path);
                    if (legacyLogo == null) legacyLogo = JdbcWorkspaces.legacyLogoAt(path);
                    if (legacyLogo != null) { connectorLogo(exchange, legacyLogo); return; }
                }
                if (path.startsWith("/connector-logo/")) {
                    String[] parts = path.split("/");
                    var message = parts.length == 4 ? io.github.rivomesh.cdc.MessageConnectors.find(parts[2]) : null;
                    var jdbc = parts.length == 4 ? io.github.rivomesh.cdc.JdbcTargets.find(parts[2]) : null;
                    var analytical = parts.length == 4 ? io.github.rivomesh.cdc.AnalyticalTargets.find(parts[2]) : null;
                    var file = parts.length == 4 ? io.github.rivomesh.cdc.SnapshotFiles.find(parts[2]) : null;
                    var logo = message != null && path.equals(message.logoUrl()) ? message.logo()
                            : jdbc != null && path.equals(jdbc.logoUrl()) ? jdbc.logo()
                            : analytical != null && path.equals(analytical.logoUrl()) ? analytical.logo()
                            : file != null && path.equals(file.logoUrl()) ? file.logo()
                            : parts.length == 4 ? io.github.rivomesh.cdc.NativeSnapshots.logoAt(parts[2], path) : null;
                    if (logo == null && parts.length == 4) logo = io.github.rivomesh.cdc.MessageSources.logoAt(parts[2], path);
                    if (logo == null && parts.length == 4) logo = DataWorkspaces.logoAt(parts[2], path);
                    if (logo == null && parts.length == 4)
                        logo = io.github.rivomesh.cdc.CatalogSnapshots.logoAt(parts[2], path);
                    if (logo == null) { error(exchange,404,"ASSET_NOT_FOUND");return; }
                    connectorLogo(exchange, logo);
                    return;
                }
                String resource=switch(path) {
                    case "/" -> "index.html";
                    case "/app.js","/message-profiles.js","/analytical-profiles.js","/adapter-roadmap.js","/adapter-assessments.js","/theme.js","/configuration-editor.js","/connection-batch.js","/accounts.js","/validation.js","/connections.js","/connection-readiness.js","/connection-query-workspace.js","/workspace-metrics.js",
                         "/recovery.js","/handoff.js","/voters.js","/node-recovery.js","/node-settings.js","/audit.js","/connection-explorer.js","/workspace-writes.js","/sql-editor.js","/sql-workspace.js","/connection-metrics.js","/connection-metrics.css","/app.css","/connector-styles.css","/brand/favicon.svg","/brand/wordmark.svg",
                         "/brand/wordmark-light.svg", "/brand/connections/attribution.txt" -> path.substring(1);
                    default -> null;
                };
                if (resource == null && (SnapshotFiles.legacyLogoPath(path) || StatefulTargets.legacyLogoPath(path)
                        || io.github.rivomesh.cdc.AnalyticalConnectionV1.legacyAssetPath(path))) resource = path.substring(1);
                if (resource == null && (path.matches("/brand/connections/[a-z0-9-]{1,64}\\.(?:png|svg)")
                        || path.matches("/brand/assessments/[a-z0-9-]{1,64}\\.png")))
                    resource = path.substring(1);
                boolean manualPage = !path.endsWith(".md") && OperationsManual.isMarkdownPath(path + ".md");
                if (resource == null && (manualPage || OperationsManual.isMarkdownPath(path)))
                    resource = path.substring(1) + (manualPage ? ".md" : "");
                if(resource==null){error(exchange,404,"NOT_FOUND");return;}
                try(InputStream in=getClass().getResourceAsStream("/console/"+resource)) {
                    if(in==null){error(exchange,404,"NOT_FOUND");return;}
                    byte[] bytes=read(in,2*1024*1024);
                    if (manualPage) bytes = OperationsManual.render(path, bytes);
                    String contentType=manualPage?"text/html; charset=utf-8"
                            :resource.endsWith(".js")?"application/javascript; charset=utf-8"
                            :resource.endsWith(".css")?"text/css; charset=utf-8"
                            :resource.endsWith(".svg")?"image/svg+xml"
                            :resource.endsWith(".png")?"image/png"
                            :resource.endsWith(".txt")||resource.endsWith(".md")?"text/plain; charset=utf-8":"text/html; charset=utf-8";
                    headers.set("Content-Type",contentType);
                    exchange.sendResponseHeaders(200,bytes.length);exchange.getResponseBody().write(bytes);return;
                }
            }
            if (path.equals("/api/setup") || path.equals("/api/session/password")) {
                accessSetup(exchange, path, method);
                return;
            }
            String authorization=singleHeader(exchange,"Authorization"),cookieId=sessions.cookieId(exchange.getRequestHeaders().get("Cookie"));
            BrowserSessions.Session browser=sessionConfig.enabled?sessions.find(cookieId):null;
            if(browser!=null&&!tasks.sessionCurrent(browser.principal)){sessions.revoke(cookieId);browser=null;}
            boolean cookieAuth=authorization==null;
            AccessControl.Principal principal=cookieAuth?(browser==null?null:browser.principal):tasks.authenticate(authorization);
            String auditPath = path.startsWith("/api/v1/tasks/") ? "/api" + path.substring("/api/v1".length()) : path;
            String[] auditParts=auditPath.split("/");String auditTask=auditParts.length>=4&&auditParts[2].equals("tasks")?auditParts[3]:null;
            auditScope.set(new AuditScope(tasks.auditBegin(auditAction(method,path),auditTask,principal,
                    exchange.getRemoteAddress().getAddress().getHostAddress(),exchange.getRequestHeaders().getFirst("X-Request-ID"),
                    connectionAuditSubject(path))));
            if(principal==null) {
                if(cookieAuth&&cookieId!=null)headers.set("Set-Cookie",sessions.clearedCookie());
                headers.set("WWW-Authenticate","Bearer");error(exchange,401,"UNAUTHORIZED");return;
            }
            if(!cookieAuth&&browser!=null&&!browser.principal.id.equals(principal.id)){error(exchange,409,"AUTHENTICATION_CONFLICT");return;}
            String origin=singleHeader(exchange,"Origin");
            if(origin!=null) {
                URI uri=URI.create(origin);String host=exchange.getRequestHeaders().getFirst("Host");
                if((cookieAuth||path.equals("/api/session")&&method.equals("POST"))?!sessionOrigin(exchange,origin):!Arrays.asList("http","https").contains(uri.getScheme())||!Objects.equals(uri.getRawAuthority(),host)){error(exchange,403,"ORIGIN_REJECTED");return;}
            }
            if(cookieAuth&&(!method.equals("GET")||origin!=null)){
                if(!sessionOrigin(exchange,origin)){error(exchange,403,"ORIGIN_REJECTED");return;}
                if(!method.equals("GET")&&!BrowserSessions.csrf(browser,singleHeader(exchange,"X-CSRF-Token"))){error(exchange,403,"CSRF_REJECTED");return;}
            }
            if(path.equals("/api/session")&&method.equals("POST")){
                if(!sessionConfig.enabled){error(exchange,409,"BROWSER_SESSIONS_DISABLED");return;}
                if(cookieAuth){error(exchange,403,"SESSION_BEARER_REQUIRED");return;}
                if(origin!=null&&!sessionOrigin(exchange,origin)){error(exchange,403,"ORIGIN_REJECTED");return;}
                if(!tasks.sessionCurrent(principal)){error(exchange,401,"UNAUTHORIZED");return;}
                BrowserSessions.Issued issued=sessions.create(principal);sessions.revoke(cookieId);
                headers.set("Set-Cookie",sessions.credentialCookie(issued));json(exchange,200,consoleIdentity(issued.session.view()));return;
            }
            if(path.equals("/api/session/logout")&&method.equals("POST")){
                // A Bearer token never authorizes revoking a different browser's session.
                if(!cookieAuth){error(exchange,403,"SESSION_COOKIE_REQUIRED");return;}
                sessions.revoke(cookieId);headers.set("Set-Cookie",sessions.clearedCookie());json(exchange,200,Collections.singletonMap("status","SIGNED_OUT"));return;
            }
            if (path.equals("/api/session/settings") && Set.of("GET", "PUT").contains(method)) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                var settings = method.equals("GET") ? browserSessionPolicy.current() : browserSessionPolicy.update(body(exchange));
                json(exchange, 200, browserSessionPolicy.view(settings));
                return;
            }
            if (path.equals("/api/accounts/revoke-sessions") && method.equals("POST")) {
                var revoked = tasks.mutateAccounts("REVOKE_SESSIONS", null, body(exchange),
                        singleHeader(exchange, "X-Request-ID"), principal);
                if (cookieAuth) headers.set("Set-Cookie", sessions.clearedCookie());
                json(exchange, 200, revoked);
                return;
            }
            if (path.equals("/api/session/activity") && method.equals("POST")) {
                if (!cookieAuth) { error(exchange,403,"SESSION_COOKIE_REQUIRED"); return; }
                sessions.touch(cookieId);
                json(exchange,200,Map.of("status","ACTIVE"));
                return;
            }
            if (cookieAuth && !method.equals("GET")) sessions.touch(cookieId);
            if(path.equals("/api/nodes")&&method.equals("GET")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                var query=nodeQuery(exchange.getRequestURI().getRawQuery());
                var page=nodes.page(query.getOrDefault("after",""),Integer.parseInt(query.getOrDefault("limit","20")));
                page.put("taskControlScope",control.localOnly()?"LOCAL":"GLOBAL");
                if(nodes.hasExecutionPolicy())page.put("executionPolicy",nodes.executionPolicy(principal));
                json(exchange,200,page);return;
            }
            if (method.equals("GET") && path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/metrics")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                String nodeId = path.split("/")[3];
                if (!principal.node(nodeId))
                    throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
                nodeWorkspaceHistory(exchange, nodeId, principal);
                return;
            }
            if (path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/diagnostics")
                    && Set.of("GET","POST").contains(method)) {
                String nodeId=path.split("/")[3];
                if (!principal.administers() || !principal.node(nodeId)) throw new SecurityException("FORBIDDEN");
                var request=TaskRequest.of(method.equals("GET") ? TaskRequest.Kind.NODE_DIAGNOSTICS
                        : TaskRequest.Kind.NODE_DIAGNOSTICS_CLEANUP,nodeId);
                if (method.equals("GET")) {
                    var query=pageQuery(exchange.getRequestURI().getRawQuery(),512,"DIAGNOSTICS_PAGE_INVALID",
                            List.of("after","limit","taskId","since"));
                    request.cursor=query.getOrDefault("after","");
                    request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                    request.diagnosticTaskId=query.get("taskId");
                    request.diagnosticSince=query.get("since");
                } else request.diagnosticSince=diagnosticCleanupCutoff(exchange);
                request.validate();
                var routed=nodeId.equals(tasks.workspaceMetricsNodeId()) ? null : nodes.routeOwnerQuery(request,principal);
                json(exchange,200,routed==null?tasks.nodeDiagnostics(request,principal):routed);
                return;
            }
            if(path.equals("/api/cluster/execution")&&Set.of("GET","POST").contains(method)){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                if(method.equals("GET"))json(exchange,200,nodes.executionPolicy(principal));
                else json(exchange,202,nodes.changeExecutionPolicy(body(exchange),singleHeader(exchange,"X-Request-ID"),principal));
                return;
            }
            if (path.equals("/api/nodes/voters") && Set.of("GET", "POST").contains(method)
                    || path.matches("/api/nodes/voters/[A-Za-z0-9_-]{8,128}") && method.equals("GET")) {
                try {
                    if (method.equals("POST")) {
                        json(exchange, 202, nodes.changeVoters(body(exchange), singleHeader(exchange, "X-Request-ID"), principal));
                    } else if (path.endsWith("/voters")) {
                        json(exchange, 200, nodes.voters(principal));
                    } else {
                        json(exchange, 200, nodes.voterReceipt(path.substring("/api/nodes/voters/".length()), principal));
                    }
                } catch (NoSuchElementException absent) {
                    error(exchange, 404, "NOT_FOUND");
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
                return;
            }
            if ((path.equals("/api/nodes/recovery-backup") || path.equals("/api/nodes/recovery-backup/preview"))
                    && method.equals("POST")) {
                if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                var input = body(exchange);
                String key = input.path("backupKey").textValue();
                if (input.size() != 2 || key == null || !key.matches("[A-Za-z0-9+/]{43}=")) {
                    throw new IllegalArgumentException("RATIS_RECOVERY_REQUEST_INVALID");
                }
                if (path.endsWith("/preview")) {
                    json(exchange, 200, RatisNodeRecoveryBundle.preview(input.get("bundle"), key));
                } else {
                    var request = TaskRequest.of(TaskRequest.Kind.NODE_RECOVERY_BUNDLE, input.path("nodeId").textValue());
                    request.backupKey = key;
                    var archive = nodes.routeOwnerQuery(request, principal);
                    if (archive == null) {
                        error(exchange, 404, "NOT_FOUND");
                    } else {
                        json(exchange, 200, archive);
                    }
                }
                return;
            }
            if (path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings/deployment(/validate)?")) {
                boolean preview = path.endsWith("/validate");
                if (preview ? method.equals("POST") : method.equals("PUT")) {
                    if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                    String request = preview ? null : singleHeader(exchange, "X-Request-ID");
                    if (!preview && request == null) throw new IllegalArgumentException("RATIS_SETTINGS_DEPLOYMENT_INVALID");
                    try {
                        json(exchange, preview ? 200 : 202, nodes.reviewNodeDeployment(path.split("/")[3], body(exchange), request, principal));
                    } catch (NoSuchElementException absent) {
                        error(exchange, 404, "NOT_FOUND");
                    } catch (IOException unavailable) {
                        throw new ControlStore.Unavailable(unavailable);
                    }
                    return;
                }
            }
            if (path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings/credentials/validate")
                    && method.equals("POST")) {
                if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                try {
                    json(exchange, 200, nodes.reviewNodeCredentials(path.split("/")[3], body(exchange), principal));
                } catch (NoSuchElementException absent) {
                    error(exchange, 404, "NOT_FOUND");
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
                return;
            }
            if (path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings(/validate)?")) {
                if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                String nodeId = path.split("/")[3];
                boolean preview = path.endsWith("/validate");
                try {
                    if (method.equals("GET") && !preview) {
                        json(exchange, 200, nodes.nodeSettings(nodeId, principal));
                        return;
                    }
                    if (preview ? method.equals("POST") : method.equals("PUT")) {
                        json(exchange, preview ? 200 : 202,
                                nodes.nodeSettings(nodeId, body(exchange), singleHeader(exchange, "X-Request-ID"), !preview, principal));
                        return;
                    }
                } catch (NoSuchElementException absent) {
                    error(exchange, 404, "NOT_FOUND");
                    return;
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
            }
            if (path.equals("/api/cluster/tasks") && method.equals("GET")) {
                var query = pageQuery(exchange.getRequestURI().getRawQuery(), 256, "TASK_CURSOR_INVALID", List.of("after", "limit"));
                json(exchange, 200, nodes.routedTaskCatalog(query.getOrDefault("after", ""),
                        Integer.parseInt(query.getOrDefault("limit", "20")), principal));
                return;
            }
            boolean sharedTaskAudit = path.equals("/api/cluster/audit") || path.equals("/api/cluster/audit/export");
            if((sharedTaskAudit||path.equals("/api/audit")||path.equals("/api/audit/export"))&&method.equals("GET")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                if (sharedTaskAudit && !nodes.ratisTaskRouting()) {error(exchange,404,"NOT_FOUND");return;}
                boolean export=path.endsWith("/export");
                var allowed=new ArrayList<>(List.of("after","through","limit"));
                if (!export) allowed.addAll(AuditSearch.FILTERS);
                var query=pageQuery(exchange.getRequestURI().getRawQuery(),2048,"AUDIT_QUERY_INVALID",allowed);
                long after=auditNumber(query,"after",0),through=auditNumber(query,"through",0),limit=auditNumber(query,"limit",100);
                if(limit<1||limit>1000)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                if(export)headers.set("Content-Disposition","attachment; filename=rivomesh-audit.json");
                AuditSearch.Pages pages=sharedTaskAudit ? (a,b,c)->nodes.routedTaskAudit(a,b,c,principal) : tasks::auditPage;
                var filters=new LinkedHashMap<String,String>();
                for (String filter:AuditSearch.FILTERS) if (query.containsKey(filter)) filters.put(filter,query.get(filter));
                json(exchange,200,filters.isEmpty()?pages.page(after,through,(int)limit)
                        :AuditSearch.search(pages,after,through,(int)limit,filters));return;
            }
            if(path.equals("/api/session")&&method.equals("GET")){json(exchange,200,consoleIdentity(cookieAuth?browser.view():principal.view()));return;}
            if (path.equals("/api/oidc/settings")) {
                if (!principal.administers()) { error(exchange,403,"FORBIDDEN"); return; }
                if (!tasks.ratisManagedAccess()) { error(exchange,404,"NOT_FOUND"); return; }
                if (method.equals("GET")) {
                    json(exchange,200,tasks.ratisProviderView());
                    return;
                }
                if (method.equals("PUT")) {
                    json(exchange,200,tasks.configureRatisProvider(body(exchange),singleHeader(exchange,"X-Request-ID"),principal));
                    return;
                }
                error(exchange,405,"METHOD_NOT_ALLOWED");
                return;
            }
            if(path.equals("/api/accounts")||path.startsWith("/api/accounts/")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                if(path.equals("/api/accounts")&&method.equals("GET")){
                    var accounts = tasks.accountView(principal);
                    accounts.put("browserSessionPolicy", browserSessionPolicy.view(browserSessionPolicy.current()));
                    json(exchange,200,accounts);return;
                }
                if(path.equals("/api/accounts/activate")&&method.equals("POST")){json(exchange,200,tasks.mutateAccounts("ACTIVATE",null,body(exchange),exchange.getRequestHeaders().getFirst("X-Request-ID"),principal));return;}
                if(path.equals("/api/accounts")&&method.equals("POST")){json(exchange,201,tasks.mutateAccounts("CREATE",null,body(exchange),exchange.getRequestHeaders().getFirst("X-Request-ID"),principal));return;}
                String[] accountPath=path.split("/");
                if(accountPath.length>=4&&accountPath[3].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")){
                    String action=accountPath.length==4&&method.equals("PUT")?"UPDATE":accountPath.length==4&&method.equals("DELETE")?"DELETE":accountPath.length==5&&accountPath[4].equals("token")&&method.equals("POST")?"TOKEN":null;
                    if(accountPath.length==5&&accountPath[4].equals("external-identity"))
                        action=switch(method){case "PUT" -> "EXTERNAL_BIND";case "DELETE" -> "EXTERNAL_REVOKE";default -> null;};
                    if (tasks.ratisManagedAccess() && accountPath.length == 5 && accountPath[4].equals("password")
                            && method.equals("POST")) action = "PASSWORD";
                    if(action!=null){json(exchange,200,tasks.mutateAccounts(action,accountPath[3],body(exchange),exchange.getRequestHeaders().getFirst("X-Request-ID"),principal));return;}
                }
                error(exchange,404,"NOT_FOUND");return;
            }
            if (path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:query-profile(?:/readers)?|query-catalog|query(?:/cancel|/history)?)")) {
                handleConnectionQuery(exchange, path.substring("/api/connections/".length()), method, principal);
                return;
            }
            if (method.equals("GET") && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/metrics")) {
                taskWorkspaceHistory(exchange, path.split("/")[3], principal);
                return;
            }
            if(path.startsWith("/api/tasks/")&&control.localOnly()&&!tasks.nodeAllowed(principal)){error(exchange,404,"TASK_NOT_FOUND");return;}
            if(!method.equals("GET")&&!principal.administers()){
                if(!principal.operates()||!method.equals("POST")||!path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/actions")){error(exchange,403,"FORBIDDEN");return;}
            }
            if(path.equals("/api/tasks")&&method.equals("GET")){
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.LIST,null);
                if(!control.localOnly()){
                    Map<String,String> query=pageQuery(exchange.getRequestURI().getRawQuery(),true);
                    request.cursor=query.getOrDefault("after","");
                    request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                    request.ownerNodeId=query.get("ownerNodeId");
                    request.taskId=query.get("taskId");
                    request.listFilter=TaskListFilter.read(query);
                }
                json(exchange,200,control.invoke(request,principal));return;
            }
            if (path.equals("/api/connection-products") && method.equals("GET")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                boolean queryAvailable = connectionQuery != null && principal.node(tasks.workspaceMetricsNodeId());
                var products = ConnectionRegistry.products().stream().map(product -> {
                    var view = new LinkedHashMap<>(product);
                    view.put("connectionQuery", queryAvailable && connectionQuery.supports(String.valueOf(product.get("id"))) ? "LOCAL_SQL" : "UNAVAILABLE");
                    String kind = String.valueOf(product.get("id"));
                    view.put("nativeSql", queryAvailable && NativeSqlWorkspace.supports(kind));
                    var editorDialect = JdbcWorkspaces.editorDialect(kind);
                    if (editorDialect != null) view.put("sqlEditorDialect", editorDialect.name());
                    if (queryAvailable && NativeSqlWorkspace.supportsCancellation(kind)) view.put("nativeSqlCancel",true);
                    if (NativeDataWorkspace.supports(kind)) view.put("nativeData", queryAvailable);
                    if (ConnectionCatalog.supports(kind)) {
                        var relational = RelationalConnections.profile(kind);
                        view.put("connectionCatalogFormats", relational != null && relational.nativeCatalogOnly()
                                ? List.of("NATIVE") : List.of("NATIVE", ConnectionCatalog.Format.PORTABLE.wireName()));
                    }
                    var clusterCatalog = RelationalConnections.catalog(kind);
                    if (clusterCatalog != null && clusterCatalog.verification() != null)
                        view.put("connectionCatalogVerification", clusterCatalog.verification());
                    view.put("connectionExplorerPreview", ConnectionExplorer.previewSupported(kind));
                    if (MessageConnectorV1.source(kind) != null) view.put("connectionExplorerRoles", List.of("SOURCE"));
                    if (nodes.connectionProbesRouted() && !"UNAVAILABLE".equals(product.get("connectionProbe")))
                        view.put("connectionProbeRouting", "RATIS_EXECUTOR");
                    if (nodes.connectionProbesRouted() && !"UNAVAILABLE".equals(product.get("connectionExplorer")))
                        view.put("connectionExplorerRouting", "RATIS_EXECUTOR");
                    return view;
                }).toList();
                json(exchange, 200, products);
                return;
            }
            if (path.equals("/api/query-connections") && method.equals("GET")) {
                requireQueryNode(principal);
                var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160,
                        "CONNECTION_QUERY_INVALID", List.of("after", "limit"));
                json(exchange, 200, connectionQuery.readerPage(query.getOrDefault("after", ""),
                        Integer.parseInt(query.getOrDefault("limit", "20")), principal.id, tasks.queryReaderKey(principal)));
                return;
            }
            if (path.equals("/api/connection-status") && method.equals("GET")) {
                if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                var actor = tasks.currentPrincipal(principal);
                if (!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
                var query = connectionPageQuery(exchange);
                ConnectionRegistry.Page page;
                try {
                    page = connections.statusPage(tasks.queryReaderKey(actor), query.getOrDefault("after", ""),
                            Integer.parseInt(query.getOrDefault("limit", "20")), actor.nodeIds,
                            ConnectionRegistry.Filters.read(query));
                } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
                tasks.currentPrincipal(actor);
                json(exchange, 200, page);
                return;
            }
            if (path.matches("/api/v1/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:write-(?:ddl-)?profile|write-ddl-intents|write-intents(?:/[a-f0-9-]{36})?)")) {
                workspaceWrite(exchange, path, method, principal);
                return;
            }
            if (method.equals("POST") && path.matches("/api/v1/connections/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/sql/cancel")) {
                cancelWorkspaceSql(exchange,path.split("/")[4],principal);
                return;
            }
            if (path.matches("/api/v1/connections/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/sql/history")) {
                if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
                json(exchange, 200, workspaceSqlHistory(exchange,path.split("/")[4],principal));
                return;
            }
            if (path.matches("/api/v1/connections/[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}/sql")) {
                if (!method.equals("POST")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
                executeWorkspaceSql(exchange, path.split("/")[4], principal);
                return;
            }
            if (path.equals("/api/v1/connections") || path.startsWith("/api/v1/connections/")) {
                if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
                try {
                    json(exchange, 200, connectionCatalog(exchange, path, principal));
                } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
                return;
            }
            if (path.matches("/api/connection-access/[A-Za-z0-9][A-Za-z0-9._-]{0,63}") && Set.of("GET", "PUT").contains(method)) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                String account = path.substring("/api/connection-access/".length());
                String accountKey = tasks.connectionStatusAccountKey(principal, account);
                JsonNode update = method.equals("PUT") ? body(exchange) : null;
                ConnectionRegistry.StatusAccess access;
                try {
                    access = update == null ? connections.statusAccess(accountKey) : connections.grantStatus(accountKey, update);
                } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
                if (method.equals("PUT")) auditConnectionVersion(account, access.revision());
                json(exchange, 200, access);
                return;
            }
            if (path.equals("/api/connections") || path.startsWith("/api/connections/")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                try {
                    if (path.equals("/api/connections")) {
                        if (method.equals("GET")) {
                            var query = connectionPageQuery(exchange);
                            json(exchange, 200, connections.page(query.getOrDefault("after", ""),
                                    Integer.parseInt(query.getOrDefault("limit", "20")),
                                    ConnectionRegistry.Filters.read(query)));
                            return;
                        }
                        if (method.equals("POST")) {
                            var saved = connections.save(null, body(exchange));
                            auditConnectionVersion((String) saved.get("id"), (String) saved.get("revision"));
                            json(exchange, 201, saved);
                            return;
                        }
                    } else {
                        String id = path.substring("/api/connections/".length());
                        if (method.equals("POST") && (id.endsWith("/archive") || id.endsWith("/restore"))) {
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                            var changed = connections.setArchived(connectionId, body(exchange), id.endsWith("/archive"));
                            auditConnectionVersion(connectionId, (String) changed.get("revision"));
                            json(exchange, 200, changed);
                            return;
                        }
                        int operationSeparator = id.lastIndexOf('/');
                        if (method.equals("POST") && operationSeparator > 0) {
                            String operation = id.substring(operationSeparator + 1);
                            if (SavedConnectionOperations.find(operation) != null) {
                                String connectionId = id.substring(0, operationSeparator);
                                json(exchange, 200, connections.productOperation(connectionId, operation, body(exchange), () -> {
                                    if (!tasks.currentPrincipal(principal).administers()) throw new SecurityException("FORBIDDEN");
                                }));
                                return;
                            }
                        }
                        if (method.equals("POST") && id.endsWith("/preflight")) {
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            String executor = tasks.nodeId() == null ? "local" : tasks.nodeId();
                            json(exchange, 200, connections.preflight(connectionId, body(exchange), executor));
                            return;
                        }
                        if (method.equals("POST") && id.endsWith("/test")) {
                            String connectionId = id.substring(0, id.length() - "/test".length());
                            var request = ConnectionRegistry.ProbeRequest.read(body(exchange));
                            String executor = tasks.nodeId() == null ? "local" : tasks.nodeId();
                            Map<String, Object> observed;
                            if (request.executorNodeId() == null) {
                                observed = probeSavedConnection(connectionId, request.revision(), request.role(), executor, () -> {});
                            } else {
                                if (!principal.node(request.executorNodeId())) throw new SecurityException("FORBIDDEN");
                                connections.binding(connectionId, request.revision());
                                observed = nodes.routeConnectionProbe(connectionId, request, principal);
                                connections.binding(connectionId, request.revision());
                            }
                            auditConnectionVersion(connectionId, request.revision());
                            json(exchange, 200, observed);
                            return;
                        }
                        if (method.equals("GET") && id.endsWith("/metrics")) {
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            connections.get(connectionId);
                            var query = pageQuery(exchange.getRequestURI().getRawQuery(), 64,
                                    "CONNECTION_METRICS_RANGE_INVALID", List.of("days"));
                            try {
                                json(exchange, 200, connectionMetrics.history(connectionId,
                                        Integer.parseInt(query.getOrDefault("days", "7"))));
                            } catch (java.sql.SQLException unavailable) {
                                throw new ControlStore.Unavailable(unavailable);
                            }
                            return;
                        }
                        if (method.equals("GET") && (id.endsWith("/browse") || id.endsWith("/preview"))) {
                            boolean preview = id.endsWith("/preview");
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            json(exchange, 200, exploreConnection(exchange, connectionId, preview, principal, false, false));
                            return;
                        }
                        if (method.equals("GET")) { json(exchange, 200, connections.get(id)); return; }
                        if (method.equals("PUT")) {
                            var saved = connections.save(id, body(exchange));
                            auditConnectionVersion(id, (String) saved.get("revision"));
                            json(exchange, 200, saved);
                            return;
                        }
                    }
                    error(exchange, 405, "METHOD_NOT_ALLOWED");
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
                return;
            }
            if(path.equals("/api/capabilities")&&method.equals("GET")){json(exchange,200,AdapterCatalog.consoleEntries());return;}
            if (path.equals("/api/tasks/preview-mapping") && method.equals("POST")) {
                runMappingPreview(exchange, tasks.currentPrincipal(principal));
                return;
            }
            if (Set.of("/api/tasks", "/api/v1/tasks").contains(path) && method.equals("POST")) {
                JsonNode body=body(exchange);
                String yaml = path.equals("/api/v1/tasks") ? referenceTaskYaml(body, principal) : taskYaml(body, principal);
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.CREATE,null);request.yaml=yaml;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");request.ownerNodeId=body.hasNonNull("ownerNodeId")?body.path("ownerNodeId").asText():null;
                if(body.hasNonNull("placement")){
                    request.placement=body.path("placement").textValue();
                    if(request.placement==null)throw new IllegalArgumentException("TASK_PLACEMENT_INVALID");
                }
                var placement = nodes.routePlacement(request, principal);
                json(exchange, placement == null && control.localOnly() ? 201 : 202,
                        placement == null ? control.invoke(request, principal) : placement);
                return;
            }
            if (method.equals("GET") && path.matches("/api/v1/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/configuration/export")) {
                String id = path.split("/")[4];
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                if (!principal.task(id) || control.localOnly() && !tasks.nodeAllowed(principal))
                    throw new NoSuchElementException("TASK_NOT_FOUND");
                if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                pageQuery(exchange.getRequestURI().getRawQuery(), 160, "CONNECTION_BINDING_INVALID", List.of());
                var configuration = nodes.routedConfiguration(id, principal);
                if (configuration == null) configuration = invoke(TaskRequest.Kind.CONFIGURATION, id, principal);
                String yaml;
                try {
                    yaml = ConfigurationDocuments.referenceYaml(Model.JSON.valueToTree(configuration.get("config")), connections);
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
                json(exchange, 200, Map.of("yaml", yaml));
                return;
            }
            if(path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/configuration(?:/.*)?")&&!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
            String[] parts=path.split("/");
            if(parts.length>=4&&parts[1].equals("api")&&parts[2].equals("tasks")&&!principal.task(parts[3])){error(exchange,404,"TASK_NOT_FOUND");return;}
            if (parts.length == 6 && parts[1].equals("api") && parts[2].equals("tasks")
                    && parts[4].equals("control-commands") && method.equals("GET")) {
                try {
                    json(exchange, 200, nodes.commandReceipt(parts[3], parts[5], principal));
                } catch (NoSuchElementException missing) {
                    if (!"RATIS_COMMAND_RECEIPT_NOT_FOUND".equals(missing.getMessage())) throw missing;
                    error(exchange, 404, "RATIS_COMMAND_RECEIPT_NOT_FOUND");
                }
                return;
            }
            if (parts.length == 5 && parts[1].equals("api") && parts[2].equals("tasks")
                    && parts[4].equals("ratis-handoff") && method.equals("GET")) {
                json(exchange, 200, nodes.ratisHandoffStatus(parts[3], principal));
                return;
            }
            if (parts.length == 6 && parts[1].equals("api") && parts[2].equals("tasks")
                    && parts[4].equals("ratis-handoff") && method.equals("POST")
                    && Set.of("plan", "execute").contains(parts[5])) {
                if (!principal.administers()) {
                    error(exchange, 403, "FORBIDDEN");
                    return;
                }
                JsonNode input = body(exchange);
                var request = new RatisTaskHandoff.Request(input.path("originalNode").textValue(),
                        input.path("previousAssignment").textValue(), input.path("approval").textValue());
                boolean execute = "execute".equals(parts[5]);
                json(exchange, 200, nodes.ratisHandoff(parts[3], request,
                        exchange.getRequestHeaders().getFirst("X-Request-ID"), principal, execute));
                return;
            }
            if(parts.length>=5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("configuration")){
                String id=parts[3];
                if (parts.length==6 && Set.of(LegacyJdbcOperations.name("managedRekeyReviewRoute", "review-managed-rekey"),LegacyJdbcOperations.name("managedRekeyApplyRoute", "managed-rekey")).contains(parts[5]) && method.equals("POST")) {
                    if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                    if (!principal.task(id)) throw new NoSuchElementException("TASK_NOT_FOUND");
                    var input=body(exchange);
                    boolean reviewing=parts[5].equals(LegacyJdbcOperations.name("managedRekeyReviewRoute", "review-managed-rekey"));
                    var request=TaskRequest.of(reviewing?TaskRequest.Kind.CONFIG_PREVIEW:TaskRequest.Kind.MANAGED_REKEY,id);
                    request.document=configurationDocument(input);
                    request.revision=input.path("expectedRevision").textValue();
                    request.ownerNodeId=input.path("expectedOwnerNodeId").textValue();
                    var plan=input.path("rekey");
                    int fields=reviewing?3:7;
                    if(plan.has("previousOperation"))fields++;
                    if(!plan.isObject()||plan.size()!=fields||!plan.path("role").isTextual()||!plan.path("passwordReference").isTextual()
                            ||!plan.path("operation").isTextual()||plan.has("previousOperation")&&!plan.path("previousOperation").isTextual())
                        throw new IllegalArgumentException(LegacyJdbcOperations.rekeyCode("REVIEW_INVALID"));
                    var review=new ManagedRekeyBinding.Review(new ManagedRekeyBinding.Selection(
                            plan.path("role").textValue(),plan.path("passwordReference").textValue()),
                            plan.path("operation").textValue(),plan.path("previousOperation").textValue());
                    if(reviewing)request.managedRekeyReview=review;
                    else{
                        if(!plan.path("document").isTextual()||!plan.path("sha256").isTextual()||!plan.path("reviewProof").isTextual()
                                ||!plan.path("confirmOfflineExclusiveDatabase").isBoolean())
                            throw new IllegalArgumentException(LegacyJdbcOperations.rekeyCode("APPROVAL_CHANGED"));
                        request.managedRekeyApproval=new ManagedRekeyBinding.Approved(review,
                                new io.github.rivomesh.cdc.HashRekeyMaintenance.Approval(plan.path("document").textValue(),
                                        plan.path("sha256").textValue(),plan.path("confirmOfflineExclusiveDatabase").booleanValue()));
                        request.reference=plan.path("reviewProof").textValue();
                        request.requestId=singleHeader(exchange,"X-Request-ID");
                    }
                    invokeRatisOrLocal(exchange,request,principal,reviewing?200:202);
                    return;
                }
                if (parts.length == 6 && parts[5].equals("review-cross-database-route") && method.equals("POST")) {
                    var input = body(exchange);
                    var request = TaskRequest.of(TaskRequest.Kind.CONFIG_PREVIEW, id);
                    request.document = configurationDocument(input);
                    request.revision = input.path("expectedRevision").textValue();
                    request.crossDatabaseRouteReview = true;
                    invokeRatisOrLocal(exchange, request, principal, 200);
                    return;
                }
                if (parts.length == 6 && parts[5].equals("preview-mapping") && method.equals("POST")) {
                    var input = body(exchange);
                    var request = TaskRequest.of(TaskRequest.Kind.CONFIG_PREVIEW, id);
                    request.document = configurationDocument(input);
                    request.revision = input.path("expectedRevision").textValue();
                    request.configurationProjection = true;
                    invokeRatisOrLocal(exchange, request, principal, 200);
                    return;
                }
                if (parts.length >= 6 && parts[5].equals("connections")) {
                    boolean validate = parts.length == 7 && parts[6].equals("validate") && method.equals("POST");
                    if (!(validate || parts.length == 6 && method.equals("PUT"))) {
                        error(exchange, 405, "METHOD_NOT_ALLOWED");
                        return;
                    }
                    if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                    JsonNode input = body(exchange);
                    String revision = input.path("expectedRevision").textValue();
                    if (!input.isObject() || input.size() != 2 || revision == null || revision.isBlank()
                            || !input.path("bindings").isObject())
                        throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
                    var current = nodes.routedConfiguration(id, principal);
                    if (current == null) current = invoke(TaskRequest.Kind.CONFIGURATION, id, principal);
                    if (!revision.equals(current.get("revision"))) throw new TaskService.Conflict("REVISION_CHANGED");
                    TaskRequest request = TaskRequest.of(validate ? TaskRequest.Kind.CONFIG_PREVIEW
                            : TaskRequest.Kind.CONFIG_UPDATE, id);
                    try {
                        request.document = ConnectionTaskBindings.rebind(Model.JSON.valueToTree(current.get("config")),
                                input.get("bindings"), connections);
                    } catch (IOException unavailable) {
                        throw new ControlStore.Unavailable(unavailable);
                    }
                    request.revision = revision;
                    if (!validate) request.requestId = singleHeader(exchange, "X-Request-ID");
                    invokeRatisOrLocal(exchange, request, principal, validate || control.localOnly() ? 200 : 202);
                    return;
                }
                if(parts.length==6&&parts[5].equals("target-addition")&&method.equals("POST")){
                    JsonNode input=body(exchange);
                    boolean owned=input.has("expectedOwnerNodeId");
                    if(!input.isObject()||input.size()!=(owned?5:4)||input.has("config")==input.has("yaml")
                            ||!input.path("expectedRevision").isTextual()||!input.path("approval").isTextual())
                        throw new TaskService.Conflict("TARGET_ADDITION_REQUEST_INVALID");
                    if(!input.path("confirmOffline").isBoolean()||!input.path("confirmOffline").booleanValue())
                        throw new TaskService.Conflict("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED");
                    String approval=input.path("approval").textValue();
                    var document=configurationDocument(input);
                    String revision=input.path("expectedRevision").textValue(),requestId=singleHeader(exchange,"X-Request-ID");
                    Map<String,Object> result;
                    if(approval.startsWith("ratis.")){
                        var request=TaskRequest.of(TaskRequest.Kind.TARGET_ADDITION,id);
                        request.document=document;request.revision=revision;request.reference=approval;request.requestId=requestId;
                        if(owned){
                            request.ownerNodeId=input.path("expectedOwnerNodeId").textValue();
                            if(request.ownerNodeId==null)throw new TaskService.Conflict("TARGET_ADDITION_REQUEST_INVALID");
                        }
                        result=nodes.routeCommand(request,principal);
                        if(result==null)throw new TaskService.Conflict("TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED");
                    }else{
                        if(owned)throw new TaskService.Conflict("TARGET_ADDITION_REQUEST_INVALID");
                        result=tasks.stageTargetAddition(id,document,revision,approval,requestId,principal);
                    }
                    json(exchange,202,result);
                    return;
                }
                if(parts.length==6&&parts[5].equals("route-cutover")&&method.equals("POST")){
                    if(!principal.administers())throw new SecurityException("FORBIDDEN");
                    if(!principal.task(id))throw new NoSuchElementException("TASK_NOT_FOUND");
                    JsonNode input=body(exchange);
                    var request=TaskRequest.of(TaskRequest.Kind.ROUTE_CUTOVER,id);
                    request.document=configurationDocument(input);
                    request.revision=input.path("expectedRevision").asText("");
                    request.requestId=singleHeader(exchange,"X-Request-ID");
                    if (input.has("crossDatabaseRoute")) {
                        var approval = input.path("crossDatabaseRoute");
                        if (!approval.isObject() || approval.size() != 4 || !approval.path("document").isTextual()
                                || !approval.path("documentSha256").isTextual() || !approval.path("reviewProof").isTextual()
                                || !approval.path("confirmOfflineExclusive").isBoolean())
                            throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_REQUEST_INVALID");
                        request.crossDatabaseRouteApproval = new io.github.rivomesh.cdc.CrossDatabaseRoutePlan.Approval(
                                approval.path("document").textValue(), approval.path("documentSha256").textValue(),
                                approval.path("confirmOfflineExclusive").booleanValue());
                        request.reference = approval.path("reviewProof").textValue();
                    }
                    if(input.has("expectedOwnerNodeId")){
                        if(!input.path("expectedOwnerNodeId").isTextual())throw new IllegalArgumentException("TASK_OWNER_INVALID");
                        request.ownerNodeId=input.path("expectedOwnerNodeId").textValue();
                    }
                    invokeRatisOrLocal(exchange,request,principal,202);return;
                }
                if (parts.length >= 6 && parts[5].equals("backup") && (method.equals("POST") || method.equals("PUT"))) {
                    if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                    if (!principal.task(id)) throw new NoSuchElementException("TASK_NOT_FOUND");
                    JsonNode input = body(exchange);
                    String revision = input.path("expectedRevision").textValue();
                    String key = input.path("backupKey").textValue();
                    if (parts.length == 6 && method.equals("POST")) {
                        if (input.size() != 2) throw new IllegalArgumentException("CONFIG_BACKUP_REQUEST_INVALID");
                        TaskRequest request = TaskRequest.of(TaskRequest.Kind.CONFIG_BACKUP, id);
                        request.revision = revision;
                        request.backupKey = key;
                        invokeRatisOrLocal(exchange, request, principal, 200);
                        return;
                    }
                    boolean preview = parts.length == 7 && parts[6].equals("validate") && method.equals("POST");
                    if (preview || parts.length == 6 && method.equals("PUT")) {
                        if (input.size() != 3 || key == null || revision == null) {
                            throw new IllegalArgumentException("CONFIG_BACKUP_REQUEST_INVALID");
                        }
                        var request = TaskRequest.of(preview ? TaskRequest.Kind.CONFIG_PREVIEW : TaskRequest.Kind.CONFIG_UPDATE, id);
                        request.document = TaskConfigurationBackup.open(id, input.path("archive"), key);
                        request.revision = revision;
                        if (!preview) request.requestId = singleHeader(exchange, "X-Request-ID");
                        invokeRatisOrLocal(exchange, request, principal, preview || control.localOnly() ? 200 : 202);
                        return;
                    }
                }
                boolean exportConfiguration = parts.length == 6 && "export".equals(parts[5]);
                if ((parts.length == 5 || exportConfiguration) && method.equals("GET")) {
                    var configuration = nodes.routedConfiguration(id, principal);
                    if(configuration==null)configuration=invoke(TaskRequest.Kind.CONFIGURATION,id,principal);
                    if(exportConfiguration) {
                        String yaml=ConfigurationDocuments.portableYaml(Model.JSON.valueToTree(configuration.get("config")),id);
                        json(exchange,200,Map.of("yaml",yaml));
                    } else {
                        json(exchange,200,configuration);
                    }
                    return;
                }
                if(parts.length==6&&parts[5].equals("history")&&method.equals("GET")){String query=exchange.getRequestURI().getRawQuery(),cursor=null;if(query!=null){if(!query.startsWith("cursor=")||query.contains("&")||query.length()>256)throw new IllegalArgumentException("CURSOR_INVALID");cursor=URLDecoder.decode(query.substring(7),"UTF-8");}TaskRequest request=TaskRequest.of(TaskRequest.Kind.CONFIG_HISTORY,id);request.cursor=cursor;invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==7&&parts[5].equals("restore")&&parts[6].equals("validate")&&method.equals("POST")){JsonNode body=body(exchange);TaskRequest request=TaskRequest.of(TaskRequest.Kind.RESTORE_PREVIEW,id);request.reference=body.path("reference").asText(null);request.revision=body.path("expectedRevision").asText("");invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==6&&parts[5].equals("restore")&&method.equals("POST")){JsonNode body=body(exchange);TaskRequest request=TaskRequest.of(TaskRequest.Kind.RESTORE,id);request.reference=body.path("reference").asText(null);request.revision=body.path("expectedRevision").asText("");request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");invokeRatisOrLocal(exchange,request,principal,control.localOnly()?200:202);return;}
                if(parts.length==5&&method.equals("PUT")||parts.length==6&&parts[5].equals("validate")&&method.equals("POST")){JsonNode body=body(exchange),document=configurationDocument(body);String revision=body.path("expectedRevision").asText("");TaskRequest request=TaskRequest.of(parts.length==6?TaskRequest.Kind.CONFIG_PREVIEW:TaskRequest.Kind.CONFIG_UPDATE,id);request.document=document;request.revision=revision;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");invokeRatisOrLocal(exchange,request,principal,!control.localOnly()&&request.mutation()?202:200);return;}
            }
            if(parts.length==4&&parts[1].equals("api")&&parts[2].equals("tasks")&&method.equals("GET")){invokeRatisOrLocal(exchange,TaskRequest.of(TaskRequest.Kind.VIEW,parts[3]),principal,200);return;}
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("recovery-receipts")&&method.equals("GET")){
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.RECOVERY_RECEIPT,parts[3]);request.reference=parts[5];
                try{
                    var receipt=nodes.recoveryReceipt(request.taskId,request.reference,principal);
                    json(exchange,200,receipt==null?control.invoke(request,principal):receipt);
                }
                catch(NoSuchElementException missing){
                    if(!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                    error(exchange,404,"RECOVERY_RECEIPT_NOT_FOUND");
                }
                return;
            }
            for (var profile : LegacyMessageTaskRoutes.INSTALLED) {
                var route = profile.match(method, parts);
                if (route == null) continue;
                try {
                    json(exchange, 200, route.invoke(new LegacyMessageTaskRoutes.Host(nodes, control, principal),
                            body(exchange), () -> singleHeader(exchange, "X-Request-ID")));
                } catch (NoSuchElementException missing) {
                    if (!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage())) throw missing;
                    error(exchange, 404, "RECOVERY_RECEIPT_NOT_FOUND");
                }
                return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&Set.of("destination-receipt","materialization-receipt").contains(parts[4])&&method.equals("POST")){
                JsonNode input=body(exchange);
                if(input.size()!=3||!input.path("expectedRevision").isTextual()||!input.path("subscriptionId").isTextual()
                        ||!input.path("errorGeneration").isIntegralNumber()||!input.path("errorGeneration").canConvertToLong())
                    throw new IllegalArgumentException("DESTINATION_RECEIPT_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.DESTINATION_RECEIPT,parts[3]);
                request.revision=input.get("expectedRevision").textValue();request.subscriptionId=input.get("subscriptionId").textValue();
                request.errorCount=input.get("errorGeneration").longValue();
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("handoff")){
                if(method.equals("GET")){
                    try{json(exchange,200,invoke(TaskRequest.Kind.HANDOFF_LATEST,parts[3],principal));}
                    catch(NoSuchElementException missing){
                        if(!"HANDOFF_ASSESSMENT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                        error(exchange,404,"HANDOFF_ASSESSMENT_NOT_FOUND");
                    }
                    return;
                }
                if(method.equals("POST")){
                    if(!principal.administers())throw new SecurityException("FORBIDDEN");
                    JsonNode input=body(exchange);
                    TaskRequest request=TaskRequest.of(TaskRequest.Kind.HANDOFF_ASSESS,parts[3]);
                    request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                    request.ownerNodeId=input.path("candidateNodeId").textValue();
                    request.revision=input.path("expectedRevision").textValue();
                    request.reference=input.path("expectedAssessment").textValue();
                    if(input.hasNonNull("expectedAssessment")&&request.reference==null)
                        throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
                    json(exchange,200,control.invoke(request,principal));return;
                }
            }
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("handoff")
                    &&(parts[5].equals("raw-history")||parts[5].equals("failure-history"))&&method.equals("GET")){
                TaskRequest.Kind kind=parts[5].equals("failure-history")?TaskRequest.Kind.HANDOFF_FAILURE_HISTORY:TaskRequest.Kind.HANDOFF_RAW_HISTORY;
                try{json(exchange,200,invoke(kind,parts[3],principal));}
                catch(NoSuchElementException missing){
                    String code=kind+"_NOT_FOUND";
                    if(!code.equals(missing.getMessage()))throw missing;
                    error(exchange,404,code);
                }
                return;
            }
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("handoff")
                    &&parts[5].equals("probe")&&method.equals("POST")){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.HANDOFF_PROBE,parts[3]);
                request.reference=body(exchange).path("expectedAssessment").textValue();
                json(exchange,200,control.invoke(request,principal));return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")
                    &&parts[4].equals("handoff")&&parts[5].equals("preparation")&&method.equals("POST")
                    &&(parts[6].equals("stage")||parts[6].equals("commit-owner"))){
                boolean committing=parts[6].equals("commit-owner");
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                JsonNode input=body(exchange);
                if(committing&&(input.size()!=3||!input.path("expectedPreparation").isTextual()
                        ||!input.path("expectedRevision").isTextual()||!input.path("expectedEvidenceSha256").isTextual()))
                    throw new IllegalArgumentException("HANDOFF_EXECUTION_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(committing?TaskRequest.Kind.HANDOFF_COMMIT_OWNER:TaskRequest.Kind.HANDOFF_STAGE,parts[3]);
                request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                request.reference=input.path("expectedPreparation").textValue();request.revision=input.path("expectedRevision").textValue();
                request.identityHash=input.path("expectedEvidenceSha256").textValue();
                json(exchange,200,control.invoke(request,principal));return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")
                    &&parts[4].equals("handoff")&&parts[5].equals("preparation")&&method.equals("POST")
                    &&(parts[6].equals("freeze-original")||parts[6].equals("cancel-freeze")||parts[6].equals("commit-offline-owner"))){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                boolean offline=parts[6].equals("commit-offline-owner");
                boolean cancelling=parts[6].equals("cancel-freeze");
                JsonNode input=body(exchange);
                if(input.size()!=(offline?5:4)||!input.path("expectedPreparation").isTextual()
                        ||!input.path("expectedRevision").isTextual()||!input.path("expectedEvidenceSha256").isTextual()
                        ||!input.path("expectedInventorySha256").isTextual()
                        ||offline&&!input.path("confirmOriginalUnavailable").isBoolean())
                    throw new IllegalArgumentException(offline?"HANDOFF_OFFLINE_COMMIT_REQUEST_INVALID":"HANDOFF_ORIGINAL_FREEZE_REQUEST_INVALID");
                TaskRequest.Kind kind=offline?TaskRequest.Kind.HANDOFF_OFFLINE_OWNER_COMMIT:cancelling?
                        TaskRequest.Kind.HANDOFF_CANCEL_FREEZE:TaskRequest.Kind.HANDOFF_FREEZE_ORIGINAL;
                TaskRequest request=TaskRequest.of(kind,parts[3]);
                request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                request.reference=input.path("expectedPreparation").textValue();
                request.revision=input.path("expectedRevision").textValue();
                request.identityHash=input.path("expectedEvidenceSha256").textValue();
                request.handoffInventorySha256=input.path("expectedInventorySha256").textValue();
                if(offline)request.confirmOriginalUnavailable=input.path("confirmOriginalUnavailable").booleanValue();
                json(exchange,200,control.invoke(request,principal));return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")
                    &&parts[4].equals("handoff")&&parts[5].equals("preparation")&&method.equals("POST")
                    &&(parts[6].equals("fence-targets")||parts[6].equals("start-worker"))){
                boolean starting=parts[6].equals("start-worker");
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                JsonNode input=body(exchange);
                if(input.size()!=2||!input.path("expectedPreparation").isTextual()||!input.path("expectedRevision").isTextual())
                    throw new IllegalArgumentException(starting?"HANDOFF_WORKER_START_REQUEST_INVALID":"HANDOFF_TARGET_FENCE_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(starting?TaskRequest.Kind.HANDOFF_START_WORKER:TaskRequest.Kind.HANDOFF_TARGET_FENCE,parts[3]);
                request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                request.reference=input.path("expectedPreparation").textValue();
                request.revision=input.path("expectedRevision").textValue();
                json(exchange,202,control.invoke(request,principal));return;
            }
            if((parts.length==6||parts.length==7)&&parts[1].equals("api")&&parts[2].equals("tasks")
                    &&parts[4].equals("handoff")&&parts[5].equals("preparation")){
                boolean release=parts.length==7&&"release".equals(parts[6]);
                if(parts.length==6&&method.equals("GET")||method.equals("POST")&&(parts.length==6||release)){
                    if(!principal.administers())throw new SecurityException("FORBIDDEN");
                    TaskRequest request=TaskRequest.of(method.equals("GET")?TaskRequest.Kind.HANDOFF_PREPARATION:
                            release?TaskRequest.Kind.HANDOFF_RELEASE:TaskRequest.Kind.HANDOFF_PREPARE,parts[3]);
                    if(method.equals("POST")){
                        JsonNode input=body(exchange);
                        request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                        request.reference=input.path(release?"expectedPreparation":"expectedAssessment").textValue();
                        if(!release){
                            request.identityHash=input.path("expectedEvidenceSha256").textValue();
                            request.revision=input.path("expectedRevision").textValue();
                        }
                    }
                    try{json(exchange,200,control.invoke(request,principal));}
                    catch(NoSuchElementException missing){
                        if(!"HANDOFF_PREPARATION_NOT_FOUND".equals(missing.getMessage()))throw missing;
                        error(exchange,404,"HANDOFF_PREPARATION_NOT_FOUND");
                    }
                    return;
                }
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("diagnostic-bundle")&&method.equals("GET")){
                invokeRatisOrLocal(exchange,TaskRequest.of(TaskRequest.Kind.DIAGNOSTIC_BUNDLE,parts[3]),principal,200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("diagnostics")&&method.equals("GET")){
                Map<String,String> query=pageQuery(exchange.getRequestURI().getRawQuery(),512,"DIAGNOSTICS_PAGE_INVALID",
                        Arrays.asList("after","limit","subscriptionId","category","since"));
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.DIAGNOSTICS,parts[3]);
                request.cursor=query.getOrDefault("after","");
                request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                request.subscriptionId=query.get("subscriptionId");
                request.diagnosticCategory=query.get("category");
                request.diagnosticSince=query.get("since");
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")
                    &&parts[4].equals("diagnostics")&&method.equals("POST")){
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                var request=TaskRequest.of(TaskRequest.Kind.DIAGNOSTICS_CLEANUP,parts[3]);
                request.diagnosticSince=diagnosticCleanupCutoff(exchange);
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            var ddlRoute = parts.length == 6 && parts[1].equals("api") && parts[2].equals("tasks")
                    && method.equals("POST") ? SourceDdlRoutes.find(parts[4], parts[5]) : null;
            if (ddlRoute != null) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                boolean apply = !parts[5].equals("review");
                JsonNode input=body(exchange),generation=input.path("failureGeneration");
                if(input.size()!=(apply?3:2)||!input.path("expectedRevision").isTextual()
                        ||!generation.isIntegralNumber()||!generation.canConvertToLong()
                        ||apply&&!input.path("approvedSha256").isTextual())
                    throw new IllegalArgumentException(ddlRoute.invalidRequest());
                TaskRequest request=apply?TaskRequest.of(TaskRequest.Kind.ACTION,parts[3]):TaskRequest.sourceDdlReview(ddlRoute,parts[3]);
                request.revision=input.path("expectedRevision").textValue();
                request.errorCount=generation.longValue();
                if(apply){
                    request.action=ddlRoute.action();
                    request.reference=input.path("approvedSha256").textValue();
                    request.requestId=singleHeader(exchange,"X-Request-ID");
                }
                invokeRatisOrLocal(exchange,request,principal,apply?202:200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("capture-recovery")&&method.equals("GET")){
                invokeRatisOrLocal(exchange,TaskRequest.of(TaskRequest.Kind.CAPTURE_RECOVERY,parts[3]),principal,200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("capture-exclusions")&&method.equals("GET")){
                Map<String,String> query=nodeQuery(exchange.getRequestURI().getRawQuery());
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.CAPTURE_EXCLUSIONS,parts[3]);
                request.cursor=query.getOrDefault("after","");
                request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if (parts.length == 5 && parts[1].equals("api") && parts[2].equals("tasks")
                    && parts[4].equals("structure") && method.equals("POST")) {
                var input = body(exchange);
                TaskRequest request = TaskRequest.of(TaskRequest.Kind.STRUCTURE, parts[3]);
                request.revision = input.path("expectedRevision").textValue();
                request.structure = Model.JSON.treeToValue(input.path("selection"), io.github.rivomesh.DatabaseStructure.Selection.class);
                invokeRatisOrLocal(exchange, request, principal, 200);
                return;
            }
            if(parts.length>=5&&parts[1].equals("api")&&parts[2].equals("tasks")&&Arrays.asList("recovery-plans","gaps","gap-verifications").contains(parts[4])){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                if(parts.length==6&&parts[4].equals("gap-verifications")&&method.equals("GET")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.GAP_VERIFICATION,parts[3]);request.reference=parts[5];invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==6&&parts[4].equals("recovery-plans")&&method.equals("GET")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.SKIP_PLAN,parts[3]);request.reference=parts[5];invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==7&&parts[4].equals("recovery-plans")&&parts[6].equals("inspect")&&method.equals("POST")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.SKIP_PLAN,parts[3]);request.reference=parts[5];request.action="NATIVE";invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==5&&!parts[4].equals("gap-verifications")&&method.equals("POST")){JsonNode input=body(exchange);if(input.has("limit")&&(!input.get("limit").isIntegralNumber()||!input.get("limit").canConvertToInt()))throw new IllegalArgumentException("SKIP_PAGE_INVALID");TaskRequest request=TaskRequest.of(parts[4].equals("gaps")?TaskRequest.Kind.GAPS:TaskRequest.Kind.SKIP_PLANS,parts[3]);request.target=input.path("subscriptionId").asText(null);request.cursor=input.path("after").asText(parts[4].equals("gaps")?"0":"");request.limit=input.path("limit").asInt(20);invokeRatisOrLocal(exchange,request,principal,200);return;}
            }
            if(parts.length>=6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("failure-evidence")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                if(parts.length==6&&method.equals("GET")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.FAILURE_EVIDENCE_SUMMARY,parts[3]);request.reference=parts[5];invokeRatisOrLocal(exchange,request,principal,200);return;}
                if(parts.length==7&&parts[6].equals("events")&&method.equals("POST")){
                    JsonNode input=body(exchange);if(input.has("limit")&&(!input.get("limit").isIntegralNumber()||!input.get("limit").canConvertToInt()))throw new IllegalArgumentException("FAILURE_EVIDENCE_PAGE_INVALID");
                    TaskRequest request=TaskRequest.of(TaskRequest.Kind.FAILURE_EVIDENCE_EVENTS,parts[3]);request.reference=parts[5];request.action=input.path("view").asText("RAW");request.cursor=input.path("from").asText("0");request.limit=input.path("limit").asInt(20);invokeRatisOrLocal(exchange,request,principal,200);return;
                }
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")&&method.equals("GET")){
                Map<String,String> query=nodeQuery(exchange.getRequestURI().getRawQuery());
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.VALIDATION_REPORTS,parts[3]);
                request.cursor=query.getOrDefault("after","");
                request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")&&method.equals("GET")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.VALIDATION_REPORT,parts[3]);request.reportId=parts[5];invokeRatisOrLocal(exchange,request,principal,200);return;}
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")&&parts[6].equals("storage")&&method.equals("GET")){
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.VALIDATION_STORAGE,parts[3]);request.reportId=parts[5];
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")
                    &&parts[6].equals("retention")&&method.equals("POST")){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                JsonNode input=body(exchange),days=input.path("minimumDays"),expected=input.path("expectedReviewId");
                if(!days.isIntegralNumber()||!days.canConvertToInt()||input.hasNonNull("expectedReviewId")&&!expected.isTextual())
                    throw new IllegalArgumentException("VALIDATION_RETENTION_REVIEW_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.ACTION,parts[3]);
                request.action=io.github.rivomesh.validation.ValidationRetention.ACTION;
                request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                request.revision=input.path("expectedRevision").textValue();
                request.validationRetention=new io.github.rivomesh.validation.ValidationRetention.Request(parts[5],
                        expected.textValue(),days.intValue(),input.path("approved").isBoolean()&&input.path("approved").booleanValue());
                invokeRatisOrLocal(exchange,request,principal,202);return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")
                    &&parts[6].equals("archive")&&method.equals("POST")){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                JsonNode input=body(exchange);
                String action=switch(input.path("operation").asText("")){
                    case "COPY"->io.github.rivomesh.validation.ValidationArchive.COPY;
                    case "RESTORE"->io.github.rivomesh.validation.ValidationArchive.RESTORE;
                    case "RECLAIM"->io.github.rivomesh.validation.ValidationArchive.RECLAIM;
                    default->throw new IllegalArgumentException("VALIDATION_ARCHIVE_REQUEST_INVALID");
                };
                if(input.hasNonNull("expectedReviewId")&&!input.path("expectedReviewId").isTextual()
                        ||input.hasNonNull("expectedArchiveId")&&!input.path("expectedArchiveId").isTextual()
                        ||input.hasNonNull("expectedArchiveSha256")&&!input.path("expectedArchiveSha256").isTextual())
                    throw new IllegalArgumentException("VALIDATION_ARCHIVE_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.ACTION,parts[3]);
                request.action=action;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");
                request.revision=input.path("expectedRevision").textValue();
                request.validationArchive=new io.github.rivomesh.validation.ValidationArchive.Request(parts[5],
                        input.path("expectedReviewId").textValue(),input.path("expectedArchiveId").textValue(),
                        input.path("approved").isBoolean()&&input.path("approved").booleanValue(),
                        input.path("expectedArchiveSha256").textValue());
                invokeRatisOrLocal(exchange,request,principal,202);return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")&&Arrays.asList("differences","values").contains(parts[6])&&method.equals("POST")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}JsonNode input=body(exchange);boolean values=parts[6].equals("values");String identity=values?input.path("identityHash").asText(null):null;if(values&&(identity==null||!identity.matches("[0-9a-f]{64}")))throw new IllegalArgumentException("VALIDATION_IDENTITY_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.VALIDATION_DIFFERENCES,parts[3]);request.reportId=parts[5];request.target=input.path("target").asText(null);request.tableId=input.path("tableId").asText(null);request.after=input.path("after").asText("");request.limit=input.path("limit").asInt(50);request.identityHash=identity;invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==8&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("validations")&&parts[6].equals("repairs")&&method.equals("GET")){TaskRequest request=TaskRequest.of(TaskRequest.Kind.REPAIR_PLAN,parts[3]);request.reportId=parts[5];request.planId=parts[7];invokeRatisOrLocal(exchange,request,principal,200);return;}
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("corrections")
                    &&Arrays.asList("schema","preview").contains(parts[5])&&method.equals("POST")){
                JsonNode input=body(exchange);
                TaskRequest request=TaskRequest.of(parts[5].equals("schema")?TaskRequest.Kind.CORRECTION_SCHEMA:TaskRequest.Kind.CORRECTION_PREVIEW,parts[3]);
                correctionInput(request,input);
                invokeRatisOrLocal(exchange,request,principal,200);return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("actions")&&method.equals("POST")) {
                JsonNode body=body(exchange);
                String action=body.path("action").asText(""),revision=body.path("expectedRevision").asText("");
                if(!principal.administers()&&!Arrays.asList("CHECK","START","STOP","PAUSE","RESUME","RESUME_TARGET").contains(action)){error(exchange,403,"FORBIDDEN");return;}
                for (var profile : LegacyMessageTaskRoutes.INSTALLED) profile.validateAction(action, body);
                long generation=body.has("errorCount")&&body.get("errorCount").isIntegralNumber()?body.get("errorCount").asLong():-1;
                ValidationRequest validation=body.hasNonNull("validation")?Model.JSON.treeToValue(body.get("validation"),ValidationRequest.class):null;
                if(body.hasNonNull("skip")&&(!body.get("skip").isObject()||!body.get("skip").path("acceptDataLoss").isBoolean()))throw new IllegalArgumentException("SKIP_DATA_LOSS_APPROVAL_REQUIRED");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.ACTION,parts[3]);request.action=action;if(request.recoveryCancel())request.reference=body.path("parentRequestId").textValue();if(request.captureRetention())request.reference=body.path("boundaryHash").textValue();request.revision=revision;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");request.errorCount=generation;request.subscriptionId=body.hasNonNull("subscriptionId")?body.get("subscriptionId").asText():null;request.validation=validation;request.repair=body.hasNonNull("repair")?Model.JSON.treeToValue(body.get("repair"),RepairRequest.class):null;request.commit=body.hasNonNull("commit")?Model.JSON.treeToValue(body.get("commit"),CommitRequest.class):null;request.skip=body.hasNonNull("skip")?Model.JSON.treeToValue(body.get("skip"),SkipRequest.class):null;request.gap=body.hasNonNull("gap")?Model.JSON.treeToValue(body.get("gap"),GapVerificationRequest.class):null;request.compensation=body.hasNonNull("compensation")?Model.JSON.treeToValue(body.get("compensation"),CompensationRequest.class):null;if(body.has("correction")||request.correctionAction())correctionInput(request,body);
                if(body.hasNonNull("captureExclusion"))request.captureExclusion=Model.JSON.treeToValue(body.get("captureExclusion"),CaptureExclusionRequest.class);
                if (TaskRequest.DELETE_ARCHIVED_TASK.equals(action)) request.reference = body.path("confirmedTaskId").textValue();
                var topologyAction = SourceCaptureRecovery.topologyAction(action);
                if (topologyAction != null) {
                    var confirmed = body.path(topologyAction.confirmField());
                    if (!confirmed.isBoolean() || !confirmed.booleanValue() || !body.path("errorCount").canConvertToLong())
                        throw new IllegalArgumentException(topologyAction.confirmationCode());
                    request.reference = body.path("confirmedTaskId").textValue();
                }
                if (body.has("expectedOwnerNodeId")) {
                    if (!body.path("expectedOwnerNodeId").isTextual()) {
                        throw new IllegalArgumentException("TASK_OWNER_INVALID");
                    }
                    request.ownerNodeId = body.path("expectedOwnerNodeId").textValue();
                }
                invokeRatisOrLocal(exchange, request, principal, 202);
                return;
            }
            error(exchange,404,"NOT_FOUND");
        }catch(OidcBrowserLogin.Denied e){error(exchange,401,"OIDC_LOGIN_DENIED");}
        catch(OidcBrowserLogin.Unavailable e){error(exchange,502,"OIDC_PROVIDER_UNAVAILABLE");}
        catch(ControlStore.Unavailable|ControlStore.Fenced|ControlStore.Expired e){error(exchange,503,"CONTROL_STORE_UNAVAILABLE");}
        catch(AuditStore.Unavailable e){exchange.getResponseHeaders().remove("Set-Cookie");rawJson(exchange,503,Collections.singletonMap("code","AUDIT_UNAVAILABLE"));}
        catch(TaskService.Conflict e){
            if ("WORKSPACE_METRICS_UNAVAILABLE".equals(e.getMessage()) || "WORKSPACE_METRICS_NODE_UNAVAILABLE".equals(e.getMessage())) {
                error(exchange,503,e.getMessage());
            } else if ("MAPPING_PREVIEW_TIMEOUT".equals(e.getMessage())
                    || "CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT".equals(e.getMessage())) {
                error(exchange,504,e.getMessage());
            } else if ("MAPPING_PREVIEW_BUSY".equals(e.getMessage())) {
                error(exchange,429,e.getMessage());
            } else if ("DIAGNOSTICS_RATE_LIMITED".equals(e.getMessage()) || "ACCOUNT_PASSWORD_RATE_LIMITED".equals(e.getMessage())) {
                exchange.getResponseHeaders().set("Retry-After","ACCOUNT_PASSWORD_RATE_LIMITED".equals(e.getMessage())?"60":"1");
                error(exchange,429,e.getMessage());
            }else error(exchange,409,e.getMessage());
        }
        catch(ConnectionQuery.Failure failure){
            int status = switch (failure.code()) {
                case INVALID -> 400;
                case FORBIDDEN -> 403;
                case PROFILE_UNAVAILABLE, PROFILE_REJECTED, ALREADY_RUNNING, CANCELLED, NOT_RUNNING -> 409;
                case BUSY -> 429;
                case AUDIT_UNAVAILABLE -> 503;
                case TIMEOUT -> 504;
                default -> 500;
            };
            error(exchange,status,failure.getMessage());
        }
        catch(NoSuchElementException e){
            String path = exchange.getRequestURI().getPath();
            error(exchange,404,"WORKSPACE_METRICS_NO_LOCAL_SERIES".equals(e.getMessage()) ? e.getMessage()
                    : path.startsWith("/api/connections/") || "CONNECTION_NOT_FOUND".equals(e.getMessage()) ? "CONNECTION_NOT_FOUND"
                    : path.startsWith("/api/accounts") || path.startsWith("/api/connection-access/") ? "ACCOUNT_NOT_FOUND" : "TASK_NOT_FOUND");
        }
        catch(SecurityException e){error(exchange,403,"FORBIDDEN");}
        catch(IllegalArgumentException e){
            String message=e.getMessage();
            boolean known=message!=null&&("TASK_PLACEMENT_INVALID".equals(message)||"TASK_DELETE_CONFIRMATION_REQUIRED".equals(message)||"OIDC_CONFIG_INVALID".equals(message)||"SESSION_LIMITS_INVALID".equals(message)||"TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED".equals(message)||message.matches("(CONFIG_BACKUP|CONNECTION|CORRECTION|CROSS_DATABASE_ROUTE|HANDOFF|MATERIALIZED_RECOVERY|RATIS_RECOVERY|RATIS_SETTINGS|STRUCTURE|WORKSPACE_WRITE|WORKSPACE_METRIC|WORKSPACE_METRICS)_[A-Z_]+")
                    ||(exchange.getRequestURI().getPath().startsWith("/api/accounts")
                    || exchange.getRequestURI().getPath().equals("/api/setup"))&&message.matches("(ACCOUNT|RATIS_SETUP)_[A-Z_]+"));
            error(exchange,400,known||LegacyJdbcOperations.publicError(message)||SourceDdlRoutes.publicError(message)||LegacyMessageTaskRoutes.INSTALLED.stream().anyMatch(profile -> profile.publicCode(message))
                    ||io.github.rivomesh.cdc.BrokerMessageBindings.publicConfigurationCode(message)
                    ||io.github.rivomesh.cdc.MessageConnectors.configurationCode(message)
                    || MountedFileWorkspace.errorCode(message) || NativeSnapshotWorkspace.publicCode(message)
                    || "DATA_WORKSPACE_REQUEST_INVALID".equals(message) ? message : "REQUEST_INVALID");
        }
        catch(com.fasterxml.jackson.core.JsonProcessingException e){error(exchange,400,"CONFIG_INVALID");}
        catch(Exception e){error(exchange,500,TaskService.safeCode(e));}
        finally{auditScope.remove();exchange.close();}
    }
    private void accessSetup(HttpExchange exchange, String path, String method) throws Exception {
        boolean setup = path.equals("/api/setup");
        boolean managed = tasks.ratisManagedAccess();
        if (setup && method.equals("GET")) {
            if (managed && !nodes.ready()) throw new ControlStore.Unavailable();
            json(exchange,200,Map.of("managed",managed,"required",managed && tasks.ratisSetupRequired()));
            return;
        }
        if (!managed || !method.equals("POST")) {
            error(exchange,404,"NOT_FOUND");
            return;
        }
        String action = setup ? "POST_RATIS_CLAIM" : "POST_PASSWORD_SESSION";
        auditScope.set(new AuditScope(tasks.auditBegin(action,null,null,exchange.getRemoteAddress().getAddress().getHostAddress(),
                singleHeader(exchange,"X-Request-ID"))));
        if (!sessionOrigin(exchange,singleHeader(exchange,"Origin"))) {
            error(exchange,403,"ORIGIN_REJECTED");
            return;
        }
        if (!nodes.ready()) throw new ControlStore.Unavailable();
        JsonNode input = body(exchange);
        if (input.size() != (setup ? 3 : 2) || !input.path("id").isTextual() || !input.path("password").isTextual()
                || setup && !input.path("code").isTextual()) {
            throw new IllegalArgumentException("RATIS_SETUP_REQUEST_INVALID");
        }
        String id = input.get("id").textValue(), password = input.get("password").textValue();
        if (setup) {
            tasks.claimRatisAccess(input.get("code").textValue(),id,password);
            json(exchange,201,Map.of("status","CLAIMED"));
            return;
        }
        var actor = tasks.authenticatePassword(id,password);
        if (actor == null) {
            error(exchange,401,"UNAUTHORIZED");
            return;
        }
        String cookie = sessions.cookieId(exchange.getRequestHeaders().get("Cookie"));
        var existing = sessions.find(cookie);
        if (existing != null && !actor.id.equals(existing.principal.id)) {
            error(exchange,409,"AUTHENTICATION_CONFLICT");
            return;
        }
        var issued = sessions.create(actor);
        sessions.revoke(cookie);
        exchange.getResponseHeaders().set("Set-Cookie",sessions.credentialCookie(issued));
        json(exchange,200,consoleIdentity(issued.session.view()));
    }

    private void invokeRatisOrLocal(HttpExchange exchange, TaskRequest request, AccessControl.Principal actor,
                                            int localStatus) throws Exception {
        boolean changesTask = request.mutation();
        Map<String, Object> routed = changesTask ? nodes.routeCommand(request, actor) : nodes.routeOwnerQuery(request, actor);
        json(exchange, routed != null && changesTask ? 202 : localStatus,
                routed == null ? control.invoke(request, actor) : routed);
    }

    private Map<String, Object> consoleIdentity(Map<String, Object> identity) {
        identity.put("nodeId", tasks.nodeId());
        identity.put("nodeRole", tasks.nodeRole());
        identity.put("taskControlScope", control.localOnly() ? "LOCAL" : "GLOBAL");
        if (nodes.ratisTaskRouting()) identity.put("ratisTaskCommands", true);
        if (nodes.dynamicVoters()) identity.put("ratisDynamicVoters", true);
        for (var profile : LegacyMessageTaskRoutes.INSTALLED) profile.sessionCapabilities(nodes, identity);
        identity.put("recoveryReview", tasks.failureReviewEnabled());
        identity.put("recoveryCommit", tasks.commitRecoveryEnabled());
        identity.put("recoverySkip", tasks.skipRecoveryEnabled());
        if (connectionQuery != null) identity.put("connectionQueryAvailable", true);
        if (connections != null && !agentOnly) identity.put("sqlWorkspaceAvailable", true);
        if (workspaceWrites != null) identity.put("workspaceWritesAvailable", true);
        if (connections != null) identity.put("connectionStatusAvailable", true);
        return identity;
    }

    private OidcContext oidcContext() {
        if (oidc != null) return new OidcContext(oidc,null);
        var provider = tasks.ratisProvider();
        if (provider == null || !provider.enabled()) return null;
        return new OidcContext(new OidcBrowserLogin(provider.settings(), sessionConfig, nodes.oidcState(),
                ratisOidcCipher, provider.revision(), oidcTransport, java.time.Clock.systemUTC()), provider.revision());
    }

    private void requireCurrentOidc(OidcContext context) {
        if (context.revision() == null) return;
        var provider = tasks.ratisProvider();
        if (provider == null || !provider.enabled() || !context.revision().equals(provider.revision())) {
            throw new OidcBrowserLogin.Denied();
        }
    }

    private void oidcLogin(HttpExchange exchange,String path,String method)throws Exception {
        OidcContext context = oidcContext();
        if(context==null){error(exchange,404,"NOT_FOUND");return;}
        if(!method.equals("GET")){error(exchange,405,"METHOD_NOT_ALLOWED");return;}
        boolean start=OidcBrowserLogin.START.equals(path);
        String peer=exchange.getRemoteAddress().getAddress().getHostAddress();
        AuditStore.Event event=tasks.auditBegin(start?"GET_OIDC_START":"GET_OIDC_CALLBACK",null,null,peer,null);
        auditScope.set(new AuditScope(event));
        List<String> cookies=exchange.getRequestHeaders().get("Cookie");
        String query=exchange.getRequestURI().getRawQuery();
        Headers response=exchange.getResponseHeaders();
        if(start){
            if(query!=null)throw new OidcBrowserLogin.Denied();
            OidcBrowserLogin.Start login=context.client().begin(sessions.cookieId(cookies));
            requireCurrentOidc(context);
            finishAudit(302,null);
            response.set("Set-Cookie",OidcBrowserLogin.setBinding(login.binding()));
            response.set("Location",login.location());
            exchange.sendResponseHeaders(302,-1);
            return;
        }
        OidcBrowserLogin.Login login=context.client().finish(query,BrowserSessions.readCookie(cookies,OidcBrowserLogin.COOKIE));
        AccessControl.Principal principal=tasks.oidcPrincipal(login.identity());
        if(principal==null)throw new OidcBrowserLogin.Denied();
        requireCurrentOidc(context);
        BrowserSessions.Issued issued=sessions.create(principal,login.expiresAt(),login.oidcSession());
        sessions.revoke(login.previousSession());
        event.actorId=principal.id;
        event.actorRole=principal.role.name();
        finishAudit(303,null);
        response.add("Set-Cookie",OidcBrowserLogin.setBinding(null));
        response.add("Set-Cookie",sessions.credentialCookie(issued));
        response.set("Location","/");
        exchange.sendResponseHeaders(303,-1);
    }
    private void oidcLogout(HttpExchange exchange,String method)throws Exception{
        OidcContext context = oidcContext();
        if(context==null||!context.client().backChannelLogout()){error(exchange,404,"NOT_FOUND");return;}
        if(!"POST".equals(method)){error(exchange,405,"METHOD_NOT_ALLOWED");return;}
        String type=singleHeader(exchange,"Content-Type");
        if(type==null||!"application/x-www-form-urlencoded".equalsIgnoreCase(type.split(";",2)[0].strip())
                ||exchange.getRequestURI().getRawQuery()!=null){error(exchange,400,"OIDC_LOGOUT_DENIED");return;}
        try{
            String form=new String(read(exchange.getRequestBody(),48*1024),StandardCharsets.UTF_8);
            OidcBrowserLogin.Logout logout=context.client().logout(form);
            requireCurrentOidc(context);
            String peer=exchange.getRemoteAddress().getAddress().getHostAddress();
            auditScope.set(new AuditScope(tasks.auditBegin("POST_OIDC_BACKCHANNEL_LOGOUT",null,null,peer,null)));
            if (context.revision() == null) tasks.sharedAccess().revokeOidcSession(logout);
            else nodes.oidcState().revoke(logout);
            json(exchange,200,Map.of("status","SIGNED_OUT"));
        }catch(OidcBrowserLogin.Denied rejected){error(exchange,400,"OIDC_LOGOUT_DENIED");}
    }
    private static void correctionInput(TaskRequest request,JsonNode input)throws Exception{
        JsonNode error=input.path("errorCount");
        if(!error.isIntegralNumber()||!error.canConvertToLong())throw new IllegalArgumentException("CORRECTION_ERROR_GENERATION_INVALID");
        request.errorCount=error.longValue();
        request.subscriptionId=input.path("subscriptionId").textValue();
        request.revision=input.path("expectedRevision").textValue();
        request.correction=Model.JSON.treeToValue(input.get("correction"),CorrectionRequest.class);
    }

    private Map<String,Object> invoke(TaskRequest.Kind kind,String task,AccessControl.Principal actor)throws Exception{return control.invoke(TaskRequest.of(kind,task),actor);}
    private void handleConnectionQuery(HttpExchange exchange, String relative, String method,
                                       AccessControl.Principal principal) throws Exception {
        requireQueryNode(principal);
        int slash = relative.indexOf('/');
        String id = relative.substring(0, slash);
        String action = relative.substring(slash + 1);
        if (action.equals("query/history")) {
            if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 160, "CONNECTION_QUERY_INVALID",
                    List.of("revision", "profileRevision"));
            if (selection.size() != 2) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            String revision = selection.get("revision"), expected = selection.get("profileRevision");
            var profile = queryCatalogProfile(current, id, revision);
            if (!expected.equals(profile.profileRevision()))
                throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_CHANGED");
            var entries = tasks.workspaceHistory(tasks.restrictedQueryHistoryScope(current, profile));
            recheckQueryAccess(current, id, revision, expected);
            json(exchange, 200, Map.of("entries",entries));
            return;
        }
        if (action.equals("query-catalog")) {
            if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 320, "CONNECTION_QUERY_INVALID",
                    List.of("revision", "schema", "table"));
            String revision = selection.get("revision");
            if (revision == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            var profile = queryCatalogProfile(principal, id, revision);
            var catalog = connectionQuery.catalog(principal, id, revision, profile.profileRevision(),
                    selection.get("schema"), selection.get("table"));
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            if (!profile.profileRevision().equals(queryCatalogProfile(current, id, revision).profileRevision()))
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
            json(exchange, 200, catalog);
            return;
        }
        if (action.equals("query-profile")) {
            if (method.equals("GET")) {
                var query = pageQuery(exchange.getRequestURI().getRawQuery(), 80, "CONNECTION_QUERY_INVALID",
                        List.of("revision"));
                String revision = query.get("revision");
                if (revision == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
                if (principal.administers()) json(exchange, 200, connectionQuery.view(id, revision));
                else json(exchange, 200, Map.of("profile", connectionQuery.readerView(id, revision, principal.id,
                        tasks.queryReaderKey(principal))));
                return;
            }
            if (!principal.administers()) throw new SecurityException("FORBIDDEN");
            if (method.equals("PUT")) {
                json(exchange, 200, Map.of("profile", connectionQuery.provision(id, body(exchange), workspaceWrites)));
                return;
            }
            if (method.equals("DELETE")) {
                connectionQuery.revoke(id, body(exchange));
                json(exchange, 200, Collections.singletonMap("profile", null));
                return;
            }
        } else if (action.equals("query-profile/readers") && method.equals("PUT")) {
            if (!principal.administers()) throw new SecurityException("FORBIDDEN");
            JsonNode input = body(exchange);
            var readers = tasks.queryReaderKeys(principal, ConnectionQueryApi.readerIds(input));
            json(exchange, 200, Map.of("profile", connectionQuery.grant(id, input, readers)));
            return;
        } else if (!action.startsWith("query-profile") && method.equals("POST")) {
            JsonNode input = body(exchange);
            String revision = ConnectionQueryApi.connectionRevision(input);
            if (action.equals("query/cancel")) {
                String profileRevision = principal.administers() ? null
                        : connectionQuery.readerView(id, revision, principal.id, tasks.queryReaderKey(principal)).profileRevision();
                json(exchange, 200, Map.of("cancelled", connectionQuery.cancel(principal, id, input, profileRevision)));
            } else {
                var profile = queryCatalogProfile(principal, id, revision);
                String profileRevision = profile.profileRevision();
                json(exchange, 200, connectionQuery.execute(principal, id, input, profileRevision,
                        () -> recheckQueryAccess(principal, id, revision, profileRevision),
                        tasks.restrictedQueryHistoryScope(principal, profile)));
            }
            return;
        }
        error(exchange, 405, "METHOD_NOT_ALLOWED");
    }

    private ConnectionQueryProfiles.View queryCatalogProfile(AccessControl.Principal actor, String id, String revision)
            throws IOException {
        var profile = actor.administers() ? connectionQuery.adminView(id, revision)
                : connectionQuery.readerView(id, revision, actor.id, tasks.queryReaderKey(actor));
        if (profile == null || profile.state() != ConnectionQueryProfiles.State.ACTIVE)
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        return profile;
    }

    private void requireQueryNode(AccessControl.Principal principal) {
        if (!principal.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (connectionQuery == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
    }

    private void recheckQueryAccess(AccessControl.Principal principal, String id, String revision, String profileRevision) {
        try {
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            var profile = queryCatalogProfile(current, id, revision);
            if (!profileRevision.equals(profile.profileRevision())) throw new SecurityException("FORBIDDEN");
        } catch (IOException | SecurityException | TaskService.Conflict | ConnectionQuery.Failure denied) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
        }
    }

    private String taskYaml(JsonNode input, AccessControl.Principal principal) throws Exception {
        if (input.has("bindings")) {
            if (!principal.administers()) throw new SecurityException("FORBIDDEN");
            if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
            if (input.has("yaml")) throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
            JsonNode resolved;
            try {
                resolved = ConnectionTaskBindings.materialize(input.get("config"), input.get("bindings"), connections);
            } catch (IOException unavailable) {
                throw new ControlStore.Unavailable(unavailable);
            }
            return new ObjectMapper(new YAMLFactory()).writeValueAsString(resolved);
        }
        if (input.path("yaml").isTextual()) {
            String yaml = input.get("yaml").textValue();
            var document = new ObjectMapper(new YAMLFactory())
                    .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(yaml);
            return document != null && document.isObject() && document.has(ConnectionTaskBindings.METADATA)
                    ? referenceTaskYaml(input, principal) : yaml;
        }
        if (input.path("config").isObject()) return new ObjectMapper(new YAMLFactory()).writeValueAsString(input.get("config"));
        throw new IllegalArgumentException("CONFIG_REQUIRED");
    }

    private String referenceTaskYaml(JsonNode input, AccessControl.Principal principal) throws Exception {
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
        if (input.has("config") == input.has("yaml") || input.has("yaml") && input.has("bindings"))
            throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
        Set<String> fields = Set.of("config", "yaml", "bindings", "ownerNodeId", "placement");
        for (var names = input.fieldNames(); names.hasNext();)
            if (!fields.contains(names.next())) throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
        var document = configurationDocument(input);
        JsonNode resolved;
        try {
            resolved = ConnectionTaskBindings.materializeReferences(document, input.get("bindings"), connections);
        } catch (IOException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
        return new ObjectMapper(new YAMLFactory()).writeValueAsString(resolved);
    }

    private void runMappingPreview(HttpExchange exchange, AccessControl.Principal principal) throws Exception {
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        var input = body(exchange);
        String local = Objects.toString(tasks.workspaceMetricsNodeId(), "local");
        String executor = input.has("ownerNodeId") ? input.path("ownerNodeId").textValue() : local;
        boolean automatic = "AUTO".equals(input.path("placement").textValue());
        if (executor == null || !executor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                || input.has("placement") && (!automatic || input.has("ownerNodeId")))
            throw new IllegalArgumentException("TASK_PLACEMENT_INVALID");
        if (!principal.node(executor)) throw new SecurityException("FORBIDDEN");
        if (input.has("ownerNodeId") && nodes.connectionProbesRouted()) {
            // Validate references before staging the signed draft; resolve them again at the executor.
            if (!input.path("config").isObject() || !input.path("bindings").isObject())
                throw new IllegalArgumentException("CONNECTION_TASK_REFERENCES_REQUIRED");
            referenceTaskYaml(input, principal);
            json(exchange, 200, nodes.routeDraftPreflight(input, executor, principal));
            return;
        }
        if (!local.equals(executor) || !nodes.executesDraftLocally())
            throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var result = new LinkedHashMap<>(previewDraft(taskYaml(input, principal), principal, local));
        if (automatic) result.put("placementScope", "AUTO_SAMPLE");
        json(exchange, 200, result);
    }

    private Map<String, Object> previewRoutedDraft(JsonNode input, AccessControl.Principal actor, String executor)
            throws Exception {
        if (!nodes.executesDraftLocally() || !executor.equals(tasks.workspaceMetricsNodeId())
                || !executor.equals(input.path("ownerNodeId").textValue()))
            throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        if (!input.path("config").isObject() || !input.path("bindings").isObject())
            throw new IllegalArgumentException("CONNECTION_TASK_REFERENCES_REQUIRED");
        return previewDraft(referenceTaskYaml(input, actor), actor, executor);
    }

    private Map<String, Object> previewDraft(String yaml, AccessControl.Principal actor, String executor) throws Exception {
        var preview = tasks.previewNewTaskProjection(yaml, actor);
        return Map.of("projectionPreview", preview, "nodeId", executor, "observedAt", java.time.Instant.now().toString());
    }

    private void workspaceWrite(HttpExchange exchange, String path, String method, AccessControl.Principal principal)
            throws Exception {
        var actor = tasks.currentPrincipal(principal);
        if (!actor.administers() || !actor.node(Objects.toString(tasks.workspaceMetricsNodeId(), "local")))
            throw new SecurityException("FORBIDDEN");
        if (workspaceWrites == null) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
        String invalid = "WORKSPACE_WRITE_REQUEST_INVALID";
        String[] parts = path.split("/", -1);
        String id = parts[4], operation = parts[5], rawQuery = exchange.getRequestURI().getRawQuery();
        boolean ddl = operation.startsWith("write-ddl-");
        if (operation.endsWith("profile")) {
            if (method.equals("GET")) {
                var query = pageQuery(rawQuery, 128, invalid, List.of("revision"));
                json(exchange, 200, ddl ? workspaceWrites.ddlProfile(id, query.get("revision"), actor)
                        : workspaceWrites.profile(id, query.get("revision"), actor));
            } else if (method.equals("PUT")) {
                pageQuery(rawQuery, 0, invalid, List.of());
                var input = body(exchange);
                json(exchange, 200, ddl ? workspaceWrites.provisionDdl(id, input, actor)
                        : workspaceWrites.provision(id, input, actor));
            } else if (method.equals("DELETE")) {
                pageQuery(rawQuery, 0, invalid, List.of());
                var input = body(exchange);
                if (ddl) workspaceWrites.revokeDdl(id, input, actor);
                else workspaceWrites.revoke(id, input, actor);
                json(exchange, 200, Map.of("state", "REVOKED"));
            } else error(exchange, 405, "METHOD_NOT_ALLOWED");
        } else if (ddl) {
            if (!method.equals("POST")) {
                error(exchange, 405, "METHOD_NOT_ALLOWED");
                return;
            }
            pageQuery(rawQuery, 0, invalid, List.of());
            json(exchange, 201, workspaceWrites.proposeDdl(id, body(exchange), actor));
        } else if (parts.length == 6 && method.equals("GET")) {
            var query = pageQuery(rawQuery, 128, invalid, List.of("after", "limit"));
            json(exchange, 200, workspaceWrites.page(id, query.getOrDefault("after", ""),
                    Integer.parseInt(query.getOrDefault("limit", "20")), actor));
        } else if (parts.length == 6 && method.equals("POST")) {
            pageQuery(rawQuery, 0, invalid, List.of());
            json(exchange, 201, workspaceWrites.propose(id, body(exchange), actor));
        } else if (parts.length == 7 && method.equals("GET")) {
            pageQuery(rawQuery, 0, invalid, List.of());
            try {
                json(exchange, 200, workspaceWrites.intent(id, parts[6], actor));
            } catch (NoSuchElementException absent) {
                error(exchange, 404, "WORKSPACE_WRITE_INTENT_UNKNOWN");
            }
        } else if (parts.length == 7 && method.equals("POST")) {
            pageQuery(rawQuery, 0, invalid, List.of());
            json(exchange, 200, workspaceWrites.decide(id, parts[6], body(exchange), actor));
        } else error(exchange, 405, "METHOD_NOT_ALLOWED");
    }

    private Object connectionCatalog(HttpExchange exchange, String path, AccessControl.Principal principal) throws Exception {
        var actor = tasks.currentPrincipal(principal);
        if (!actor.administers() || !actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
        String[] parts = path.split("/", -1);
        if (parts.length == 4) {
            var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160,
                    "CONNECTION_PAGE_INVALID", List.of("after", "limit"));
            return connections.page(query.getOrDefault("after", ""), Integer.parseInt(query.getOrDefault("limit", "20")));
        }
        if (!parts[4].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))
            throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        if (parts.length == 5) {
            pageQuery(exchange.getRequestURI().getRawQuery(), 160, "CONNECTION_PAGE_INVALID", List.of());
            return connections.get(parts[4]);
        }
        if (parts.length != 6 || !Set.of("catalog", "relation", "sql-databases", "sql-catalog", "sql-relation").contains(parts[5]))
            throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        if (parts[5].equals("sql-databases")) {
            var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 160, "SQL_WORKSPACE_INVALID",
                    List.of("revision", "role"));
            if (!selection.keySet().equals(Set.of("revision", "role")))
                throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
            var role = ConnectionRegistry.role(selection.get("role"));
            var selected = connections.binding(parts[4], selection.get("revision")).forRole(role);
            NativeSqlWorkspace.DatabasePage databases;
            if (NativeSqlWorkspace.listsDatabases(selected.product())) {
                databases = sqlWorkspace.databases(selected);
            } else {
                var initial = connectionExplorer.catalog(selected, Objects.toString(tasks.workspaceMetricsNodeId(), "local"),
                        new ConnectionExplorer.BrowseSelection(null, null, null, null, 50), role);
                var visible = NativeSqlWorkspace.visibleCatalog(selected.product(), initial);
                var names = visible.items().stream().map(ConnectionExplorer.Item::name).toList();
                databases = new NativeSqlWorkspace.DatabasePage(names, initial.next() != null,
                        names.size() == 1 ? names.getFirst() : null);
            }
            connections.binding(parts[4], selection.get("revision"));
            if (!tasks.currentPrincipal(actor).administers()) throw new SecurityException("FORBIDDEN");
            return databases;
        }
        return exploreConnection(exchange, parts[4], false, actor, true,
                parts[5].endsWith("relation"), parts[5].startsWith("sql-"));
    }

    private Object exploreConnection(HttpExchange exchange, String id, boolean preview, AccessControl.Principal actor,
                                     boolean versioned, boolean relation) throws Exception {
        return exploreConnection(exchange, id, preview, actor, versioned, relation, false);
    }

    private Object exploreConnection(HttpExchange exchange, String id, boolean preview, AccessControl.Principal actor,
                                     boolean versioned, boolean relation, boolean workspace) throws Exception {
        var keys = relation ? List.of("revision", "role", "catalog", "schema", "table", "executorNodeId", "format")
                : List.of("revision", "role", "catalog", "schema", "table", "after", "limit", "executorNodeId", "businessOnly");
        var query = pageQuery(exchange.getRequestURI().getRawQuery(), 4096, "CONNECTION_EXPLORER_REQUEST_INVALID", keys);
        String revision = query.get("revision"), remote = query.get("executorNodeId");
        String businessFilter = query.get("businessOnly");
        boolean businessOnly = "true".equals(businessFilter);
        if (businessFilter != null && (!businessOnly || preview || relation))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        if (revision == null || versioned && !query.containsKey("role") || workspace && remote != null
                || preview && (query.containsKey("after") || remote != null)
                || remote != null && (!remote.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}") || !query.containsKey("role")))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
        ConnectionCatalog.Format format = null;
        if (relation) {
            try { format = ConnectionCatalog.Format.fromWireName(query.getOrDefault("format", "NATIVE")); }
            catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
            }
        }
        if (remote != null && !actor.node(remote)) throw new SecurityException("FORBIDDEN");
        var role = query.containsKey("role") ? ConnectionRegistry.role(query.get("role")) : null;
        var selected = connections.binding(id, revision);
        if (role != null) selected = selected.forRole(role);
        String executor = tasks.nodeId() == null ? "local" : tasks.nodeId();
        String catalog = query.get("catalog"), schema = query.get("schema"), table = query.get("table");
        if (workspace || businessOnly) {
            if (catalog != null && !NativeSqlWorkspace.visibleObject(selected.product(), ConnectionExplorer.Kind.CATALOG, catalog, null)
                    || schema != null && !NativeSqlWorkspace.visibleObject(selected.product(), ConnectionExplorer.Kind.SCHEMA, schema, null))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
            if (workspace) selected = NativeSqlWorkspace.database(selected, catalog);
        }
        int limit = relation ? 1 : Integer.parseInt(query.getOrDefault("limit", preview ? "10" : "20"));
        Object result;
        if (preview) {
            result = connectionExplorer.preview(selected, executor, catalog, schema, table, limit);
        } else {
            boolean businessSchemas = (workspace || businessOnly) && !relation && catalog != null && schema == null
                    && table == null && RelationalConnections.clusterCatalog(selected.product());
            var selection = new ConnectionExplorer.BrowseSelection(catalog, schema, table, query.get("after"), limit,
                    format, businessSchemas ? Boolean.TRUE : null);
            if (remote == null) {
                var page = connectionExplorer.catalog(selected, executor, selection, role);
                if (workspace && relation && page.relation() != null
                        && !NativeSqlWorkspace.visibleObject(selected.product(), ConnectionExplorer.Kind.TABLE,
                            page.relation().table(), page.relation().type()))
                    throw new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
                result = (workspace || businessOnly) && !relation ? NativeSqlWorkspace.visibleCatalog(selected.product(), page) : page;
            } else {
                var routed = nodes.routeConnectionBrowse(id, revision, role, remote, selection, actor);
                result = businessOnly
                        ? NativeSqlWorkspace.visibleCatalog(selected.product(), Model.JSON.convertValue(routed, ConnectionExplorer.Page.class))
                        : routed;
            }
        }
        connections.binding(id, revision);
        if (versioned) tasks.currentPrincipal(actor);
        return result;
    }

    private void executeWorkspaceSql(HttpExchange exchange, String id, AccessControl.Principal principal) throws Exception {
        var actor = tasks.currentPrincipal(principal);
        if (!actor.administers() || !actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (agentOnly || connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var input = body(exchange);
        var fields = new HashSet<String>();
        input.fieldNames().forEachRemaining(fields::add);
        if (!fields.containsAll(Set.of("revision", "role", "sql", "limit"))
                || !Set.of("revision", "role", "sql", "database", "limit", "executionId").containsAll(fields)
                || !input.path("revision").isTextual() || !input.path("role").isTextual() || !input.path("sql").isTextual()
                || input.has("database") && !input.path("database").isTextual()
                || !input.path("limit").isIntegralNumber() || !input.path("limit").canConvertToInt())
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        String executionId=input.has("executionId")?sqlExecutionId(input):null;
        var role = ConnectionRegistry.role(input.path("role").textValue());
        String revision = input.path("revision").textValue(), database = input.path("database").textValue();
        var selected = connections.binding(id, revision).forRole(role);
        auditConnectionVersion(id,input.path("revision").textValue());
        if (executionId!=null&&!NativeSqlWorkspace.supportsCancellation(selected.product()))
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var summary=WorkspaceSqlAudit.start(NativeDataWorkspace.supports(selected.product())?null:input.path("sql").textValue(),
                selected.revision(),tasks.workspaceMetricsNodeId(),role.name());
        var audited=auditScope.get();
        if (audited!=null) audited.begin.sql=summary;
        String historyScope=tasks.workspaceHistoryScope(actor,id,revision,role.name(),database);
        long began=System.nanoTime();
        var cancellation=new NativeSqlWorkspace.Cancellation();
        var key=executionId==null?null:new SqlExecutionKey(actor.id,id,executionId);
        if (key!=null&&activeSql.putIfAbsent(key,cancellation)!=null)
            throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        try {
            var result = sqlWorkspace.execute(selected, database, input.path("sql").textValue(),
                    input.path("limit").intValue(),cancellation);
            if (!tasks.currentPrincipal(actor).administers()) throw new SecurityException("FORBIDDEN");
            if (audited!=null) {
                audited.begin.operationHash=historyScope;
                audited.begin.sql=summary.finished(result);
            }
            json(exchange, 200, result);
        } catch (java.sql.SQLException failure) {
            boolean cancelled = cancellation.requested() && NativeSqlWorkspace.statementCancelled(selected.product(), failure);
            if (audited!=null) {
                audited.begin.operationHash=historyScope;
                audited.begin.sql=summary.finished(cancelled?"CANCELLED":"DATABASE_ERROR",
                        WorkspaceSqlAudit.elapsed(began),null,null,null,failure.getSQLState());
            }
            String code=cancelled?"SQL_WORKSPACE_CANCELLED":NativeSqlWorkspace.code(failure);
            var response = new LinkedHashMap<String, Object>();
            response.put("code", code);
            if ("SQL_WORKSPACE_DATABASE_ERROR".equals(code)) {
                String detail = Objects.toString(failure.getMessage(), "");
                if (selected.credential() != null && !selected.credential().isEmpty())
                    detail = detail.replace(selected.credential(), "••••");
                detail = detail.replaceAll("\\p{Cntrl}", " ").strip();
                response.put("detail", detail.substring(0, Math.min(detail.length(), 512)));
            }
            json(exchange, 422, response);
        } finally {
            if (key!=null) activeSql.remove(key,cancellation);
        }
    }

    private Object workspaceSqlHistory(HttpExchange exchange, String id, AccessControl.Principal principal) throws Exception {
        var actor = tasks.currentPrincipal(principal);
        if (!actor.administers() || !actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (agentOnly || connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 4096, "SQL_WORKSPACE_INVALID",
                List.of("revision", "role", "database"));
        String revision=selection.get("revision"), database=selection.get("database");
        if (revision==null || !selection.containsKey("role")) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var role = ConnectionRegistry.role(selection.get("role"));
        var selected = connections.binding(id, revision).forRole(role);
        NativeSqlWorkspace.database(selected,database);
        var entries = tasks.workspaceHistory(tasks.workspaceHistoryScope(actor,id,revision,role.name(),database));
        connections.binding(id,revision);
        tasks.currentPrincipal(actor);
        return Map.of("entries",entries);
    }

    private static String sqlExecutionId(JsonNode input) {
        String executionId=input.path("executionId").textValue();
        if (executionId==null||!executionId.matches("[A-Za-z0-9_-]{8,64}"))
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        return executionId;
    }

    private void cancelWorkspaceSql(HttpExchange exchange,String id,AccessControl.Principal supplied) throws Exception {
        var actor=tasks.currentPrincipal(supplied);
        if (!actor.administers()||!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        var input=body(exchange);
        if (input.size()!=1) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var cancellation=activeSql.get(new SqlExecutionKey(actor.id,id,sqlExecutionId(input)));
        try {
            if (cancellation!=null) cancellation.request();
            json(exchange,200,Map.of("requested",cancellation!=null));
        } catch (java.sql.SQLException unavailable) {
            error(exchange,409,"SQL_WORKSPACE_CANCEL_UNAVAILABLE");
        }
    }

    private ConnectionExplorer.Page browseSavedConnection(String id, String revision, ConnectionRegistry.Role role,
                                                          String executor, ConnectionExplorer.BrowseSelection selection,
                                                          ConnectionRegistry.ProbeGuard guard) throws IOException {
        if (connectionExplorer == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var selected = connections.binding(id, revision).forRole(role);
        guard.check();
        var page = connectionExplorer.catalog(selected, executor, selection, role);
        connections.binding(id, revision);
        return page;
    }

    private Map<String, Object> probeSavedConnection(String id, String revision, ConnectionRegistry.Role role,
                                                     String executor, ConnectionRegistry.ProbeGuard guard) throws IOException {
        if (connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var tested = connections.test(id, revision, role, executor, guard);
        connectionMetrics.record(tested);
        return tested.view();
    }

    private void taskWorkspaceHistory(HttpExchange exchange, String taskId, AccessControl.Principal actor) throws Exception {
        if (!actor.task(taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        var query = pageQuery(exchange.getRequestURI().getRawQuery(), 320, "WORKSPACE_METRICS_RANGE_INVALID",
                List.of("days", "metric", "subscription", "assignment"));
        String days = query.getOrDefault("days", "7");
        if (!days.matches("[0-9]{1,2}")) throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        var request = TaskRequest.of(TaskRequest.Kind.TASK_METRICS, taskId);
        request.limit = Integer.parseInt(days);
        request.workspaceMetric = query.get("metric");
        request.subscriptionId = query.get("subscription");
        String assignment = query.get("assignment");
        if (assignment != null) {
            if (!assignment.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
                throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
            request.workspacePriorAssignment = java.util.UUID.fromString(assignment);
        }
        request.validate();
        var routed = nodes.routeOwnerQuery(request, actor);
        json(exchange, 200, routed == null ? tasks.taskWorkspaceHistory(request, actor) : routed);
    }

    private String diagnosticCleanupCutoff(HttpExchange exchange) throws IOException {
        var input=body(exchange);
        if (!input.isObject() || input.size()!=1 || !input.path("days").isIntegralNumber()
                || !input.path("days").canConvertToInt() || input.path("days").intValue()<1
                || input.path("days").intValue()>14) throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
        return java.time.Instant.now().minus(java.time.Duration.ofDays(input.path("days").intValue())).toString();
    }

    private void nodeWorkspaceHistory(HttpExchange exchange, String nodeId, AccessControl.Principal actor) throws Exception {
        var query = pageQuery(exchange.getRequestURI().getRawQuery(), 128, "WORKSPACE_METRICS_RANGE_INVALID",
                List.of("days", "metric"));
        String days = query.getOrDefault("days", "7");
        if (!days.matches("[0-9]{1,2}")) throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        var request = TaskRequest.of(TaskRequest.Kind.NODE_METRICS, nodeId);
        request.limit = Integer.parseInt(days);
        request.workspaceMetric = query.get("metric");
        request.validate();
        var routed = nodeId.equals(tasks.workspaceMetricsNodeId()) ? null : nodes.routeOwnerQuery(request, actor);
        json(exchange, 200, routed == null ? tasks.nodeWorkspaceHistory(request, actor) : routed);
    }

    private static Map<String,String> nodeQuery(String raw)throws Exception{return pageQuery(raw,false);}
    private static Map<String, String> connectionPageQuery(HttpExchange exchange) throws Exception {
        return pageQuery(exchange.getRequestURI().getRawQuery(), 2048, "CONNECTION_PAGE_INVALID",
                List.of("after", "limit", "q", "product", "role", "status", "archive"));
    }
    private static Map<String,String> pageQuery(String raw,boolean tasks)throws Exception{
        return tasks?pageQuery(raw,2048,"TASK_CURSOR_INVALID",List.of("after","limit","ownerNodeId","taskId","q","archive","desired"))
                :pageQuery(raw,160,"NODE_CURSOR_INVALID",Arrays.asList("after","limit"));
    }
    private static Map<String,String> pageQuery(String raw,int limit,String invalid,List<String> fields)throws Exception{
        Map<String,String> result=new HashMap<>();
        if(raw==null)return result;
        if(raw.length()>limit)throw new IllegalArgumentException(invalid);
        for(String field:raw.split("&",-1)){
            String[] pair=field.split("=",-1);
            if(pair.length!=2||!fields.contains(pair[0])||result.put(pair[0],URLDecoder.decode(pair[1],"UTF-8"))!=null)
                throw new IllegalArgumentException(invalid);
        }
        return result;
    }
    private static String singleHeader(HttpExchange exchange,String name){
        List<String> values=exchange.getRequestHeaders().get(name);if(values==null)return null;
        if(values.size()!=1)throw new IllegalArgumentException("HEADER_AMBIGUOUS");return values.get(0);
    }
    private boolean sessionOrigin(HttpExchange exchange,String origin){
        if(origin==null)return false;
        String expected=sessionConfig.publicOrigin!=null?sessionConfig.publicOrigin:(sessionConfig.secureCookie?"https://":"http://")+singleHeader(exchange,"Host");
        return expected.equals(origin);
    }
    private static String auditAction(String method,String path){
        if(path.equals("/api/cluster/execution"))return method.equals("POST")?"POST_CLUSTER_EXECUTION":"GET_CLUSTER_EXECUTION";
        if ("POST".equals(method) && "/api/session".equals(path)) return "POST_SESSION_LOGIN";
        if ("POST".equals(method) && "/api/session/logout".equals(path)) return "POST_SESSION_LOGOUT";
        if ("/api/session/settings".equals(path)) return method.equals("PUT") ? "PUT_SESSION_POLICY" : "GET_SESSION_POLICY";
        if ("/api/session/activity".equals(path)) return "POST_SESSION_ACTIVITY";
        if (path.equals("/api/query-connections")) return "GET_GRANTED_QUERY_CONNECTIONS";
        if (path.equals("/api/connection-status")) return "GET_GRANTED_CONNECTION_STATUS";
        if (path.matches("/api/connection-access/[^/]+")) return method + "_CONNECTION_STATUS_ACCESS";
        if (path.matches("/api/connections/[^/]+/query-profile/readers")) return "PUT_CONNECTION_QUERY_READERS";
        if (path.matches("/api/connections/[^/]+/query-profile")) return method + "_CONNECTION_QUERY_PROFILE";
        if (path.matches("/api/connections/[^/]+/query-catalog")) return method + "_CONNECTION_QUERY_CATALOG";
        if (path.matches("/api/connections/[^/]+/query/history")) return "GET_RESTRICTED_QUERY_HISTORY";
        if (path.matches("/api/connections/[^/]+/query(?:/cancel)?")) return "POST_CONNECTION_QUERY";
        if (path.matches("/api/connections/[^/]+/test")) return "POST_CONNECTION_TEST";
        if (path.matches("/api/connections/[^/]+/archive")) return "POST_CONNECTION_ARCHIVE";
        if (path.matches("/api/connections/[^/]+/restore")) return "POST_CONNECTION_RESTORE";
        if (path.matches("/api/connections/[^/]+/preflight")) return "POST_CONNECTION_PREFLIGHT";
        String slotAction = LegacyJdbcOperations.name("replicationSlotConnectionRoute", "replication-slot");
        if (path.matches("/api/connections/[^/]+/" + java.util.regex.Pattern.quote(slotAction)))
            return LegacyJdbcOperations.name("replicationSlotConnectionAudit", "POST_REPLICATION_SLOT");
        if (path.matches("/api/v1/connections/[^/]+/(?:write-(?:ddl-)?profile|write-ddl-intents|write-intents(?:/[^/]+)?)"))
            return method + "_WORKSPACE_WRITE";
        if (path.matches("/api/v1/connections/[^/]+/sql")) return "EXECUTE_NATIVE_SQL";
        if (path.matches("/api/v1/connections/[^/]+/sql/cancel")) return "CANCEL_NATIVE_SQL";
        if (path.matches("/api/v1/connections/[^/]+/sql/history")) return "GET_WORKSPACE_HISTORY";
        if (path.equals("/api/v1/connections") || path.startsWith("/api/v1/connections/")) return method + "_CONNECTION_CATALOG";
        if ("POST".equals(method) && path.equals("/api/v1/tasks")) return "POST_REFERENCE_TASK_CREATE";
        if ("GET".equals(method) && path.matches("/api/v1/tasks/[^/]+/configuration/export")) return "GET_REFERENCE_TASK_EXPORT";
        if (path.equals("/api/connections") || path.startsWith("/api/connections/")) return method + "_CONNECTION_REGISTRY";
        if ("POST".equals(method) && "/api/tasks/preview-mapping".equals(path)) return "POST_TASK_MAPPING_PREVIEW";
        if ("POST".equals(method) && path.matches("/api/tasks/[^/]+/configuration/review-cross-database-route"))
            return "POST_TASK_CROSS_DATABASE_ROUTE_REVIEW";
        if (path.matches("/api/(?:nodes|tasks)/[^/]+/diagnostics"))
            return "POST".equals(method) ? "PRUNE_DIAGNOSTIC_LOGS" : "READ_DIAGNOSTIC_LOGS";
        if ("GET".equals(method) && path.matches("/api/(?:nodes|tasks)/[^/]+/metrics")) return "GET_WORKSPACE_METRICS";
        if ("GET".equals(method) && "/api/cluster/audit".equals(path)) return "GET_CLUSTER_AUDIT";
        if ("GET".equals(method) && "/api/cluster/audit/export".equals(path)) return "GET_CLUSTER_AUDIT_EXPORT";
        if ("GET".equals(method) && "/api/cluster/tasks".equals(path)) return "GET_TASK_CATALOG";
        if ("GET".equals(method) && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/control-commands/(latest|[A-Za-z0-9_-]{8,128})")) {
            return "GET_CONTROL_COMMAND_RECEIPT";
        }
        String sourceDdlAudit = SourceDdlRoutes.audit(method, path);
        if (sourceDdlAudit != null) return sourceDdlAudit;
        for (var profile : LegacyMessageTaskRoutes.INSTALLED) {
            String operation = profile.auditAction(method, path);
            if (operation != null) return operation;
        }
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/(?:destination|materialization)-receipt"))
            return "POST_DESTINATION_RECEIPT";
        String action=(path.equals("/api/accounts")||path.startsWith("/api/accounts/"))?"ACCOUNTS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/ratis-handoff(?:/(plan|execute))?")?"RATIS_HANDOFF":path.startsWith("/api/nodes/recovery-backup")?"RATIS_NODE_RECOVERY":path.matches("/api/nodes/[^/]+/settings(/validate|/credentials/validate|/deployment(/validate)?)?")?"RATIS_NODE_SETTINGS":path.equals("/api/nodes")?"NODES":path.equals("/api/audit/export")?"AUDIT_EXPORT":path.equals("/api/audit")?"AUDIT_READ":(path.equals("/api/session")||path.equals("/api/session/logout"))?"SESSION":path.equals("/api/capabilities")?"CAPABILITIES":path.equals("/api/tasks")?"TASKS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/configuration(?:/.*)?")?"CONFIGURATION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/actions")?"TASK_ACTION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/validations(?:/.*)?")?"VALIDATION_READ":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/recovery-receipts/[A-Za-z0-9_-]{8,128}")?"RECOVERY_RECEIPT":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/(?:diagnostics|diagnostic-bundle)")?"TASK_DIAGNOSTICS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/structure")?"TASK_STRUCTURE":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}")?"TASK_READ":"UNKNOWN_API";
        return (Arrays.asList("GET","POST","PUT","DELETE","PATCH","HEAD","OPTIONS").contains(method)?method:"OTHER")+"_"+action;
    }
    private static String connectionAuditSubject(String path) {
        if (path.startsWith("/api/v1/connections/")) path = "/api" + path.substring("/api/v1".length());
        String[] segments = path.split("/");
        if (segments.length < 4 || !segments[3].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) return null;
        return Set.of("connections", "connection-access").contains(segments[2]) ? segments[3] : null;
    }

    private void auditConnectionVersion(String id, String revision) {
        var scope = auditScope.get();
        if (scope == null) return;
        scope.begin.subjectId = id;
        scope.begin.operationHash = AuditStore.hash(id + "\n" + revision);
    }
    private static long auditNumber(Map<String,String> query,String key,long fallback){
        String value=query.get(key);
        if(value==null)return fallback;
        if(!value.matches("[0-9]{1,18}"))throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
        return Long.parseLong(value);
    }
    private static JsonNode configurationDocument(JsonNode body)throws IOException{JsonNode document=body.get("config");if(document==null&&body.hasNonNull("yaml")&&body.get("yaml").isTextual())document=new ObjectMapper(new YAMLFactory()).enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body.get("yaml").asText());if(document==null||!document.isObject())throw new IllegalArgumentException("CONFIG_REQUIRED");ConfigurationDocuments.validate(document);return document;}
    private static JsonNode body(HttpExchange e) throws IOException {
        String type=e.getRequestHeaders().getFirst("Content-Type");
        if(type==null||!type.toLowerCase(Locale.ROOT).startsWith("application/json"))throw new IllegalArgumentException("JSON_REQUIRED");
        JsonNode value=new ObjectMapper().enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(read(e.getRequestBody(),1024*1024));
        if(value==null||!value.isObject())throw new IllegalArgumentException("JSON_OBJECT_REQUIRED");return value;
    }
    private static byte[] read(InputStream in,int limit) throws IOException {
        ByteArrayOutputStream out=new ByteArrayOutputStream();byte[] buffer=new byte[8192];int n;
        while((n=in.read(buffer))!=-1){if(out.size()+n>limit)throw new IllegalArgumentException("BODY_TOO_LARGE");out.write(buffer,0,n);}return out.toByteArray();
    }
    private void error(HttpExchange e,int status,String code) throws IOException {json(e,status,Collections.singletonMap("code",code));}
    private void json(HttpExchange e,int status,Object value) throws IOException {
        String code=status>=400&&value instanceof Map?String.valueOf(((Map<?,?>)value).get("code")):null;
        finishAudit(status,code);
        rawJson(e,status,value);
    }
    private void finishAudit(int status,String code)throws AuditStore.Unavailable {
        AuditScope scope=auditScope.get();
        if(scope!=null&&!scope.done){tasks.auditComplete(scope.begin,status,code);scope.done=true;}
    }
    private static void rawJson(HttpExchange e,int status,Object value) throws IOException {
        byte[] bytes=Model.JSON.writeValueAsBytes(value);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");
        e.sendResponseHeaders(status,bytes.length);e.getResponseBody().write(bytes);
    }
    @Override public void close(){if(closed.compareAndSet(false,true)){server.stop(1);executor.shutdownNow();if(global!=null)global.close();nodes.close();if(sessions!=null)sessions.close();if(connectionQuery!=null)connectionQuery.close();if(connections!=null)connections.close();if(connectionExplorer!=null)connectionExplorer.close();if(connectionMetrics!=null)connectionMetrics.close();}}
    private static void connectorLogo(HttpExchange exchange, io.github.rivomesh.cdc.MessageConnectors.Logo logo) throws IOException {
        var body = logo.bytes();
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", "image/png");
        headers.set("Cache-Control", exchange.getRequestURI().getPath().startsWith("/connector-logo/")
                ? "public, max-age=31536000, immutable" : "no-cache");
        headers.set("ETag", "\"" + logo.digest() + "\"");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }

}
