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
import com.sun.net.httpserver.Headers;
import io.undertow.Undertow;
import io.undertow.server.HttpServerExchange;
import io.undertow.websockets.WebSocketConnectionCallback;
import io.undertow.websockets.WebSocketProtocolHandshakeHandler;
import io.undertow.websockets.core.*;
import io.github.rivomesh.Model;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/** Console with explicit Bearer authentication and revocable browser sessions. */
public final class ConsoleServer implements AutoCloseable {
    private final Undertow server;
    private final ExecutorService executor;
    private final TaskService tasks;
    private final boolean standaloneAuthorization;
    private final TaskControlPlane control;
    private final NodeDirectory nodes;
    private final GlobalControl global;
    private final PlatformConfig.Sessions sessionConfig;
    private final String publicPath;
    private final ConsoleAssets consoleAssets = new ConsoleAssets();
    private final BrowserSessions sessions;
    private final BrowserSessionPolicy browserSessionPolicy;
    private final ConnectionRegistry connections;
    private RatisInbox routedInbox;
    private final ManagedFiles managedFiles;
    private final ConnectionExplorer connectionExplorer;
    private final WorkspaceWrites workspaceWrites;
    private final WorkspaceScalarChanges scalarChanges;
    private final ConnectionMetrics connectionMetrics;
    private final ConnectionQueryApi connectionQuery;
    private final NativeSqlWorkspace sqlWorkspace;
    private final WorkspaceTablePages tablePages = new WorkspaceTablePages(java.time.Clock.systemUTC());
    private final WorkspaceResultReferences workspaceResults = new WorkspaceResultReferences(java.time.Clock.systemUTC());
    private final OidcBrowserLogin oidc;
    private static final System.Logger AUTH_LOG = System.getLogger(OidcBrowserLogin.class.getName());
    private final ControlCipher ratisOidcCipher;
    private final java.net.http.HttpClient oidcTransport;
    private record OidcContext(OidcBrowserLogin client, String revision) {}
    private static final int OIDC_CALLBACK_RETRY_SECONDS = 5;
    private static final class OidcCallback {
        final CompletableFuture<BrowserSessions.Issued> result = new CompletableFuture<>();
        volatile long retryDeadlineNanos;
    }
    private final ConcurrentMap<String, OidcCallback> oidcCallbacks = new ConcurrentHashMap<>();
    private final Semaphore oidcCallbackReceipts = new Semaphore(64);
    private final boolean agentOnly;
    private static final class AuditScope {
        final AuditStore.Event begin;
        WorkspaceSqlDetail sqlDetail;
        boolean done;

        AuditScope(AuditStore.Event begin) { this.begin = begin; }
    }
    private static final String WORKSPACE_WRITE_CONNECTIONS = "/api/workspace-write-connections";
    private static final String WORKSPACE_WRITE_ROUTE = "/api/v1/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:write-owner|write-(?:ddl-)?profile|write-database|write-ddl-intents|write-target|write-direct|write-scalar|write-intents(?:/[a-f0-9-]{36})?)";
    private static final String AUDIT_SQL_DETAIL_ROUTE = "/api/audit/sql-details/[a-f0-9-]{36}";
    private static final String CLUSTER_SQL_DETAIL_ROUTE = "/api/cluster/audit/sql-details/[1-9][0-9]{0,18}";
    private record SqlExecutionKey(String actor,String tenant,String connection,String executionId) {
        SqlExecutionKey(AccessControl.Principal actor,String connection,String executionId) {
            this(actor.id,actor.tenantScope == null ? null : actor.tenantScope.tenant(),connection,executionId);
        }
    }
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
        standaloneAuthorization = config.cluster == null;
        oidc=config.oidc==null?null:new OidcBrowserLogin(config,tasks.sharedAccess(),oidcTransport,java.time.Clock.systemUTC());
        agentOnly=config.cluster!=null&&config.cluster.role==ClusterConfig.Role.AGENT;
        sessionConfig=config.sessions;
        publicPath=sessionConfig.publicPath();
        ratisOidcCipher = config.ratisManagedAccess()
                ? new ControlCipher(config.cluster.ratis.commandKey,config.cluster.id,"ratis-oidc-browser") : null;
        this.oidcTransport = oidcTransport == null
                ? java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(4))
                    .followRedirects(java.net.http.HttpClient.Redirect.NEVER).build() : oidcTransport;

        // A queued pool starts only core workers until the queue fills. Let ordinary reads
        // run alongside blocking source diagnostics without increasing the existing maximum.
        executor=new ThreadPoolExecutor(8,8,30,TimeUnit.SECONDS,new ArrayBlockingQueue<>(64),r->{Thread t=new Thread(r,"rivomesh-http");t.setDaemon(true);return t;},new ThreadPoolExecutor.CallerRunsPolicy());
        server=Undertow.builder().addHttpListener(config.port, config.bind).setIoThreads(2).setWorkerThreads(8)
                .setServerOption(io.undertow.UndertowOptions.NO_REQUEST_TIMEOUT, 30000)
                .setHandler(raw -> raw.dispatch(executor, request -> {
                    try { handle(new HttpExchange(request)); }
                    catch (IllegalArgumentException invalid) {
                        if (!request.isResponseStarted()) request.setStatusCode(400);
                    }
                })).build();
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
            managedFiles = agentOnly ? null : selected.managedFiles();
            connectionExplorer = connections == null ? null : new ConnectionExplorer(managedFiles);
            sqlWorkspace = new NativeSqlWorkspace(managedFiles);
            connectionMetrics = connections == null ? null :
                    new ConnectionMetrics(java.nio.file.Path.of(config.dataDirectory).resolve("telemetry"));
            var queryCa = config.workspaceQueryTrust.sharedCertificate();
            var certificateDirectory = config.workspaceWriteCaDirectory == null
                    ? null : java.nio.file.Path.of(config.workspaceWriteCaDirectory);
            connectionQuery = agentOnly || connections == null
                    ? null : new ConnectionQueryApi(new ConnectionQueryProfiles(
                    java.nio.file.Path.of(config.dataDirectory).resolve("query-profiles"), tasks.workspaceMetricsNodeId(),
                    connections, queryCa, certificateDirectory, config.workspaceQueryTrust.stores()),
                    tasks.workspaceMetricsNodeId(), tasks::recordConnectionQuery);
            browser = agentOnly ? null :
                    new BrowserSessions(sessionConfig, selected.browserSessionStore(), sessionClock, browserSessionPolicy);
            nodes = selected;
            global = shared;
            this.control = control != null ? control : shared != null ? shared.plane : new LocalTaskPlane(tasks);
            sessions = browser;
            String executorId = Objects.toString(tasks.workspaceMetricsNodeId(), "local");
            scalarChanges = agentOnly || connections==null ? null :
                    !standaloneAuthorization ? nodes.scalarChanges(executorId,connections) :
                    new WorkspaceScalarChanges(new WorkspaceClaimStore.Local(new WorkspaceWriteStore(
                        java.nio.file.Path.of(config.dataDirectory).resolve("workspace-mutations"),executorId)),
                        executorId,tasks,connections);
            workspaceWrites = agentOnly || connections == null
                    ? null : new WorkspaceWrites(java.nio.file.Path.of(config.dataDirectory).resolve("workspace-writes"),
                    executorId, queryCa, certificateDirectory,
                    connections, (id, login, password) -> {
                        if (connectionQuery != null) connectionQuery.requireDistinctWriter(id, login, password);
                    }, proof -> {
                        var actor = proof.browserSecurityRevision() == null
                                ? tasks.currentPrincipal(new AccessControl.Principal(proof.id(),
                                    PlatformConfig.Role.ADMIN, null, proof.authorizationRevision()))
                                : tasks.browserSessionPrincipal(proof.id(), proof.browserSecurityRevision());
                        if (actor == null) throw new SecurityException("FORBIDDEN");
                        return tasks.workspaceActor(actor,proof.writeScope());
                    }, tasks::recordWorkspaceWrite);
        } catch (Exception failure) {
            if (browser != null) browser.close();
            if (shared != null) shared.close();
            if (selected != null) selected.close();

            executor.shutdownNow();
            throw failure;
        }
    }
    public void start() throws Exception {
        try {
            nodes.start(this::probeSavedConnection, this::browseSavedConnection, this::previewRoutedDraft,
                    this::readMountedFiles, workspaceWrites);
            if (global != null) global.start();
            routedInbox = nodes.inbox(connections);
            server.start();
            tasks.recordManagementReady();
        } catch (Exception failure) {
            tasks.recordManagementStartFailure();
            close();
            throw failure;
        }
    }
    public int port(){return ((InetSocketAddress)server.getListenerInfo().getFirst().getAddress()).getPort();}

    private static final class HttpExchange implements AutoCloseable {
        final HttpServerExchange raw;
        final URI uri;
        final Headers headers = new Headers();
        String directOrigin;
        HttpExchange(HttpServerExchange raw) {
            this.raw = raw;
            uri = URI.create(raw.getRequestURI() + (raw.getQueryString().isEmpty() ? "" : "?" + raw.getQueryString()));
            if (uri.getRawAuthority()!=null || uri.getRawFragment()!=null || uri.isAbsolute()) throw new IllegalArgumentException();
        }
        InetSocketAddress getRemoteAddress(){ return raw.getSourceAddress(); }
        URI getRequestURI(){ return uri; }
        String getRequestMethod(){ return raw.getRequestMethod().toString(); }
        io.undertow.util.HeaderMap getRequestHeaders(){ return raw.getRequestHeaders(); }
        Headers getResponseHeaders(){ return headers; }
        InputStream getRequestBody(){ if (!raw.isBlocking()) raw.startBlocking(); return raw.getInputStream(); }
        OutputStream getResponseBody(){ if (!raw.isBlocking()) raw.startBlocking(); return raw.getOutputStream(); }
        void sendResponseHeaders(int status,long size) {
            headers.forEach((name,values)->raw.getResponseHeaders().putAll(new io.undertow.util.HttpString(name),values));
            raw.setStatusCode(status);
            if (size != 0) raw.setResponseContentLength(Math.max(0,size));
        }
        public void close(){ raw.endExchange(); }
    }
    private final Semaphore streams = new Semaphore(128);

    private void handle(HttpExchange exchange) throws IOException {
        boolean streaming = false;
        try {
            Headers headers=exchange.getResponseHeaders();
            headers.set("X-Content-Type-Options","nosniff");headers.set("X-Frame-Options","DENY");
            headers.set("Cache-Control","no-store");headers.set("Referrer-Policy","no-referrer");
            headers.set("Content-Security-Policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
            String method=exchange.getRequestMethod();
            exchange.directOrigin = ConsoleAddress.directOrigin(sessionConfig, singleHeader(exchange, "Host"));
            String basePath = exchange.directOrigin == null ? publicPath : "";
            if (!basePath.isEmpty() && basePath.equals(exchange.getRequestURI().getRawPath()) && method.equals("GET")) {
                headers.set("Location", publicPath + "/");
                exchange.sendResponseHeaders(308, -1);
                return;
            }
            String requestedPath = requestPath(exchange);
            String path = requestedPath.startsWith("/operations/") ? "/api" + requestedPath : requestedPath;
            if((path.equals("/healthz")||path.equals("/readyz"))&&method.equals("GET")){boolean ready=!path.equals("/readyz")||nodes.ready()&&tasks.accessReady()&&(global==null||global.ready());json(exchange,ready?200:503,Collections.singletonMap("status",ready?"UP":"CONTROL_STORE_UNAVAILABLE"));return;}
            if(agentOnly){error(exchange,404,"AGENT_PROBE_ONLY");return;}
            if(path.equals(OidcBrowserLogin.ROOT+"available")&&method.equals("GET")){
                var provider = tasks.oidcProvider();
                json(exchange,200,Map.of("enabled",oidc!=null||provider!=null&&provider.enabled()
                        && OidcBrowserLogin.validBrowserOrigin(tasks.oidcSessions(), standaloneAuthorization)));return;
            }
            if (path.equals(OidcBrowserLogin.ROOT + "sign-in-help") && method.equals("GET")) {
                sendOidcSignInHelp(exchange);
                return;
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
                    case "/app.js","/message-profiles.js","/analytical-profiles.js","/jdbc-profiles.js","/theme.js","/system-settings.js","/configuration-editor.js","/connection-batch.js","/accounts.js","/validation.js","/connections.js","/managed-files.js","/connection-readiness.js","/workspace-metrics.js",
                         "/recovery.js","/handoff.js","/voters.js","/node-recovery.js","/node-settings.js","/audit.js","/connection-explorer.js","/workspace-writes.js","/sql-editor.js","/sql-workspace.js","/workspace-document.js","/workspace-search.js","/workspace-key-value.js","/workspace-json.js","/workspace-drafts.js","/connection-metrics.js","/connection-metrics.css","/app.css","/connector-styles.css","/brand/favicon.svg","/brand/wordmark.svg",
                         "/brand/wordmark-light.svg", "/brand/connections/attribution.txt",
                         "/connector-catalog.json", "/brand/catalog/attribution.txt" -> path.substring(1);
                    default -> path.matches("/t/[a-z0-9][a-z0-9_-]{0,63}/tasks") ? "index.html" : null;
                };
                if (resource == null && path.matches("/brand/catalog/[a-z0-9-]{1,64}\\.png")) resource = path.substring(1);
                if (resource == null && path.matches("/brand/connections/[a-z0-9-]{1,64}\\.(?:png|svg)"))
                    resource = path.substring(1);
                if(resource==null){error(exchange,404,"NOT_FOUND");return;}
                {
                    var asset = resource.equals("index.html") ? consoleAssets.page(basePath) : ConsoleAssets.get(resource);
                    if(asset==null){error(exchange,404,"NOT_FOUND");return;}
                    byte[] bytes = asset.plain();
                    if (asset.query() != null && asset.query().equals(exchange.uri.getRawQuery()))
                        headers.set("Cache-Control", "public, max-age=31536000, immutable");
                    if (asset.compressed() != null) {
                        headers.set("Vary", "Accept-Encoding");
                        if (ConsoleAssets.acceptsGzip(exchange.getRequestHeaders().getFirst("Accept-Encoding"))) {
                            headers.set("Content-Encoding", "gzip");
                            bytes = asset.compressed();
                        }
                    }
                    String contentType=resource.endsWith(".json")?"application/json; charset=utf-8"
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
            String authorization=singleHeader(exchange,"Authorization"),cookieId=sessions.cookieId(exchange.getRequestHeaders().get("Cookie"), exchange.directOrigin);
            BrowserSessions.Session browser=sessionConfig.enabled?sessions.find(cookieId):null;
            AccessControl.Principal browserActor = browser == null ? null : tasks.browserSessionPrincipal(
                    browser.principal.id, browser.principal.browserSecurityRevision);
            if (browser != null && browserActor == null) {
                sessions.revoke(cookieId);
                browser = null;
            }
            boolean cookieAuth=authorization==null;
            if (cookieAuth && browser != null && browser.oidcSession != null
                    && browser.oidcSession.sealedMaxKeyTicket() != null && !path.equals("/api/session/logout")) {
                var context = oidcContext();
                if (context == null || !context.client().recheckMaxKeySession(browser.oidcSession.sealedMaxKeyTicket())) {
                    sessions.revoke(cookieId);
                    browser = null;
                    browserActor = null;
                } else requireCurrentOidc(context);
            }
            AccessControl.Principal authenticated = cookieAuth ? browserActor : tasks.authenticate(authorization);
            String auditPath = path.startsWith("/api/v1/tasks/") ? "/api" + path.substring("/api/v1".length()) : path;
            String[] auditParts=auditPath.split("/");String auditTask=auditParts.length>=4&&auditParts[2].equals("tasks")
                    && !(method.equals("POST") && path.equals("/api/tasks/delegated")) ? auditParts[3] : null;
            if (tenantTasksPath(path) && auditParts.length >= 6 && !path.endsWith("/import/preview")) auditTask = auditParts[5];
            auditScope.set(new AuditScope(tasks.auditBegin(auditAction(method,path),auditTask,authenticated,
                    exchange.getRemoteAddress().getAddress().getHostAddress(),exchange.getRequestHeaders().getFirst("X-Request-ID"),
                    auditSubject(auditPath))));
            if(authenticated==null) {
                // A late response from a parallel tab must not overwrite a newer session cookie.
                headers.set("WWW-Authenticate","Bearer");error(exchange,401,"UNAUTHORIZED");return;
            }
            if(!cookieAuth&&browser!=null&&!browser.principal.id.equals(authenticated.id)){error(exchange,409,"AUTHENTICATION_CONFLICT");return;}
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
                if(!tasks.sessionCurrent(authenticated)){error(exchange,401,"UNAUTHORIZED");return;}
                BrowserSessions.Issued issued=sessions.create(authenticated);sessions.revoke(cookieId);
                headers.set("Set-Cookie",sessions.credentialCookie(issued, exchange.directOrigin));json(exchange,200,consoleIdentity(issued.session.view(), issued.session.principal, BrowserSessions.loginMethod(issued.id)));return;
            }
            if(path.equals("/api/session/logout")&&method.equals("POST")){
                // A Bearer token never authorizes revoking a different browser's session.
                if(!cookieAuth){error(exchange,403,"SESSION_COOKIE_REQUIRED");return;}
                sessions.revoke(cookieId);headers.set("Set-Cookie",sessions.clearedCookie(exchange.directOrigin));json(exchange,200,Collections.singletonMap("status","SIGNED_OUT"));return;
            }
            boolean sessionView = path.equals("/api/session") && method.equals("GET");
            if (cookieAuth && sessionView && "1".equals(singleHeader(exchange, "X-Rivomesh-Session-Refresh"))
                    && sessions.permissionsNeedRenewal(cookieId, authenticated) && nodes.browserPermissionRolloutReady()) {
                var renewed = sessions.refreshPermissions(cookieId, browser, authenticated);
                if (renewed != null) {
                    headers.set("Set-Cookie", sessions.credentialCookie(renewed, exchange.directOrigin));
                    browser = renewed.session;
                    cookieId = renewed.id;
                }
            } else if (cookieAuth && !sessionView && sessions.permissionRefreshRequired(cookieId, authenticated)
                    && nodes.browserPermissionRolloutReady()) {
                error(exchange, 409, "SESSION_REFRESH_REQUIRED");
                return;
            }
            boolean tenantStream = method.equals("GET") && path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/realtime");
            String context = singleHeader(exchange,"X-Rivomesh-Tenant");
            if (authenticated.tenantMode && method.equals("GET")
                    && path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/(capabilities|operations/.*)")) {
                String tenant = path.split("/")[3];
                if (context != null && !context.equals(tenant)) throw new SecurityException("FORBIDDEN");
                tasks.managedTenant(authenticated,cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN,tenant);
                String prefix = "/api/tenants/"+tenant;
                if (path.equals(prefix+"/capabilities")) json(exchange,200,AdapterCatalog.consoleEntries());
                else sendManual(exchange,path.substring(prefix.length()),prefix);
                return;
            }
            boolean auditor = tasks.platformAuditor(authenticated);
            boolean delegate = tasks.platformDelegate(authenticated);
            boolean platformRequest = delegate && context == null && platformRoute(path,method)
                    && !path.startsWith("/api/tenants/");
            boolean switching = (authenticated.administers() && authenticated.tenantMode || auditor || delegate) && (context != null || tenantStream);
            if (auditor && !platformRequest && !switching && !sessionView && !path.equals("/api/session/activity")
                    && !(method.equals("GET") && auditSummaryRoute(path))) throw new SecurityException("FORBIDDEN");
            if (switching && !tenantStream && (!TenantDirectory.validId(context)
                    || !sessionView && !path.startsWith("/api/tenants/"+context+"/")))
                throw new SecurityException("FORBIDDEN");
            var principal = authenticated.tenantMode && path.startsWith("/api/tenants/") && path.split("/").length >= 5
                    && (!authenticated.administers() || switching)
                    ? tasks.tenantActor(authenticated,path.split("/")[3],cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN)
                    : switching ? authenticated.withoutPlatformGrants() : authenticated;
            if (principal.administers() && principal.tenantMode && !platformRoute(path,method)
                    && !(platformNodeAlerts(principal) && method.equals("GET") && path.equals("/api/realtime")))
                throw new SecurityException("FORBIDDEN");
            boolean tenantRead = method.equals("POST") && path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/notifications/read");
            if (!platformRequest && (!auditor || switching) && tasks.requiresTenant(principal) && !tenantStream && !tenantRead && !sessionView && !path.equals("/api/session/activity")
                    && !path.equals("/api/session/tenants") && !tenantSessionPath(path)
                    && !tenantTasksPath(path) && !tenantSettingsPath(path) && !tenantConnectionRoute(path,method)
                    && !tenantFileRoute(path,method) && !tenantQueryRoute(path,method) && !tenantWriteRoute(path,method) && !tenantAuditRoute(path,method))
                throw new SecurityException("FORBIDDEN");
            if ((tenantStream || tenantRead) && (!cookieAuth || !tasks.requiresTenant(principal)
                    || !standaloneAuthorization && (!tasks.ratisManagedAccess() || tenantRead && routedInbox == null)))
                throw new SecurityException("FORBIDDEN");
            if (tenantRead || (standaloneAuthorization || routedInbox != null) && path.equals("/api/notifications/read") && method.equals("POST")) {
                var actor = tasks.currentPrincipal(principal);
                if (tenantRead) actor = tasks.workspaceActor(actor,new TenantDirectory.SessionScope(path.split("/")[3],
                        BrowserSessions.loginMethod(cookieId),singleHeader(exchange,"X-Authorization-Revision")));
                if (!cookieAuth || workspaceWrites == null || !actor.administers() && !canUseDelegatedWrites(actor))
                    throw new SecurityException("FORBIDDEN");
                var keys = body(exchange, 8192).path("keys");
                json(exchange, 200, Map.of("seen", routedInbox == null ? workspaceWrites.markRead(actor, keys) : routedInbox.markRead(actor, keys)));
                return;
            }
            if (tenantStream || path.equals("/api/realtime") && method.equals("GET")) {
                boolean socket = "websocket".equalsIgnoreCase(singleHeader(exchange,"Upgrade"));
                if (!cookieAuth || browser == null || !(socket ? sessionOrigin(exchange,origin)
                        : BrowserSessions.csrf(browser, singleHeader(exchange,"X-CSRF-Token")))) {
                    error(exchange,403,"CSRF_REJECTED"); return;
                }
                var scope = tenantStream ? new TenantDirectory.SessionScope(path.split("/")[3],
                        BrowserSessions.loginMethod(cookieId),pageQuery(exchange.getRequestURI().getRawQuery(),
                        128,"REQUEST_INVALID",List.of("revision")).get("revision")) : null;
                if (scope != null) tasks.tenantStream(principal,scope);
                if (!streams.tryAcquire()) { error(exchange,429,"REALTIME_BUSY"); return; }
                try {
                    finishAudit(200,null);
                    String credential = cookieId;
                    if (socket) {
                        upgrade(exchange.raw, credential, principal, browser, scope);
                    } else {
                        headers.set("Content-Type","text/event-stream; charset=utf-8");
                        headers.set("X-Accel-Buffering","no");
                        exchange.sendResponseHeaders(200,0);
                        exchange.raw.dispatch(Thread::startVirtualThread, (Runnable) () -> {
                            try (exchange) { stream(exchange.getResponseBody(), null, credential, principal, scope); }
                            finally { streams.release(); }
                        });
                    }
                    streaming = true;
                } finally {
                    if (!streaming) streams.release();
                }
                return;
            }
            if (!accountRoute(principal, path, method)) {
                error(exchange, 403, "FORBIDDEN");
                return;
            }
            if (path.startsWith("/api/operations/") && method.equals("GET")) {
                if (!principal.administers() && !principal.grants.allows(AccountGrants.Permission.GUIDE_READ))
                    throw new SecurityException("FORBIDDEN");
                tasks.currentPrincipal(principal);
                String manual = path.substring("/api".length());
                sendManual(exchange,manual,"/api");
                return;
            }
            if (browserEntryRoute(path, method)) {
                if (!principal.administers() || principal.tenantScope != null) throw new SecurityException("FORBIDDEN");
                boolean publish = method.equals("PUT");
                try {
                    json(exchange, publish ? 202 : 200, nodes.browserEntry(method.equals("GET") ? null : body(exchange),
                            publish ? singleHeader(exchange, "X-Request-ID") : null, publish, principal));
                } catch (NoSuchElementException absent) {
                    error(exchange, 404, "NOT_FOUND");
                } catch (IOException unavailable) {
                    throw new ControlStore.Unavailable(unavailable);
                }
                return;
            }
            if (path.equals("/api/session/settings") && Set.of("GET", "PUT").contains(method)) {
                if (!principal.managesSessionPolicy()) throw new SecurityException("FORBIDDEN");
                var settings = method.equals("GET") ? browserSessionPolicy.current()
                        : tasks.updateBrowserSessionPolicy(browserSessionPolicy, body(exchange), principal);
                json(exchange, 200, browserSessionPolicy.view(settings));
                return;
            }
            if (path.equals("/api/session/revocation") && method.equals("GET")) {
                json(exchange, 200, tasks.sessionRevocationView(principal));
                return;
            }
            if ((path.equals("/api/accounts/revoke-sessions") || path.equals("/api/session/revocation"))
                    && method.equals("POST")) {
                if (!principal.revokesBrowserSessions()) throw new SecurityException("FORBIDDEN");
                var revoked = tasks.mutateAccounts("REVOKE_SESSIONS", null, body(exchange),
                        singleHeader(exchange, "X-Request-ID"), principal);
                if (cookieAuth) headers.set("Set-Cookie", sessions.clearedCookie(exchange.directOrigin));
                json(exchange, 200, path.equals("/api/session/revocation")
                        ? Map.of("revision", revoked.get("revision"), "status", "REVOKED") : revoked);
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
                if(!principal.readsNodes()){error(exchange,403,"FORBIDDEN");return;}
                var query=nodeQuery(exchange.getRequestURI().getRawQuery());
                var page=nodes.readablePage(query.getOrDefault("after",""),Integer.parseInt(query.getOrDefault("limit","20")),
                        tasks.currentPrincipal(principal));
                page.put("taskControlScope",control.localOnly()?"LOCAL":"GLOBAL");
                if(principal.administers()&&!principal.tenantMode&&nodes.hasExecutionPolicy())page.put("executionPolicy",nodes.executionPolicy(principal));
                tasks.currentPrincipal(principal);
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
                    if (principal.tenantMode && request.diagnosticTaskId!=null) throw new SecurityException("FORBIDDEN");
                    request.diagnosticSince=query.get("since");
                } else request.diagnosticSince=diagnosticCleanupCutoff(exchange);
                request.validate();
                var routed=nodeId.equals(tasks.workspaceMetricsNodeId()) ? null : nodes.routeOwnerQuery(request,principal);
                var page = routed==null ? tasks.nodeDiagnostics(request,principal) : routed;
                json(exchange,200,principal.tenantMode ? WorkerDiagnostics.platformPage(page) : page);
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
                String nodeId = path.split("/")[3];
                if (!tasks.currentPrincipal(principal).managesNodeRuntime(nodeId)) throw new SecurityException("FORBIDDEN");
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
            if (tenantAuditRoute(path,method) && path.contains("/sql-details/")) {
                var locator = path.substring(path.lastIndexOf('/')+1);
                String revision = singleHeader(exchange,"X-Authorization-Revision");
                if (principal.tenantScope == null || !principal.tenantScope.revision().equals(revision))
                    throw new SecurityException("FORBIDDEN");
                var detail = locator.startsWith("shared-")
                        ? nodes.routedAuditSqlDetail(Long.parseLong(locator.substring(7)),principal)
                        : tasks.tenantSqlDetail(principal,revision,locator);
                if (detail.isPresent()) json(exchange,200,detail.get());
                else error(exchange,404,"AUDIT_SQL_DETAIL_NOT_FOUND");
                return;
            }
            boolean clusterSqlDetail = path.matches(CLUSTER_SQL_DETAIL_ROUTE);
            if (method.equals("GET") && (clusterSqlDetail || path.matches(AUDIT_SQL_DETAIL_ROUTE))) {
                if (!principal.readsAuditDetails()) {error(exchange,403,"FORBIDDEN");return;}
                String detailId = path.substring(path.lastIndexOf('/') + 1);
                var detail = clusterSqlDetail ? nodes.routedAuditSqlDetail(Long.parseLong(detailId), principal)
                        : tasks.workspaceSqlDetail(detailId, principal);
                if (detail.isPresent()) json(exchange, 200, detail.get());
                else error(exchange, 404, "AUDIT_SQL_DETAIL_NOT_FOUND");
                return;
            }
            if ((auditSummaryRoute(path) || tenantAuditRoute(path,method)) && method.equals("GET")) {
                boolean tenantAudit = tenantAuditRoute(path,method);
                if (tenantAudit ? !tasks.requiresTenant(principal) : !principal.audits()) {error(exchange,403,"FORBIDDEN");return;}
                boolean sharedTaskAudit = path.startsWith("/api/cluster/");
                if (sharedTaskAudit && !nodes.ratisTaskRouting()) {error(exchange,404,"NOT_FOUND");return;}
                boolean export=path.endsWith("/export");
                var allowed=new ArrayList<>(List.of("after","through","limit"));
                if (!export || principal.tenantMode) {
                    allowed.addAll(AuditSearch.FILTERS);
                    allowed.addAll(List.of("order", "before"));
                }
                var query=pageQuery(exchange.getRequestURI().getRawQuery(),2048,"AUDIT_QUERY_INVALID",allowed);
                long after=auditNumber(query,"after",0),through=auditNumber(query,"through",0),limit=auditNumber(query,"limit",100);
                if(limit<1||limit>1000)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                if(export)headers.set("Content-Disposition","attachment; filename=rivomesh-audit.json");
                AuditSearch.Pages pages=sharedTaskAudit ? (a,b,c)->nodes.routedTaskAudit(a,b,c,principal) : tasks::auditPage;
                var filters=new LinkedHashMap<String,String>();
                for (String filter:AuditSearch.FILTERS) if (query.containsKey(filter)) filters.put(filter,query.get(filter));
                if (principal.tenantMode) {
                    if (query.containsKey("after") || query.containsKey("through") || !"desc".equals(query.getOrDefault("order","desc")))
                        throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                    json(exchange,200,tasks.scopedAudit(principal,cookieAuth ? BrowserSessions.loginMethod(cookieId)
                            : TenantDirectory.Login.TOKEN,tenantAudit ? path.split("/")[3] : null,
                            singleHeader(exchange,"X-Authorization-Revision"),query.get("before"),(int)limit,filters));
                    return;
                }
                Map<String,Object> page;
                if ("desc".equals(query.get("order"))) {
                    if (query.containsKey("after") || query.containsKey("through"))
                        throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                    String before = query.get("before");
                    page = sharedTaskAudit ? nodes.routedTaskAuditTimeline(before, (int)limit, filters, principal)
                            : tasks.auditTimeline(before, (int)limit, filters);
                } else {
                    if (query.containsKey("order") || query.containsKey("before"))
                        throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                    page = filters.isEmpty()?pages.page(after,through,(int)limit)
                            :AuditSearch.search(pages,after,through,(int)limit,filters);
                }
                if (!export) page = AuditSearch.withContext(page, tasks.auditActorDisplayNames());
                json(exchange, 200, page);
                return;
            }
            if (sessionView) {
                var identity = consoleIdentity(cookieAuth ? browser.view(principal) : principal.view(),principal,
                        cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN);
                if (switching) identity.put("canReturnToPlatform",true);
                json(exchange,200,identity);
                return;
            }
            if (tenantQueryRoute(path,method)) {
                if (!tasks.requiresTenant(principal)) throw new SecurityException("FORBIDDEN");
                requireQueryNode(principal);
                var parts = path.split("/",6);
                if (parts[4].equals("v1")) {
                    if (principal.tenantScope == null || !principal.tenantScope.tenant().equals(parts[3]))
                        throw new SecurityException("FORBIDDEN");
                    var actor = tasks.currentPrincipal(principal);
                    var access = tenantSqlAccess(actor,singleHeader(exchange,"X-Authorization-Revision"));
                    if (parts[5].equals("connections")) {
                        var query = pageQuery(exchange.getRequestURI().getRawQuery(),160,"CONNECTION_PAGE_INVALID",List.of("after","limit"));
                        var result = connections.tenantSqlPage(access,actor.id,query.getOrDefault("after",""),
                                Integer.parseInt(query.getOrDefault("limit","20")));
                        tasks.currentPrincipal(actor);
                        json(exchange,200,result);
                    } else {
                        String[] item = parts[5].split("/",3);
                        switch (item[2]) {
                            case "messages" -> browseMessages(exchange,item[1],actor);
                            case "sql" -> executeWorkspaceSql(exchange,item[1],actor);
                            case "sql/cancel" -> cancelWorkspaceSql(exchange,item[1],actor);
                            case "sql/preview" -> previewWorkspaceBatch(exchange,item[1],actor);
                            case "sql/submit" -> {
                                try (var work = tasks.reserveTenantWork(principal,parts[3],null)) {
                                    submitWorkspaceBatch(exchange,item[1],actor);
                                }
                            }
                            case "sql/history" -> json(exchange,200,workspaceSqlHistory(exchange,item[1],actor));
                            default -> json(exchange,200,connectionCatalog(exchange,"/api/v1/"+parts[5],actor));
                        }
                    }
                    return;
                }
                var reader = tasks.tenantResourceConnections(principal,cookieAuth ? BrowserSessions.loginMethod(cookieId)
                        : TenantDirectory.Login.TOKEN,parts[3],singleHeader(exchange,"X-Authorization-Revision")).reader(principal.id);
                if (!reader.canDiscoverConnections()) throw new SecurityException("FORBIDDEN");
                if (parts.length == 5) {
                    var query = pageQuery(exchange.getRequestURI().getRawQuery(),160,"CONNECTION_QUERY_INVALID",List.of("after","limit"));
                    var result = connectionQuery.readerPage(query.getOrDefault("after",""),
                            Integer.parseInt(query.getOrDefault("limit","20")),reader,true,false);
                    tasks.currentPrincipal(principal);
                    json(exchange,200,result);
                } else {
                    handleConnectionQuery(exchange,parts[5],method,principal,reader);
                }
                return;
            }
            if (tenantFileRoute(path,method)) {
                String[] parts = path.split("/");
                var login = cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN;
                String revision = singleHeader(exchange,"X-Authorization-Revision");
                var required = method.equals("POST") ? TenantDirectory.Role.FILE_MANAGER
                        : parts.length == 8 ? TenantDirectory.Role.FILE_DOWNLOADER : null;
                var scope = tasks.tenantFiles(principal,login,parts[3],revision,required);
                if (parts.length == 5 && method.equals("POST")) {
                    var saved = tasks.createTenantFile(principal,login,parts[3],revision,singleHeader(exchange,"X-Request-ID"),
                            body(exchange,ManagedFiles.MAX_UPLOAD_BODY_BYTES));
                    auditConnectionVersion(saved.id(),Integer.toString(saved.version()));
                    json(exchange,201,saved);
                    return;
                }
                if (parts.length > 5 && !scope.contains(parts[5])) throw new SecurityException("FORBIDDEN");
                if (parts.length == 7 && method.equals("POST") && parts[6].equals("versions")) {
                    var saved = tasks.uploadTenantVersion(principal,login,parts[3],revision,parts[5],
                            body(exchange,ManagedFiles.MAX_UPLOAD_BODY_BYTES));
                    auditConnectionVersion(saved.id(),Integer.toString(saved.version()));
                    json(exchange,201,saved);
                    return;
                }
                handleManagedFiles(exchange,method,"/api"+path.substring(("/api/tenants/"+parts[3]).length()),principal,scope);
                return;
            }
            if (tenantConnectionRoute(path,method)) {
                tenantConnection(exchange,path,method,principal,
                        cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN);
                return;
            }
            if (tenantTasksPath(path)) {
                var parts = path.split("/");
                var login = cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN;
                var revision = singleHeader(exchange,"X-Authorization-Revision");
                var session = new TenantDirectory.SessionScope(parts[3],login,revision);
                if (path.endsWith("/preview-mapping") && method.equals("POST")) {
                    json(exchange,200,tasks.tenantProjection(principal,session,parts.length == 8 ? parts[5] : null,
                            parts.length == 8 ? body(exchange,524288) : tenantImportDocument(body(exchange,640*1024)),connections));
                } else if (method.equals("POST") && (parts.length == 5 || "preview".equals(parts[6]))) {
                    boolean preview = parts.length == 7;
                    var input=tenantImportDocument(body(exchange,640*1024));
                    var saved = tasks.tenantTaskImport(principal,session,input,
                            singleHeader(exchange,"X-Request-ID"),preview,connections,nodes);
                    var audited = auditScope.get();
                    if (audited != null && !preview) audited.begin.taskId = (String) saved.get("taskId");
                    json(exchange,preview ? 200 : 201,saved);
                } else if (parts.length < 7) {
                    json(exchange,200,tasks.tenantTaskPage(principal,login,parts[3],revision,parts.length == 6 ? parts[5] : null,nodes));
                } else if ("control-commands".equals(parts[6])) {
                    json(exchange,200,tasks.tenantTaskReceipt(principal,session,parts[5],parts[7],nodes));
                } else if (TENANT_RECOVERY_READS.contains(parts[6])) {
                    var request=recoveryReadRequest(exchange,parts[5],parts[6],parts.length>7?parts[7]:null,parts.length>8?parts[8]:null);
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantRecoveryRead(principal,session,request,connections));
                } else if ("validations".equals(parts[6])) {
                    var request = tenantValidationRequest(exchange,parts);
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantValidation(principal,session,request,connections));
                } else if (parts.length>=8 && "configuration".equals(parts[6]) && "backup".equals(parts[7])) {
                    var input=body(exchange,800*1024);
                    if (input.size()!=3 || !input.path("backupKey").isTextual() || !input.path("expectedRevision").isTextual())
                        throw new IllegalArgumentException("CONFIG_BACKUP_INVALID");
                    var archive=TaskConfigurationBackup.open(parts[5],input.path("archive"),input.path("backupKey").textValue());
                    var draft=Model.JSON.createObjectNode().put("expectedRevision",input.get("expectedRevision").textValue());
                    draft.set("config",ConnectionTaskBindings.referenceTemplate(archive));
                    json(exchange,200,tasks.editTenantConfiguration(principal,session,parts[5],draft,parts.length==9,
                            singleHeader(exchange,"X-Request-ID"),connections));
                } else if (nodes.hasSharedTenantTasks() && parts.length>=8 && "configuration".equals(parts[6])
                        && ("connections".equals(parts[7]) || "target-addition".equals(parts[7]))) {
                    if (!session.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                    tasks.requireSharedTaskAdmin(principal,parts[5]);
                    boolean addition="target-addition".equals(parts[7]);
                    boolean read=method.equals("GET");
                    boolean preview=parts.length==9;
                    var kind=addition?TaskRequest.Kind.TARGET_ADDITION:read?TaskRequest.Kind.CONFIGURATION:
                            preview?TaskRequest.Kind.CONFIG_PREVIEW:TaskRequest.Kind.CONFIG_UPDATE;
                    var request=TaskRequest.of(kind,parts[5]);
                    if (!read) {
                        var input=addition?tenantConfigurationInput(exchange):body(exchange);
                        request.revision=input.path("expectedRevision").textValue();
                        if (request.revision==null) throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
                        if (addition) {
                            boolean owned=input.has("expectedOwnerNodeId");
                            if (input.size()!=(owned?5:4) || !input.path("config").isObject()
                                    || owned && !input.path("expectedOwnerNodeId").isTextual())
                                throw new IllegalArgumentException("TARGET_ADDITION_REQUEST_INVALID");
                            if (!input.path("confirmOffline").isBoolean() || !input.path("confirmOffline").booleanValue())
                                throw new TaskService.Conflict("TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED");
                            request.document=input.get("config");
                            request.reference=input.path("approval").textValue();
                            request.ownerNodeId=input.path("expectedOwnerNodeId").textValue();
                        } else {
                            if (input.size()!=2 || !input.path("bindings").isObject() || input.path("bindings").isEmpty())
                                throw new IllegalArgumentException("CONNECTION_BINDING_INVALID");
                            request.document=Model.JSON.createObjectNode().set("bindings",input.get("bindings"));
                        }
                        if (!preview) request.requestId=singleHeader(exchange,"X-Request-ID");
                    }
                    request.validate();
                    var reply=request.mutation()?nodes.routeCommand(request,principal):nodes.tenantObservation(request,principal,session);
                    if (reply==null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                    json(exchange,request.mutation()?202:200,reply);
                } else if (parts.length>=8 && "configuration".equals(parts[6]) && "connections".equals(parts[7])) {
                    json(exchange,200,method.equals("GET") ? tasks.tenantBindingEditor(principal,session,parts[5])
                            : tasks.tenantRebind(principal,session,parts[5],body(exchange),parts.length==9,
                                    singleHeader(exchange,"X-Request-ID"),connections));
                } else if (nodes.hasSharedTenantTasks() && "configuration".equals(parts[6])
                        && (parts.length==8 && "validate".equals(parts[7]) || parts.length==7 && method.equals("PUT"))) {
                    if (!session.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                    var input=tenantConfigurationInput(exchange);
                    if (input.size()!=2 || !input.path("config").isObject() || !input.path("expectedRevision").isTextual())
                        throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
                    boolean preview=parts.length==8;
                    var request=TaskRequest.of(preview?TaskRequest.Kind.CONFIG_PREVIEW:TaskRequest.Kind.CONFIG_UPDATE,parts[5]);
                    request.document=input.required("config");
                    request.revision=input.required("expectedRevision").asText();
                    if (!preview) request.requestId=singleHeader(exchange,"X-Request-ID");
                    request.validate();
                    tasks.requireSharedTaskAdmin(principal,request.taskId);
                    var reply=preview?nodes.tenantObservation(request,principal,session):nodes.routeCommand(request,principal);
                    if (reply==null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                    json(exchange,preview?200:202,reply);
                } else if (parts.length==8 && "configuration".equals(parts[6])) {
                    var input=tenantConfigurationInput(exchange);
                    boolean preview="validate".equals(parts[7]);
                    String key=singleHeader(exchange,"X-Request-ID");
                    json(exchange,preview?200:202,preview && input.has("reference")
                            ? tasks.editTenantConfiguration(principal,session,parts[5],input,true,key,connections)
                            : tasks.tenantTopology(principal,session,parts[5],input,parts[7],key,connections));
                } else if ("configuration".equals(parts[6]) && !method.equals("GET")) {
                    json(exchange,200,tasks.editTenantConfiguration(principal,session,parts[5],tenantConfigurationInput(exchange),
                            parts.length == 8,singleHeader(exchange,"X-Request-ID"),connections));
                } else if (parts.length == 8) {
                    var request = ddlRequest(exchange,parts[5],parts[7],tenantDdlRoute(path));
                    var audited = auditScope.get();
                    if (audited != null) audited.begin.action = request.ddlRoute().audit(parts[7]);
                    request.quickReview = request.ddlReview() && "respond-async".equals(singleHeader(exchange,"Prefer"));
                    Map<String,Object> result;
                    if (!nodes.hasSharedTenantTasks())
                        result=tasks.tenantRecovery(principal,session,request,connections,request.quickReview);
                    else if (request.ddlReview()) result=nodes.tenantObservation(request,principal,session);
                    else {
                        if (!session.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                        tasks.requireSharedTaskAdmin(principal,request.taskId);
                        request.validate();
                        if (!request.tenantCommand()) throw new TaskService.Conflict("RATIS_COMMAND_NOT_SUPPORTED");
                        result=nodes.routeCommand(request,principal);
                        if (result==null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                    }
                    json(exchange,request.ddlReview() && !result.containsKey("reviewPending")?200:202,result);
                } else if ("structure".equals(parts[6])) {
                    var request = structureRequest(exchange,parts[5]);
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantRecovery(principal,session,request,connections));
                } else if ("capture-exclusions".equals(parts[6])) {
                    var query=nodeQuery(exchange.getRequestURI().getRawQuery());
                    var request=TaskRequest.of(TaskRequest.Kind.CAPTURE_EXCLUSIONS,parts[5]);
                    request.cursor=query.getOrDefault("after","");
                    request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantRecovery(principal,session,request,connections));
                } else if ("capture-recovery".equals(parts[6])) {
                    var request = TaskRequest.of(TaskRequest.Kind.CAPTURE_RECOVERY,parts[5]);
                    request.quickReview = "return=minimal".equals(singleHeader(exchange,"Prefer"));
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantRecovery(principal,session,request,connections,request.quickReview));
                } else if ("configuration".equals(parts[6])) {
                    var query = pageQuery(exchange.getRequestURI().getRawQuery(),128,"CONFIG_HISTORY_INVALID",List.of("after"));
                    var request = TaskRequest.of(TaskRequest.Kind.CONFIG_HISTORY,parts[5]);
                    request.cursor = query.get("after");
                    json(exchange,200,nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantConfiguration(principal,session,parts[5],request.cursor,connections));
                } else if ("tuning".equals(parts[6])) {
                    var request = taskTuningRequest(exchange,parts[5]);
                    if (nodes.hasSharedTenantTasks()) {
                        if (!session.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                        request.validate();
                        var receipt = nodes.routeCommand(request,principal);
                        if (receipt == null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                        json(exchange,202,receipt);
                    } else json(exchange,200,tasks.tenantTaskTuning(principal,session,request,connections));
                } else if ("actions".equals(parts[6])) {
                    var input=body(exchange);
                    var request=taskActionRequest(exchange,parts[5],input);
                    var audited = auditScope.get();
                    if (audited != null && (request.routineControl() || TaskRequest.archivalAction(request.action) || TaskService.tenantReviewAction(request.action)))
                        audited.begin.action = AuditSearch.TASK_REQUEST_PREFIX + request.action;
                    if (nodes.hasSharedTenantTasks()) {
                        if (!session.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                        if (!request.routineControl() && !request.tenantArchival() && !request.tenantValidationCommand()) throw new SecurityException("FORBIDDEN");
                        var receipt = nodes.routeCommand(request,principal);
                        if (receipt == null) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                        json(exchange,202,receipt);
                    } else json(exchange,202,tasks.tenantTaskAction(principal,session,request,connections));
                } else if (method.equals("POST") && "diagnostics".equals(parts[6])) {
                    var request = TaskRequest.of(TaskRequest.Kind.DIAGNOSTICS_CLEANUP,parts[5]);
                    request.diagnosticSince = diagnosticCleanupCutoff(exchange);
                    json(exchange,200,tasks.tenantTaskCleanup(principal,session,request));
                } else {
                    boolean download = "diagnostic-bundle".equals(parts[6]);
                    var request = "metrics".equals(parts[6]) ? taskMetricsRequest(exchange,parts[5])
                            : taskDiagnosticsRequest(exchange,parts[5],download,!download);
                    var page = nodes.hasSharedTenantTasks() ? nodes.tenantObservation(request,principal,session)
                            : tasks.tenantTaskTelemetry(principal,session,request,connections);
                    if (download) headers.set("Content-Disposition","attachment; filename=diagnostics.json");
                    json(exchange,200,page);
                }
                return;
            }
            if (tenantSettingsPath(path) && (method.equals("GET") || method.equals("PUT"))) {
                var login = cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN;
                if (login == null) throw new SecurityException("FORBIDDEN");
                String tenant = path.split("/")[3];
                if (method.equals("GET")) {
                    var settings = tasks.tenantSettings(principal,login,tenant);
                    filterGrantChoices(settings.get("resourceChoices"));
                    json(exchange,200,settings);
                } else {
                    var input = body(exchange);
                    if (!input.isObject() || input.has("authenticatedBy")) throw new IllegalArgumentException("TENANT_INVALID");
                    ((com.fasterxml.jackson.databind.node.ObjectNode)input).put("authenticatedBy",login.name());
                    var result = tasks.mutateAccounts(TenantDirectory.SETTINGS,tenant,input,
                            singleHeader(exchange,"X-Request-ID"),principal,nodes);
                    json(exchange,200,Map.of("revision",result.get("revision"),"replayed",result.get("replayed")));
                }
                return;
            }
            if (tenantSessionPath(path) && method.equals("GET")) {
                json(exchange,200,tasks.tenantSession(principal,
                        cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN,
                        path.substring(path.lastIndexOf('/')+1),singleHeader(exchange,"X-Authorization-Revision")));
                return;
            }
            if (path.equals("/api/session/tenants") && method.equals("GET")) {
                json(exchange,200,tasks.tenantDirectory(principal,
                        cookieAuth ? BrowserSessions.loginMethod(cookieId) : TenantDirectory.Login.TOKEN,false));
                return;
            }
            if (path.equals("/api/platform/tenants") && method.equals("GET")) {
                json(exchange,200,tasks.tenantDirectory(principal,null,true));
                return;
            }
            if (path.matches("/api/platform/tenants/[a-z0-9][a-z0-9_-]{0,63}") && method.equals("PUT")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                accountMutation(exchange,TenantDirectory.SAVE,path.substring(path.lastIndexOf('/')+1),
                        200,principal,cookieAuth?browser:null,cookieId);
                return;
            }
            if (path.equals("/api/oidc/settings")) {
                if (!principal.administers()) { error(exchange,403,"FORBIDDEN"); return; }
                if (!tasks.ratisManagedAccess() && tasks.localOidcSettings() == null) { error(exchange,404,"NOT_FOUND"); return; }
                if (method.equals("GET")) {
                    json(exchange,200,tasks.ratisManagedAccess() ? tasks.ratisProviderView() : tasks.oidcProviderView(principal));
                    return;
                }
                if (method.equals("PUT")) {
                    var input = body(exchange);
                    String request = singleHeader(exchange, "X-Request-ID");
                    json(exchange,200,tasks.ratisManagedAccess() ? tasks.configureRatisProvider(input,request,principal)
                            : tasks.configureLocalOidc(input,request,principal));
                    return;
                }
                error(exchange,405,"METHOD_NOT_ALLOWED");
                return;
            }
            if(path.equals("/api/accounts")||path.startsWith("/api/accounts/")){
                if (!principal.administers() && !accountMembershipRoute(principal, path, method))
                    throw new SecurityException("FORBIDDEN");
                if(path.equals("/api/accounts")&&method.equals("GET")){
                    var accounts = tasks.accountView(principal);
                    filterTenantResources(accounts);
                    if (principal.administers())
                        accounts.put("browserSessionPolicy", browserSessionPolicy.view(browserSessionPolicy.current()));
                    json(exchange,200,accounts);return;
                }
                if(path.equals("/api/accounts/activate")&&method.equals("POST")){json(exchange,200,tasks.mutateAccounts("ACTIVATE",null,body(exchange),exchange.getRequestHeaders().getFirst("X-Request-ID"),principal));return;}
                if(path.equals("/api/accounts")&&method.equals("POST")){
                    accountMutation(exchange,"CREATE",null,201,principal,cookieAuth?browser:null,cookieId);
                    return;
                }
                if (path.matches("/api/accounts/system-roles/(ADMIN|AUDITOR|MEMBER)") && method.equals("PUT")) {
                    accountMutation(exchange,"SYSTEM_MEMBERS_SAVE",path.substring(path.lastIndexOf('/')+1),200,principal,cookieAuth?browser:null,cookieId);
                    return;
                }
                if (path.matches("/api/accounts/roles/[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                        && Set.of("PUT", "DELETE").contains(method)) {
                    String action = method.equals("PUT") ? "ROLE_SAVE" : "ROLE_DELETE";
                    accountMutation(exchange,action,path.substring(path.lastIndexOf('/') + 1),200,principal,cookieAuth?browser:null,cookieId);
                    return;
                }
                String[] accountPath=path.split("/");
                if(accountPath.length>=4&&accountPath[3].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")){
                    String action=accountPath.length==4&&method.equals("PUT")?"UPDATE":accountPath.length==4&&method.equals("DELETE")?"DELETE":accountPath.length==5&&accountPath[4].equals("token")&&method.equals("POST")?"TOKEN":null;
                    if (accountPath.length == 5 && accountPath[4].equals("organization-login-recovery") && method.equals("POST"))
                        action = AccountDirectory.RECOVER_ORGANIZATION_LOGIN;
                    if(accountPath.length==5&&accountPath[4].equals("external-identity"))
                        action=switch(method){case "PUT" -> "EXTERNAL_BIND";case "DELETE" -> "EXTERNAL_REVOKE";default -> null;};
                    if (accountPath.length == 5 && accountPath[4].equals("grants") && method.equals("PUT"))
                        action = "DIRECT_GRANTS_SAVE";
                    if (accountPath.length == 5 && accountPath[4].equals("memberships") && method.equals("PUT"))
                        action = "MEMBERSHIPS_SAVE";
                    if (tasks.ratisManagedAccess() && accountPath.length == 5 && accountPath[4].equals("password")
                            && method.equals("POST")) action = "PASSWORD";
                    if(action!=null){accountMutation(exchange,action,accountPath[3],200,principal,cookieAuth?browser:null,cookieId);return;}
                }
                error(exchange,404,"NOT_FOUND");return;
            }
            if (path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/file-preview")) {
                if (!Set.of("GET", "POST").contains(method)) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
                fileWorkspacePreview(exchange, path.split("/")[3], method, principal);
                return;
            }
            if (method.equals("GET") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/file-preview/executors")) {
                filePreviewExecutors(exchange, path.split("/")[3], principal);
                return;
            }
            if (path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:query-profile(?:/readers)?|query-catalog|query(?:/cancel|/history|/native|/replacement-preview)?)")) {
                handleConnectionQuery(exchange, path.substring("/api/connections/".length()), method, principal,
                        principal.administers() ? null : tasks.queryReaderAccess(principal));
                return;
            }
            if (method.equals("GET") && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/metrics")) {
                taskWorkspaceHistory(exchange, path.split("/")[3], principal);
                return;
            }
            // Routed requests check the task's owner. The node serving this HTTP request may differ.
            if (path.startsWith("/api/tasks/") && control.localOnly() && !nodes.ratisTaskRouting() && !tasks.nodeAllowed(principal)) {
                error(exchange, 404, "TASK_NOT_FOUND");
                return;
            }
            if (path.equals("/api/task-connection-options") && method.equals("GET")) {
                var actor = tasks.currentPrincipal(principal);
                if (!canCreateTask(actor)) throw new SecurityException("FORBIDDEN");
                var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160,
                        "CONNECTION_PAGE_INVALID", List.of("after", "limit"));
                try {
                    var scope = actor.grants.scope(AccountGrants.Permission.CONNECTION_USE);
                    var bindings = connections.delegatedBindings(query.getOrDefault("after", ""),
                            Integer.parseInt(query.getOrDefault("limit", "20")),row -> scope.contains(row.id()));
                    if (nodes.supportsDelegatedTaskPlacement()) {
                        var response = new LinkedHashMap<String, Object>();
                        response.put("connections", bindings.connections());
                        response.put("next", bindings.next());
                        response.put("executors", nodes.delegatedTaskExecutors(actor));
                        json(exchange, 200, response);
                    } else json(exchange, 200, bindings);
                } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
                return;
            }
            if (path.equals("/api/tasks/delegated") && method.equals("POST")) {
                if (!canCreateTask(principal)) throw new SecurityException("FORBIDDEN");
                JsonNode input = body(exchange);
                String owner = null;
                if (nodes.supportsDelegatedTaskPlacement()) {
                    owner = ConnectionRegistry.text(input, "ownerNodeId", 64, false);
                    if (input instanceof com.fasterxml.jackson.databind.node.ObjectNode object) object.remove("ownerNodeId");
                }
                var request = DelegatedTaskCreation.read(input);
                var audit = auditScope.get();
                if (audit != null) {
                    audit.begin.subjectId = request.id();
                    audit.begin.taskId = request.id();
                }
                String requestId = singleHeader(exchange, "X-Request-ID");
                if (owner == null) {
                    json(exchange, 201, tasks.createDelegated(request, requestId, principal, connections));
                } else {
                    var command = TaskRequest.of(TaskRequest.Kind.CREATE, request.id());
                    command.requestId = requestId;
                    command.ownerNodeId = owner;
                    command.delegatedCreation = request;
                    json(exchange, 202, nodes.routePlacement(command, principal));
                }
                return;
            }
            if (path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/creator-access") && method.equals("DELETE")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                JsonNode input = body(exchange);
                if (!input.isObject() || input.size() != 1) throw new IllegalArgumentException("DELEGATED_TASK_REQUEST_INVALID");
                String task = path.split("/")[3];
                var result = standaloneAuthorization
                        ? tasks.revokeTaskCreator(task, ConnectionRegistry.text(input, "expectedRevision", 36, false), principal)
                        : nodes.revokeRatisTaskCreator(task, ConnectionRegistry.text(input, "expectedRevision", 64, false), principal);
                json(exchange, 200, result);
                return;
            }
            if (connectionProbeRoute(path, method)) {
                testSavedConnection(exchange, path.split("/")[3], principal,null);
                return;
            }
            if (connectionRoleConfigurationRoute(path, method)) {
                configureSavedConnectionRole(exchange, path.split("/")[3], principal);
                return;
            }
            if (connectionCredentialRoute(path, method)) {
                rotateConnectionCredential(exchange, path.split("/")[3], principal);
                return;
            }
            if (path.equals("/api/managed-files") || path.startsWith("/api/managed-files/")) {
                if (!principal.administers()) throw new SecurityException("FORBIDDEN");
                handleManagedFiles(exchange, method, path, principal,AccountGrants.ResourceScope.ALL);
                return;
            }
            if (!principal.administers() && (path.equals("/api/connections") && method.equals("POST")
                    || path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/metadata") && method.equals("PUT")
                    || method.equals("POST") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:archive|restore)"))) {
                delegatedConnection(exchange, path, method, principal);
                return;
            }
            if (tenantWriteRoute(path,method)) {
                if (!tasks.requiresTenant(principal) || !standaloneAuthorization && !nodes.workspaceWriteRouting())
                    throw new SecurityException("FORBIDDEN");
                var parts = path.split("/",5);
                var scope = new TenantDirectory.SessionScope(parts[3],cookieAuth ? BrowserSessions.loginMethod(cookieId)
                        : TenantDirectory.Login.TOKEN,singleHeader(exchange,"X-Authorization-Revision"));
                var actor = tasks.workspaceActor(tasks.currentPrincipal(principal),scope);
                try (var work = tasks.reserveTenantWork(principal,scope.tenant(),null)) {
                    workspaceWrite(exchange,"/api/"+parts[4],method,actor);
                }
                return;
            }
            if (method.equals("GET") && path.equals(WORKSPACE_WRITE_CONNECTIONS) || path.matches(WORKSPACE_WRITE_ROUTE)) {
                workspaceWrite(exchange,path,method,tasks.currentPrincipal(principal));
                return;
            }
            if (taskTuningRoute(path, method)) {
                String task = path.split("/")[3];
                if (!principal.task(task)) throw new NoSuchElementException("TASK_NOT_FOUND");
                if (!principal.operatesTask(task)) throw new SecurityException("FORBIDDEN");
                var request = taskTuningRequest(exchange,task);
                invokeRatisOrLocal(exchange, request, principal, 200);
                return;
            }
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
                var result = control.invoke(request, principal);
                var remote = nodes.remoteCreatorTasks(principal);
                if (!remote.isEmpty()) {
                    var listed = new ArrayList<Object>((List<?>) result.get("tasks"));
                    listed.addAll(remote);
                    result = new LinkedHashMap<>(result);
                    result.put("tasks", listed);
                }
                json(exchange, 200, result);
                return;
            }
            if (path.equals("/api/connection-products") && method.equals("GET")) {
                if (!principal.administers()) {
                    if (!canCreateConnection(tasks.currentPrincipal(principal))) throw new SecurityException("FORBIDDEN");
                    delegatedProducts(exchange);
                    return;
                }
                boolean queryAvailable = connectionQuery != null && principal.node(tasks.workspaceMetricsNodeId());
                var products = ConnectionRegistry.products().stream().map(product -> {
                    var view = new LinkedHashMap<>(product);
                    view.put("connectionQuery", queryAvailable && connectionQuery.supports(String.valueOf(product.get("id"))) ? "LOCAL_SQL" : "UNAVAILABLE");
                    String kind = String.valueOf(product.get("id"));
                    var cursor = queryAvailable ? MessageWorkspace.example(kind) : null;
                    if (cursor!=null) view.put("messageCursor",cursor);
                    if (queryAvailable && MessageWorkspace.streamCatalog(kind)) view.put("streamCatalog",true);
                    if (queryAvailable && MessageWorkspace.hasDirectory(kind)) view.put("messageDirectory",true);
                    view.put("nativeSql", queryAvailable && NativeSqlWorkspace.supports(kind));
                    if (queryAvailable && NativeSqlWorkspace.supports(kind) && WorkspaceExtensions.local().estimate(kind)!=null)
                        view.put("sqlEstimate",true);
                    if (workspaceWrites!=null && WorkspaceExtensions.local().planner(kind)!=null)
                        view.put("databaseGrants",true);
                    var editorDialect = JdbcWorkspaces.editorDialect(kind);
                    if (editorDialect != null) view.put("sqlEditorDialect", editorDialect.name());
                    var hints = JdbcWorkspaces.completionProfile(kind);
                    if (hints != null) view.put("sqlCompletion", hints);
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
                boolean localAllowed = principal.node(tasks.workspaceMetricsNodeId());
                if (!nodes.filePreviewsRouted() || localAllowed) requireQueryNode(principal);
                if (connectionQuery == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
                var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160,
                        "CONNECTION_QUERY_INVALID", List.of("after", "limit"));
                var result = connectionQuery.readerPage(query.getOrDefault("after", ""),
                        Integer.parseInt(query.getOrDefault("limit", "20")), tasks.queryReaderAccess(principal),
                        localAllowed, localAllowed || nodes.filePreviewsRouted());
                json(exchange, 200, new ConnectionQueryProfiles.Page(result.connections(), result.next(), nodes.filePreviewsRouted()));
                return;
            }
            if (path.equals("/api/connection-status") && method.equals("GET")) {
                if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
                var actor = tasks.currentPrincipal(principal);
                if (!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
                var query = connectionPageQuery(exchange);
                ConnectionRegistry.Page page;
                boolean canRouteTests;
                try {
                    var scope = actor.grants.scope(AccountGrants.Permission.CONNECTION_READ);
                    String accountKey = tasks.queryReaderKey(actor), after = query.getOrDefault("after", "");
                    int limit = Integer.parseInt(query.getOrDefault("limit", "20"));
                    var filters = ConnectionRegistry.Filters.read(query);
                    var controlScope = supportsConnectionDelegation() ? actor.grants.scope(AccountGrants.Permission.CONNECTION_CONTROL)
                            : AccountGrants.ResourceScope.EMPTY;
                    var archiveScope = supportsConnectionDelegation()
                            ? actor.grants.scope(AccountGrants.Permission.CONNECTION_ARCHIVE) : AccountGrants.ResourceScope.EMPTY;
                    var credentialScope = supportsConnectionDelegation()
                            ? actor.grants.scope(AccountGrants.Permission.CONNECTION_CREDENTIAL_ROTATE)
                            : AccountGrants.ResourceScope.EMPTY;
                    var testScope = supportsConnectionDelegation() ? actor.grants.scope(AccountGrants.Permission.CONNECTION_TEST)
                            : AccountGrants.ResourceScope.EMPTY;
                    var configScope = supportsConnectionDelegation() ? actor.grants.scope(AccountGrants.Permission.CONNECTION_CONFIGURE)
                            : AccountGrants.ResourceScope.EMPTY;
                    page = actor.managedNavigation() || scope.available() || controlScope.available() || archiveScope.available()
                            || credentialScope.available() || testScope.available() || configScope.available()
                            ? connections.scopedStatusPage(accountKey, after, limit, actor.nodeIds,
                            filters, scope, controlScope, archiveScope, credentialScope, testScope, configScope, supportsConnectionDelegation())
                            : connections.statusPage(accountKey, after, limit, actor.nodeIds, filters);
                    canRouteTests = nodes.supportsDelegatedTaskPlacement()
                            && page.connections().stream().anyMatch(connection -> connection.containsKey("probeRoles"));
                } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
                tasks.currentPrincipal(actor);
                if (canRouteTests) {
                    var data = new LinkedHashMap<String, Object>();
                    data.put("connections", page.connections());
                    data.put("next", page.next());
                    data.put("probeExecutors", nodes.delegatedTaskExecutors(actor));
                    json(exchange, 200, data);
                } else json(exchange, 200, page);
                return;
            }
            if (method.equals("POST") && path.matches("/api/v1/connections/[a-z0-9][a-z0-9._-]{0,63}/messages")) {
                browseMessages(exchange,path.split("/")[4],principal);
                return;
            }
            if (method.equals("POST") && path.matches("/api/v1/connections/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/sql/submit")) {
                submitWorkspaceBatch(exchange,path.split("/")[4],principal);
                return;
            }
            if (method.equals("POST") && path.matches("/api/v1/connections/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/sql/preview")) {
                previewWorkspaceBatch(exchange,path.split("/")[4],principal);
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
                        if (supportsConnectionDelegation() && method.equals("DELETE") && id.endsWith("/creator-access")) {
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            var input = body(exchange);
                            Map<String, Object> changed;
                            synchronized (tasks) {
                                var actor = tasks.currentPrincipal(principal);
                                if (!actor.administers()) throw new SecurityException("FORBIDDEN");
                                changed = connections.revokeCreatorAccess(connectionId, input, tasks.guardManagedAccess(actor));
                            }
                            auditConnectionVersion(connectionId, (String) changed.get("revision"));
                            json(exchange, 200, changed);
                            return;
                        }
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
                        if (method.equals("GET") && id.endsWith("/metrics")) {
                            String connectionId = id.substring(0, id.lastIndexOf('/'));
                            connections.get(connectionId);
                            connectionHistory(exchange,connectionId);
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
                            var input = body(exchange);
                            var saved = connections.save(id, input);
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
                var created = placement == null ? control.invoke(request, principal) : placement;
                var audited = auditScope.get();
                if (audited != null && created.getOrDefault("taskId", created.get("id")) instanceof String id
                        && id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) audited.begin.taskId = id;
                json(exchange, placement == null && control.localOnly() ? 201 : 202, created);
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
            if(parts.length>=4&&parts[1].equals("api")&&parts[2].equals("tasks")&&!principal.task(parts[3])){error(exchange,404,"TASK_NOT_FOUND");return;}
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
                        JsonNode document = Model.JSON.valueToTree(configuration.get("config"));
                        String yaml = WorkerJdbcTrust.required(document)
                                ? ConfigurationDocuments.referenceYaml(document, connections)
                                : ConfigurationDocuments.portableYaml(document, id);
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
                TaskRequest request=taskDiagnosticsRequest(exchange,parts[3],false,true);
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
                var request = ddlRequest(exchange,parts[3],parts[5],ddlRoute);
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
                invokeRatisOrLocal(exchange, structureRequest(exchange,parts[3]), principal, 200);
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
                if(!principal.operatesTask(parts[3])||
                        !principal.administers()&&!Arrays.asList("CHECK","START","STOP","PAUSE","RESUME","RESUME_TARGET").contains(action)){error(exchange,403,"FORBIDDEN");return;}
                var request=taskActionRequest(exchange,parts[3],body);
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
                case FORBIDDEN, READ_ONLY -> 403;
                case PROFILE_UNAVAILABLE, PROFILE_REJECTED, TRUST_REJECTED, ALREADY_RUNNING, CANCELLED, NOT_RUNNING -> 409;
                case BUSY -> 429;
                case AUDIT_UNAVAILABLE -> 503;
                case TIMEOUT -> 504;
                default -> 500;
            };
            error(exchange,status,failure.getMessage());
        }
        catch(NoSuchElementException e){
            String path = requestPath(exchange);
            error(exchange,404,Set.of("WORKSPACE_METRICS_NO_LOCAL_SERIES","TASK_ROLE_NOT_FOUND").contains(Objects.toString(e.getMessage(),"")) ? e.getMessage()
                    : path.startsWith("/api/connections/") || "CONNECTION_NOT_FOUND".equals(e.getMessage()) ? "CONNECTION_NOT_FOUND"
                    : path.startsWith("/api/accounts") || path.startsWith("/api/connection-access/") ? "ACCOUNT_NOT_FOUND" : "TASK_NOT_FOUND");
        }
        catch(SecurityException e){error(exchange,403,"FORBIDDEN");}
        catch(IllegalArgumentException e){
            String message=e.getMessage();
            boolean known=message!=null&&("TASK_TUNING_INVALID".equals(message)||"DELEGATED_TASK_REQUEST_INVALID".equals(message)||"TASK_PLACEMENT_INVALID".equals(message)||"TASK_DELETE_CONFIRMATION_REQUIRED".equals(message)||"OIDC_CONFIG_INVALID".equals(message)||"SESSION_LIMITS_INVALID".equals(message)||"TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED".equals(message)||message.matches("(CONFIG_BACKUP|CONNECTION|CORRECTION|CROSS_DATABASE_ROUTE|HANDOFF|MATERIALIZED_RECOVERY|MANAGED_FILE|NODE_SETTINGS|RATIS_RECOVERY|RATIS_SETTINGS|STRUCTURE|WORKSPACE_WRITE|WORKSPACE_METRIC|WORKSPACE_METRICS)_[A-Z_]+")
                    ||(requestPath(exchange).startsWith("/api/accounts")
                    || requestPath(exchange).equals("/api/setup"))&&message.matches("(ACCOUNT|RATIS_SETUP|TASK_ROLE)_[A-Z_]+"));
            error(exchange,400,known||LegacyJdbcOperations.publicError(message)||SourceDdlRoutes.publicError(message)||LegacyMessageTaskRoutes.INSTALLED.stream().anyMatch(profile -> profile.publicCode(message))
                    ||io.github.rivomesh.cdc.BrokerMessageBindings.publicConfigurationCode(message)
                    ||io.github.rivomesh.cdc.MessageConnectors.configurationCode(message)
                    || MountedFileWorkspace.errorCode(message) || NativeSnapshotWorkspace.publicCode(message)
                    || "WORKSPACE_BATCH_INVALID".equals(message) || "WORKSPACE_RESULT_INVALID".equals(message)
                    || "DATA_WORKSPACE_REQUEST_INVALID".equals(message) ? message : "REQUEST_INVALID");
        }
        catch(com.fasterxml.jackson.core.JsonProcessingException e){error(exchange,400,"CONFIG_INVALID");}
        catch(Exception e){error(exchange,500,TaskService.safeCode(e));}
        finally{auditScope.remove();if(!streaming)exchange.close();}
    }
    private static final class Subscription extends AbstractReceiveListener {
        final CompletableFuture<Boolean> authorized = new CompletableFuture<>();
        final BrowserSessions.Session session;
        final WebSocketChannel channel;
        volatile boolean tasks;
        Subscription(WebSocketChannel channel, BrowserSessions.Session session) {
            this.channel = channel;
            this.session = session;
        }
        @Override protected long getMaxTextBufferSize() { return 256; }
        @Override protected long getMaxBinaryBufferSize() { return 1; }
        @Override protected void onFullTextMessage(WebSocketChannel channel, BufferedTextMessage message) throws IOException {
            String value = message.getData();
            if (!authorized.isDone()) {
                authorized.complete(session != null && BrowserSessions.csrf(session, value));
            } else if ("tasks".equals(value) || "alerts".equals(value)) {
                tasks = "tasks".equals(value);
            } else channel.close();
        }
    }

    private void upgrade(HttpServerExchange raw, String credential, AccessControl.Principal actor, BrowserSessions.Session browser, TenantDirectory.SessionScope scope) throws Exception {
        WebSocketConnectionCallback callback = (handshake, channel) -> {
            var subscription = new Subscription(channel, browser);
            channel.getReceiveSetter().set(subscription);
            channel.resumeReceives();
            Thread.startVirtualThread(() -> {
                try (channel) {
                    if (subscription.authorized.orTimeout(5,TimeUnit.SECONDS).exceptionally(f -> false).join()) {
                        stream(null, subscription, credential, actor, scope);
                        if (channel.isOpen() && !channel.isCloseFrameSent() && !channel.isCloseFrameReceived())
                            WebSockets.sendCloseBlocking(1000, "", channel);
                    }
                } catch (IOException ignored) {
                    // Peer disconnected.
                } finally { streams.release(); }
            });
        };
        new WebSocketProtocolHandshakeHandler(callback).handleRequest(raw);
        if (raw.getStatusCode() != 101) streams.release();
    }

    private boolean platformNodeAlerts(AccessControl.Principal actor) {
        return actor.tenantMode && actor.administers() && actor.readsNodes();
    }

    private void stream(OutputStream output, Subscription socket, String credential, AccessControl.Principal actor, TenantDirectory.SessionScope scope) {
        try {
            boolean subscribed = false;
            boolean platform = platformNodeAlerts(actor);
            if (actor.tenantMode && scope == null && !platform) return;
            boolean inboxEnabled = !platform && (standaloneAuthorization || routedInbox != null) && workspaceWrites != null;
            long revision = -1, expiry = Long.MAX_VALUE;
            List<WorkspaceWrites.Notice> previous = null;
            Set<String> previousReads = null;
            Map<String, TaskService.ConsoleTask> versions = null;
            List<String> faults = null;
            Map<String, String> nodeStates = null;
            boolean unavailableInbox = false;
            List<ManagedFiles.CertificateAlert> certificates = null;
            long runningWorkers = -1;
            int taskCount = -1;
            int tick = 0;
            while (!closed.get() && (socket == null || socket.channel.isOpen())) {
                var session = sessions.find(credential);
                var authenticated = session == null ? null : tasks.browserSessionPrincipal(actor.id, actor.browserSecurityRevision);
                if (authenticated == null || !Objects.equals(actor.authorizationRevision, authenticated.authorizationRevision)
                        || sessions.permissionRefreshRequired(credential, authenticated)
                        || session.oidcSession != null && tick >= 15) {
                    sendEvent(output, socket, Map.of("reauth",true));
                    return;
                }
                var current = scope == null ? authenticated : tasks.tenantActor(authenticated,scope.tenant(),scope.login());
                TaskService.TenantStream tenant;
                try {
                    tenant = scope == null ? null : tasks.tenantStream(current,scope);
                } catch (SecurityException | TaskService.Conflict revoked) {
                    sendEvent(output,socket,Map.of("reauth",true));
                    return;
                }
                var recipient = tenant == null ? current : tenant.inbox();
                var event = new LinkedHashMap<String,Object>();
                if (tick == 0) event.put("ready",true);
                if ((!current.tenantMode && current.administers() || tenant != null && tenant.files().available()) && managedFiles != null && tick % 6 == 0) {
                    var warnings = managedFiles.certificateAlerts(java.time.Instant.now(),
                            tenant == null ? AccountGrants.ResourceScope.ALL : tenant.files());
                    if (!warnings.equals(certificates)) event.put("certificates", warnings);
                    certificates = warnings;
                }
                Map<String, TaskService.ConsoleTask> next = !platform && tasks.nodeAllowed(current) ? tasks.consoleSnapshot() : Map.of();
                if (platform && standaloneAuthorization && tasks.nodeAllowed(current)) {
                    var local = tasks.consoleSnapshot();
                    if (versions != local) {
                        versions = local;
                        var observations = tasks.nodeObservations();
                        long running = observations.stream().filter(task -> "RUNNING".equals(task.workerState)).count();
                        if (taskCount != observations.size() || runningWorkers != running) event.put("nodes",true);
                        taskCount = observations.size();
                        runningWorkers = running;
                    }
                }
                if (!standaloneAuthorization && tenant != null) {
                    next = nodes.tenantAlerts(current,tenant.tasks());
                } else if (!standaloneAuthorization && (current.readsNodes() || current.readsTasks())) {
                    next = new HashMap<>(next);
                    var states = nodes.consoleNodes(current, next);
                    if (!states.equals(nodeStates)) {
                        event.put("offline", states.keySet().stream().filter(id -> !"HEALTHY".equals(states.get(id))).toList());
                        event.put("nodes", true);
                        nodeStates = states;
                    }
                }
                if (!platform && current.readsTasks()) {
                    if (tenant != null) {
                        next = new HashMap<>(next);
                        next.keySet().removeIf(id -> !tenant.tasks().contains(id));
                    }
                    boolean requested = socket == null || socket.tasks;
                    if (requested && !subscribed) event.put("tasks",true);
                    subscribed = requested;
                    if (versions != next && !next.equals(versions)) {
                        if (subscribed && versions != null && changed(versions, next, current)) event.put("tasks",true);
                        var active = next.entrySet().stream().filter(e -> e.getValue().failed() && current.task(e.getKey()))
                                .map(Map.Entry::getKey).sorted().limit(100).toList();
                        if (!active.equals(faults)) event.put("faults", active);
                        faults = active;
                    }
                    versions = next;
                }
                boolean inbox = inboxEnabled && (recipient.administers() || canUseDelegatedWrites(recipient));
                long signal = !inbox ? -1 : routedInbox == null ? workspaceWrites.inboxRevision() : routedInbox.revision(recipient);
                if (inbox && (revision != signal || System.currentTimeMillis() >= expiry)) {
                    revision = signal;
                    List<WorkspaceWrites.Notice> items;
                    try {
                        items = routedInbox == null ? workspaceWrites.notifications(recipient) : routedInbox.notifications(recipient);
                    } catch (Exception unavailable) {
                        expiry = System.currentTimeMillis() + 12000;
                        unavailableInbox = true;
                        event.put("inboxUnavailable", true);
                        items = null;
                    }
                    if (items != null) {
                        expiry = items.stream().filter(n -> n.state() == WorkspaceWrites.State.PROPOSED
                                || n.state() == WorkspaceWrites.State.APPROVED)
                                .mapToLong(n -> java.time.Instant.parse(n.expiresAt()).toEpochMilli()).min().orElse(Long.MAX_VALUE);
                        var seen = routedInbox == null ? workspaceWrites.readNotices(recipient, items) : routedInbox.seen(recipient, items);
                        if (unavailableInbox || !items.equals(previous) || !seen.equals(previousReads)) {
                            unavailableInbox = false;
                            event.put("inbox", items);
                            event.put("seen", seen);
                        }
                        previousReads = seen;
                        previous = items;
                    }
                }
                if (!event.isEmpty() || tick % 6 == 0) {
                    if (current.tenantMode) {
                        var latest = tasks.browserSessionPrincipal(actor.id,actor.browserSecurityRevision);
                        if (sessions.find(credential) == null || latest == null
                                || !Objects.equals(actor.authorizationRevision,latest.authorizationRevision)) {
                            sendEvent(output,socket,Map.of("reauth",true));
                            return;
                        }
                    }
                    sendEvent(output, socket,event);
                }
                Thread.sleep(2000);
                tick++;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (IOException disconnected) {
            // Closing a tab or changing networks terminates the response.
        } catch (Exception unavailable) {
            // Reconnect with fresh credentials and a new directory snapshot.
            if (!closed.get()) System.getLogger(ConsoleServer.class.getName()).log(System.Logger.Level.WARNING,
                    "Realtime snapshot unavailable: " + unavailable.getClass().getSimpleName());
        }
    }

    private static boolean changed(Map<String, TaskService.ConsoleTask> before, Map<String, TaskService.ConsoleTask> after, AccessControl.Principal actor) {
        for (var id : before.keySet()) if (actor.task(id) && !Objects.equals(before.get(id), after.get(id))) return true;
        return after.keySet().stream().anyMatch(id -> actor.task(id) && !before.containsKey(id));
    }

    private static void sendEvent(OutputStream output, Subscription socket, Map<String,Object> event) throws IOException {
        if (socket != null) {
            WebSockets.sendTextBlocking(Model.JSON.writeValueAsString(event),socket.channel);
            return;
        }
        output.write(("data: " + Model.JSON.writeValueAsString(event) + "\n\n").getBytes(StandardCharsets.UTF_8));
        output.flush();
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
        String cookie = sessions.cookieId(exchange.getRequestHeaders().get("Cookie"), exchange.directOrigin);
        var existing = sessions.find(cookie);
        if (existing != null && !actor.id.equals(existing.principal.id)) {
            error(exchange,409,"AUTHENTICATION_CONFLICT");
            return;
        }
        var issued = sessions.create(actor,Long.MAX_VALUE,null,TenantDirectory.Login.PASSWORD);
        sessions.revoke(cookie);
        exchange.getResponseHeaders().set("Set-Cookie",sessions.credentialCookie(issued, exchange.directOrigin));
        json(exchange,200,consoleIdentity(issued.session.view(), issued.session.principal, BrowserSessions.loginMethod(issued.id)));
    }

    private void invokeRatisOrLocal(HttpExchange exchange, TaskRequest request, AccessControl.Principal actor,
                                            int localStatus) throws Exception {
        boolean changesTask = request.mutation();
        var audited = auditScope.get();
        if (audited != null && changesTask && request.kind == TaskRequest.Kind.ACTION && request.action != null
                && request.action.matches("[A-Z][A-Z0-9_]{0,79}") && request.taskId != null
                && request.taskId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            audited.begin.taskId = request.taskId;
            audited.begin.action = AuditSearch.TASK_REQUEST_PREFIX + request.action;
        }
        Map<String, Object> routed = changesTask ? nodes.routeCommand(request, actor) : nodes.routeOwnerQuery(request, actor);
        var result = routed == null ? control.invoke(request, actor) : routed;
        if (actor.administers() && request.kind == TaskRequest.Kind.VIEW) {
            var creator = nodes.ratisTaskCreator(request.taskId);
            if (creator != null) {
                result = new LinkedHashMap<>(result);
                result.put("creatorAccessActive", true);
                result.put("creatorAccessRevision", creator.revision());
            }
        }
        json(exchange, routed != null && changesTask ? 202 : localStatus, result);
    }

    private void accountMutation(HttpExchange exchange, String action, String subject, int status,
                                 AccessControl.Principal actor, BrowserSessions.Session browser, String cookieId) throws Exception {
        var input = body(exchange);
        for (var grant : input.path("grants")) {
            if ("WORKSPACE_WRITE_DIRECT".equals(grant.path("permission").asText()) && !nodes.browserPermissionRolloutReady())
                throw new TaskService.Conflict("WORKSPACE_WRITE_UPGRADE_REQUIRED");
        }
        var result = tasks.mutateAccounts(action, subject, input, singleHeader(exchange, "X-Request-ID"), actor, nodes);
        boolean role = action.equals("SYSTEM_MEMBERS_SAVE") || action.equals("ROLE_SAVE") || action.equals("ROLE_DELETE");
        if (browser != null && actor.administers() && !Boolean.TRUE.equals(result.get("replayed"))
                && (role || !actor.id.equals(result.get("subjectId")))) {
            try {
                var renewed = tasks.administratorAfterAccountMutation(actor, result.get("revision"));
                if (renewed != null && !Objects.equals(renewed.browserSecurityRevision, actor.browserSecurityRevision)) {
                    var issued = sessions.continueAfterAccountMutation(cookieId, browser, renewed);
                    exchange.getResponseHeaders().set("Set-Cookie", sessions.credentialCookie(issued, exchange.directOrigin));
                }
            } catch (TaskService.Conflict | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired failure) {
                // The mutation is committed. If a concurrent revocation won, normal sign-in is required.
                System.getLogger(ConsoleServer.class.getName()).log(System.Logger.Level.INFO,
                        "ACCOUNT_MUTATION_SESSION_CONTINUATION " + TaskService.safeCode(failure));
            }
        }
        filterTenantResources(result);
        json(exchange,status,result);
    }

    private Map<String, Object> consoleIdentity(Map<String, Object> identity, AccessControl.Principal actor,
                                                TenantDirectory.Login login) {
        identity.putAll(actor.view());
        if (actor.administers() && actor.tenantMode || tasks.platformAuditor(actor) || tasks.platformDelegate(actor)) {
            identity.keySet().retainAll(Set.of("id","role","displayName","authentication","csrfToken","expiresAt","permissions","nodeScope","nodeRuntimeScope"));
            if (actor.administers()) identity.put("permissions",AccountDirectory.PLATFORM_ADMIN_PERMISSIONS);
            identity.put("managedNavigation",true);
            identity.put("platformOnly",true);
            if (actor.administers() && nodes.clusterBrowserEntry()) identity.put("clusterBrowserEntry",true);
            if (actor.administers() && nodes.standaloneSettingsNode()!=null)
                identity.put("standaloneSettingsNode",nodes.standaloneSettingsNode());
            var navigation = new LinkedHashMap<String,Object>();
            tasks.tenantNavigation(navigation,actor.withoutPlatformGrants(),login);
            identity.put("platformTenants",navigation.get("tenantChoices"));
            if (platformNodeAlerts(actor)) {
                identity.put("realtime",true);
                identity.put("webSocket",true);
            }
            return identity;
        }
        tasks.tenantNavigation(identity,actor,login);
        if (identity.containsKey("tenantChoices")) {
            identity.put("permissions",List.of());
            identity.keySet().retainAll(Set.of("id","role","displayName","authentication","csrfToken",
                    "expiresAt","tenantChoices","managedTenants","permissions","connectionStatusAvailable"));
            boolean stream = standaloneAuthorization || tasks.ratisManagedAccess() && Boolean.TRUE.equals(identity.get("connectionStatusAvailable"));
            identity.put("realtime",stream);
            identity.put("webSocket",stream);
            identity.put("connectionStatusAvailable",Boolean.TRUE.equals(identity.get("connectionStatusAvailable")) && connections!=null);
            if (standaloneAuthorization) {
                identity.put("recoveryReview",tasks.failureReviewEnabled());
                identity.put("recoveryCommit",tasks.commitRecoveryEnabled());
                identity.put("recoverySkip",tasks.skipRecoveryEnabled());
            }
            if (standaloneAuthorization || tasks.ratisManagedAccess()) {
                identity.put("managedCaParameters",ConnectionRegistry.managedCaParameters());
                identity.put("managedBrokerCaSchemes",io.github.rivomesh.api.BrokerCa.BROKER_TLS);
            }
            return identity;
        }
        identity.put("realtime", true);
        identity.put("webSocket", true);
        identity.put("nodeId", tasks.nodeId());
        identity.put("nodeRole", tasks.nodeRole());
        identity.put("taskControlScope", control.localOnly() ? "LOCAL" : "GLOBAL");
        if (actor.administers() && nodes.clusterBrowserEntry()) identity.put("clusterBrowserEntry",true);
        if (nodes.ratisTaskRouting()) identity.put("ratisTaskCommands", true);
        if (nodes.workspaceWriteRouting() && (actor.administers() || canUseDelegatedWrites(actor))) {
            identity.put("workspaceWritesRouted", true);
            identity.put("workspaceWritesAvailable", true);
        } else if (canListDelegatedWrites(actor)) identity.put("workspaceWritesAvailable", true);
        if (managedFiles != null && actor.administers()) {
            identity.put("managedFilesAvailable", true);
            identity.put("managedCaParameters", ConnectionRegistry.managedCaParameters());
            identity.put("managedBrokerCaSchemes", io.github.rivomesh.api.BrokerCa.BROKER_TLS);
        }
        if (canCreateConnection(actor)) identity.put("connectionCreateAvailable", true);
        if (canCreateTask(actor)) {
            identity.put("delegatedTaskCreateAvailable", true);
            if (nodes.supportsDelegatedTaskPlacement()) identity.put("delegatedTaskCluster", true);
        }
        if (!actor.administers() && !actor.grants.empty()) identity.put("managedNavigation", true);
        if (Boolean.TRUE.equals(identity.get("managedNavigation"))) {
            if (connectionQuery != null && actor.readsWorkspace()) identity.put("connectionQueryAvailable", true);
            if (managedConnectionDirectory(actor)) identity.put("connectionStatusAvailable", true);
            return identity;
        }
        if (PlatformConfig.Role.AUDITOR.name().equals(identity.get("role"))) return identity;
        if (nodes.standaloneSettingsNode() != null && identity.get("permissions") instanceof List<?> permissions
                && permissions.contains("ACCOUNT_ADMIN")) identity.put("standaloneSettingsNode", nodes.standaloneSettingsNode());
        if (nodes.dynamicVoters()) identity.put("ratisDynamicVoters", true);
        for (var profile : LegacyMessageTaskRoutes.INSTALLED) profile.sessionCapabilities(nodes, identity);
        identity.put("recoveryReview", tasks.failureReviewEnabled());
        identity.put("recoveryCommit", tasks.commitRecoveryEnabled());
        identity.put("recoverySkip", tasks.skipRecoveryEnabled());
        if (connectionQuery != null) identity.put("connectionQueryAvailable", true);
        if (connections != null && !agentOnly) identity.put("sqlWorkspaceAvailable", true);
        if (workspaceWrites != null && actor.administers()) identity.put("workspaceWritesAvailable", true);
        if (connections != null) identity.put("connectionStatusAvailable", true);
        return identity;
    }

    private OidcContext oidcContext() throws IOException {
        if (oidc != null) return new OidcContext(oidc,null);
        var provider = tasks.oidcProvider();
        var browserOrigin = tasks.oidcSessions();
        if (provider == null || !provider.enabled() || !OidcBrowserLogin.validBrowserOrigin(browserOrigin, standaloneAuthorization)) return null;
        var local = tasks.localOidcSettings();
        return new OidcContext(new OidcBrowserLogin(provider.settings(), browserOrigin,
                local == null ? nodes.oidcState() : local, local == null ? ratisOidcCipher : local.cipher(false),
                provider.revision(), oidcTransport, java.time.Clock.systemUTC(), standaloneAuthorization), provider.revision());
    }

    private void requireCurrentOidc(OidcContext context) {
        if (context.revision() == null) return;
        var provider = tasks.oidcProvider();
        if (provider == null || !provider.enabled() || !context.revision().equals(provider.revision())) {
            throw new OidcBrowserLogin.Denied();
        }
    }

    private void oidcLogin(HttpExchange exchange,String path,String method)throws Exception {
        OidcContext context = oidcContext();
        if(context==null){error(exchange,404,"NOT_FOUND");return;}
        boolean start=OidcBrowserLogin.START.equals(path);
        if (exchange.directOrigin != null) {
            if (!start || !method.equals("GET") || exchange.getRequestURI().getRawQuery() != null) {
                error(exchange,403,"ORIGIN_REJECTED");
                return;
            }
            // Start on the registered host so it owns both the binding and the callback cookie.
            exchange.getResponseHeaders().set("Location", sessionConfig.publicAddress().publicUrl(OidcBrowserLogin.START));
            exchange.sendResponseHeaders(302, -1);
            return;
        }
        boolean post = !start && method.equals("POST") && context.client().usesPostCallback();
        boolean get = method.equals("GET") && (start || !context.client().usesPostCallback() || context.client().nativeMaxKeyToken());
        if (!post && !get) { error(exchange,405,"METHOD_NOT_ALLOWED"); return; }
        String peer=exchange.getRemoteAddress().getAddress().getHostAddress();
        String operation=start?"GET_OIDC_START":method+"_OIDC_CALLBACK";
        AuditStore.Event event=tasks.auditBegin(operation,null,null,peer,null);
        auditScope.set(new AuditScope(event));
        List<String> cookies=exchange.getRequestHeaders().get("Cookie");
        String query=exchange.getRequestURI().getRawQuery();
        Headers response=exchange.getResponseHeaders();
        if(start){
            if(query!=null)throw new OidcBrowserLogin.Denied();
            OidcBrowserLogin.Start login=context.client().begin(sessions.cookieId(cookies, null));
            requireCurrentOidc(context);
            finishAudit(302,null);
            response.set("Set-Cookie",context.client().setBinding(login.binding()));
            response.set("Location",login.location());
            exchange.sendResponseHeaders(302,-1);
            return;
        }
        String binding=BrowserSessions.readCookie(cookies,context.client().cookieName());
        String body=null;
        String origin=null;
        if(post){
            String contentType=singleHeader(exchange,"Content-Type");
            if(query!=null||contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/x-www-form-urlencoded"))
                throw new OidcBrowserLogin.Denied();
            origin=singleHeader(exchange,"Origin");
            body=new String(read(exchange.getRequestBody(),144*1024),StandardCharsets.UTF_8);
        }
        if (post && context.client().nativeMaxKeyToken()) {
            var confirmation = context.client().continueMaxKeyToken(body, binding, origin);
            requireCurrentOidc(context);
            finishAudit(303,null);
            response.set("Set-Cookie",context.client().setBinding(confirmation.binding()));
            response.set("Location",confirmation.location());
            exchange.sendResponseHeaders(303,-1);
            return;
        }
        String accept = exchange.getRequestHeaders().getFirst("Accept");
        boolean browserCallback = !post && context.client().usesCodeCallback()
                && accept != null && accept.contains("text/html");
        BrowserSessions.Issued issued;
        try {
            issued = finishOidcCallback(context, post, query, binding, body, origin, event, browserCallback);
        } catch (OidcBrowserLogin.Denied denied) {
            var headers = exchange.getRequestHeaders();
            AUTH_LOG.log(System.Logger.Level.INFO,
                    "OIDC_CALLBACK_REJECTED correlation={0} reason={1} document={2} embedded={3}",
                    event.correlation, denied.reason, "document".equals(headers.getFirst("Sec-Fetch-Dest")),
                    "iframe".equals(headers.getFirst("Sec-Fetch-Dest")));
            if (accept != null && accept.contains("text/html") || "document".equals(headers.getFirst("Sec-Fetch-Dest"))) {
                finishAudit(401, "OIDC_LOGIN_DENIED");
                String reason = denied.reason == OidcBrowserLogin.Rejection.LOCAL_ACCOUNT_UNAVAILABLE ? "account" : "attempt";
                response.set("Referrer-Policy", "no-referrer");
                response.set("Location", publicPath + OidcBrowserLogin.ROOT + "sign-in-help?reason=" + reason
                        + "&reference=" + event.correlation);
                exchange.sendResponseHeaders(303, -1);
                return;
            }
            throw denied;
        }
        response.add("Set-Cookie",context.client().setBinding(null));
        response.add("Set-Cookie",sessions.credentialCookie(issued, exchange.directOrigin));
        if (browserCallback) {
            sendOidcCompletion(exchange);
        } else {
            response.set("Location",publicPath + "/");
            exchange.sendResponseHeaders(303,-1);
        }
    }

    private BrowserSessions.Issued finishOidcCallback(OidcContext context, boolean post, String query, String binding,
                                                       String body, String origin, AuditStore.Event event,
                                                       boolean browserCallback) throws Exception {
        if (post || !context.client().usesCodeCallback()) {
            return issueOidcSession(context, post, query, binding, body, origin, event, 303);
        }
        int status = browserCallback ? 200 : 303;
        // Identify the validated browser attempt even when a provider sends a second code for the same state.
        String key = context.revision() + ":" + context.client().codeAttemptKey(query, binding);
        var callback = new OidcCallback();
        var pending = oidcCallbacks.putIfAbsent(key, callback);
        if (pending != null) {
            if (pending.result.isDone() && ((!browserCallback && !pending.result.isCompletedExceptionally())
                    || pending.retryDeadlineNanos == 0 || System.nanoTime() - pending.retryDeadlineNanos >= 0)) {
                throw new OidcBrowserLogin.Denied(OidcBrowserLogin.Rejection.ATTEMPT_UNAVAILABLE);
            }
            BrowserSessions.Issued issued;
            try {
                issued = pending.result.get(30, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                throw new OidcBrowserLogin.Unavailable();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new OidcBrowserLogin.Unavailable();
            } catch (ExecutionException failure) {
                if (failure.getCause() instanceof Exception cause) throw cause;
                throw new OidcBrowserLogin.Unavailable();
            }
            requireCurrentOidc(context);
            if (sessions.find(issued.id) == null || !tasks.sessionCurrent(issued.session.principal))
                throw new OidcBrowserLogin.Denied();
            finishOidcAudit(event, issued.session.principal, status);
            return issued;
        }
        boolean retain = false;
        try {
            var issued = issueOidcSession(context, false, query, binding, body, origin, event, status);
            // A browser or proxy can request the URL again before it receives the session cookie.
            // Retain a successful browser handoff for a few seconds without exchanging another provider code.
            retain = browserCallback && oidcCallbackReceipts.tryAcquire();
            if (retain) callback.retryDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(OIDC_CALLBACK_RETRY_SECONDS);
            callback.result.complete(issued);
            return issued;
        } catch (Exception failure) {
            // A duplicate callback must keep the account-recovery instructions from the first denial.
            if (failure instanceof OidcBrowserLogin.Denied denied
                    && denied.reason == OidcBrowserLogin.Rejection.LOCAL_ACCOUNT_UNAVAILABLE
                    && oidcCallbackReceipts.tryAcquire()) {
                retain = true;
                callback.retryDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(OIDC_CALLBACK_RETRY_SECONDS);
            }
            callback.result.completeExceptionally(failure);
            throw failure;
        } finally {
            if (retain) {
                CompletableFuture.delayedExecutor(OIDC_CALLBACK_RETRY_SECONDS, TimeUnit.SECONDS).execute(() -> {
                    oidcCallbacks.remove(key, callback);
                    oidcCallbackReceipts.release();
                });
            } else {
                oidcCallbacks.remove(key, callback);
            }
        }
    }

    private BrowserSessions.Issued issueOidcSession(OidcContext context, boolean post, String query, String binding,
                                                      String body, String origin, AuditStore.Event event,
                                                      int status) throws Exception {
        AccessControl.Principal principal;
        long expiry;
        String previous;
        BrowserSessions.OidcSession providerSession;
        if(context.client().usesFormCredentials()){
            var credentials=context.client().formCredentials(body,binding,origin);
            principal=tasks.authenticate("Bearer "+credentials.password());
            if(principal==null&&tasks.ratisManagedAccess())principal=tasks.authenticatePassword(credentials.username(),credentials.password());
            if(principal==null||!credentials.username().equals(principal.id)||principal.administers())
                throw new OidcBrowserLogin.Denied();
            expiry=Long.MAX_VALUE;
            previous=credentials.previousSession();
            providerSession=null;
        }else{
            var login=post?context.client().finishPost(body,binding,origin):context.client().finish(query,binding);
            requireCurrentOidc(context);
            principal=tasks.oidcPrincipal(login.identity(),login.displayName(),context.revision());
            if(principal==null)throw new OidcBrowserLogin.Denied(OidcBrowserLogin.Rejection.LOCAL_ACCOUNT_UNAVAILABLE);
            expiry=login.expiresAt();
            previous=login.previousSession();
            providerSession=login.oidcSession();
        }
        requireCurrentOidc(context);
        BrowserSessions.Issued issued=sessions.create(principal,expiry,providerSession,TenantDirectory.Login.OIDC);
        sessions.revoke(previous);
        finishOidcAudit(event, principal, status);
        return issued;
    }

    private void finishOidcAudit(AuditStore.Event event, AccessControl.Principal principal, int status) throws AuditStore.Unavailable {
        event.actorId=principal.id;
        event.actorRole=principal.role.name();
        finishAudit(status,null);
    }

    private void sendOidcSignInHelp(HttpExchange exchange) throws IOException {
        String query = Objects.toString(exchange.getRequestURI().getRawQuery(), "");
        var match = java.util.regex.Pattern.compile("reason=(account|attempt)&reference=([0-9a-f-]{36})").matcher(query);
        boolean hasReference = match.matches();
        boolean account = hasReference && "account".equals(match.group(1));
        String language = exchange.getRequestHeaders().getFirst("Accept-Language");
        boolean chinese = language != null && language.startsWith("zh");
        String title = chinese ? "无法完成组织登录" : "Organization sign-in could not be completed";
        String message = account
                ? chinese ? "组织身份已通过验证，但当前无法使用对应的 RivoMesh 账号。请联系管理员检查账号状态或恢复组织登录。"
                          : "Your organization identity was verified. Ask an administrator to check the RivoMesh account or restore organization sign-in."
                : chinese ? "这次登录申请已失效或未通过校验。请返回 RivoMesh 重新发起组织登录。"
                          : "This sign-in attempt expired or could not be verified. Return to RivoMesh to start a new sign-in.";
        String reference = hasReference ? (chinese ? "排查编号 " : "Support reference ") + match.group(2) : "";
        byte[] body = """
                <!doctype html>
                <html lang="%s">
                <head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
                <title>%s</title><link rel="stylesheet" href="%s/app.css"></head>
                <body><main class="oidc-sign-in-help"><section class="panel">
                <h1>%s</h1><p>%s</p><p class="subtle">%s</p><a href="%s/">%s</a>
                </section></main></body>
                </html>
                """.formatted(chinese ? "zh-CN" : "en", title, publicPath, title, message, reference, publicPath,
                chinese ? "返回 RivoMesh" : "Return to RivoMesh").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("Referrer-Policy", "no-referrer");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }

    private void sendOidcCompletion(HttpExchange exchange) throws IOException {
        String home = publicPath + "/";
        String language = exchange.getRequestHeaders().getFirst("Accept-Language");
        boolean chinese = language != null && language.startsWith("zh");
        String title = chinese ? "返回 RivoMesh" : "Continue to RivoMesh";
        byte[] body = """
                <!doctype html>
                <html lang="%s">
                <head><meta charset="utf-8"><title>%s</title><meta http-equiv="refresh" content="0;url=%s"></head>
                <body><a href="%s">%s</a></body>
                </html>
                """.formatted(chinese ? "zh-CN" : "en", title, home, home, title).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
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
    private static boolean tenantAuditRoute(String path,String method) {
        return method.equals("GET") && path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/audit(/export|/sql-details/([a-f0-9-]{36}|shared-[1-9][0-9]{0,17}))?");
    }

    private static boolean auditSummaryRoute(String path) {
        return path.equals("/api/audit") || path.equals("/api/audit/export")
                || path.equals("/api/cluster/audit") || path.equals("/api/cluster/audit/export");
    }

    private static boolean accountMembershipRoute(AccessControl.Principal actor, String path, String method) {
        return actor.managesAccountMemberships() && (path.equals("/api/accounts") && method.equals("GET")
                || method.equals("PUT") && path.matches("/api/accounts/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/memberships"));
    }

    private void sendManual(HttpExchange exchange,String manual,String prefix) throws IOException {
        boolean markdown = manual.endsWith(".md");
        String resource = markdown ? manual : manual + ".md";
        if (!OperationsManual.isMarkdownPath(resource)) {error(exchange,404,"NOT_FOUND");return;}
        try (InputStream in = getClass().getResourceAsStream("/console" + resource)) {
            if (in == null) {error(exchange,404,"NOT_FOUND");return;}
            byte[] bytes = read(in, 2 * 1024 * 1024);
            if (!markdown) bytes = ConsoleAddress.rewriteHtml(OperationsManual.render(manual, bytes, prefix), exchange.directOrigin == null ? publicPath : "", false);
            exchange.getResponseHeaders().set("Content-Type", markdown ? "text/plain; charset=utf-8" : "text/html; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private static boolean browserEntryRoute(String path, String method) {
        return path.equals("/api/session/browser-entry") && Set.of("GET", "PUT").contains(method)
                || path.equals("/api/session/browser-entry/validate") && method.equals("POST");
    }

    private static boolean platformRoute(String path, String method) {
        if (browserEntryRoute(path, method)) return true;
        if (path.startsWith("/api/nodes/")) return switch (method) {
            case "GET" -> path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/(settings|metrics|diagnostics)");
            case "PUT" -> path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings(/deployment)?");
            case "POST" -> path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings(/deployment|/credentials)?/validate");
            default -> false;
        };
        if (method.equals("GET") && (path.equals("/api/nodes") || path.equals("/api/capabilities")
                || path.startsWith("/api/operations/"))) return true;
        if (path.equals("/api/audit") || path.equals("/api/audit/export")) return true;
        return path.equals("/api/accounts") || path.startsWith("/api/accounts/")
                || path.equals("/api/platform/tenants") || path.startsWith("/api/platform/tenants/")
                || path.equals("/api/session") || path.equals("/api/session/activity")
                || path.equals("/api/session/tenants") || tenantSessionPath(path)
                || path.equals("/api/oidc/settings") || path.equals("/api/session/settings")
                || path.equals("/api/session/revocation") || tenantSettingsPath(path);
    }

    private static boolean tenantWriteRoute(String path,String method) {
        if (!path.startsWith("/api/tenants/")) return false;
        String prefix = "/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/";
        String item = prefix+"v1/connections/[a-z0-9][a-z0-9._-]{0,63}/";
        return method.equals("GET") && (path.matches(prefix+"workspace-write-connections")
                || path.matches(item+"write-target"))
                || method.equals("POST") && path.matches(item+"write-(direct|scalar)")
                || (method.equals("POST") || method.equals("GET")) && path.matches(item+"write-intents(/[a-f0-9-]{36})?");
    }

    private static boolean tenantQueryRoute(String path,String method) {
        if (!path.startsWith("/api/tenants/")) return false;
        String prefix = "/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/";
        String item = prefix + "connections/[a-z0-9][a-z0-9._-]{0,63}/";
        String nativeBase = prefix+"v1/connections";
        String nativeItem = nativeBase+"/[a-z0-9][a-z0-9._-]{0,63}/";
        if (method.equals("GET") && (path.matches(nativeBase) || path.matches(nativeItem+"(sql-databases|sql-catalog|sql-relation|sql/history)"))
                || method.equals("POST") && path.matches(nativeItem+"(messages|sql(/cancel|/preview|/submit)?)")) return true;
        return method.equals("GET") && (path.matches(prefix+"query-connections")
                || path.matches(item+"(query-profile|query-catalog|query/history)"))
                || method.equals("POST") && path.matches(item+"query(/cancel|/preview|/submit|/native|/replacement-preview)?");
    }

    private static boolean tenantFileRoute(String path,String method) {
        if (!path.startsWith("/api/tenants/")) return false;
        String base = "/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/managed-files";
        String item = base + "/" + ManagedFiles.ID + "/";
        return method.equals("GET") && (path.matches(base) || path.matches(item+"versions(/[1-9][0-9]?)?"))
                || method.equals("POST") && (path.matches(base) || path.matches(item+"(archive|versions)"));
    }

    private void connectionHistory(HttpExchange exchange, String connectionId) throws Exception {
        var query = pageQuery(exchange.getRequestURI().getRawQuery(), 64,
                "CONNECTION_METRICS_RANGE_INVALID", List.of("days"));
        try {
            json(exchange, 200, connectionMetrics.history(connectionId,
                    Integer.parseInt(query.getOrDefault("days", "7"))));
        } catch (java.sql.SQLException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
    }

    private void filterTenantResources(Map<String,Object> accounts) throws IOException {
        if (accounts.get("tenantResources") instanceof Map<?,?> resources)
            for (var choices : resources.values()) filterGrantChoices(choices);
    }

    // Filter only the response copies. Existing bindings remain revocable after archival.
    private void filterGrantChoices(Object choices) throws IOException {
        if (!(choices instanceof Map<?,?> groups)) return;
        var archived = new java.util.HashMap<String,Boolean>();
        for (var group : groups.entrySet()) {
            var key = group.getKey();
            boolean task = key == TenantOwnership.Kind.TASK || key == AccountGrants.Permission.TASK_READ
                    || key == AccountGrants.Permission.TASK_CONTROL;
            if (!(group.getValue() instanceof Set<?> ids)) continue;
            var iterator = ids.iterator();
            while (iterator.hasNext()) {
                String id = (String)iterator.next();
                if (!task && connections != null && !archived.containsKey(id)) archived.put(id,connections.archived(id));
                if (task ? tasks.archivedTask(id) : Boolean.TRUE.equals(archived.get(id))) iterator.remove();
            }
        }
    }

    private static boolean tenantConnectionRoute(String path,String method) {
        if (!path.startsWith("/api/tenants/")) return false;
        String prefix = "/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/";
        String base = prefix + "connections";
        String item = base + "/[a-z0-9][a-z0-9._-]{0,63}/";
        return switch (method) {
            case "GET" -> path.matches(base) || path.matches(item+"(metrics|browse|relation)") || path.matches(prefix+"(connection-products|task-connection-options|wizard-connections)");
            case "POST" -> path.matches(base) || path.matches(item+"(archive|restore|test|preflight)")
                    || path.matches(item+"[a-z][a-z0-9-]{0,63}") && SavedConnectionOperations.tenantWizard(path.substring(path.lastIndexOf('/')+1));
            case "PUT" -> path.matches(base+"/[a-z0-9][a-z0-9._-]{0,63}") || path.matches(item+"(credentials|metadata|role-settings)");
            default -> false;
        };
    }


    private void tenantConnection(HttpExchange exchange,String path,String method,AccessControl.Principal actor,
                                  TenantDirectory.Login login) throws Exception {
        if (connections == null || !tasks.requiresTenant(actor)) throw new SecurityException("FORBIDDEN");
        var parts = path.split("/");
        String tenant = parts[3], revision = singleHeader(exchange,"X-Authorization-Revision");
        var access = tasks.tenantResourceConnections(actor,login,tenant,revision);
        if (parts.length == 7 && method.equals("POST") && SavedConnectionOperations.tenantWizard(parts[6])) {
            ConnectionRegistry.ProbeGuard guard = () -> {
                var current = tasks.tenantResourceConnections(actor,login,tenant,revision);
                if (!current.administrator() || !tasks.canImportTask(actor,current.permissions()))
                    throw new SecurityException("FORBIDDEN");
                connections.requireWizardBinding(current,parts[5]);
            };
            guard.check();
            var result = connections.productOperation(parts[5],parts[6],body(exchange),guard);
            guard.check();
            json(exchange,200,result);
            return;
        }
        if (parts.length == 7 && parts[6].equals("metrics")) {
            connections.requireTenantAccess(access,parts[5],AccountGrants.Permission.CONNECTION_READ);
            tasks.currentPrincipal(actor);
            connectionHistory(exchange,parts[5]);
            return;
        }
        if (parts[4].equals("connection-products")) {
            if (!access.canCreate()) throw new SecurityException("FORBIDDEN");
            if (access.administrator()) json(exchange,200,ConnectionRegistry.products().stream()
                    .filter(row -> ConnectionRegistry.tenantNetworkProduct(String.valueOf(row.get("id")))).toList());
            else delegatedProducts(exchange);
            return;
        }
        if (parts.length == 7 && Set.of("browse","relation").contains(parts[6])) {
            if (!access.administrator() || !access.owns(parts[5])) throw new SecurityException("FORBIDDEN");
            var result = exploreConnection(exchange,parts[5],false,actor,true,parts[6].equals("relation"));
            tasks.tenantResourceConnections(actor,login,tenant,revision);
            json(exchange,200,result);
            return;
        }
        if (parts.length == 6 && method.equals("PUT")) {
            var input = body(exchange);
            var saved = tasks.updateTenantConnection(actor,login,tenant,revision,parts[5],input,connections);
            auditConnectionVersion(parts[5],(String)saved.get("revision"));
            json(exchange,200,saved);
            return;
        }
        if (parts.length == 7 && parts[6].equals("preflight")) {
            if (!access.administrator()) throw new SecurityException("FORBIDDEN");
            connections.requireTenantAccess(access,parts[5],AccountGrants.Permission.CONNECTION_TEST);
            try (var permit = tasks.reserveTenantWork(actor,tenant,TenantDirectory.Quota.CONCURRENT_PROBES)) {
                var report = connections.preflight(parts[5],body(exchange),tasks.nodeId()==null?"local":tasks.nodeId());
                tasks.tenantResourceConnections(actor,login,tenant,revision);
                json(exchange,200,report);
            }
            return;
        }
        if (parts.length == 5 && method.equals("POST")) {
            if (!access.canCreate()) throw new SecurityException("FORBIDDEN");
            var saved = tasks.createTenantConnection(actor,login,tenant,revision,singleHeader(exchange,"X-Request-ID"),
                    body(exchange),connections);
            String id = (String)saved.get("id");
            auditConnectionVersion(id,Objects.toString(saved.get("metadataRevision"),""));
            json(exchange,201,Map.of("id",id));
            return;
        }
        if (method.equals("GET")) {
            var query = connectionPageQuery(exchange);
            String after = query.getOrDefault("after","");
            int limit = Integer.parseInt(query.getOrDefault("limit","20"));
            ConnectionRegistry.Page page;
            if (parts[4].equals("wizard-connections")) {
                if (!tasks.canImportTask(actor,access.permissions())) throw new SecurityException("FORBIDDEN");
                page = connections.wizardBindings(access,after,limit);
            } else if (parts[4].equals("task-connection-options")) {
                if (!tasks.canImportTask(actor,access.permissions())) throw new SecurityException("FORBIDDEN");
                page = connections.delegatedBindings(after,limit,access::canBind);
            } else page = connections.tenantStatusPage(access,after,limit,ConnectionRegistry.Filters.read(query));
            tasks.currentPrincipal(actor);
            var result = new LinkedHashMap<String,Object>();
            result.put("tenantId",tenant);
            result.put("revision",revision);
            result.put("connections",page.connections());
            result.put("next",page.next());
            json(exchange,200,result);
            return;
        }
        String id = parts[5], action = parts[6];
        var permission = switch (action) {
            case "credentials" -> AccountGrants.Permission.CONNECTION_CREDENTIAL_ROTATE;
            case "archive","restore" -> AccountGrants.Permission.CONNECTION_ARCHIVE;
            case "metadata" -> AccountGrants.Permission.CONNECTION_CONTROL;
            case "role-settings" -> AccountGrants.Permission.CONNECTION_CONFIGURE;
            case "test" -> AccountGrants.Permission.CONNECTION_TEST;
            default -> throw new SecurityException("FORBIDDEN");
        };
        connections.requireTenantAccess(access,id,permission);
        switch (action) {
            case "test" -> testSavedConnection(exchange,id,actor,tenant);
            case "credentials" -> rotateConnectionCredential(exchange,id,actor);
            case "role-settings" -> configureSavedConnectionRole(exchange,id,actor);
            default -> delegatedConnection(exchange,"/api/connections/"+id+"/"+action,method,actor);
        }
    }

    private static TaskRequest structureRequest(HttpExchange exchange,String id) throws Exception {
        var input = body(exchange);
        var request = TaskRequest.of(TaskRequest.Kind.STRUCTURE,id);
        request.revision = input.path("expectedRevision").textValue();
        request.structure = Model.JSON.treeToValue(input.path("selection"), io.github.rivomesh.DatabaseStructure.Selection.class);
        return request;
    }

    private static TaskRequest ddlRequest(HttpExchange exchange,String id,String operation,SourceDdlRoutes.Route ddlRoute) throws Exception {
        boolean apply = !operation.equals("review");
        JsonNode input=body(exchange),generation=input.path("failureGeneration");
        if(input.size()!=(apply?3:2)||!input.path("expectedRevision").isTextual()
                ||!generation.isIntegralNumber()||!generation.canConvertToLong()
                ||apply&&!input.path("approvedSha256").isTextual())
            throw new IllegalArgumentException(ddlRoute.invalidRequest());
        TaskRequest request=apply?TaskRequest.of(TaskRequest.Kind.ACTION,id):TaskRequest.sourceDdlReview(ddlRoute,id);
        request.revision=input.path("expectedRevision").textValue();
        request.errorCount=generation.longValue();
        if(apply){
            request.action=ddlRoute.action();
            request.reference=input.path("approvedSha256").textValue();
            request.requestId=singleHeader(exchange,"X-Request-ID");
        }
        return request;
    }

    private static JsonNode tenantConfigurationInput(HttpExchange exchange) throws IOException {
        var input=body(exchange,640*1024);
        if (input.has("yaml")) {
            if (input.has("config") || !input.path("yaml").isTextual()) throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
            var config=configurationDocument(input);
            var draft=(com.fasterxml.jackson.databind.node.ObjectNode)input;
            draft.remove("yaml");
            draft.set("config",config);
        }
        return input;
    }

    private static TaskRequest taskActionRequest(HttpExchange exchange,String id,JsonNode body) throws Exception {
        String action=body.path("action").asText(""),revision=body.path("expectedRevision").asText("");
        for (var profile : LegacyMessageTaskRoutes.INSTALLED) profile.validateAction(action, body);
        long generation=body.has("errorCount")&&body.get("errorCount").isIntegralNumber()&&body.get("errorCount").canConvertToLong()?body.get("errorCount").asLong():-1;
        ValidationRequest validation=body.hasNonNull("validation")?Model.JSON.treeToValue(body.get("validation"),ValidationRequest.class):null;
        if(body.hasNonNull("skip")&&(!body.get("skip").isObject()||!body.get("skip").path("acceptDataLoss").isBoolean()))throw new IllegalArgumentException("SKIP_DATA_LOSS_APPROVAL_REQUIRED");
        TaskRequest request=TaskRequest.of(TaskRequest.Kind.ACTION,id);request.action=action;if(request.recoveryCancel())request.reference=body.path("parentRequestId").textValue();if(request.captureRetention())request.reference=body.path("boundaryHash").textValue();request.revision=revision;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");request.errorCount=generation;request.subscriptionId=body.hasNonNull("subscriptionId")?body.get("subscriptionId").asText():null;request.validation=validation;request.repair=body.hasNonNull("repair")?Model.JSON.treeToValue(body.get("repair"),RepairRequest.class):null;request.commit=body.hasNonNull("commit")?Model.JSON.treeToValue(body.get("commit"),CommitRequest.class):null;request.skip=body.hasNonNull("skip")?Model.JSON.treeToValue(body.get("skip"),SkipRequest.class):null;request.gap=body.hasNonNull("gap")?Model.JSON.treeToValue(body.get("gap"),GapVerificationRequest.class):null;request.compensation=body.hasNonNull("compensation")?Model.JSON.treeToValue(body.get("compensation"),CompensationRequest.class):null;if(body.has("correction")||request.correctionAction())correctionInput(request,body);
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
        return request;
    }

    private static final Set<String> TENANT_RECOVERY_READS=Set.of("failure-evidence","recovery-plans","gaps","gap-verifications");

    private static TaskRequest recoveryReadRequest(HttpExchange exchange,String id,String route,String reference,String mode)
            throws Exception {
        var kind=switch(route) {
            case "failure-evidence" -> mode==null ? TaskRequest.Kind.FAILURE_EVIDENCE_SUMMARY : TaskRequest.Kind.FAILURE_EVIDENCE_EVENTS;
            case "recovery-plans" -> reference==null ? TaskRequest.Kind.SKIP_PLANS : TaskRequest.Kind.SKIP_PLAN;
            case "gaps" -> TaskRequest.Kind.GAPS;
            case "gap-verifications" -> TaskRequest.Kind.GAP_VERIFICATION;
            default -> throw new IllegalArgumentException("ACTION_INVALID");
        };
        var request=TaskRequest.of(kind,id);
        request.reference=reference;
        if ("inspect".equals(mode)) request.action="NATIVE";
        if (reference==null || "events".equals(mode)) {
            var input=body(exchange);
            if (input.has("limit") && (!input.get("limit").isIntegralNumber() || !input.get("limit").canConvertToInt()))
                throw new IllegalArgumentException(mode==null?"SKIP_PAGE_INVALID":"FAILURE_EVIDENCE_PAGE_INVALID");
            request.limit=input.path("limit").asInt(20);
            if (mode!=null) {
                request.action=input.path("view").asText("RAW");
                request.cursor=input.path("from").asText("0");
            } else {
                request.target=input.path("subscriptionId").textValue();
                request.cursor=input.path("after").asText(route.equals("gaps")?"0":"");
            }
        }
        return request;
    }

    private static TaskRequest tenantValidationRequest(HttpExchange exchange,String[] parts) throws Exception {
        var request=TaskRequest.of(switch(parts.length) {
            case 7 -> TaskRequest.Kind.VALIDATION_REPORTS;
            case 8 -> TaskRequest.Kind.VALIDATION_REPORT;
            case 9 -> TaskRequest.Kind.VALIDATION_DIFFERENCES;
            case 10 -> TaskRequest.Kind.REPAIR_PLAN;
            default -> throw new IllegalArgumentException("VALIDATION_ID_INVALID");
        },parts[5]);
        if (parts.length==7) {
            var query=nodeQuery(exchange.getRequestURI().getRawQuery());
            request.cursor=query.getOrDefault("after","");
            request.limit=Integer.parseInt(query.getOrDefault("limit","20"));
        } else request.reportId=parts[7];
        if (parts.length==10) request.planId=parts[9];
        if (parts.length==9) {
            var input=body(exchange);
            request.target=input.path("target").textValue();
            request.tableId=input.path("tableId").textValue();
            request.after=input.path("after").asText("");
            request.limit=input.path("limit").asInt(50);
            if (parts[8].equals("values")) {
                request.identityHash=input.path("identityHash").asText("");
                if (!request.identityHash.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("VALIDATION_IDENTITY_INVALID");
            }
        }
        return request;
    }

    private static boolean tenantTasksPath(String path) {
        if (!path.startsWith("/api/tenants/")) return false;
        return path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/tasks(?:/import/preview(?:-mapping)?|/[A-Za-z0-9][A-Za-z0-9._-]{0,127}(?:/(?:actions|tuning|control-commands/[A-Za-z0-9_-]{8,128}|configuration(?:/(?:validate|preview-mapping|connections(?:/validate)?|backup(?:/validate)?|target-addition|route-cutover))?|failure-evidence/[a-f0-9-]{36}(?:/events)?|recovery-plans(?:/[A-Za-z0-9_-]{8,128}(?:/inspect)?)?|gap-verifications/[A-Za-z0-9_-]{8,128}|gaps|validations(?:/[a-f0-9-]{36}(?:/differences|/values|/repairs/[a-f0-9-]{36})?)?|structure|capture-recovery|capture-exclusions|diagnostics|diagnostic-bundle|metrics))?)?")
                || tenantDdlRoute(path) != null;
    }

    private static SourceDdlRoutes.Route tenantDdlRoute(String path) {
        if (!path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/[a-z0-9-]+/[a-z0-9-]+")) return null;
        var parts = path.split("/");
        return SourceDdlRoutes.find(parts[6],parts[7]);
    }

    private static TaskRequest taskTuningRequest(HttpExchange exchange,String task) throws IOException {
        var supplied = body(exchange);
        if (!supplied.isObject() || supplied.size() != 2)
            throw new IllegalArgumentException("TASK_TUNING_INVALID");
        var request = TaskRequest.of(TaskRequest.Kind.CONFIG_UPDATE, task);
        request.taskTuning = true;
        request.revision = supplied.path("expectedRevision").textValue();
        request.document = supplied.path("tuning");
        request.requestId = singleHeader(exchange, "X-Request-ID");
        return request;
    }

    private static TaskRequest taskDiagnosticsRequest(HttpExchange exchange,String id,boolean download,
                                                       boolean allowProgress) throws Exception {
        var query = pageQuery(exchange.getRequestURI().getRawQuery(),512,"DIAGNOSTICS_PAGE_INVALID",
                allowProgress ? List.of("after","limit","subscriptionId","category","since","decodeProgress")
                        : List.of("after","limit","subscriptionId","category","since"));
        var request = TaskRequest.of(TaskRequest.Kind.DIAGNOSTICS,id);
        request.cursor = query.getOrDefault("after","");
        request.limit = Integer.parseInt(query.getOrDefault("limit",download ? "25" : "20"));
        request.subscriptionId = query.get("subscriptionId");
        request.decodeProgress = "true".equals(query.get("decodeProgress"));
        request.diagnosticCategory = query.get("category");
        request.diagnosticSince = query.get("since");
        return request;
    }

    private static boolean tenantSettingsPath(String path) {
        return path.startsWith("/api/tenants/") && path.matches("/api/tenants/[a-z0-9][a-z0-9_-]{0,63}/settings");
    }

    private static boolean tenantSessionPath(String path) {
        String prefix = "/api/session/tenants/";
        return path.startsWith(prefix) && TenantDirectory.validId(path.substring(prefix.length()));
    }

    private boolean accountRoute(AccessControl.Principal actor, String path, String method) {
        if (browserEntryRoute(path, method)) return actor.administers() && actor.tenantScope == null;
        if (tenantAuditRoute(path,method) || tenantConnectionRoute(path,method) || tenantFileRoute(path,method) || tenantQueryRoute(path,method) || tenantWriteRoute(path,method)) return true;
        if (tenantTasksPath(path)) {
            int length = path.split("/").length;
            if (length == 8 && "control-commands".equals(path.split("/")[6])) return method.equals("GET");
            if (length>=7 && TENANT_RECOVERY_READS.contains(path.split("/")[6])) return method.equals(length==8?"GET":"POST");
            if (length>=7 && path.split("/")[6].equals("validations")) return method.equals(length==9?"POST":"GET");
            if (length == 9) return method.equals("POST");
            if (length == 8 && path.endsWith("/configuration/backup")) return method.equals("PUT");
            if (length == 8 && path.endsWith("/configuration/connections")) return method.equals("GET") || method.equals("PUT");
            if (length == 8 || length == 7 && (path.endsWith("/structure") || path.endsWith("/import/preview-mapping"))) return method.equals("POST");
            if (length == 7 && path.endsWith("/configuration")) return method.equals("GET") || method.equals("PUT");
            if (length == 7 && path.endsWith("/tuning")) return method.equals("PUT");
            if (length == 5 || length == 7 && path.endsWith("/diagnostics")) return method.equals("POST") || method.equals("GET");
            return method.equals(length == 7 && (path.endsWith("/actions") || path.endsWith("/preview")) ? "POST" : "GET");
        }
        if (tenantSettingsPath(path)) return method.equals("GET") || method.equals("PUT");
        if ((path.equals("/api/session/tenants") || tenantSessionPath(path)) && method.equals("GET")) return true;
        if (!actor.managedNavigation()) {
            if (actor.auditOnly()) return auditReaderRoute(path, method);
            return true;
        }
        if (path.equals("/api/session") && method.equals("GET")
                || path.equals("/api/session/activity") && method.equals("POST")) return true;
        if (accountMembershipRoute(actor, path, method)) return true;
        if (actor.revokesBrowserSessions() && path.equals("/api/session/revocation")
                && Set.of("GET", "POST").contains(method)) return true;
        if (actor.managesSessionPolicy() && path.equals("/api/session/settings") && Set.of("GET", "PUT").contains(method)) return true;
        if (actor.audits() && auditReaderRoute(path, method)) return true;
        if (actor.readsAuditDetails() && method.equals("GET")
                && (path.matches(AUDIT_SQL_DETAIL_ROUTE) || path.matches(CLUSTER_SQL_DETAIL_ROUTE))) return true;
        if (actor.grants.allows(AccountGrants.Permission.GUIDE_READ)
                && path.startsWith("/api/operations/") && method.equals("GET")) return true;
        if (actor.readsNodes() && path.equals("/api/nodes") && method.equals("GET")) return true;
        if (path.matches("/api/nodes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/settings(/validate)?")) {
            boolean preview = path.endsWith("/validate");
            return actor.managesNodeRuntime(path.split("/")[3])
                    && (preview ? method.equals("POST") : Set.of("GET", "PUT").contains(method));
        }
        if (connectionProbeRoute(path, method)) return supportsConnectionDelegation()
                && (actor.grants.allows(AccountGrants.Permission.CONNECTION_TEST) || hasCreatedConnection(actor));
        if (connectionRoleConfigurationRoute(path, method)) return supportsConnectionDelegation()
                && (actor.grants.allows(AccountGrants.Permission.CONNECTION_CONFIGURE) || hasCreatedConnection(actor));
        if (connectionCredentialRoute(path, method)) return supportsConnectionDelegation()
                && actor.grants.allows(AccountGrants.Permission.CONNECTION_CREDENTIAL_ROTATE);
        if (path.equals("/api/connection-status") && method.equals("GET")) return managedConnectionDirectory(actor);
        if (path.equals("/api/connection-products") && method.equals("GET")
                || path.equals("/api/connections") && method.equals("POST")) return canCreateConnection(actor);
        if (path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/metadata") && method.equals("PUT"))
            return supportsConnectionDelegation() && connections != null && actor.node(tasks.workspaceMetricsNodeId())
                    && (actor.grants.allows(AccountGrants.Permission.CONNECTION_CONTROL) || hasCreatedConnection(actor));
        if (method.equals("POST") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:archive|restore)")) {
            return supportsConnectionDelegation() && connections != null && actor.node(tasks.workspaceMetricsNodeId())
                    && actor.grants.allows(AccountGrants.Permission.CONNECTION_ARCHIVE);
        }
        if (canCreateTask(actor) && (path.equals("/api/task-connection-options") && method.equals("GET")
                || path.equals("/api/tasks/delegated") && method.equals("POST")
                || path.equals("/api/tasks") && method.equals("GET"))) return true;
        if (actor.readsWorkspace() && workspaceReaderRoute(path, method)) return true;
        if (canListDelegatedWrites(actor) && (path.matches(WORKSPACE_WRITE_ROUTE)
                || path.equals(WORKSPACE_WRITE_CONNECTIONS) && method.equals("GET"))) return true;
        if (actor.grants.allows(AccountGrants.Permission.CONNECTORS_READ)
                && path.equals("/api/capabilities") && method.equals("GET")) return true;
        if (nodes.supportsDelegatedTaskPlacement() && method.equals("GET")
                && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/control-commands/[A-Za-z0-9_-]{8,128}"))
            return true;
        if (actor.readsTasks() && method.equals("GET")) {
            return path.equals("/api/tasks") || path.equals("/api/cluster/tasks")
                    || path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}(/(?:metrics|diagnostics))?")
                    || path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/control-commands/(latest|[A-Za-z0-9_-]{8,128})");
        }
        return taskTuningRoute(path, method) && actor.readsTasks()
                || actor.operates() && method.equals("POST")
                && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/actions");
    }

    private boolean canListDelegatedWrites(AccessControl.Principal actor) {
        return connections != null && actor.workspaceWriteScope().available()
                && (nodes.workspaceWriteRouting() || actor.node(Objects.toString(tasks.workspaceMetricsNodeId(), "local")));
    }

    private boolean canUseDelegatedWrites(AccessControl.Principal actor) {
        return canListDelegatedWrites(actor) && (nodes.workspaceWriteRouting() || standaloneAuthorization && workspaceWrites != null);
    }

    private boolean canCreateTask(AccessControl.Principal actor) {
        return connections != null && !actor.administers() && actor.grants.allows(AccountGrants.Permission.TASK_CREATE)
                && (standaloneAuthorization && tasks.nodeAllowed(actor) || nodes.supportsDelegatedTaskPlacement());
    }

    private boolean supportsConnectionDelegation() {
        return standaloneAuthorization || tasks.ratisManagedAccess();
    }

    private void delegatedProducts(HttpExchange exchange) throws IOException {
        json(exchange, 200, ConnectionRegistry.products().stream()
                .filter(row -> ConnectionRegistry.delegatedProduct(String.valueOf(row.get("id")))).toList());
    }

    private boolean canCreateConnection(AccessControl.Principal actor) {
        return supportsConnectionDelegation() && connections != null && !actor.administers() && actor.node(tasks.workspaceMetricsNodeId())
                && actor.grants.allows(AccountGrants.Permission.CONNECTION_CREATE);
    }

    private boolean managedConnectionDirectory(AccessControl.Principal actor) {
        if (connections == null || !actor.node(tasks.workspaceMetricsNodeId())) return false;
        if (actor.grants.allows(AccountGrants.Permission.CONNECTION_READ) || canCreateConnection(actor)) return true;
        if (supportsConnectionDelegation() && (actor.grants.allows(AccountGrants.Permission.CONNECTION_CONTROL)
                || actor.grants.allows(AccountGrants.Permission.CONNECTION_ARCHIVE)
                || actor.grants.allows(AccountGrants.Permission.CONNECTION_CREDENTIAL_ROTATE)
                || actor.grants.allows(AccountGrants.Permission.CONNECTION_TEST)
                || actor.grants.allows(AccountGrants.Permission.CONNECTION_CONFIGURE))) return true;
        try {
            String accountKey = tasks.queryReaderKey(actor);
            return !connections.statusAccess(accountKey).connections().isEmpty()
                    || supportsConnectionDelegation() && connections.hasCreatorAccess(accountKey);
        } catch (IOException unavailable) {
            // An unavailable registry must not prevent access to unrelated menus or an existing session.
            return false;
        }
    }

    private boolean hasCreatedConnection(AccessControl.Principal actor) {
        try {
            return connections.hasCreatorAccess(tasks.queryReaderKey(actor));
        } catch (IOException unavailable) {
            // An unavailable registry must not prevent access to unrelated menus or an existing session.
            return false;
        }
    }

    private static boolean taskTuningRoute(String path, String method) {
        return method.equals("PUT") && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/tuning");
    }

    private static boolean connectionProbeRoute(String path, String method) {
        return method.equals("POST") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/test");
    }

    private static boolean connectionRoleConfigurationRoute(String path, String method) {
        return method.equals("PUT") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/role-settings");
    }

    private void testSavedConnection(HttpExchange exchange, String id, AccessControl.Principal supplied, String tenant) throws Exception {
        var actor = tasks.currentPrincipal(supplied);
        if (!actor.administers() && !supportsConnectionDelegation()) throw new SecurityException("FORBIDDEN");
        if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
        requireConnectionTestAccess(actor, id);
        var request = ConnectionRegistry.ProbeRequest.read(body(exchange));
        Map<String, Object> observed;
        try (var permit = tasks.reserveTenantWork(actor,tenant,TenantDirectory.Quota.CONCURRENT_PROBES)) {
            if (request.executorNodeId() == null) {
                String executor = Objects.toString(tasks.nodeId(), "local");
                observed = probeSavedConnection(id, request.revision(), request.role(), executor, actor, () -> {},permit);
            } else {
                if (!actor.node(request.executorNodeId())) throw new SecurityException("FORBIDDEN");
                connections.jdbcBinding(id, request.revision());
                observed = nodes.routeConnectionProbe(id, request, actor);
                requireConnectionTestAccess(tasks.currentPrincipal(actor), id);
                connections.jdbcBinding(id, request.revision());
            }
        }
        auditConnectionVersion(id, request.revision());
        json(exchange, 200, observed);
    }

    private void configureSavedConnectionRole(HttpExchange exchange, String id,
                                               AccessControl.Principal supplied) throws IOException {
        if (!supportsConnectionDelegation() || connections == null) throw new SecurityException("FORBIDDEN");
        JsonNode input = body(exchange);
        Map<String, Object> saved;
        try {
            synchronized (tasks) {
                var actor = tasks.currentPrincipal(supplied);
                if (!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
                var scope = actor.administers() ? AccountGrants.ResourceScope.ALL
                        : actor.grants.scope(AccountGrants.Permission.CONNECTION_CONFIGURE);
                String creatorAccountKey = scope.contains(id) ? null : tasks.queryReaderKey(actor);
                saved = connections.configureDelegatedRole(id, input, creatorAccountKey, scope, tasks.guardManagedAccess(actor));
            }
        } catch (IOException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
        auditConnectionVersion(id, (String) saved.get("configurationRevision"));
        json(exchange, 200, saved);
    }

    private static boolean connectionCredentialRoute(String path, String method) {
        return method.equals("PUT") && path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/credentials");
    }

    private void rotateConnectionCredential(HttpExchange exchange, String id, AccessControl.Principal supplied) throws IOException {
        if (!supportsConnectionDelegation() || connections == null) throw new SecurityException("FORBIDDEN");
        JsonNode input = body(exchange);
        Map<String, Object> saved;
        try {
            synchronized (tasks) {
                var actor = tasks.currentPrincipal(supplied);
                if (!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
                var scope = actor.administers() ? AccountGrants.ResourceScope.ALL
                        : actor.grants.scope(AccountGrants.Permission.CONNECTION_CREDENTIAL_ROTATE);
                saved = connections.rotateDelegatedCredential(id, input, scope, tasks.guardManagedAccess(actor));
            }
        } catch (IOException unavailable) {
            throw new ControlStore.Unavailable(unavailable);
        }
        auditConnectionVersion(id, (String) saved.get("credentialRevision"));
        json(exchange, 200, saved);
    }

    private void delegatedConnection(HttpExchange exchange, String path, String method,
                                     AccessControl.Principal supplied) throws IOException {
        if (!supportsConnectionDelegation() || connections == null || !supplied.node(tasks.workspaceMetricsNodeId()))
            throw new SecurityException("FORBIDDEN");
        boolean create = path.equals("/api/connections") && method.equals("POST");
        JsonNode input = body(exchange);
        String requestId = create ? singleHeader(exchange, "X-Request-ID") : null;
        Map<String, Object> saved;
        try {
            synchronized (tasks) {
                var actor = tasks.currentPrincipal(supplied);
                String account = tasks.queryReaderKey(actor);
                if (create) {
                    if (!canCreateConnection(actor)) throw new SecurityException("FORBIDDEN");
                    saved = connections.createDelegated(input, requestId, account, tasks.guardManagedAccess(actor));
                } else if (method.equals("POST")) {
                    saved = connections.setArchivedDelegated(path.split("/")[3], input, path.endsWith("/archive"),
                            actor.grants.scope(AccountGrants.Permission.CONNECTION_ARCHIVE), tasks.guardManagedAccess(actor));
                } else {
                    saved = connections.renameDelegated(path.split("/")[3], input, account,
                            actor.grants.scope(AccountGrants.Permission.CONNECTION_CONTROL), tasks.guardManagedAccess(actor));
                }
                tasks.currentPrincipal(actor);
            }
        } catch (IOException unavailable) { throw new ControlStore.Unavailable(unavailable); }
        auditConnectionVersion((String) saved.get("id"),
                Objects.toString(saved.getOrDefault("metadataRevision", saved.get("archiveRevision")), ""));
        json(exchange, create ? 201 : 200, saved);
    }

    private static boolean auditReaderRoute(String path, String method) {
        return method.equals("GET") && (path.equals("/api/session") || auditSummaryRoute(path))
                || method.equals("POST") && path.equals("/api/session/activity");
    }

    private static boolean workspaceReaderRoute(String path, String method) {
        if (method.equals("GET")) return path.equals("/api/session") || path.equals("/api/query-connections")
                || path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:query-profile|query-catalog|query/history|file-preview(?:/executors)?)");
        if (method.equals("POST")) return path.equals("/api/session/activity")
                || path.matches("/api/connections/[a-z0-9][a-z0-9._-]{0,63}/(?:query(?:/cancel|/native|/replacement-preview)?|file-preview)");
        return false;
    }

    private final TenantInFlight workspaceReads = new TenantInFlight();

    private TenantInFlight.Permit admitWorkspaceRead(AccessControl.Principal actor,String tenant,String id) {
        return workspaceReads.query(tenant,id,
                tasks.reserveTenantWork(actor,tenant,TenantDirectory.Quota.CONCURRENT_QUERIES));
    }

    private void fileWorkspacePreview(HttpExchange exchange, String id, String method,
                                      AccessControl.Principal supplied) throws Exception {
        var actor = filePreviewActor(supplied, id);
        try (var permit=admitWorkspaceRead(actor,actor.tenantScope==null ? null : actor.tenantScope.tenant(),id)) {
            previewAdmittedFile(exchange,id,method,actor);
        }
    }

    private void previewAdmittedFile(HttpExchange exchange,String id,String method,AccessControl.Principal actor) throws Exception {
        String revision, executor;
        String sql = null;
        if (method.equals("GET")) {
            var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160, "CONNECTION_QUERY_INVALID",
                    List.of("revision", "executor"));
            revision = query.get("revision");
            executor = query.get("executor");
        } else {
            var request = body(exchange);
            var requestedExecutor = request.get("executor");
            if (!request.isObject() || request.size() != (requestedExecutor == null ? 2 : 3) || !request.path("revision").isTextual()
                    || !request.path("sql").isTextual() || requestedExecutor != null && !requestedExecutor.isTextual())
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            revision = request.get("revision").textValue();
            executor = requestedExecutor == null ? null : requestedExecutor.textValue();
            sql = request.get("sql").textValue();
            if (!TaskRequest.FilePreview.validSql(sql)) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        }
        if (executor != null && !executor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        var binding = mountedFileBinding(id, revision);
        String local = tasks.workspaceMetricsNodeId();
        if (nodes.filePreviewsRouted()) {
            JsonNode result;
            if (executor == null) {
                String preferred = MountedFileWorkspace.preferredPreviewNode(binding);
                if (preferred == null) throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_REQUIRED");
                result = nodes.routeSharedFilePreview(id, revision, sql, preferred, actor);
            } else {
                if (!actor.node(executor)) throw new SecurityException("FORBIDDEN");
                result = nodes.routeFilePreview(id, revision, sql, executor, actor);
            }
            mountedFileBinding(id, revision);
            json(exchange, 200, result);
            return;
        }
        if (executor != null && !executor.equals(local)) throw new TaskService.Conflict("FILE_PREVIEW_EXECUTOR_UNAVAILABLE");
        requireQueryNode(actor);
        var result = readMountedFiles(id, revision, sql, () -> requireQueryNode(filePreviewActor(actor, id)));
        json(exchange, 200, result);
    }

    private AccessControl.Principal filePreviewActor(AccessControl.Principal supplied, String id) {
        var actor = tasks.currentPrincipal(supplied);
        if (!actor.administers() && !actor.readableConnections.contains(id)) throw new SecurityException("FORBIDDEN");
        return actor;
    }

    private void filePreviewExecutors(HttpExchange exchange, String id, AccessControl.Principal supplied) throws Exception {
        var actor = filePreviewActor(supplied, id);
        var query = pageQuery(exchange.getRequestURI().getRawQuery(), 80, "CONNECTION_QUERY_INVALID", List.of("revision"));
        var binding = mountedFileBinding(id, query.get("revision"));
        if (nodes.filePreviewsRouted()) {
            json(exchange, 200, Map.of("routed", true, "executors", nodes.delegatedTaskExecutors(actor),
                    "automatic", MountedFileWorkspace.preferredPreviewNode(binding) != null));
        } else {
            requireQueryNode(actor);
            json(exchange, 200, Map.of("routed", false, "executors", List.of()));
        }
    }

    private ConnectionRegistry.Definition mountedFileBinding(String id, String revision) throws IOException {
        if (connections == null || revision == null || !revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        var definition = connections.binding(id, revision);
        if (definition.archivedAt() != null || !SnapshotFiles.supports(definition.product()))
            throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_UNAVAILABLE");
        return definition;
    }

    private NativeSqlWorkspace.Tabular readMountedFiles(String id, String revision, String sql,
                                                        ConnectionRegistry.ProbeGuard guard) throws IOException {
        guard.check();
        var definition = connections.binding(id, revision);
        if (definition.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_UNAVAILABLE");
        try {
            SnapshotFiles.require(definition.product());
        } catch (IllegalArgumentException unavailable) {
            throw new TaskService.Conflict(unavailable.getMessage());
        }
        var result = MountedFileWorkspace.execute(definition, sql == null ? "{\"operation\":\"files\"}" : sql,
                sql == null ? 200 : 32);
        guard.check();
        if (connections.binding(id, revision).archivedAt() != null)
            throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_UNAVAILABLE");
        return result;
    }

    private void grantedNativeRead(HttpExchange exchange,String id,AccessControl.Principal principal,
                                   ConnectionQueryProfiles.ReaderAccess reader,String tenant,boolean preview) throws Exception {
        var input=body(exchange);
        String revision=WorkspaceBatchPreview.text(input,"revision");
        String version=WorkspaceBatchPreview.text(input,"accessVersion");
        var row=connections.jdbcBinding(id,revision);
        String operation = preview ? WorkspaceScalarPreview.operation(input) : WorkspaceReadAccess.operation(row,input);
        if (!WorkspaceReadAccess.allows(row,reader) || !version.equals(WorkspaceReadAccess.version(row,reader))
                || !WorkspaceReadAccess.operations(row).contains(operation))
            throw new SecurityException("FORBIDDEN");
        Runnable authorize=()->{
            var current=tasks.currentPrincipal(principal);
            requireQueryNode(current);
            var scope=current.tenantScope;
            if (tenant==null ? scope!=null : scope==null || !tenant.equals(scope.tenant()))
                throw new SecurityException("FORBIDDEN");
            if (preview) WorkspaceScalarPreview.paths(tasks.workspaceActor(current,scope),id);
            var fresh=tenant==null ? tasks.queryReaderAccess(current)
                    : tasks.tenantResourceConnections(current,scope.login(),tenant,scope.revision()).reader(current.id);
            try {
                var live=connections.jdbcBinding(id,revision);
                if (!WorkspaceReadAccess.allows(live,fresh) || !version.equals(WorkspaceReadAccess.version(live,fresh))
                        || !WorkspaceReadAccess.operations(live).contains(operation))
                    throw new SecurityException("FORBIDDEN");
            } catch(IOException unavailable) {
                throw new SecurityException("FORBIDDEN");
            }
        };
        var request=((com.fasterxml.jackson.databind.node.ObjectNode)input).without("accessVersion");
        auditConnectionVersion(id,revision);
        try (var permit=admitWorkspaceRead(principal,tenant,id)) {
            authorize.run();
            Object result=switch (operation) {
                case WorkspaceReadAccess.OFFSET, WorkspaceReadAccess.PUBLISH, WorkspaceReadAccess.REPLACE, WorkspaceReadAccess.MEMBER, WorkspaceReadAccess.LIFECYCLE -> WorkspaceScalarPreview.describe(row,
                        tasks.workspaceActor(principal,principal.tenantScope),request,scalarChanges);
                case "DATA_V1" -> {
                    if (!ConnectionRegistry.tenantNativeData(row.product()) || request.size()!=2
                            || !request.path("query").isTextual()) throw new IllegalArgumentException("REQUEST_INVALID");
                    yield sqlWorkspace.readNative(row,request.get("query").textValue());
                }
                case "STREAM_NAMES_V1" -> MessageWorkspace.streams(row,request,authorize,connectionExplorer,
                        Objects.toString(tasks.workspaceMetricsNodeId(),"local"));
                case WorkspaceReadAccess.DIRECTORY, WorkspaceReadAccess.GROUP_PROGRESS -> MessageWorkspace.explore(row,request,authorize);
                case WorkspaceReadAccess.POSITION -> MessageWorkspace.read(row,request,(topic,partition)->{
                            authorize.run();
                            return io.github.rivomesh.api.MessageBrowse.Access.METADATA;
                        });
                default -> throw new SecurityException("FORBIDDEN");
            };
            authorize.run();
            json(exchange,200,result);
        }
    }

    private void handleConnectionQuery(HttpExchange exchange, String relative, String method,
                                       AccessControl.Principal principal, ConnectionQueryProfiles.ReaderAccess reader) throws Exception {
        requireQueryNode(principal);
        int slash = relative.indexOf('/');
        String id = relative.substring(0, slash);
        String action = relative.substring(slash + 1);
        String tenant = reader == null || reader.tenantAccess() == null ? null : reader.tenantAccess().tenant();
        if (action.equals("query/native") || action.equals("query/replacement-preview")) {
            if (!method.equals("POST") || reader==null || agentOnly || !reader.mayRead(id))
                throw new SecurityException("FORBIDDEN");
            grantedNativeRead(exchange,id,principal,reader,tenant,action.equals("query/replacement-preview"));
            return;
        }
        if (action.equals("query/preview") || action.equals("query/submit")) {
            if (!method.equals("POST") || tenant == null || principal.tenantScope == null
                    || !tenant.equals(principal.tenantScope.tenant())) throw new SecurityException("FORBIDDEN");
            restrictedBatch(exchange,id,principal,reader,action.equals("query/submit"));
            return;
        }
        if (action.equals("query/history")) {
            if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 420, "CONNECTION_QUERY_INVALID",
                    List.of("revision", "profileRevision", "database"));
            var database = selection.get("database");
            if (!selection.keySet().containsAll(Set.of("revision","profileRevision"))
                    || database != null && (database.isBlank() || database.length()>63)) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            String revision = selection.get("revision"), expected = selection.get("profileRevision");
            var originalBinding = connections.jdbcBinding(id,revision);
            var profile = queryCatalogProfile(current, id, revision, reader);
            if (!expected.equals(profile.profileRevision()))
                throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_CHANGED");
            var entries = tasks.workspaceHistory(tasks.restrictedQueryHistoryScope(current, profile, reader, database));
            recheckQueryAccess(current, id, revision, expected,reader);
            checkWorkspaceBinding(originalBinding);
            json(exchange, 200, Map.of("entries",entries));
            return;
        }
        if (action.equals("query-catalog")) {
            if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 420, "CONNECTION_QUERY_INVALID",
                    List.of("revision", "schema", "table", "database"));
            String revision = selection.get("revision");
            if (revision == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
            var originalBinding = connections.jdbcBinding(id,revision);
            var profile = queryCatalogProfile(principal, id, revision, reader);
            Object catalog;
            try (var permit = admitWorkspaceRead(principal,tenant,id)) {
                catalog = connectionQuery.catalog(principal,id,revision,profile.profileRevision(),
                        selection.get("schema"),selection.get("table"),selection.get("database"));
            }
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            if (!profile.profileRevision().equals(queryCatalogProfile(current, id, revision, reader).profileRevision()))
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
            checkWorkspaceBinding(originalBinding);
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
                else json(exchange, 200, Map.of("profile", connectionQuery.readerView(id, revision, reader)));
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
                        : connectionQuery.readerView(id, revision, reader).profileRevision();
                json(exchange, 200, Map.of("cancelled", connectionQuery.cancel(principal, id, input, profileRevision)));
            } else {
                var profile = queryCatalogProfile(principal, id, revision, reader);
                String profileRevision = profile.profileRevision();
                ConnectionQuery.Result result;
                WorkspaceTablePages.Page page = null;
                var lineage = restrictedLineage(principal,tenant,id,revision);
                var originalBinding = connections.jdbcBinding(id,revision);
                Runnable recheck = () -> recheckQueryAccess(principal,id,revision,profileRevision,reader);
                try (var permit = admitWorkspaceRead(principal,tenant,id)) {
                    WorkspaceTablePages.Owner owner = null;
                    JsonNode request = input;
                    if (input.has("table")) {
                        String schema=input.path("schema").asText("");
                        String table=input.path("table").asText("");
                        String database=input.path("database").textValue();
                        if (!BoundedSelect.identifier(schema) || !BoundedSelect.identifier(table)
                                || input.has("database") && (database==null || database.isBlank() || database.length()>63))
                            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
                        String session=singleHeader(exchange,"Authorization");
                        if (session==null) session=sessions.cookieId(exchange.getRequestHeaders().get("Cookie"),exchange.directOrigin);
                        if (session==null || session.isBlank()) throw new SecurityException("FORBIDDEN");
                        var scope=principal.tenantScope;
                        owner=new WorkspaceTablePages.Owner(AuditStore.hash(session),
                                principal.authorizationRevision+"|"+(scope==null?"":scope.revision()),tenant,
                                principal.id,id,revision,profileRevision,database,schema,table);
                        if (!input.has("pageToken")) {
                            var relation=(ConnectionQueryProfiles.Relation)connectionQuery.catalog(principal,id,revision,
                                    profileRevision,schema,table,database);
                            request=ConnectionQueryApi.projection(input,relation);
                        }
                    }
                    if (owner!=null && input.has("pageToken")) {
                        if (input.size()!=(input.has("database")?6:5) || !input.path("pageToken").isTextual()
                                || !input.path("start").isInt()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
                        page=tablePages.read(owner,input.get("pageToken").textValue(),input.get("start").intValue());
                        result=page.result();
                    } else {
                        result = connectionQuery.execute(principal,id,request,profileRevision,recheck,
                                tasks.restrictedQueryHistoryScope(principal,profile,reader,request.path("database").textValue()),permit,lineage);
                        if (owner!=null) {
                            page=tablePages.first(owner,result);
                            result=page.result();
                        }
                    }
                }
                var response = new LinkedHashMap<>(ConnectionQueryApi.response(result));
                if (page!=null || result.moreRows()) response.put("moreRows",result.moreRows());
                if (page!=null || result.clipped()) response.put("clipped",result.clipped());
                if (page!=null) {
                    recheck.run();
                    response.put("start",page.start());
                    response.put("totalLoaded",page.total());
                    if (page.token()!=null) response.put("pageToken",page.token());
                }
                if (result.origin()!=null) {
                    var current = tasks.currentPrincipal(principal);
                    var owner = workspaceOwner(exchange,current,id,result.origin().database(),revision,"QUERY:"+profileRevision);
                    if (owner!=null) {
                        try {
                            var ticket = workspaceResults.bind(result,gridIssuer(id,current,owner));
                            if (ticket!=null) {
                                response.put("origin",NativeSqlWorkspace.visibleOrigin(result.origin()));
                                response.put("references",ticket);
                            }
                        } catch (Exception unavailable) {
                            // Editing is optional. Recheck the underlying read before returning its rows.
                        }
                    }
                }
                recheck.run();
                checkWorkspaceBinding(originalBinding);
                json(exchange,200,response);
            }
            return;
        }
        error(exchange, 405, "METHOD_NOT_ALLOWED");
    }

    private io.github.rivomesh.api.WorkspaceExtension.Lineage restrictedLineage(
            AccessControl.Principal actor,String tenant,String id,String revision) {
        if (tenant==null || actor.tenantScope==null || !tenant.equals(actor.tenantScope.tenant())) return null;
        try {
            if (canUseGridLedger(id,actor)) return WorkspaceExtensions.local().lineage(connections.jdbcBinding(id,revision).product());
        } catch (Exception unavailable) {
            // A missing write owner must not prevent a bounded SELECT.
        }
        return null;
    }

    private void restrictedBatch(HttpExchange exchange,String id,AccessControl.Principal principal,
                                 ConnectionQueryProfiles.ReaderAccess reader,boolean submit) throws Exception {
        var actor = tasks.currentPrincipal(principal);
        if (!canUseGridLedger(id,actor)) throw new SecurityException("FORBIDDEN");
        var input = body(exchange);
        var params = submit ? pageQuery(exchange.getRequestURI().getRawQuery(),512,"WORKSPACE_WRITE_REQUEST_INVALID",
                List.of("revision","role","database")) : null;
        if (submit && params.size()!=3) throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        String revision = submit ? params.get("revision") : WorkspaceBatchPreview.text(input,"revision");
        String database = submit ? params.get("database") : WorkspaceBatchPreview.text(input,"database");
        if (!"QUERY".equals(submit ? params.get("role") : WorkspaceBatchPreview.text(input,"role")))
            throw new SecurityException("FORBIDDEN");
        var profile = queryCatalogProfile(actor,id,revision,reader);
        var owner = workspaceOwner(exchange,actor,id,database,revision,"QUERY:"+profile.profileRevision());
        if (owner==null) throw new SecurityException("FORBIDDEN");
        auditConnectionVersion(id,revision);
        var command = WorkspaceGridProtocol.request(submit ? WorkspaceWriteRequest.Kind.GRID_SUBMIT
                : WorkspaceWriteRequest.Kind.GRID_PREVIEW,owner,input,submit ? singleHeader(exchange,"X-Request-ID") : null);
        try (var work = submit ? tasks.reserveTenantWork(actor,actor.tenantScope.tenant(),null) : null) {
            recheckQueryAccess(actor,id,revision,profile.profileRevision(),reader);
            var original = submit ? null : connections.jdbcBinding(id,revision);
            var response = gridCommand(id,actor,command);
            if (!submit) {
                recheckQueryAccess(actor,id,revision,profile.profileRevision(),reader);
                checkWorkspaceBinding(original);
            }
            json(exchange,200,response);
        }
    }

    private ConnectionQueryProfiles.View queryCatalogProfile(AccessControl.Principal actor, String id, String revision, ConnectionQueryProfiles.ReaderAccess reader)
            throws IOException {
        var profile = actor.administers() ? connectionQuery.adminView(id, revision)
                : connectionQuery.readerView(id, revision, reader);
        if (profile == null || profile.state() != ConnectionQueryProfiles.State.ACTIVE)
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        return profile;
    }

    private void requireQueryNode(AccessControl.Principal principal) {
        if (!principal.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (connectionQuery == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
    }

    private void recheckQueryAccess(AccessControl.Principal principal, String id, String revision, String profileRevision, ConnectionQueryProfiles.ReaderAccess reader) {
        try {
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            var profile = queryCatalogProfile(current, id, revision, reader);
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

    private void workspaceWrite(HttpExchange exchange, String path, String method, AccessControl.Principal actor)
            throws Exception {
        if (path.equals(WORKSPACE_WRITE_CONNECTIONS)) {
            if (connections == null || !actor.administers() && !canListDelegatedWrites(actor)) throw new SecurityException("FORBIDDEN");
            var query = pageQuery(exchange.getRequestURI().getRawQuery(), 160,
                    "WORKSPACE_WRITE_REQUEST_INVALID", List.of("after", "limit", "archive"));
            boolean archived = "ARCHIVED".equals(query.get("archive"));
            if (query.containsKey("archive") && !archived) throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
            var page = connections.workspaceWriteConnections(query.getOrDefault("after", ""),
                    Integer.parseInt(query.getOrDefault("limit", "20")), actor,
                    id -> !nodes.workspaceWriteRouting() || nodes.workspaceWriteVisible(id, actor),
                    actor.administers() || canUseDelegatedWrites(actor) ? null : "WORKSPACE_WRITE_PROFILE_UNAVAILABLE", archived, scalarChanges!=null);
            tasks.currentPrincipal(actor);
            json(exchange, 200, page);
            return;
        }
        boolean routed = nodes.workspaceWriteRouting();
        if ((!routed && !actor.node(Objects.toString(tasks.workspaceMetricsNodeId(), "local")))
                || !actor.administers() && !canListDelegatedWrites(actor))
            throw new SecurityException("FORBIDDEN");
        String invalid = "WORKSPACE_WRITE_REQUEST_INVALID";
        String[] parts = path.split("/", -1);
        String id = parts[4], operation = parts[5], rawQuery = exchange.getRequestURI().getRawQuery();
        if (!actor.administers() && !actor.workspaceWriteScope().contains(id)) throw new SecurityException("FORBIDDEN");
        if (actor.writeScope != null) {
            var scope = actor.writeScope;
            connections.requireWriteTrust(id,tasks.tenantResourceConnections(actor,scope.login(),scope.tenant(),scope.revision()));
        }
        if (operation.equals("write-scalar")) {
            if (scalarChanges==null || !method.equals("POST") || rawQuery!=null)
                throw new SecurityException("FORBIDDEN");
            nodes.requireUnroutedWorkspaceWrite(id);
            json(exchange,200,scalarChanges.command(id,actor,body(exchange)));
            return;
        }
        if (operation.equals("write-owner")) {
            if (!actor.administers()) throw new SecurityException("FORBIDDEN");
            if (!routed) { error(exchange, 404, "NOT_FOUND"); return; }
            pageQuery(rawQuery, 0, invalid, List.of());
            if (method.equals("GET")) {
                var owner = nodes.workspaceWriteOwner(id);
                json(exchange, 200, owner == null ? null : Map.of("nodeId", owner.nodeId()));
            } else if (method.equals("PUT")) {
                if (workspaceWrites == null) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
                var body = body(exchange);
                if (!body.isObject() || body.size() != 1) throw new IllegalArgumentException(invalid);
                var definition = connections.jdbcBinding(id, ConnectionRegistry.text(body, "expectedRevision", 36, false));
                if (definition.archivedAt() != null || !WorkspaceWriter.supports(definition.product()))
                    throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
                tasks.currentPrincipal(actor);
                var owner = nodes.bindWorkspaceWriteOwner(id);
                json(exchange, 200, Map.of("nodeId", owner.nodeId()));
            } else error(exchange, 405, "METHOD_NOT_ALLOWED");
            return;
        }
        if (!routed) {
            if (workspaceWrites == null || !actor.administers() && !canUseDelegatedWrites(actor))
                throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
            nodes.requireUnroutedWorkspaceWrite(id);
        }
        if (operation.equals("write-database")) {
            if (!actor.administers() || actor.tenantMode || actor.writeScope!=null || actor.tenantScope!=null)
                throw new SecurityException("FORBIDDEN");
            if (workspaceWrites==null) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
            ConnectionRegistry.ProbeGuard guard = routed ? nodes.localWorkspaceWriteGuard(id) : () -> {};
            if (method.equals("GET")) {
                var query = pageQuery(rawQuery,160,invalid,List.of("revision","database"));
                json(exchange,200,workspaceWrites.databaseAccess(id,query.get("revision"),query.get("database"),actor,guard));
            } else if (method.equals("PUT") || method.equals("DELETE")) {
                pageQuery(rawQuery,0,invalid,List.of());
                var input = body(exchange);
                WorkspaceDatabaseGrant.Rights rights = null;
                if (method.equals("PUT")) {
                    WorkspaceWrites.fields(input,"expectedRevision","expectedGrantRevision","database","rights");
                    var r = input.path("rights");
                    WorkspaceWrites.fields(r,"submit","approve","direct");
                    rights = new WorkspaceDatabaseGrant.Rights(databaseActors(r.path("submit")),
                            databaseActors(r.path("approve")),databaseActors(r.path("direct")));
                } else WorkspaceWrites.fields(input,"expectedRevision","expectedGrantRevision","database");
                String next = workspaceWrites.configureDatabase(id,ConnectionRegistry.text(input,"expectedRevision",36,false),
                        ConnectionRegistry.text(input,"database",63,false),input.path("expectedGrantRevision").isNull()
                                ? null : ConnectionRegistry.text(input,"expectedGrantRevision",36,false),rights,actor,guard);
                json(exchange,200,next==null ? Map.of("state","REVOKED") : Map.of("revision",next));
            } else error(exchange,405,"METHOD_NOT_ALLOWED");
            return;
        }
        if (operation.equals("write-target")) {
            if (!method.equals("GET")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            if (workspaceWrites == null) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
            var query = pageQuery(rawQuery, 128, invalid, List.of("revision", "role"));
            // The target is connection metadata. A pinned executor still controls execution.
            if (routed && !nodes.workspaceWriteVisible(id, actor)) throw new SecurityException("FORBIDDEN");
            json(exchange, 200, workspaceWrites.sqlTarget(id, query.get("revision"), query.get("role"), actor));
            return;
        }
        boolean ddl = operation.startsWith("write-ddl-");
        WorkspaceWriteRequest request;
        int status = 200;
        if (operation.endsWith("profile")) {
            if (method.equals("GET")) {
                var query = pageQuery(rawQuery, 128, invalid, List.of("revision"));
                request = new WorkspaceWriteRequest(ddl ? WorkspaceWriteRequest.Kind.DDL_PROFILE : WorkspaceWriteRequest.Kind.PROFILE,
                        query.get("revision"), 0, null, null);
            } else if (method.equals("PUT") || method.equals("DELETE")) {
                if (!actor.administers()) throw new SecurityException("FORBIDDEN");
                ConnectionRegistry.ProbeGuard guard = routed ? nodes.localWorkspaceWriteGuard(id) : () -> {};
                if (workspaceWrites == null) throw new TaskService.Conflict("WORKSPACE_WRITE_PROFILE_UNAVAILABLE");
                pageQuery(rawQuery, 0, invalid, List.of());
                var input = body(exchange);
                if (method.equals("PUT")) json(exchange, 200, workspaceWrites.provision(id, input, actor, ddl, guard));
                else {
                    workspaceWrites.revoke(id, input, actor, ddl, guard);
                    json(exchange, 200, Map.of("state", "REVOKED"));
                }
                return;
            } else { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
        } else if (operation.equals("write-direct")) {
            if (!method.equals("POST")) { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
            if (!WorkspaceWrites.canWriteSql(actor, id, AccountGrants.Permission.WORKSPACE_WRITE_DIRECT))
                throw new SecurityException("FORBIDDEN");
            if (routed && !nodes.browserPermissionRolloutReady()) throw new TaskService.Conflict("WORKSPACE_WRITE_UPGRADE_REQUIRED");
            pageQuery(rawQuery, 0, invalid, List.of());
            var input = body(exchange);
            if (!actor.administers() && input.has("role")) throw new SecurityException("FORBIDDEN");
            request = new WorkspaceWriteRequest(WorkspaceWriteRequest.Kind.EXECUTE_DIRECT, null, 0, input,
                    singleHeader(exchange, "X-Request-ID"));
        } else if (parts.length == 6 && method.equals("POST")) {
            pageQuery(rawQuery, 0, invalid, List.of());
            var input = body(exchange);
            if (actor.writeScope != null && !input.has("sql")) throw new SecurityException("FORBIDDEN");
            request = new WorkspaceWriteRequest(ddl ? WorkspaceWriteRequest.Kind.SUBMIT_DDL : WorkspaceWriteRequest.Kind.SUBMIT,
                    null, 0, input, singleHeader(exchange, "X-Request-ID"));
            status = 201;
        } else if (!ddl && parts.length == 6 && method.equals("GET")) {
            var query = pageQuery(rawQuery, 160, invalid, List.of("after", "limit", "view"));
            var view = query.containsKey("view") ? Model.JSON.createObjectNode().put("view", query.get("view")) : null;
            request = new WorkspaceWriteRequest(WorkspaceWriteRequest.Kind.PAGE, query.getOrDefault("after", ""),
                    Integer.parseInt(query.getOrDefault("limit", "20")), view, null);
        } else if (parts.length == 7 && (method.equals("GET") || method.equals("POST"))) {
            pageQuery(rawQuery, 0, invalid, List.of());
            request = method.equals("GET") ? new WorkspaceWriteRequest(WorkspaceWriteRequest.Kind.INTENT, parts[6], 0, null, null)
                    : new WorkspaceWriteRequest(WorkspaceWriteRequest.Kind.DECIDE, parts[6], 0, body(exchange), null);
        } else { error(exchange, 405, "METHOD_NOT_ALLOWED"); return; }
        try {
            if (routed || request.kind() == WorkspaceWriteRequest.Kind.EXECUTE_DIRECT
                    || request.kind() == WorkspaceWriteRequest.Kind.PAGE) request.validate();
            if (routed) {
                boolean reviewedSql = request.kind() == WorkspaceWriteRequest.Kind.SUBMIT && request.input().has("sql");
                boolean direct = request.kind() == WorkspaceWriteRequest.Kind.EXECUTE_DIRECT;
                if ((reviewedSql || direct || request.kind() == WorkspaceWriteRequest.Kind.PAGE) && nodes.workspaceWriteOwner(id) == null) {
                    if (request.kind() == WorkspaceWriteRequest.Kind.PAGE) {
                        json(exchange, 200, new WorkspaceWrites.Page(List.of(), null));
                        return;
                    }
                    if (!WorkspaceWrites.canWriteSql(actor, id, direct ? AccountGrants.Permission.WORKSPACE_WRITE_DIRECT
                            : AccountGrants.Permission.WORKSPACE_WRITE_SUBMIT))
                        throw new SecurityException("FORBIDDEN");
                    if (workspaceWrites == null) throw new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
                    workspaceWrites.requireReviewedSqlConnection(id, request.input());
                    try {
                        nodes.bindReviewedSqlWorkspaceOwner(id, actor);
                    } catch (TaskService.Conflict conflict) {
                        if (!"WORKSPACE_WRITE_OWNER_ALREADY_BOUND".equals(conflict.getMessage())) throw conflict;
                    }
                }
            }
            json(exchange, status, routed ? nodes.routedWorkspaceWrite(id, request, actor)
                    : request.run(workspaceWrites, id, actor, () -> {}));
        } catch (NoSuchElementException absent) {
            if (request.kind() != WorkspaceWriteRequest.Kind.INTENT
                    || !"WORKSPACE_WRITE_INTENT_NOT_FOUND".equals(absent.getMessage())) throw absent;
            error(exchange, 404, "WORKSPACE_WRITE_INTENT_UNKNOWN");
        }
    }

    private TenantDirectory.ConnectionAccess tenantSqlAccess(AccessControl.Principal actor,String revision) {
        var scope = actor.tenantScope;
        if (scope == null || agentOnly || connections == null)
            throw new SecurityException("FORBIDDEN");
        var access = tasks.tenantResourceConnections(actor,scope.login(),scope.tenant(),revision);
        if (!access.roles().contains(TenantDirectory.Role.TENANT_ADMIN.name())) throw new SecurityException("FORBIDDEN");
        return access;
    }

    private AccessControl.Principal requireSqlActor(AccessControl.Principal supplied,String id) throws IOException {
        var actor = tasks.currentPrincipal(supplied);
        if (!actor.node(tasks.workspaceMetricsNodeId())) throw new SecurityException("FORBIDDEN");
        if (!actor.administers()) {
            if (id == null || actor.tenantScope == null) throw new SecurityException("FORBIDDEN");
            connections.requireTenantSql(tenantSqlAccess(actor,actor.tenantScope.revision()),id);
        }
        return actor;
    }

    // Archiving and restoring deliberately keeps the revision pinned by sync tasks.
    // A workspace response must also match the original visibility and grant generation.
    private void checkWorkspaceBinding(ConnectionRegistry.Definition original) throws IOException {
        var live = connections.jdbcBinding(original.id(), original.revision());
        if (original.archivedAt()!=null || live.archivedAt()!=null
                || !Objects.equals(original.updatedAt(),live.updatedAt())
                || !Objects.equals(original.workspaceAccess(),live.workspaceAccess()))
            throw new SecurityException("FORBIDDEN");
    }

    private void checkSqlDelivery(AccessControl.Principal actor, ConnectionRegistry.Definition original)
            throws IOException {
        requireSqlActor(actor,original.id());
        checkWorkspaceBinding(original);
    }

    private Object connectionCatalog(HttpExchange exchange, String path, AccessControl.Principal principal) throws Exception {
        String[] parts = path.split("/", -1);
        var actor = requireSqlActor(principal,parts.length > 4 ? parts[4] : null);
        if (connections == null) throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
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
            var selected = connections.jdbcBinding(parts[4], selection.get("revision"));
            selected.roleSettings(role);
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
            checkSqlDelivery(actor,selected);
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
        if (remote != null && (actor.tenantScope != null || !actor.node(remote))) throw new SecurityException("FORBIDDEN");
        var role = query.containsKey("role") ? ConnectionRegistry.role(query.get("role")) : null;
        var originalBinding = connections.jdbcBinding(id, revision);
        var selected = originalBinding;
        if (actor.tenantScope != null && !workspace) {
            var scope = actor.tenantScope;
            var access = tasks.tenantResourceConnections(actor,scope.login(),scope.tenant(),singleHeader(exchange,"X-Authorization-Revision"));
            if (!access.administrator() || !access.canBind(selected)) throw new SecurityException("FORBIDDEN");
        }
        if (role != null) selected.roleSettings(role);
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
        if (workspace) checkSqlDelivery(actor,originalBinding);
        else {
            connections.jdbcBinding(id, revision);
            if (versioned) tasks.currentPrincipal(actor);
        }
        return result;
    }

    private WorkspaceResultReferences.Scope workspaceOwner(HttpExchange exchange, AccessControl.Principal actor,
            String id, String database, String revision, String role) {
        var tenant = actor.tenantScope;
        if (tenant == null && (!actor.administers() || actor.tenantMode)) return null;
        String authorization = singleHeader(exchange,"Authorization");
        String session = authorization != null ? authorization :
                sessions.cookieId(exchange.getRequestHeaders().get("Cookie"),exchange.directOrigin);
        if (session == null || session.isBlank()) return null;
        String binding = AuditStore.hash(io.github.rivomesh.cdc.Codec.encode(Arrays.asList(
                tenant == null ? null : tenant.revision(),actor.authorizationRevision,role)));
        return new WorkspaceResultReferences.Scope(tenant == null ? "@platform" : tenant.tenant(),actor.id,
                AuditStore.hash(session),id,database,revision,binding);
    }

    // Grid changes require a write owner and do not grant native SQL access.
    private boolean canUseGridLedger(String id, AccessControl.Principal actor) throws Exception {
        if (workspaceWrites == null) return false;
        if (actor.tenantScope == null) {
            if (actor.tenantMode || !actor.administers()) return false;
        } else if (!tasks.workspaceActor(actor,actor.tenantScope).workspaceWriterReadScope().contains(id)) return false;
        return nodes.workspaceWriteRouting() || standaloneAuthorization;
    }

    private WorkspaceResultReferences.Issuer gridIssuer(String id,AccessControl.Principal current,
            WorkspaceResultReferences.Scope owner) {
        return rows -> Model.JSON.treeToValue(gridCommand(id,current,
                WorkspaceGridProtocol.request(WorkspaceWriteRequest.Kind.GRID_BIND,owner,
                        Model.JSON.valueToTree(rows),null)),WorkspaceResultReferences.Ticket.class);
    }

    private JsonNode gridCommand(String id, AccessControl.Principal actor, WorkspaceWriteRequest command) throws Exception {
        if (!canUseGridLedger(id,actor)) throw new SecurityException("FORBIDDEN");
        var scope = actor.tenantScope;
        if (scope != null) {
            actor = tasks.workspaceActor(actor,scope);
            connections.requireWriteTrust(id,tasks.tenantResourceConnections(actor,scope.login(),scope.tenant(),scope.revision()));
            if (!actor.workspaceWriterReadScope().contains(id)) throw new SecurityException("FORBIDDEN");
        }
        if (nodes.workspaceWriteRouting()) {
            // Pin only a verified editable result. Ordinary reads and subsequent requests cannot move an owner.
            if (command.kind()==WorkspaceWriteRequest.Kind.GRID_BIND && nodes.workspaceWriteOwner(id)==null) {
                var owner = WorkspaceGridProtocol.validate(command);
                var definition = connections.jdbcBinding(id,owner.revision());
                if (definition.archivedAt()!=null || WorkspaceExtensions.local().planner(definition.product())==null
                        || !WorkspaceWriter.supports(definition.product())) throw new SecurityException("FORBIDDEN");
                try {
                    nodes.bindReviewedSqlWorkspaceOwner(id,actor);
                } catch (TaskService.Conflict conflict) {
                    if (!"WORKSPACE_WRITE_OWNER_ALREADY_BOUND".equals(conflict.getMessage())) throw conflict;
                }
            }
            return nodes.routedWorkspaceWrite(id,command,actor);
        }
        nodes.requireUnroutedWorkspaceWrite(id);
        return command.run(workspaceWrites,id,actor,()->nodes.requireUnroutedWorkspaceWrite(id));
    }

    private void submitWorkspaceBatch(HttpExchange exchange,String id,AccessControl.Principal principal) throws Exception {
        var actor = requireSqlActor(principal,id);
        if (!canUseGridLedger(id,actor)) throw new SecurityException("FORBIDDEN");
        var query = pageQuery(exchange.getRequestURI().getRawQuery(),512,"WORKSPACE_WRITE_REQUEST_INVALID",
                List.of("revision","role","database"));
        if (query.size()!=3) throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        var role = ConnectionRegistry.role(query.get("role"));
        var revision = query.get("revision");
        var binding = connections.jdbcBinding(id,revision);
        binding.roleSettings(role);
        if (binding.archivedAt()!=null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        var owner = workspaceOwner(exchange,actor,id,query.get("database"),revision,role.name());
        if (owner == null) throw new SecurityException("FORBIDDEN");
        auditConnectionVersion(id,revision);
        var command = WorkspaceGridProtocol.request(WorkspaceWriteRequest.Kind.GRID_SUBMIT,owner,
                body(exchange),singleHeader(exchange,"X-Request-ID"));
        json(exchange,200,gridCommand(id,actor,command));
    }

    private void previewWorkspaceBatch(HttpExchange exchange,String id,AccessControl.Principal principal) throws Exception {
        var actor = requireSqlActor(principal,id);
        var input = body(exchange);
        String revision = WorkspaceBatchPreview.text(input,"revision");
        String database = WorkspaceBatchPreview.text(input,"database");
        var role = ConnectionRegistry.role(WorkspaceBatchPreview.text(input,"role"));
        var owner = workspaceOwner(exchange,actor,id,database,revision,role.name());
        if (owner == null) throw new SecurityException("FORBIDDEN");
        var definition = connections.jdbcBinding(id,revision);
        definition.roleSettings(role);
        if (definition.archivedAt()!=null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        var planner = WorkspaceExtensions.local().planner(definition.product());
        if (planner == null) throw new TaskService.Conflict("WORKSPACE_RESULT_INVALID");
        auditConnectionVersion(id,revision);
        Object preview = canUseGridLedger(id,actor)
                ? gridCommand(id,actor,WorkspaceGridProtocol.request(WorkspaceWriteRequest.Kind.GRID_PREVIEW,owner,input,null))
                : workspaceResults.preview(owner,planner,input);
        var current = requireSqlActor(actor,id);
        if (!owner.equals(workspaceOwner(exchange,current,id,database,revision,role.name())))
            throw new SecurityException("FORBIDDEN");
        checkWorkspaceBinding(definition);
        json(exchange,200,preview);
    }

    private static java.util.Set<String> databaseActors(JsonNode list) {
        if (!list.isArray() || list.size()>500) throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        var result = new java.util.HashSet<String>();
        for (var id : list) {
            if (!id.isTextual() || !id.textValue().matches("[A-Za-z0-9_.@-]{1,128}") || !result.add(id.textValue()))
                throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        }
        return result;
    }

    private void browseMessages(HttpExchange exchange,String id,AccessControl.Principal principal) throws Exception {
        if (agentOnly || connections==null || !principal.administers() && principal.tenantScope==null)
            throw new SecurityException("FORBIDDEN");
        var input = body(exchange);
        String revision = WorkspaceBatchPreview.text(input,"revision");
        String tenant = principal.tenantScope==null ? null : principal.tenantScope.tenant();
        if (tenant != null && !tenantSqlAccess(principal,singleHeader(exchange,"X-Authorization-Revision")).owns(id))
            throw new SecurityException("FORBIDDEN");
        var source = connections.jdbcBinding(id,revision);
        Runnable authorize = () -> {
            var current = tasks.currentPrincipal(principal);
            requireQueryNode(current);
            try {
                var live = connections.jdbcBinding(id,revision);
                if ((input.path("resource").has("consumerGroup") || input.has("resource")
                        && MessageWorkspace.hasStreamProgress(source.product())) && (live.archivedAt()!=null
                        || !WorkspaceReadAccess.operations(live).contains(WorkspaceReadAccess.GROUP_PROGRESS)))
                    throw new SecurityException("FORBIDDEN");
                if (live.archivedAt()!=null) throw new SecurityException("FORBIDDEN");
                if (tenant!=null) {
                    var access = tenantSqlAccess(current,singleHeader(exchange,"X-Authorization-Revision"));
                    if (!tenant.equals(current.tenantScope.tenant()) || !access.owns(id) || !access.canList(live)
                            || !access.canUseTrust(live)) throw new SecurityException("FORBIDDEN");
                } else if (!current.administers() || current.tenantMode) throw new SecurityException("FORBIDDEN");

            } catch (IOException unavailable) {
                throw new SecurityException("FORBIDDEN");
            }
        };
        auditConnectionVersion(id,revision);
        try (var permit = admitWorkspaceRead(principal,tenant,id)) {
            if (input.has("after")) {
                json(exchange,200,MessageWorkspace.streams(source,input,authorize,connectionExplorer,
                        Objects.toString(tasks.workspaceMetricsNodeId(),"local")));
            } else if (input.has("resource")) {
                json(exchange,200,MessageWorkspace.explore(source,input,authorize));
            } else {
                json(exchange,200,MessageWorkspace.read(source,input,(topic,partition)-> {
                    authorize.run();
                    return io.github.rivomesh.api.MessageBrowse.Access.METADATA;
                }));
            }
        }
    }

    private void executeWorkspaceSql(HttpExchange exchange, String id, AccessControl.Principal principal) throws Exception {
        var actor = requireSqlActor(principal,id);
        if (agentOnly || connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var input = body(exchange);
        var fields = new HashSet<String>();
        input.fieldNames().forEachRemaining(fields::add);
        if (!fields.containsAll(Set.of("revision", "role", "sql", "limit"))
                || !Set.of("revision", "role", "sql", "database", "limit", "executionId", "estimate").containsAll(fields)
                || input.has("estimate") && (!input.path("estimate").isBoolean() || !input.path("estimate").booleanValue())
                || !input.path("revision").isTextual() || !input.path("role").isTextual() || !input.path("sql").isTextual()
                || input.has("database") && !input.path("database").isTextual()
                || !input.path("limit").isIntegralNumber() || !input.path("limit").canConvertToInt())
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        String executionId=input.has("executionId")?sqlExecutionId(input):null;
        var role = ConnectionRegistry.role(input.path("role").textValue());
        String revision = input.path("revision").textValue(), database = input.path("database").textValue();
        var selected = connections.jdbcBinding(id, revision);
        selected.roleSettings(role);
        if (selected.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        auditConnectionVersion(id,input.path("revision").textValue());
        if (executionId!=null&&!NativeSqlWorkspace.supportsCancellation(selected.product()))
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        String submittedSql = input.path("sql").textValue();
        if (input.has("estimate")) {
            var provider = WorkspaceExtensions.local().estimate(selected.product());
            if (provider == null || (submittedSql = provider.estimate(submittedSql)) == null)
                throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        }
        String originalSql = NativeDataWorkspace.supports(selected.product()) ? null : submittedSql;
        var summary = WorkspaceSqlAudit.start(originalSql, selected.revision(), tasks.workspaceMetricsNodeId(), role.name());
        if (originalSql != null) tasks.prepareWorkspaceSqlDetail();
        var audited=auditScope.get();
        if (audited!=null) audited.begin.sql=summary;
        String historyScope=tasks.workspaceHistoryScope(actor,id,revision,role.name(),database);
        long began=System.nanoTime();
        var cancellation=new NativeSqlWorkspace.Cancellation();
        var key=executionId==null?null:new SqlExecutionKey(actor,id,executionId);
        if (key!=null&&activeSql.putIfAbsent(key,cancellation)!=null)
            throw new TaskService.Conflict("SQL_WORKSPACE_BUSY");
        Thread watcher = null;
        try (var permit=admitWorkspaceRead(actor,actor.tenantScope==null ? null : actor.tenantScope.tenant(),id)) {
            var remote = key == null ? null : tasks.sqlCancellation(actor,id,executionId);
            if (remote != null) watcher = remote.watch(cancellation);
            var result = sqlWorkspace.execute(selected, database, submittedSql,
                    input.path("limit").intValue(),cancellation);
            if (audited!=null) {
                audited.begin.operationHash=historyScope;
                audited.begin.sql=summary.finished(result);
                if (originalSql != null) audited.sqlDetail = WorkspaceSqlDetail.completed(originalSql, result);
            }
            var current = tasks.currentPrincipal(actor);
            var actions = input.has("estimate") ? List.<WorkspaceExtensions.Decision>of() : WorkspaceExtensions.local().editing(selected.product(),
                    current.administers() || current.workspaceWriterReadScope().contains(id), Set.of());
            String editDatabase = result.editDatabase(database);
            if (!actions.isEmpty() && editDatabase != null && !editDatabase.isBlank()) {
                var owner = workspaceOwner(exchange,current,id,editDatabase,revision,role.name());
                if (owner != null) {
                    try {
                        if (canUseGridLedger(id,current)) {
                            result = workspaceResults.bind(result,gridIssuer(id,current,owner));
                        } else result = workspaceResults.bind(result,owner);
                    } catch (TaskService.Conflict unavailable) {
                        // An unavailable ledger must not invalidate an otherwise successful read.
                        actions = List.of();
                    }
                }
            }
            if (result.results().size()==1 && result.results().getFirst().references()!=null) {
                var table = result.results().getFirst();
                var verified = java.util.EnumSet.of(io.github.rivomesh.api.WorkspaceExtension.Action.INSERT);
                if (!table.rows().isEmpty()) {
                    verified.add(io.github.rivomesh.api.WorkspaceExtension.Action.DELETE);
                    if (table.origin().columns().stream().anyMatch(column -> column.writable()))
                        verified.add(io.github.rivomesh.api.WorkspaceExtension.Action.UPDATE);
                }
                actions = WorkspaceExtensions.local().editing(selected.product(),
                        current.administers() || current.workspaceWriterReadScope().contains(id),verified);
            }
            var response = result.publicResult(actions);
            checkSqlDelivery(actor,selected);
            json(exchange, 200, response);
        } catch (java.sql.SQLException failure) {
            boolean cancelled = cancellation.requested() && NativeSqlWorkspace.statementCancelled(selected.product(), failure);
            if (audited!=null) {
                audited.begin.operationHash=historyScope;
                audited.begin.sql=summary.finished(cancelled?"CANCELLED":"DATABASE_ERROR",
                        WorkspaceSqlAudit.elapsed(began),null,null,null,failure.getSQLState());
                if (originalSql != null) audited.sqlDetail = WorkspaceSqlDetail.statementOnly(originalSql);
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
            checkSqlDelivery(actor,selected);
            json(exchange, 422, response);
        } finally {
            if (watcher != null) watcher.interrupt();
            if (key!=null) activeSql.remove(key,cancellation);
        }
    }

    private Object workspaceSqlHistory(HttpExchange exchange, String id, AccessControl.Principal principal) throws Exception {
        var actor = requireSqlActor(principal,id);
        if (agentOnly || connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var selection = pageQuery(exchange.getRequestURI().getRawQuery(), 4096, "SQL_WORKSPACE_INVALID",
                List.of("revision", "role", "database"));
        String revision=selection.get("revision"), database=selection.get("database");
        if (revision==null || !selection.containsKey("role")) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var role = ConnectionRegistry.role(selection.get("role"));
        var selected = connections.jdbcBinding(id, revision);
        selected.roleSettings(role);
        NativeSqlWorkspace.sqlScope(selected,database);
        var entries = tasks.workspaceHistory(tasks.workspaceHistoryScope(actor,id,revision,role.name(),database));
        checkSqlDelivery(actor,selected);
        return Map.of("entries",entries);
    }

    private static String sqlExecutionId(JsonNode input) {
        String executionId=input.path("executionId").textValue();
        if (executionId==null||!executionId.matches("[A-Za-z0-9_-]{8,64}"))
            throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        return executionId;
    }

    private void cancelWorkspaceSql(HttpExchange exchange,String id,AccessControl.Principal supplied) throws Exception {
        var actor = requireSqlActor(supplied,id);
        var input=body(exchange);
        if (input.size()!=1) throw new IllegalArgumentException("SQL_WORKSPACE_INVALID");
        var execution = sqlExecutionId(input);
        var cancellation=activeSql.get(new SqlExecutionKey(actor,id,execution));
        try {
            var remote = tasks.sqlCancellation(actor,id,execution);
            if (cancellation!=null) cancellation.request();
            json(exchange,200,Map.of("requested",cancellation!=null || remote!=null && remote.request()));
        } catch (java.sql.SQLException unavailable) {
            error(exchange,409,"SQL_WORKSPACE_CANCEL_UNAVAILABLE");
        }
    }

    private ConnectionExplorer.Page browseSavedConnection(String id, String revision, ConnectionRegistry.Role role,
                                                          String executor, ConnectionExplorer.BrowseSelection selection,
                                                          ConnectionRegistry.ProbeGuard guard) throws IOException {
        if (connectionExplorer == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var selected = connections.jdbcBinding(id, revision);
        selected.roleSettings(role);
        guard.check();
        var page = connectionExplorer.catalog(selected, executor, selection, role);
        connections.jdbcBinding(id, revision);
        return page;
    }

    private String requireConnectionTestAccess(AccessControl.Principal actor, String id) throws IOException {
        if (actor.testsConnection(id)) return null;
        String creatorAccountKey = tasks.queryReaderKey(actor);
        if (!connections.creatorOwnsConnection(id, creatorAccountKey))
            throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        return creatorAccountKey;
    }

    private Map<String, Object> probeSavedConnection(String id, String revision, ConnectionRegistry.Role role,
                                                     String executor, AccessControl.Principal supplied,
                                                     ConnectionRegistry.ProbeGuard guard) throws IOException {
        return probeSavedConnection(id,revision,role,executor,supplied,guard,null);
    }

    private Map<String, Object> probeSavedConnection(String id, String revision, ConnectionRegistry.Role role,
            String executor, AccessControl.Principal supplied, ConnectionRegistry.ProbeGuard guard,
            TenantInFlight.Permit permit) throws IOException {
        if (connections == null) throw new TaskService.Conflict("CONNECTION_EXECUTOR_UNAVAILABLE");
        var actor = tasks.currentPrincipal(supplied);
        String creatorAccountKey = requireConnectionTestAccess(actor, id);
        ConnectionRegistry.ProbeGuard authorized = () -> {
            guard.check();
            var current = tasks.currentPrincipal(actor);
            if (!current.node(executor)) throw new SecurityException("FORBIDDEN");
            requireConnectionTestAccess(current, id);
        };
        if (actor.administers()) {
            var tested = connections.test(id, revision, role, executor, authorized);
            connectionMetrics.record(tested);
            return tested.view();
        }
        var observation = connections.observeSavedConnection(id, revision, role, executor, authorized, true, creatorAccountKey,permit);
        ConnectionRegistry.Definition tested;
        synchronized (tasks) {
            authorized.check();
            tested = connections.persistProbe(id, observation, true, creatorAccountKey, tasks.guardManagedAccess(actor));
        }
        connectionMetrics.record(tested);
        return connections.delegatedProbeView(tested);
    }

    private void taskWorkspaceHistory(HttpExchange exchange, String taskId, AccessControl.Principal actor) throws Exception {
        if (!actor.task(taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        var request = taskMetricsRequest(exchange,taskId);
        request.validate();
        var routed = nodes.routeOwnerQuery(request, actor);
        json(exchange, 200, routed == null ? tasks.taskWorkspaceHistory(request, actor) : routed);
    }

    private static TaskRequest taskMetricsRequest(HttpExchange exchange, String taskId) throws Exception {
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
        return request;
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
    private String requestPath(HttpExchange exchange) {
        var uri = exchange.getRequestURI();
        return exchange.directOrigin == null && !publicPath.isEmpty() && uri.getRawPath().startsWith(publicPath + "/")
                ? uri.getPath().substring(publicPath.length()) : uri.getPath();
    }

    private boolean sessionOrigin(HttpExchange exchange,String origin){
        if(origin==null)return false;
        if(exchange.directOrigin!=null)return exchange.directOrigin.equals(origin);
        var address = sessionConfig.publicAddress();
        String expected=address!=null?address.origin():(sessionConfig.secureCookie?"https://":"http://")+singleHeader(exchange,"Host");
        return expected.equals(origin);
    }
    private void handleManagedFiles(HttpExchange exchange, String method, String path,
                                    AccessControl.Principal supplied, AccountGrants.ResourceScope scope) throws Exception {
        var actor = tasks.currentPrincipal(supplied);
        if (scope.all() && !actor.administers()) throw new SecurityException("FORBIDDEN");
        if (managedFiles == null) throw new TaskService.Conflict("MANAGED_FILES_UNAVAILABLE");
        try {
            String[] segments = path.split("/", -1);
            if (segments.length == 3) {
                if (method.equals("GET")) {
                    json(exchange, 200, managedFiles.list(pageQuery(exchange.getRequestURI().getRawQuery(), 96,
                            "MANAGED_FILE_INVALID", List.of("after")).getOrDefault("after", ""),scope));
                    return;
                }
                if (scope.all() && method.equals("POST")) {
                    var saved = managedFiles.upload(null, body(exchange, ManagedFiles.MAX_UPLOAD_BODY_BYTES), tasks.guardManagedAccess(actor));
                    auditConnectionVersion(saved.id(), Integer.toString(saved.version()));
                    json(exchange, 201, saved);
                    return;
                }
            }
            if (segments.length >= 4 && segments[3].matches(ManagedFiles.ID)) {
                String id = segments[3];
                if (scope.all() && segments.length == 5 && segments[4].equals("references") && method.equals("GET")) {
                    managedFiles.entry(id);
                    var matches = connections.managedFileReferences(id);
                    boolean more = matches.size() > 50;
                    json(exchange, 200, Map.of("connections", more ? matches.subList(0, 50) : matches, "more", more));
                    return;
                }
                if (segments.length == 5 && segments[4].equals("versions")) {
                    if (method.equals("GET")) {
                        json(exchange, 200, managedFiles.versions(id));
                        return;
                    }
                    if (method.equals("POST")) {
                        var input = body(exchange, ManagedFiles.MAX_UPLOAD_BODY_BYTES);
                        ManagedFiles.Entry saved;
                        synchronized (tasks) {
                            tasks.currentPrincipal(actor);
                            saved = managedFiles.upload(id,input,tasks.guardManagedAccess(actor));
                        }
                        auditConnectionVersion(id, Integer.toString(saved.version()));
                        json(exchange, 201, saved);
                        return;
                    }
                }
                if (segments.length == 6 && segments[4].equals("versions") && segments[5].matches("[1-9][0-9]?")
                        && method.equals("GET")) {
                    auditConnectionVersion(id, segments[5]);
                    json(exchange, 200, managedFiles.download(id, Integer.parseInt(segments[5])));
                    return;
                }
                if (segments.length == 5 && segments[4].equals("archive") && method.equals("POST")) {
                    var input = body(exchange);
                    ManagedFiles.Entry saved;
                    synchronized (tasks) {
                        tasks.currentPrincipal(actor);
                        saved = managedFiles.archive(id,input,tasks.guardManagedAccess(actor));
                    }
                    auditConnectionVersion(id, Integer.toString(saved.version()));
                    json(exchange, 200, saved);
                    return;
                }
            }
            error(exchange, 404, "NOT_FOUND");
        } catch (NoSuchElementException absent) {
            error(exchange, 404, "MANAGED_FILE_GONE");
        } catch (IOException unavailable) {
            if (unavailable instanceof AuditStore.Unavailable) throw unavailable;
            throw new ControlStore.Unavailable(unavailable);
        }
    }

    private String auditAction(String method,String path){
        if (tenantAuditRoute(path,method) || tenantQueryRoute(path,method) || tenantWriteRoute(path,method)) return auditAction(method,"/api/"+path.split("/",5)[4]);
        if (tenantFileRoute(path,method)) return auditAction(method,"/api"+path.substring(("/api/tenants/"+path.split("/")[3]).length()));
        if (method.equals("POST") && path.startsWith("/api/tenants/") && path.endsWith("/connections"))
            return "CREATE_TENANT_CONNECTION";
        if (method.equals("PUT") && tenantConnectionRoute(path,method) && path.split("/").length==6) return "UPDATE_TENANT_CONNECTION";
        if (tenantConnectionRoute(path,method)) return method.equals("GET") ? "GET_TENANT_CONNECTIONS"
                : method + "_TENANT_CONNECTION_" + path.substring(path.lastIndexOf('/')+1).replace('-','_').toUpperCase(Locale.ROOT);
        if (tenantTasksPath(path)) {
            var parts = path.split("/");
            if (path.endsWith("/preview-mapping") && method.equals("POST")) return "POST_TENANT_TASK_PREVIEW_MAPPING";
            if (parts.length>=7 && TENANT_RECOVERY_READS.contains(parts[6]))
                return method+"_TENANT_TASK_"+parts[6].replace('-','_').toUpperCase(Locale.ROOT);
            if (parts.length>=7 && parts[6].equals("validations"))
                return method+"_TENANT_TASK_VALIDATION_"+(parts.length<8?"LIST":parts.length==8?"REPORT":parts[8].toUpperCase(Locale.ROOT));
            if (parts.length >= 8 && parts[6].equals("configuration"))
                return method+"_TENANT_TASK_CONFIG_"+parts[7].replace('-','_').toUpperCase(Locale.ROOT)+(parts.length==9?"_VALIDATE":"");
            if (parts.length == 8 && parts[6].equals("control-commands")) return "GET_TENANT_TASK_COMMAND_RECEIPT";
            if (parts.length == 8) return tenantDdlRoute(path).audit(parts[7]);
            if (parts.length == 7 && Set.of("configuration","capture-recovery","capture-exclusions","structure","tuning").contains(parts[6]))
                return method + "_TENANT_TASK_" + parts[6].replace('-','_').toUpperCase(Locale.ROOT);
            return method + "_TENANT_TASKS";
        }
        if (tenantSettingsPath(path)) return method + "_TENANT_SETTINGS";
        if (tenantSessionPath(path)) return "GET_SESSION_TENANT";
        if (path.equals("/api/session/tenants")) return "GET_SESSION_TENANTS";
        if (path.equals("/api/platform/tenants") || path.startsWith("/api/platform/tenants/"))
            return method + "_PLATFORM_TENANTS";
        if (path.equals("/api/managed-files") || path.startsWith("/api/managed-files/")) {
            if (method.equals("POST")) return path.endsWith("/archive") ? "ARCHIVE_MANAGED_FILE" : "UPLOAD_MANAGED_FILE";
            return path.matches("/api/managed-files/[^/]+/versions/[0-9]+")
                    ? "DOWNLOAD_MANAGED_FILE" : "LIST_MANAGED_FILES";
        }
        if ("GET".equals(method) && (path.matches(AUDIT_SQL_DETAIL_ROUTE) || path.matches(CLUSTER_SQL_DETAIL_ROUTE)))
            return "GET_AUDIT_SQL_DETAIL";
        if(path.equals("/api/cluster/execution"))return method.equals("POST")?"POST_CLUSTER_EXECUTION":"GET_CLUSTER_EXECUTION";
        if ("POST".equals(method) && "/api/session".equals(path)) return "POST_SESSION_LOGIN";
        if ("POST".equals(method) && "/api/session/logout".equals(path)) return "POST_SESSION_LOGOUT";
        if ("/api/session/revocation".equals(path))
            return method.equals("POST") ? "POST_SESSION_REVOCATION" : "GET_SESSION_REVOCATION";
        if (browserEntryRoute(path, method)) return method + "_BROWSER_ENTRY";
        if ("/api/session/settings".equals(path)) return method.equals("PUT") ? "PUT_SESSION_POLICY" : "GET_SESSION_POLICY";
        if (path.startsWith("/api/tenants/") && path.endsWith("/notifications/read")) return "NOTIFICATION_READ";
        if (path.startsWith("/api/tenants/") && path.endsWith("/realtime")) return "SESSION";
        if ("/api/notifications/read".equals(path)) return "NOTIFICATION_READ";
        if ("/api/realtime".equals(path)) return "SESSION";
        if ("/api/session/activity".equals(path)) return "POST_SESSION_ACTIVITY";
        if (path.equals("/api/query-connections")) return "GET_GRANTED_QUERY_CONNECTIONS";
        if (path.equals("/api/connection-status")) return "GET_GRANTED_CONNECTION_STATUS";
        if (path.matches("/api/accounts/system-roles/[^/]+")) return method + "_ACCOUNT_SYSTEM_ROLE";
        if (path.matches("/api/accounts/roles/[^/]+")) return method + "_ACCOUNT_ROLE";
        if (path.matches("/api/accounts/[^/]+/memberships")) return method + "_ACCOUNT_MEMBERSHIPS";
        if (path.matches("/api/accounts/[^/]+/grants")) return method + "_ACCOUNT_GRANTS";
        if (path.matches("/api/connection-access/[^/]+")) return method + "_CONNECTION_STATUS_ACCESS";
        if (path.matches("/api/connections/[^/]+/file-preview")) return method + "_CONNECTION_FILE_PREVIEW";
        if (path.matches("/api/connections/[^/]+/query-profile/readers")) return "PUT_CONNECTION_QUERY_READERS";
        if (path.matches("/api/connections/[^/]+/query-profile")) return method + "_CONNECTION_QUERY_PROFILE";
        if (path.matches("/api/connections/[^/]+/query-catalog")) return method + "_CONNECTION_QUERY_CATALOG";
        if (path.matches("/api/connections/[^/]+/query/replacement-preview")) return "PREVIEW_WORKSPACE_REPLACEMENT";
        if (path.matches("/api/connections/[^/]+/query/native")) return "READ_GRANTED_WORKSPACE_DATA";
        if (path.matches("/api/connections/[^/]+/query/history")) return "GET_RESTRICTED_QUERY_HISTORY";
        if (path.matches("/api/connections/[^/]+/query(?:/cancel)?")) return "POST_CONNECTION_QUERY";
        if (path.matches("/api/connections/[^/]+/test")) return "POST_CONNECTION_TEST";
        if (path.matches("/api/connections/[^/]+/metadata")) return "PUT_CONNECTION_METADATA";
        if (path.matches("/api/connections/[^/]+/creator-access")) return "REVOKE_CONNECTION_CREATOR_ACCESS";
        if (path.matches("/api/connections/[^/]+/archive")) return "POST_CONNECTION_ARCHIVE";
        if (path.matches("/api/connections/[^/]+/restore")) return "POST_CONNECTION_RESTORE";
        if (path.matches("/api/connections/[^/]+/preflight")) return "POST_CONNECTION_PREFLIGHT";
        String slotAction = LegacyJdbcOperations.name("replicationSlotConnectionRoute", "replication-slot");
        if (path.matches("/api/connections/[^/]+/" + java.util.regex.Pattern.quote(slotAction)))
            return LegacyJdbcOperations.name("replicationSlotConnectionAudit", "POST_REPLICATION_SLOT");
        if (path.matches("/api/v1/connections/[^/]+/write-owner")) return method + "_WORKSPACE_WRITE_OWNER";
        if (path.matches("/api/v1/connections/[^/]+/(?:write-(?:ddl-)?profile|write-database|write-ddl-intents|write-direct|write-scalar|write-target|write-intents(?:/[^/]+)?)"))
            return method + "_WORKSPACE_WRITE";
        if (path.matches("/api/v1/connections/[^/]+/messages")) return "BROWSE_MESSAGE_METADATA";
        if (path.matches("/api/v1/connections/[^/]+/sql")) return "EXECUTE_NATIVE_SQL";
        if (path.matches("/api/(?:v1/connections/[^/]+/sql|connections/[^/]+/query)/submit")) return "SUBMIT_WORKSPACE_BATCH";
        if (path.matches("/api/(?:v1/connections/[^/]+/sql|connections/[^/]+/query)/preview")) return "PREVIEW_WORKSPACE_BATCH";
        if (path.matches("/api/v1/connections/[^/]+/sql/cancel")) return "CANCEL_NATIVE_SQL";
        if (path.matches("/api/v1/connections/[^/]+/sql/history")) return "GET_WORKSPACE_HISTORY";
        if (path.equals("/api/v1/connections") || path.startsWith("/api/v1/connections/")) return method + "_CONNECTION_CATALOG";
        if (path.equals("/api/tasks/delegated") && method.equals("POST")) return "POST_DELEGATED_TASK_CREATE";
        if (path.matches("/api/tasks/[^/]+/creator-access") && method.equals("DELETE")) return "REVOKE_TASK_CREATOR_ACCESS";
        if ("POST".equals(method) && path.equals("/api/v1/tasks")) return "POST_REFERENCE_TASK_CREATE";
        if ("GET".equals(method) && path.matches("/api/v1/tasks/[^/]+/configuration/export")) return "GET_REFERENCE_TASK_EXPORT";
        if (taskTuningRoute(path, method)) return "TASK_TUNING";
        if (connectionProbeRoute(path, method)) return "TEST_SAVED_CONNECTION";
        if (connectionRoleConfigurationRoute(path, method)) return "CONFIGURE_CONNECTION_ROLE";
        if (connectionCredentialRoute(path, method)) return "ROTATE_CONNECTION_CREDENTIAL";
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
        String action=(path.equals("/api/accounts")||path.startsWith("/api/accounts/"))?"ACCOUNTS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/ratis-handoff(?:/(plan|execute))?")?"RATIS_HANDOFF":path.startsWith("/api/nodes/recovery-backup")?"RATIS_NODE_RECOVERY":path.matches("/api/nodes/[^/]+/settings(/validate|/credentials/validate|/deployment(/validate)?)?")?(nodes.standaloneSettingsNode()!=null?"NODE_RUNTIME_SETTINGS":"RATIS_NODE_SETTINGS"):path.equals("/api/nodes")?"NODES":path.equals("/api/audit/export")?"AUDIT_EXPORT":path.equals("/api/audit")?"AUDIT_READ":(path.equals("/api/session")||path.equals("/api/session/logout"))?"SESSION":path.equals("/api/capabilities")?"CAPABILITIES":path.equals("/api/tasks")?"TASKS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/configuration(?:/.*)?")?"CONFIGURATION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/actions")?"TASK_ACTION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/validations(?:/.*)?")?"VALIDATION_READ":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/recovery-receipts/[A-Za-z0-9_-]{8,128}")?"RECOVERY_RECEIPT":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/(?:diagnostics|diagnostic-bundle)")?"TASK_DIAGNOSTICS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/structure")?"TASK_STRUCTURE":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}")?"TASK_READ":"UNKNOWN_API";
        return (Arrays.asList("GET","POST","PUT","DELETE","PATCH","HEAD","OPTIONS").contains(method)?method:"OTHER")+"_"+action;
    }
    private static String auditSubject(String path) {
        if (path.matches(AUDIT_SQL_DETAIL_ROUTE) || path.matches(CLUSTER_SQL_DETAIL_ROUTE))
            return path.substring(path.lastIndexOf('/') + 1);
        if (path.startsWith("/api/v1/connections/")) path = "/api" + path.substring("/api/v1".length());
        var segments = path.split("/");
        if (segments.length < 4 || !auditIdentifier(segments[3])) return null;
        return switch (segments[2]) {
            case "tenants" -> segments.length >= 6 && Set.of("connections","managed-files").contains(segments[4]) && auditIdentifier(segments[5])
                    ? segments[5] : segments[3];
            case "connections", "connection-access", "managed-files" -> segments[3];
            case "nodes" -> segments.length > 4 && Set.of("settings", "diagnostics", "metrics").contains(segments[4])
                    ? segments[3] : null;
            case "accounts" -> {
                if (segments.length == 5 && segments[3].equals("roles") && auditIdentifier(segments[4])) yield segments[4];
                yield Set.of("activate","revoke-sessions").contains(segments[3]) ? null : segments[3];
            }
            default -> null;
        };
    }

    private static boolean auditIdentifier(String value) {
        return value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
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
    private static JsonNode tenantImportDocument(JsonNode input) throws IOException {
        if (!input.has("yaml")) return input;
        if (input.size()!=1) throw new IllegalArgumentException("CONFIG_REQUEST_INVALID");
        var template=(com.fasterxml.jackson.databind.node.ObjectNode)configurationDocument(input);
        var pins=template.remove(ConnectionTaskBindings.METADATA);
        var draft=Model.JSON.createObjectNode();
        draft.set("config",template);
        draft.set("bindings",pins);
        return draft;
    }

    private static JsonNode configurationDocument(JsonNode body)throws IOException{JsonNode document=body.get("config");if(document==null&&body.hasNonNull("yaml")&&body.get("yaml").isTextual())document=new ObjectMapper(new YAMLFactory()).enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body.get("yaml").asText());if(document==null||!document.isObject())throw new IllegalArgumentException("CONFIG_REQUIRED");ConfigurationDocuments.validate(document);return document;}
    private static JsonNode body(HttpExchange e) throws IOException {
        return body(e, 1024*1024);
    }
    private static JsonNode body(HttpExchange e, int limit) throws IOException {
        String type=e.getRequestHeaders().getFirst("Content-Type");
        if(type==null||!type.toLowerCase(Locale.ROOT).startsWith("application/json"))throw new IllegalArgumentException("JSON_REQUIRED");
        JsonNode value=new ObjectMapper().enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(read(e.getRequestBody(),limit));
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
        if(scope!=null&&!scope.done){tasks.auditComplete(scope.begin,status,code,scope.sqlDetail);scope.done=true;}
    }
    private static void rawJson(HttpExchange e,int status,Object value) throws IOException {
        byte[] bytes=Model.JSON.writeValueAsBytes(value);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");
        e.sendResponseHeaders(status,bytes.length);e.getResponseBody().write(bytes);
    }
    @Override public void close(){if(closed.compareAndSet(false,true)){server.stop();executor.shutdownNow();if(global!=null)global.close();nodes.close();if(sessions!=null)sessions.close();if(connectionQuery!=null)connectionQuery.close();if(connections!=null)connections.close();if(connectionExplorer!=null)connectionExplorer.close();if(connectionMetrics!=null)connectionMetrics.close();}}
    private void connectorLogo(HttpExchange exchange, io.github.rivomesh.cdc.MessageConnectors.Logo logo) throws IOException {
        var body = logo.bytes();
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", "image/png");
        headers.set("Cache-Control", requestPath(exchange).startsWith("/connector-logo/")
                ? "public, max-age=31536000, immutable" : "no-cache");
        headers.set("ETag", "\"" + logo.digest() + "\"");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }

}
