package io.github.rivomesh.platform;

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
    private final OidcBrowserLogin oidc;
    private final ControlCipher ratisOidcCipher;
    private final java.net.http.HttpClient oidcTransport;
    private record OidcContext(OidcBrowserLogin client, String revision) {}
    private final boolean agentOnly;
    private static final class AuditScope {final AuditStore.Event begin;boolean done;AuditScope(AuditStore.Event begin){this.begin=begin;}}
    private final ThreadLocal<AuditScope> auditScope=new ThreadLocal<>();
    private final java.util.concurrent.atomic.AtomicBoolean closed=new java.util.concurrent.atomic.AtomicBoolean();
    public ConsoleServer(PlatformConfig config,TaskService tasks) throws Exception {this(config,tasks,null);}
    ConsoleServer(PlatformConfig config,TaskService tasks,TaskControlPlane control) throws Exception {
        this(config,tasks,control,null);
    }
    ConsoleServer(PlatformConfig config,TaskService tasks,TaskControlPlane control,java.net.http.HttpClient oidcTransport) throws Exception {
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
            browser = agentOnly ? null : new BrowserSessions(sessionConfig, selected.browserSessionStore(), java.time.Clock.systemUTC());
            nodes = selected;
            global = shared;
            this.control = control != null ? control : shared != null ? shared.plane : new LocalTaskPlane(tasks);
            sessions = browser;
        } catch (Exception failure) {
            if (browser != null) browser.close();
            if (shared != null) shared.close();
            if (selected != null) selected.close();
            server.stop(0);
            executor.shutdownNow();
            throw failure;
        }
    }
    public void start()throws Exception{try{nodes.start();if(global!=null)global.start();server.start();}catch(Exception failure){close();throw failure;}}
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
                String resource=switch(path) {
                    case "/" -> "index.html";
                    case "/app.js","/theme.js","/configuration-editor.js","/accounts.js","/validation.js",
                         "/recovery.js","/handoff.js","/voters.js","/node-recovery.js","/node-settings.js","/audit.js","/app.css","/brand/favicon.svg","/brand/wordmark.svg",
                         "/brand/wordmark-light.svg" -> path.substring(1);
                    default -> null;
                };
                if(resource==null){error(exchange,404,"NOT_FOUND");return;}
                try(InputStream in=getClass().getResourceAsStream("/console/"+resource)) {
                    if(in==null){error(exchange,404,"NOT_FOUND");return;}
                    byte[] bytes=read(in,2*1024*1024);
                    String contentType=resource.endsWith(".js")?"application/javascript; charset=utf-8"
                            :resource.endsWith(".css")?"text/css; charset=utf-8"
                            :resource.endsWith(".svg")?"image/svg+xml":"text/html; charset=utf-8";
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
            String[] auditParts=path.split("/");String auditTask=auditParts.length>=4&&auditParts[2].equals("tasks")?auditParts[3]:null;
            auditScope.set(new AuditScope(tasks.auditBegin(auditAction(method,path),auditTask,principal,exchange.getRemoteAddress().getAddress().getHostAddress(),exchange.getRequestHeaders().getFirst("X-Request-ID"))));
            if(principal==null) {
                if(cookieAuth&&cookieId!=null)headers.set("Set-Cookie",sessions.cookie(null));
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
                headers.set("Set-Cookie",sessions.cookie(issued.id));json(exchange,200,consoleIdentity(issued.session.view()));return;
            }
            if(path.equals("/api/session/logout")&&method.equals("POST")){
                // A Bearer token never authorizes revoking a different browser's session.
                if(!cookieAuth){error(exchange,403,"SESSION_COOKIE_REQUIRED");return;}
                sessions.revoke(cookieId);headers.set("Set-Cookie",sessions.cookie(null));json(exchange,200,Collections.singletonMap("status","SIGNED_OUT"));return;
            }
            if(cookieAuth)sessions.touch(cookieId);
            if(path.equals("/api/nodes")&&method.equals("GET")){
                if(!principal.administers()){error(exchange,403,"FORBIDDEN");return;}
                Map<String,String> query=nodeQuery(exchange.getRequestURI().getRawQuery());Map<String,Object> page=nodes.page(query.getOrDefault("after",""),Integer.parseInt(query.getOrDefault("limit","20")));page.put("taskControlScope",control.localOnly()?"LOCAL":"GLOBAL");json(exchange,200,page);return;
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
                Map<String,Long> query=auditQuery(exchange.getRequestURI().getRawQuery());long after=query.getOrDefault("after",0L),through=query.getOrDefault("through",0L),limit=query.getOrDefault("limit",100L);if(limit<1||limit>1000)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
                if(path.endsWith("/export"))headers.set("Content-Disposition","attachment; filename=rivomesh-audit.json");
                json(exchange,200,sharedTaskAudit ? nodes.routedTaskAudit(after,through,(int)limit,principal) : tasks.auditPage(after,through,(int)limit));return;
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
                if(path.equals("/api/accounts")&&method.equals("GET")){json(exchange,200,tasks.accountView(principal));return;}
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
                }
                json(exchange,200,control.invoke(request,principal));return;
            }
            if(path.equals("/api/capabilities")&&method.equals("GET")){json(exchange,200,AdapterCatalog.entries());return;}
            if(path.equals("/api/tasks")&&method.equals("POST")) {
                JsonNode body=body(exchange);String yaml;
                if(body.hasNonNull("yaml")&&body.get("yaml").isTextual())yaml=body.get("yaml").asText();
                else if(body.has("config")&&body.get("config").isObject())yaml=new ObjectMapper(new YAMLFactory()).writeValueAsString(body.get("config"));
                else throw new IllegalArgumentException("CONFIG_REQUIRED");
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
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("kafka-notice-plan")&&method.equals("POST")){
                JsonNode input=body(exchange);
                if(input.size()!=(input.has("skipReason")?3:2)||!input.path("predecessorRequestId").isTextual()
                        ||!input.path("expectedRevision").isTextual()||input.has("skipReason")&&!input.path("skipReason").isTextual())
                    throw new IllegalArgumentException("KAFKA_NOTICE_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.KAFKA_NOTICE_PLAN,parts[3]);
                request.reference=input.path("predecessorRequestId").asText();
                request.revision=input.path("expectedRevision").asText();
                request.kafkaSkipReason=input.path("skipReason").textValue();
                try{invokeRatisOrLocal(exchange,request,principal,200);}
                catch(NoSuchElementException missing){
                    if(!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                    error(exchange,404,"RECOVERY_RECEIPT_NOT_FOUND");
                }
                return;
            }
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("kafka-notice-approvals")&&method.equals("POST")){
                JsonNode input=body(exchange);
                if(input.size()!=(input.has("skipReason")?4:3)||!input.path("predecessorRequestId").isTextual()
                        ||!input.path("expectedRevision").isTextual()||!input.path("approvalScopeSha256").isTextual()
                        ||input.has("skipReason")&&!input.path("skipReason").isTextual())
                    throw new IllegalArgumentException("KAFKA_NOTICE_APPROVAL_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.KAFKA_NOTICE_APPROVAL,parts[3]);
                request.reference=input.path("predecessorRequestId").asText();request.revision=input.path("expectedRevision").asText();
                request.identityHash=input.path("approvalScopeSha256").asText();request.requestId=singleHeader(exchange,"X-Request-ID");
                request.kafkaSkipReason=input.path("skipReason").textValue();
                try{
                    var routed=nodes.routeKafkaNoticeApproval(request,principal);
                    json(exchange,200,routed==null?control.invoke(request,principal):routed);
                }
                catch(NoSuchElementException missing){
                    if(!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                    error(exchange,404,"RECOVERY_RECEIPT_NOT_FOUND");
                }
                catch(IOException unavailable){
                    if(!nodes.ratisKafkaNotices())throw unavailable;
                    throw new ControlStore.Unavailable(unavailable);
                }
                return;
            }
            if(parts.length==7&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("kafka-notice-approvals")
                    &&Set.of("preflight","dispatch").contains(parts[6])&&method.equals("POST")){
                boolean dispatch=parts[6].equals("dispatch");
                JsonNode input=body(exchange);
                if(input.size()!=2||!input.path("approvalScopeSha256").isTextual()||!input.path("expectedRevision").isTextual())
                    throw new IllegalArgumentException(dispatch?"KAFKA_NOTICE_DISPATCH_REQUEST_INVALID":"KAFKA_NOTICE_PREFLIGHT_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(dispatch?TaskRequest.Kind.KAFKA_NOTICE_DISPATCH:TaskRequest.Kind.KAFKA_NOTICE_PREFLIGHT,parts[3]);
                if(dispatch)request.requestId=singleHeader(exchange,"X-Request-ID");
                request.reference=parts[5];request.revision=input.path("expectedRevision").asText();
                request.identityHash=input.path("approvalScopeSha256").asText();
                try{
                    var routed=dispatch?nodes.routeKafkaNoticeDispatch(request,principal):nodes.routeKafkaNoticePreflight(request,principal);
                    json(exchange,200,routed==null?control.invoke(request,principal):routed);
                }
                catch(NoSuchElementException missing){
                    if(!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                    error(exchange,404,"RECOVERY_RECEIPT_NOT_FOUND");
                }
                catch(IOException unavailable){
                    if(!nodes.ratisKafkaNotices())throw unavailable;
                    throw new ControlStore.Unavailable(unavailable);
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
            if(parts.length==5&&parts[1].equals("api")&&parts[2].equals("tasks")&&parts[4].equals("kafka-physical-receipt")&&method.equals("POST")){
                JsonNode input=body(exchange);
                if(input.size()!=2||!input.path("predecessorRequestId").isTextual()||!input.path("expectedRevision").isTextual())
                    throw new IllegalArgumentException("KAFKA_PHYSICAL_RECEIPT_REQUEST_INVALID");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.KAFKA_PHYSICAL_RECEIPT,parts[3]);
                request.reference=input.path("predecessorRequestId").asText();request.revision=input.path("expectedRevision").asText();
                try{invokeRatisOrLocal(exchange,request,principal,200);}
                catch(NoSuchElementException missing){
                    if(!"RECOVERY_RECEIPT_NOT_FOUND".equals(missing.getMessage()))throw missing;
                    error(exchange,404,"RECOVERY_RECEIPT_NOT_FOUND");
                }
                return;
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
            if(parts.length==6&&parts[1].equals("api")&&parts[2].equals("tasks")&&method.equals("POST")
                    &&(parts[4].equals("mysql-ddl")&&(parts[5].equals("review")||parts[5].equals("apply"))
                    ||parts[4].equals("oracle-column")&&(parts[5].equals("review")||parts[5].equals("apply"))
                    ||parts[4].equals("postgres-truncate")&&(parts[5].equals("review")||parts[5].equals("approve")))){
                if(!principal.administers())throw new SecurityException("FORBIDDEN");
                boolean mysql=parts[4].equals("mysql-ddl"),oracle=parts[4].equals("oracle-column"),apply=!parts[5].equals("review");
                JsonNode input=body(exchange),generation=input.path("failureGeneration");
                if(input.size()!=(apply?3:2)||!input.path("expectedRevision").isTextual()
                        ||!generation.isIntegralNumber()||!generation.canConvertToLong()
                        ||apply&&!input.path("approvedSha256").isTextual())
                    throw new IllegalArgumentException(mysql?"MYSQL_DDL_REQUEST_INVALID":oracle?"ORACLE_DDL_REQUEST_INVALID":"POSTGRESQL_TRUNCATE_REQUEST_INVALID");
                TaskRequest.Kind kind=mysql?TaskRequest.Kind.MYSQL_DDL_REVIEW:oracle?TaskRequest.Kind.ORACLE_COLUMN_REVIEW:TaskRequest.Kind.POSTGRES_TRUNCATE_REVIEW;
                TaskRequest request=TaskRequest.of(apply?TaskRequest.Kind.ACTION:kind,parts[3]);
                request.revision=input.path("expectedRevision").textValue();
                request.errorCount=generation.longValue();
                if(apply){
                    request.action=mysql?TaskRequest.MYSQL_DDL_APPLY:oracle?TaskRequest.ORACLE_COLUMN_APPLY:TaskRequest.POSTGRES_TRUNCATE_APPROVE;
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
                if(TaskRequest.KAFKA_REVIEW_ACTION.equals(action)&&(!body.path("subscriptionId").isTextual()
                        ||!body.path("errorCount").isIntegralNumber()||!body.path("errorCount").canConvertToLong()))
                    throw new IllegalArgumentException("KAFKA_RECOVERY_REQUEST_INVALID");
                long generation=body.has("errorCount")&&body.get("errorCount").isIntegralNumber()?body.get("errorCount").asLong():-1;
                ValidationRequest validation=body.hasNonNull("validation")?Model.JSON.treeToValue(body.get("validation"),ValidationRequest.class):null;
                if(body.hasNonNull("skip")&&(!body.get("skip").isObject()||!body.get("skip").path("acceptDataLoss").isBoolean()))throw new IllegalArgumentException("SKIP_DATA_LOSS_APPROVAL_REQUIRED");
                TaskRequest request=TaskRequest.of(TaskRequest.Kind.ACTION,parts[3]);request.action=action;if(request.recoveryCancel())request.reference=body.path("parentRequestId").textValue();if(request.captureRetention())request.reference=body.path("boundaryHash").textValue();request.revision=revision;request.requestId=exchange.getRequestHeaders().getFirst("X-Request-ID");request.errorCount=generation;request.subscriptionId=body.hasNonNull("subscriptionId")?body.get("subscriptionId").asText():null;request.validation=validation;request.repair=body.hasNonNull("repair")?Model.JSON.treeToValue(body.get("repair"),RepairRequest.class):null;request.commit=body.hasNonNull("commit")?Model.JSON.treeToValue(body.get("commit"),CommitRequest.class):null;request.skip=body.hasNonNull("skip")?Model.JSON.treeToValue(body.get("skip"),SkipRequest.class):null;request.gap=body.hasNonNull("gap")?Model.JSON.treeToValue(body.get("gap"),GapVerificationRequest.class):null;request.compensation=body.hasNonNull("compensation")?Model.JSON.treeToValue(body.get("compensation"),CompensationRequest.class):null;if(body.has("correction")||request.correctionAction())correctionInput(request,body);
                if(body.hasNonNull("captureExclusion"))request.captureExclusion=Model.JSON.treeToValue(body.get("captureExclusion"),CaptureExclusionRequest.class);
                if (TaskRequest.DELETE_ARCHIVED_TASK.equals(action)) request.reference = body.path("confirmedTaskId").textValue();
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
            if ("DIAGNOSTICS_RATE_LIMITED".equals(e.getMessage()) || "ACCOUNT_PASSWORD_RATE_LIMITED".equals(e.getMessage())) {
                exchange.getResponseHeaders().set("Retry-After","ACCOUNT_PASSWORD_RATE_LIMITED".equals(e.getMessage())?"60":"1");
                error(exchange,429,e.getMessage());
            }else error(exchange,409,e.getMessage());
        }
        catch(NoSuchElementException e){error(exchange,404,exchange.getRequestURI().getPath().startsWith("/api/accounts")?"ACCOUNT_NOT_FOUND":"TASK_NOT_FOUND");}
        catch(SecurityException e){error(exchange,403,"FORBIDDEN");}
        catch(IllegalArgumentException e){
            String message=e.getMessage();
            boolean known=message!=null&&("TASK_PLACEMENT_INVALID".equals(message)||"TASK_DELETE_CONFIRMATION_REQUIRED".equals(message)||"OIDC_CONFIG_INVALID".equals(message)||message.matches("(CONFIG_BACKUP|CORRECTION|HANDOFF|KAFKA_RECOVERY|KAFKA_NOTICE|KAFKA_PHYSICAL_RECEIPT|MATERIALIZED_RECOVERY|MYSQL_DDL|ORACLE_DDL|RATIS_RECOVERY|RATIS_SETTINGS)_[A-Z_]+")
                    ||(exchange.getRequestURI().getPath().startsWith("/api/accounts")
                    || exchange.getRequestURI().getPath().equals("/api/setup"))&&message.matches("(ACCOUNT|RATIS_SETUP)_[A-Z_]+"));
            error(exchange,400,known?message:"REQUEST_INVALID");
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
        exchange.getResponseHeaders().set("Set-Cookie",sessions.cookie(issued.id));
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
        if (nodes.ratisKafkaNotices()) identity.put("ratisKafkaNotices", true);
        identity.put("recoveryReview", tasks.failureReviewEnabled());
        identity.put("recoveryCommit", tasks.commitRecoveryEnabled());
        identity.put("recoverySkip", tasks.skipRecoveryEnabled());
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
    private static Map<String,String> nodeQuery(String raw)throws Exception{return pageQuery(raw,false);}
    private static Map<String,String> pageQuery(String raw,boolean tasks)throws Exception{
        return tasks?pageQuery(raw,1024,"TASK_CURSOR_INVALID",Arrays.asList("after","limit","ownerNodeId","taskId"))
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
        if ("POST".equals(method) && "/api/session".equals(path)) return "POST_SESSION_LOGIN";
        if ("POST".equals(method) && "/api/session/logout".equals(path)) return "POST_SESSION_LOGOUT";
        if ("GET".equals(method) && "/api/cluster/audit".equals(path)) return "GET_CLUSTER_AUDIT";
        if ("GET".equals(method) && "/api/cluster/audit/export".equals(path)) return "GET_CLUSTER_AUDIT_EXPORT";
        if ("GET".equals(method) && "/api/cluster/tasks".equals(path)) return "GET_TASK_CATALOG";
        if ("GET".equals(method) && path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/control-commands/(latest|[A-Za-z0-9_-]{8,128})")) {
            return "GET_CONTROL_COMMAND_RECEIPT";
        }
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/mysql-ddl/(review|apply)"))
            return path.endsWith("/apply")?"POST_MYSQL_DDL_APPLY":"POST_MYSQL_DDL_REVIEW";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/oracle-column/(review|apply)"))
            return path.endsWith("/apply")?"POST_ORACLE_COLUMN_APPLY":"POST_ORACLE_COLUMN_REVIEW";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/postgres-truncate/(review|approve)"))
            return path.endsWith("/approve")?"POST_POSTGRES_TRUNCATE_APPROVE":"POST_POSTGRES_TRUNCATE_REVIEW";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/kafka-notice-plan"))
            return "POST_KAFKA_NOTICE_PLAN";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/kafka-notice-approvals"))
            return "POST_KAFKA_NOTICE_APPROVAL";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/kafka-notice-approvals/[A-Za-z0-9_-]{8,128}/preflight"))
            return "POST_KAFKA_NOTICE_PREFLIGHT";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/kafka-notice-approvals/[A-Za-z0-9_-]{8,128}/dispatch"))
            return "POST_KAFKA_NOTICE_DISPATCH";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/kafka-physical-receipt"))
            return "POST_KAFKA_PHYSICAL_RECEIPT";
        if("POST".equals(method)&&path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/(?:destination|materialization)-receipt"))
            return "POST_DESTINATION_RECEIPT";
        String action=(path.equals("/api/accounts")||path.startsWith("/api/accounts/"))?"ACCOUNTS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/ratis-handoff(?:/(plan|execute))?")?"RATIS_HANDOFF":path.startsWith("/api/nodes/recovery-backup")?"RATIS_NODE_RECOVERY":path.matches("/api/nodes/[^/]+/settings(/validate|/credentials/validate|/deployment(/validate)?)?")?"RATIS_NODE_SETTINGS":path.equals("/api/nodes")?"NODES":path.equals("/api/audit/export")?"AUDIT_EXPORT":path.equals("/api/audit")?"AUDIT_READ":(path.equals("/api/session")||path.equals("/api/session/logout"))?"SESSION":path.equals("/api/capabilities")?"CAPABILITIES":path.equals("/api/tasks")?"TASKS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/configuration(?:/.*)?")?"CONFIGURATION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/actions")?"TASK_ACTION":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/validations(?:/.*)?")?"VALIDATION_READ":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/recovery-receipts/[A-Za-z0-9_-]{8,128}")?"RECOVERY_RECEIPT":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/diagnostics")?"TASK_DIAGNOSTICS":path.matches("/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}")?"TASK_READ":"UNKNOWN_API";
        return (Arrays.asList("GET","POST","PUT","DELETE","PATCH","HEAD","OPTIONS").contains(method)?method:"OTHER")+"_"+action;
    }
    private static Map<String,Long> auditQuery(String query){
        Map<String,Long> result=new LinkedHashMap<>();if(query==null)return result;if(query.length()>160)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
        for(String item:query.split("&",-1)){String[] pair=item.split("=",-1);if(pair.length!=2||!Arrays.asList("after","through","limit").contains(pair[0])||!pair[1].matches("[0-9]{1,18}")||result.put(pair[0],Long.parseLong(pair[1]))!=null)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");}return result;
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
    @Override public void close(){if(closed.compareAndSet(false,true)){server.stop(1);executor.shutdownNow();if(global!=null)global.close();nodes.close();if(sessions!=null)sessions.close();}}
}
