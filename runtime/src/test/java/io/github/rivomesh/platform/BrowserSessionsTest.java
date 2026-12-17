package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class BrowserSessionsTest {
    @TempDir Path directory;
    static final String TOKEN=PlatformTest.TOKEN, VIEWER="viewer-test-token-at-least-32-characters", NEW_TOKEN="rotated-test-token-at-least-32-characters";
    PlatformConfig config(){PlatformConfig c=new PlatformConfig();c.port=0;c.authToken=TOKEN;c.sessions.secureCookie=false;c.tasksDirectory=directory.resolve("tasks").toString();c.dataDirectory=directory.resolve("data").toString();return c;}
    static final class Reply {
        int status; String text; Map<String,String> headers=new HashMap<>();
        String cookie(){String value=headers.get("set-cookie");return value==null?null:value.split(";",2)[0];}
        String csrf()throws Exception{return Model.JSON.readTree(text).path("csrfToken").asText();}
    }
    // Use raw HTTP: HttpURLConnection deliberately suppresses Origin and some cookie headers.
    static Reply request(ConsoleServer server,String method,String path,String... fields)throws Exception {
        return requestJson(server, method, path, null, fields);
    }
    static Reply requestJson(ConsoleServer server, String method, String path, Object payload, String... fields) throws Exception {
        byte[] encoded = payload == null ? new byte[0] : Model.JSON.writeValueAsBytes(payload);
        try(Socket socket=new Socket("127.0.0.1",server.port())){
            socket.setSoTimeout(5000);StringBuilder wire=new StringBuilder(method+" "+path+" HTTP/1.1\r\nHost: 127.0.0.1:"+server.port()+"\r\nConnection: close\r\n");
            for(int i=0;i<fields.length;i+=2)if(fields[i+1]!=null)wire.append(fields[i]).append(": ").append(fields[i+1]).append("\r\n");
            if (payload != null) wire.append("Content-Type: application/json\r\n");
            wire.append("Content-Length: ").append(encoded.length).append("\r\n\r\n");
            var out = new BufferedOutputStream(socket.getOutputStream());
            out.write(wire.toString().getBytes(StandardCharsets.US_ASCII));
            out.write(encoded);
            out.flush();
            var in = new BufferedInputStream(socket.getInputStream());
            Reply reply = new Reply();
            reply.status = Integer.parseInt(headerLine(in).split(" ")[1]);
            for (String line; !(line = headerLine(in)).isEmpty();) {
                int split = line.indexOf(':');
                reply.headers.put(line.substring(0,split).toLowerCase(Locale.ROOT),line.substring(split+1).trim());
            }
            // A rejection can close the socket before draining the request. Stop at the declared byte count.
            String length = reply.headers.get("content-length");
            byte[] body = length == null ? in.readAllBytes() : in.readNBytes(Integer.parseInt(length));
            if (length != null) assertEquals(Integer.parseInt(length),body.length);
            reply.text = new String(body,StandardCharsets.UTF_8);
            return reply;
        }
    }

    private static String headerLine(InputStream in) throws IOException {
        StringBuilder line = new StringBuilder();
        for (int b; (b = in.read()) != -1;) {
            if (b == 10) return line.toString();
            if (b != 13) line.append((char)b);
        }
        throw new EOFException("Incomplete HTTP header");
    }
    static Reply login(ConsoleServer server,String token)throws Exception{return request(server,"POST","/api/session","Authorization","Bearer "+token,"Origin","http://127.0.0.1:"+server.port());}
    @Test @Timeout(20) void readFromAnotherBrowserUpdatesOpenStreamWithoutReturningSql() throws Exception {
        var config = config();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks);
             var client = java.net.http.HttpClient.newHttpClient()) {
            var ledger = new WorkspaceWriteStore(Path.of(config.dataDirectory, "workspace-writes"),
                    Objects.toString(tasks.workspaceMetricsNodeId(), "local"));
            var id = UUID.randomUUID().toString();
            ledger.put("intent-orders!" + id, Map.of("id", id, "connectionId", "orders",
                    "proposer", Map.of("id", "alice"), "state", "PROPOSED", "version", 1,
                    "proposedAt","2026-01-01T00:00:00Z", "expiresAt","2099-01-01T00:00:00Z",
                    "change",Map.of("operation","INSERT","values",Map.of("field","private-value"),"expected",Map.of())));
            server.start();
            var first = login(server, TOKEN);
            var second = login(server, TOKEN);
            var origin = "http://127.0.0.1:" + server.port();
            var get = java.net.http.HttpRequest.newBuilder(URI.create(origin + "/api/realtime"))
                    .header("Cookie", first.cookie()).header("X-CSRF-Token", first.csrf()).build();
            var stream = client.send(get, java.net.http.HttpResponse.BodyHandlers.ofInputStream());
            try (var reader = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
                String ready = reader.readLine();
                assertTrue(ready.contains(id));
                assertFalse(ready.contains("private-value"));
                assertEquals("", reader.readLine());
                var key = id + "@PROPOSED";
                var result = requestJson(server, "POST", "/api/notifications/read", Map.of("keys",List.of(key)),
                        "Cookie", second.cookie(), "Origin", origin, "X-CSRF-Token", second.csrf(),
                        "X-Request-ID", UUID.randomUUID().toString());
                assertEquals(200, result.status, result.text);
                assertTrue(reader.readLine().contains(key));
            }
        }
    }
    @Test @Timeout(15) void streamRequiresCookieAndCsrfAndStopsAtLogout() throws Exception {
        var config = config();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks);
             var client = java.net.http.HttpClient.newHttpClient()) {
            server.start();
            var login = login(server, TOKEN);
            var origin = "http://127.0.0.1:" + server.port();
            assertEquals(403, request(server, "GET", "/api/realtime", "Cookie", login.cookie()).status);
            assertEquals(403, request(server, "GET", "/api/realtime", "Cookie", login.cookie(),
                    "Origin", "https://other.invalid", "X-CSRF-Token", login.csrf()).status);
            var get = java.net.http.HttpRequest.newBuilder(URI.create(origin + "/api/realtime"))
                    .header("Cookie", login.cookie()).header("X-CSRF-Token", login.csrf()).build();
            var stream = client.send(get, java.net.http.HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, stream.statusCode());
            try (var reader = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
                assertTrue(reader.readLine().contains("ready"));
                assertEquals(200, request(server, "POST", "/api/session/logout", "Cookie", login.cookie(),
                        "Origin", origin, "X-CSRF-Token", login.csrf()).status);
                assertEquals("", reader.readLine());
                assertTrue(reader.readLine().contains("reauth"));
                assertEquals("", reader.readLine());
                assertNull(reader.readLine());
            }
        }
    }
    @Test void reloadUsesCookieAndLogoutRevokesCredentialWithoutLeakingSecrets()throws Exception{
        PlatformConfig config=config();String id,csrf;
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(config,tasks)){
            server.start();Reply login=login(server,TOKEN);assertEquals(200,login.status);id=login.cookie().split("=",2)[1];csrf=login.csrf();
            String cookie=login.headers.get("set-cookie");assertTrue(cookie.contains("HttpOnly"));assertTrue(cookie.contains("SameSite=Strict"));assertFalse(cookie.contains("Max-Age"));assertFalse(cookie.contains("Domain="));assertFalse(login.text.contains(id));assertFalse(login.text.contains(TOKEN));
            Reply restored=request(server,"GET","/api/session","Cookie",login.cookie());assertEquals(200,restored.status);assertEquals(csrf,restored.csrf());assertEquals("ADMIN",Model.JSON.readTree(restored.text).path("role").asText());
            assertEquals(200,request(server,"GET","/api/tasks","Cookie",login.cookie()).status);
            assertEquals(403,request(server,"POST","/api/session/logout","Cookie",login.cookie()).status);
            assertEquals(403,request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","http://127.0.0.1:"+server.port()).status);
            assertEquals(403,request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","http://evil.example","X-CSRF-Token",csrf).status);
            assertEquals(403,request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","http://127.0.0.1:"+server.port(),"X-CSRF-Token","x").status);
            Reply logout=request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","http://127.0.0.1:"+server.port(),"X-CSRF-Token",csrf);assertEquals(200,logout.status);assertTrue(logout.headers.get("set-cookie").contains("Max-Age=0"));
            assertEquals(401,request(server,"GET","/api/session","Cookie",login.cookie()).status);
            assertEquals(200,request(server,"GET","/api/tasks","Authorization","Bearer "+TOKEN).status);
        }
        try(java.util.stream.Stream<Path> files=Files.walk(directory)){
            for(Path path:(Iterable<Path>)files.filter(Files::isRegularFile)::iterator){String text=new String(Files.readAllBytes(path),StandardCharsets.UTF_8);assertFalse(text.contains(TOKEN));assertFalse(text.contains(id));assertFalse(text.contains(csrf));}
        }
    }
    @Test void explicitBearerNeverFallsBackAndConflictingIdentitiesAreRejected()throws Exception{
        PlatformConfig config=config();config.users.add(PlatformTest.user("viewer",PlatformConfig.Role.VIEWER,VIEWER));
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(config,tasks)){
            server.start();Reply login=login(server,VIEWER);assertEquals(200,login.status);
            assertEquals(401,request(server,"GET","/api/session","Cookie",login.cookie(),"Authorization","Bearer incorrect").status);
            assertEquals(200,request(server,"GET","/api/session","Cookie",login.cookie(),"Authorization","Bearer "+VIEWER).status);
            assertEquals(409,request(server,"GET","/api/session","Cookie",login.cookie(),"Authorization","Bearer "+TOKEN).status);
            assertEquals(403,request(server,"POST","/api/tasks","Cookie",login.cookie(),"Origin","http://127.0.0.1:"+server.port(),"X-CSRF-Token",login.csrf()).status);
            assertEquals(200,request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","http://127.0.0.1:"+server.port(),"X-CSRF-Token",login.csrf()).status);
        }
    }
    void change(TaskService tasks,String action,String id,String extra)throws Exception{
        AccessControl.Principal admin=tasks.authenticate("Bearer "+TOKEN);String revision=(String)tasks.accountView(admin).get("revision");
        tasks.mutateAccounts(action,id,Model.JSON.readTree("{\"expectedRevision\":\""+revision+"\""+extra+"}"),"session_"+UUID.randomUUID().toString().replace("-",""),admin);
    }
    @Test void credentialChangesInvalidateSessionsAndGrantChangesKeepThem()throws Exception{
        PlatformConfig config=config();config.users.add(PlatformTest.user("viewer",PlatformConfig.Role.VIEWER,VIEWER));
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(config,tasks)){
            change(tasks,"ACTIVATE",null,"");server.start();Reply administrator=login(server,TOKEN);Reply login=login(server,VIEWER);
            change(tasks,"TOKEN","viewer",",\"token\":\""+NEW_TOKEN+"\"");assertEquals(401,request(server,"GET","/api/session","Cookie",login.cookie()).status);assertEquals(401,login(server,VIEWER).status);assertEquals(200,request(server,"GET","/api/session","Cookie",administrator.cookie()).status);
            login=login(server,NEW_TOKEN);assertEquals(200,login.status);
            change(tasks,"UPDATE","viewer",",\"role\":\"VIEWER\",\"enabled\":false");assertEquals(401,request(server,"GET","/api/session","Cookie",login.cookie()).status);
            change(tasks,"UPDATE","viewer",",\"role\":\"VIEWER\",\"enabled\":true");login=login(server,NEW_TOKEN);assertEquals(200,login.status);
            change(tasks,"UPDATE","viewer",",\"role\":\"OPERATOR\",\"enabled\":true,\"taskIds\":[\"only-this\"]");
            Reply fresh=request(server,"GET","/api/session","Cookie",login.cookie()); assertEquals(200,fresh.status);assertEquals("OPERATOR",Model.JSON.readTree(fresh.text).path("role").asText());assertEquals("only-this",Model.JSON.readTree(fresh.text).path("taskScope").get(0).asText());
        }
    }
    @Test void browserRotationRejectsAStalePermissionSnapshotForBothStorageModes() throws Exception {
        PlatformConfig config = config();
        config.sessions.enabled = true;
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, VIEWER));
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var store = LocalBrowserSessions.open(Path.of(config.dataDirectory), config.sessions, tasks)) {
            change(tasks, "ACTIVATE", null, "");
            for (boolean remember : List.of(false, true)) {
                long now = System.currentTimeMillis();
                String oldDigest = AccountDirectory.hash("old-" + remember);
                String newDigest = AccountDirectory.hash("new-" + remember);
                var viewer = tasks.authenticate("Bearer " + VIEWER);
                var previous = new BrowserSessions.Session(viewer, "original-csrf", now, 60_000, 30_000);
                store.insert(oldDigest, previous, remember);

                String role = remember ? "VIEWER" : "OPERATOR";
                change(tasks, "UPDATE", "viewer", ",\"role\":\"" + role + "\",\"enabled\":true");
                var current = tasks.authenticate("Bearer " + VIEWER);
                assertEquals(viewer.browserSecurityRevision, current.browserSecurityRevision);
                assertNotEquals(viewer.authorizationRevision, current.authorizationRevision);
                var stale = new BrowserSessions.Session(viewer, "stale-csrf", now, 60_000, 30_000);
                assertFalse(store.rotate(oldDigest, newDigest, previous, stale, now));
                assertNotNull(store.find(oldDigest, now, 30_000));
                assertNull(store.find(newDigest, now, 30_000));

                var fresh = new BrowserSessions.Session(current, "fresh-csrf", now, 60_000, 30_000);
                assertTrue(store.rotate(oldDigest, newDigest, previous, fresh, now));
                assertNull(store.find(oldDigest, now, 30_000));
                assertEquals("fresh-csrf", store.find(newDigest, now, 30_000).csrf);
            }
        }
    }

    @Test void selfRotationRequiresANewSessionAndTheSavedNewToken()throws Exception{
        PlatformConfig config=config();
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(config,tasks)){
            change(tasks,"ACTIVATE",null,"");server.start();Reply previous=login(server,TOKEN);assertEquals(200,previous.status);
            change(tasks,"TOKEN","legacy-admin",",\"token\":\""+NEW_TOKEN+"\"");
            assertEquals(401,request(server,"GET","/api/session","Cookie",previous.cookie()).status);assertEquals(401,login(server,TOKEN).status);
            Reply fresh=request(server,"POST","/api/session","Authorization","Bearer "+NEW_TOKEN,"Cookie",previous.cookie(),"Origin","http://127.0.0.1:"+server.port());
            assertEquals(200,fresh.status);assertNotEquals(previous.cookie(),fresh.cookie());assertNotEquals(previous.csrf(),fresh.csrf());
            assertEquals(200,request(server,"GET","/api/session","Cookie",fresh.cookie()).status);assertEquals(401,request(server,"GET","/api/session","Cookie",previous.cookie()).status);
        }
    }
    @Test void administratorKeepsTheCurrentBrowserSessionWhenEditingAnotherAccountOrRole() throws Exception {
        PlatformConfig config = config();
        config.sessions.rememberBrowser = true;
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, VIEWER));
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            change(tasks, "ACTIVATE", null, "");
            server.start();
            var administrator = login(server, TOKEN);
            var viewer = login(server, VIEWER);
            String origin = "http://127.0.0.1:" + server.port();
            var directory = Model.JSON.readTree(request(server, "GET", "/api/accounts", "Cookie", administrator.cookie()).text);
            var saved = requestJson(server, "PUT", "/api/accounts/viewer", Map.of(
                    "expectedRevision", directory.path("revision").asText(),
                    "enabled", true, "role", "OPERATOR"), "Cookie", administrator.cookie(),
                    "X-CSRF-Token", administrator.csrf(), "X-Request-ID", "account_test_update", "Origin", origin);
            assertEquals(200, saved.status, saved.text);
            assertEquals(409, request(server, "GET", "/api/tasks", "Cookie", viewer.cookie()).status);
            var refreshed = request(server, "GET", "/api/session", "Cookie", viewer.cookie(), "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, refreshed.status, refreshed.text);
            assertEquals("OPERATOR", Model.JSON.readTree(refreshed.text).path("role").asText());
            assertNotEquals(viewer.cookie(), refreshed.cookie());
            assertNotEquals(viewer.csrf(), refreshed.csrf());
            assertEquals(Model.JSON.readTree(viewer.text).path("expiresAt"), Model.JSON.readTree(refreshed.text).path("expiresAt"));
            var late = request(server, "GET", "/api/session", "Cookie", viewer.cookie(), "X-Rivomesh-Session-Refresh", "1");
            assertEquals(401, late.status);
            assertNull(late.cookie());
            var resumed = request(server, "GET", "/api/session", "Cookie", administrator.cookie(),
                    "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, resumed.status);
            assertEquals(administrator.csrf(), resumed.csrf());
            assertNull(resumed.cookie());
            assertEquals(Model.JSON.readTree(administrator.text).path("expiresAt"),
                    Model.JSON.readTree(resumed.text).path("expiresAt"));
            var role = requestJson(server, "PUT", "/api/accounts/roles/reviewers", Map.of(
                    "expectedRevision", Model.JSON.readTree(saved.text).path("revision").asText(),
                    "name", "Reviewers", "grants", List.of(), "members", List.of("viewer")), "Cookie", administrator.cookie(),
                    "X-CSRF-Token", resumed.csrf(), "X-Request-ID", "account_test_role", "Origin", origin);
            assertEquals(200, role.status, role.text);
            assertEquals(200, request(server, "GET", "/api/accounts", "Cookie", administrator.cookie()).status);
            var unchanged = request(server, "GET", "/api/session", "Cookie", refreshed.cookie(),
                    "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, unchanged.status);
            assertNull(unchanged.cookie());
            assertEquals(refreshed.csrf(), unchanged.csrf());
        }
    }
    @Test void productionCookieAndProxyOriginAreExplicitAndRememberingIsOptional()throws Exception{
        PlatformConfig config=config();config.sessions.secureCookie=true;config.sessions.publicOrigin="https://console.example";config.sessions.rememberBrowser=true;
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(config,tasks)){
            server.start();assertEquals(403,login(server,TOKEN).status);
            Reply login=request(server,"POST","/api/session","Authorization","Bearer "+TOKEN,"Origin","https://console.example");assertEquals(200,login.status);
            String cookie=login.headers.get("set-cookie");assertTrue(cookie.startsWith("__Host-rivomesh-session="));assertTrue(cookie.contains("; Secure"));assertTrue(cookie.contains("Max-Age=28800"));
            assertEquals(200,request(server,"POST","/api/session/logout","Cookie",login.cookie(),"Origin","https://console.example","X-CSRF-Token",login.csrf()).status);
        }
    }
    @Test void disabledBrowserSessionsKeepApiCompatibleAndRestartRequiresNewLogin()throws Exception{
        PlatformConfig config=config();config.sessions.enabled=false;
        try(TaskService tasks=new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers())){
            try(ConsoleServer server=new ConsoleServer(config,tasks)){server.start();assertEquals(409,login(server,TOKEN).status);assertEquals(200,request(server,"GET","/api/session","Authorization","Bearer "+TOKEN).status);}
            config.sessions.enabled=true;String cookie;
            try(ConsoleServer server=new ConsoleServer(config,tasks)){server.start();cookie=login(server,TOKEN).cookie();}
            try(ConsoleServer server=new ConsoleServer(config,tasks)){server.start();assertEquals(401,request(server,"GET","/api/session","Cookie",cookie).status);assertEquals(200,login(server,TOKEN).status);}
        }
    }
    @Test void rememberedCookieSurvivesStandaloneRestartAndLogoutRemainsRevoked() throws Exception {
        PlatformConfig config = config();
        config.sessions.rememberBrowser = true;
        Reply login;
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            server.start();
            login = login(server, TOKEN);
            assertEquals(200, login.status);
            assertTrue(login.headers.get("set-cookie").contains("Max-Age=28800"));
            String id = login.cookie().split("=", 2)[1];
            Path record = Path.of(config.dataDirectory, "browser-sessions", AccountDirectory.hash(id) + ".json");
            assertFalse(Files.readString(record).contains(id));
            assertFalse(Files.readString(record).contains(TOKEN));
        }
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            server.start();
            Reply session = request(server, "GET", "/api/session", "Cookie", login.cookie());
            assertEquals(200, session.status);
            assertEquals(login.csrf(), session.csrf());
            assertEquals(200, request(server, "POST", "/api/session/logout", "Cookie", login.cookie(),
                    "Origin", "http://127.0.0.1:" + server.port(), "X-CSRF-Token", login.csrf()).status);
        }
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            server.start();
            assertEquals(401, request(server, "GET", "/api/session", "Cookie", login.cookie()).status);
        }
    }

    @Test void pollingNeverExtendsIdleLifeAndExplicitActivityRequiresCsrf() throws Exception {
        PlatformConfig config = config();
        config.sessions.idleSeconds = 30;
        config.sessions.absoluteSeconds = 90;
        MutableClock clock = new MutableClock();
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks, null, null, clock)) {
            server.start();
            String origin = "http://127.0.0.1:" + server.port();
            Reply login = login(server, TOKEN);
            clock.now += 20_000;
            assertEquals(200, request(server, "GET", "/api/session", "Cookie", login.cookie()).status);
            assertEquals(200, request(server, "GET", "/api/tasks", "Cookie", login.cookie()).status);
            assertEquals(403, request(server, "POST", "/api/session/activity", "Cookie", login.cookie(), "Origin", origin).status);
            clock.now += 10_000;
            assertEquals(401, request(server, "GET", "/api/session", "Cookie", login.cookie()).status);
            Reply fresh = login(server, TOKEN);
            clock.now += 25_000;
            assertEquals(200, request(server, "POST", "/api/session/activity", "Cookie", fresh.cookie(),
                    "Origin", origin, "X-CSRF-Token", fresh.csrf()).status);
            clock.now += 10_000;
            assertEquals(200, request(server, "GET", "/api/session", "Cookie", fresh.cookie()).status);
            clock.now += 20_000;
            assertEquals(401, request(server, "GET", "/api/session", "Cookie", fresh.cookie()).status);
        }
    }

    @Test void administratorCanSetFutureSessionLimitsAndRevokeWithoutChangingTokens() throws Exception {
        PlatformConfig config = config();
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, VIEWER));
        Reply remembered;
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            change(tasks, "ACTIVATE", null, "");
            server.start();
            assertEquals(403, request(server, "GET", "/api/session/settings", "Authorization", "Bearer " + VIEWER).status);
            String authorization = "Bearer " + TOKEN;
            var policy = Model.JSON.readTree(request(server, "GET", "/api/session/settings", "Authorization", authorization).text);
            var input = Map.of("expectedRevision", policy.get("revision").asText(), "rememberBrowser", true,
                    "idleSeconds", 3600, "absoluteSeconds", 43200);
            assertEquals(200, requestJson(server, "PUT", "/api/session/settings", input, "Authorization", authorization).status);
            var stale = Map.of("expectedRevision", policy.get("revision").asText(), "rememberBrowser", false,
                    "idleSeconds", 3600, "absoluteSeconds", 43200);
            assertEquals(409, requestJson(server, "PUT", "/api/session/settings", stale, "Authorization", authorization).status);
            remembered = login(server, TOKEN);
            assertTrue(remembered.headers.get("set-cookie").contains("Max-Age=43200"));
        }
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            server.start();
            assertEquals(200, request(server, "GET", "/api/session", "Cookie", remembered.cookie()).status);
            Reply accounts = request(server, "GET", "/api/accounts", "Cookie", remembered.cookie());
            var directory = Model.JSON.readTree(accounts.text);
            assertEquals(3600, directory.path("browserSessionPolicy").path("idleSeconds").asInt());
            var request = Map.of("expectedRevision", directory.get("revision").asText());
            String origin = "http://127.0.0.1:" + server.port();
            Reply revoked = requestJson(server, "POST", "/api/accounts/revoke-sessions", request,
                    "Cookie", remembered.cookie(), "Origin", origin, "X-CSRF-Token", remembered.csrf(),
                    "X-Request-ID", "session_revoke_all_01");
            assertEquals(200, revoked.status, revoked.text);
            assertEquals(401, request(server, "GET", "/api/session", "Cookie", remembered.cookie()).status);
            assertEquals(200, login(server, TOKEN).status);
            assertEquals(200, login(server, VIEWER).status);
        }
    }

    @Test void sessionPolicyManagerCannotManageAccountsOrIdentityProviders() throws Exception {
        PlatformConfig config = config();
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            change(tasks, "ACTIVATE", null, "");
            server.start();
            String admin = "Bearer " + TOKEN;
            String delegate = "Bearer " + VIEWER;
            var directory = Model.JSON.readTree(request(server, "GET", "/api/accounts", "Authorization", admin).text);
            var created = requestJson(server, "POST", "/api/accounts", Map.of(
                            "expectedRevision", directory.path("revision").asText(), "id", "session-manager",
                            "role", "MEMBER", "enabled", true, "token", VIEWER),
                    "Authorization", admin, "X-Request-ID", "session_manager_create");
            assertEquals(201, created.status, created.text);
            var grant = requestJson(server, "PUT", "/api/accounts/session-manager/grants", Map.of(
                            "expectedRevision", Model.JSON.readTree(created.text).path("revision").asText(),
                            "grants", List.of(Map.of("permission", "SESSION_POLICY_MANAGE",
                                    "scope", "ALL", "resourceIds", List.of()))),
                    "Authorization", admin, "X-Request-ID", "session_manager_grant");
            assertEquals(200, grant.status, grant.text);

            for (String path : List.of("/api/accounts", "/api/oidc/settings", "/api/nodes", "/api/audit")) {
                assertEquals(403, request(server, "GET", path, "Authorization", delegate).status, path);
            }
            assertEquals(403, requestJson(server, "POST", "/api/accounts/revoke-sessions", Map.of(),
                    "Authorization", delegate).status);
            var policy = request(server, "GET", "/api/session/settings", "Authorization", delegate);
            assertEquals(200, policy.status, policy.text);
            var update = Map.of("expectedRevision", Model.JSON.readTree(policy.text).path("revision").asText(),
                    "rememberBrowser", true, "idleSeconds", 900, "absoluteSeconds", 3600);
            var updated = requestJson(server, "PUT", "/api/session/settings", update, "Authorization", delegate);
            assertEquals(200, updated.status, updated.text);
            var revoked = requestJson(server, "PUT", "/api/accounts/session-manager/grants", Map.of(
                            "expectedRevision", Model.JSON.readTree(grant.text).path("revision").asText(), "grants", List.of()),
                    "Authorization", admin, "X-Request-ID", "session_manager_revoke");
            assertEquals(200, revoked.status, revoked.text);
            assertEquals(403, requestJson(server, "PUT", "/api/session/settings", update, "Authorization", delegate).status);
        }
    }

    @Test void sessionRevocationGrantDoesNotExposeAccountDirectoryOrPolicy() throws Exception {
        PlatformConfig config = config();
        try (TaskService tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             ConsoleServer server = new ConsoleServer(config, tasks)) {
            change(tasks, "ACTIVATE", null, "");
            server.start();
            String admin = "Bearer " + TOKEN, delegate = "Bearer " + VIEWER;
            var directory = Model.JSON.readTree(request(server, "GET", "/api/accounts", "Authorization", admin).text);
            var created = requestJson(server, "POST", "/api/accounts", Map.of(
                            "expectedRevision", directory.path("revision").asText(), "id", "session-revoker",
                            "role", "MEMBER", "enabled", true, "token", VIEWER),
                    "Authorization", admin, "X-Request-ID", "session_revoker_create");
            assertEquals(201, created.status, created.text);
            var granted = requestJson(server, "PUT", "/api/accounts/session-revoker/grants", Map.of(
                            "expectedRevision", Model.JSON.readTree(created.text).path("revision").asText(),
                            "grants", List.of(Map.of("permission", "SESSION_REVOKE_ALL",
                                    "scope", "ALL", "resourceIds", List.of()))),
                    "Authorization", admin, "X-Request-ID", "session_revoker_grant");
            assertEquals(200, granted.status, granted.text);
            for (String path : List.of("/api/accounts", "/api/oidc/settings", "/api/session/settings")) {
                assertEquals(403, request(server, "GET", path, "Authorization", delegate).status, path);
            }
            var browser = login(server, TOKEN);
            assertEquals(200, browser.status, browser.text);
            var preflight = request(server, "GET", "/api/session/revocation", "Authorization", delegate);
            assertEquals(200, preflight.status, preflight.text);
            var plan = Model.JSON.readTree(preflight.text);
            assertEquals(2, plan.size());
            assertTrue(plan.path("editable").asBoolean());
            var response = requestJson(server, "POST", "/api/session/revocation",
                    Map.of("expectedRevision", plan.path("revision").asText()), "Authorization", delegate,
                    "X-Request-ID", "session_revoker_request");
            assertEquals(200, response.status, response.text);
            assertFalse(Model.JSON.readTree(response.text).has("users"));
            assertEquals(401, request(server, "GET", "/api/session", "Cookie", browser.cookie()).status);
            assertEquals(200, request(server, "GET", "/api/session", "Authorization", delegate).status);
        }
    }

    static final class MutableClock extends Clock {
        long now=1000000;public ZoneId getZone(){return ZoneOffset.UTC;}public Clock withZone(ZoneId zone){return this;}public Instant instant(){return Instant.ofEpochMilli(now);}
    }
    @Test void idleAbsoluteExpiryCapacityAndReauthenticationAreBounded(){
        PlatformConfig.Sessions config=new PlatformConfig.Sessions();config.idleSeconds=30;config.absoluteSeconds=60;config.maximum=1;
        MutableClock clock=new MutableClock();AccessControl.Principal actor=new AccessControl.Principal("admin",PlatformConfig.Role.ADMIN);
        try(BrowserSessions sessions=new BrowserSessions(config,new BrowserSessions.MemoryStore(1),clock)){
            BrowserSessions.Issued first=sessions.create(actor);assertEquals(43,first.id.length());assertNotNull(sessions.find(first.id));assertThrows(TaskService.Conflict.class,()->sessions.create(actor));
            clock.now+=29000;sessions.touch(first.id);clock.now+=29000;assertNotNull(sessions.find(first.id));clock.now+=2000;assertNull(sessions.find(first.id));
            BrowserSessions.Issued second=sessions.create(actor);clock.now+=30000;assertNull(sessions.find(second.id));
            BrowserSessions.Issued third=sessions.create(actor);sessions.revoke(third.id);assertNull(sessions.find(third.id));assertNotNull(sessions.create(actor));
        }
    }
    @Test void rotationConsumesTheOldIdEvenAtFullCapacityWithoutExtendingTheSession() {
        var config = new PlatformConfig.Sessions();
        config.idleSeconds = 30;
        config.absoluteSeconds = 60;
        var clock = new MutableClock();
        var viewer = new AccessControl.Principal("account", PlatformConfig.Role.VIEWER);
        var operator = new AccessControl.Principal("account", PlatformConfig.Role.OPERATOR, List.of("orders"));
        try (var sessions = new BrowserSessions(config, new BrowserSessions.MemoryStore(1), clock)) {
            var old = sessions.create(viewer);
            clock.now += 10_000;
            assertTrue(sessions.permissionRefreshRequired(old.id, operator));
            var refreshed = sessions.refreshPermissions(old.id, old.session, operator);
            assertEquals(old.session.expiresAt, refreshed.session.expiresAt);
            assertNotEquals(old.session.csrf, refreshed.session.csrf);
            assertThrows(TaskService.Conflict.class, () -> sessions.refreshPermissions(old.id, old.session, operator));
            assertNull(sessions.find(old.id));
            assertNull(sessions.refreshPermissions(refreshed.id, refreshed.session, operator));
            clock.now += 20_000;
            assertNull(sessions.find(refreshed.id));
        }
    }
    @Test void sessionConfigurationRejectsUnsafeOriginShapesAndInvalidLimits()throws Exception{
        PlatformConfig config=config();config.sessions.publicOrigin="https://console.example/path?name=value";assertThrows(IllegalArgumentException.class,config::validate);
        config.sessions.publicOrigin="http://console.example";config.validate();config.sessions.secureCookie=true;assertThrows(IllegalArgumentException.class,config::validate);
        config.sessions.publicOrigin="https://console.example";config.validate();config.sessions.idleSeconds=0;assertThrows(IllegalArgumentException.class,config::validate);
    }
}
