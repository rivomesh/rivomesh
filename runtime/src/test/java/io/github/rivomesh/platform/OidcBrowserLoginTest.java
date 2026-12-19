package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class OidcBrowserLoginTest {
    private static final String ORIGIN="https://console.example.test";
    private static final String CLIENT="rivomesh-fixture", SUBJECT="provider-user:viewer";
    private static final String SECRET="local-oidc-fixture:+_secret";
    private static final String FIRST_SID="provider-session-one", SECOND_SID="provider-session-two";
    private static final String SIGNING_KEY_ID="fixture-rsa";
    private static final String ACCOUNT="/api/accounts/local-viewer/external-identity";
    private static final String VIEWER_TOKEN="oidc-viewer-local-token-fixture-only";
    private static final Base64.Encoder URL64=Base64.getUrlEncoder().withoutPadding();

    @TempDir Path directory;

    private enum Claim {VALID, BAD_NONCE, BAD_ISSUER, BAD_SIGNATURE, WRONG_SUBJECT, WRONG_AUDIENCE, EXPIRED}
    private enum TokenFormat {STANDARD, MAXKEY, AMBIGUOUS, MAXKEY_ERROR, OAUTH2}
    private record BrowserAttempt(String cookie,String query,Instant expiresAt,String code){}
    private record Grant(String nonce,String challenge,Claim claim,Instant expiresAt,String sid){}
    private record TokenGate(CompletableFuture<Void> entered, CompletableFuture<Void> release) {}

    @ParameterizedTest
    @ValueSource(strings = {"", "http://rivo-dev.ccccc.com:8080", "http://rivo-dev.ccccc.com:8080/tools/rivo/"})
    void standaloneCanConfigureAndUseHttpOidc(String configuredOrigin) throws Exception {
        var config = new PlatformConfig();
        try (var port = new java.net.ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config.port = port.getLocalPort();
        }
        config.authToken = PlatformTest.TOKEN;
        config.sessions.secureCookie = false;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        String loopback = "http://127.0.0.1:" + config.port;
        boolean namedOrigin = !configuredOrigin.isEmpty();
        if (namedOrigin) {
            config.sessions.publicOrigin = configuredOrigin;
            assertFalse(OidcBrowserLogin.validBrowserOrigin(config.sessions, false));
            assertFalse(OidcBrowserLogin.validIssuer(configuredOrigin));
        }
        String prefix = config.sessions.publicPath();
        String origin = namedOrigin ? config.sessions.publicAddress().origin() : loopback;
        String base = loopback + prefix;

        try (var provider = new Provider(directory, false)) {
            provider.redirectOrigin = origin + prefix;
            try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
                 var server = new ConsoleServer(config, tasks, null, provider.client)) {
                server.start();
                if (!prefix.isEmpty()) {
                    var home = send(provider.client, base + "/", "GET", Map.of(), null);
                    assertEquals(200, home.statusCode(), home.body());
                    assertTrue(home.body().contains("src=\"" + prefix + "/app.js?v="));
                    assertTrue(home.body().contains("href=\"" + prefix + OidcBrowserLogin.START + "\""));
                    assertEquals(home.body(), send(provider.client, loopback + "/", "GET", Map.of(), null).body());
                    assertEquals(200, send(provider.client, base + "/app.js", "GET", Map.of(), null).statusCode());
                    assertCode(send(provider.client, base + "/operations/en/account-management", "GET", Map.of(), null),
                            401, "UNAUTHORIZED");
                    var manual = send(provider.client, base + "/operations/en/account-management", "GET", admin(null), null);
                    assertEquals(200, manual.statusCode(), manual.body());
                    assertTrue(manual.body().contains("href=\"" + prefix + "/app.css\""));
                    var redirect = send(provider.client, base, "GET", Map.of(), null);
                    assertEquals(308, redirect.statusCode());
                    assertEquals(prefix + "/", redirect.headers().firstValue("Location").orElseThrow());
                }
                configureLocalViewer(config,provider,base);

                var attempt = provider.begin(base, Claim.VALID, Map.of());
                assertTrue(attempt.cookie().startsWith(ConsoleAddress.cookieName("oidc", false, prefix) + "="));
                var response = provider.finishTogether(attempt, base);
                assertEquals(303, response.statusCode(), response.body());
                assertEquals(prefix + "/", response.headers().firstValue("Location").orElseThrow());
                String session = cookie(response, ConsoleAddress.cookieName("session", false, prefix));
                assertTrue(response.headers().allValues("Set-Cookie").stream()
                        .anyMatch(value -> value.startsWith(session + "; Path=" + prefix + "/; HttpOnly")));
                assertEquals("local-viewer", json(send(provider.client, base + "/api/session", "GET",
                        Map.of("Cookie", session), null), 200).path("id").asText());
                assertCode(provider.finish(attempt, base), 401, "OIDC_LOGIN_DENIED");
                if (namedOrigin) {
                    assertCode(send(provider.client, base + "/api/session", "GET",
                            Map.of("Cookie", session, "Origin", loopback), null), 403, "ORIGIN_REJECTED");
                    json(send(provider.client, base + "/api/session", "GET",
                            Map.of("Cookie", session, "Origin", origin), null), 200);
                }

                if (!namedOrigin) {
                    String choices = base + "/api/session/tenants";
                    var before = json(send(provider.client, choices, "GET", Map.of("Cookie", session), null), 200);
                    assertEquals(0, before.required("tenants").size());
                    var tenant = Model.JSON.createObjectNode().put("name", "Organization").put("status", "ACTIVE");
                    tenant.putObject("members").putArray("local-viewer").add("TENANT_ADMIN");
                    for (String method : List.of("TOKEN", "OIDC")) {
                        tenant.put("expectedRevision", revision(provider.client, base));
                        tenant.putArray("loginMethods").add(method);
                        json(send(provider.client, base + "/api/platform/tenants/" + method.toLowerCase(java.util.Locale.ROOT),
                                "PUT", admin("invite_viewer_" + method), tenant), 200);
                    }
                    var login = provider.finish(provider.begin(base, Claim.VALID, Map.of()), base);
                    var organization = Map.of("Cookie", cookie(login, ConsoleAddress.cookieName("session", false, prefix)));
                    var token = Map.of("Authorization", "Bearer " + VIEWER_TOKEN);
                    for (var headers : List.of(organization, token)) {
                        boolean oidc = headers.containsKey("Cookie");
                        var list = json(send(provider.client, choices, "GET", headers, null), 200).required("tenants");
                        assertEquals(1, list.size());
                        assertEquals(oidc ? "oidc" : "token", list.get(0).required("id").asText());
                        assertEquals(200, send(provider.client, choices + (oidc ? "/oidc" : "/token"), "GET", headers, null).statusCode());
                        assertEquals(403, send(provider.client, choices + (oidc ? "/token" : "/oidc"), "GET", headers, null).statusCode());
                    }
                }
                provider.tokenFormat = TokenFormat.MAXKEY;
                var maxKeyLogin = provider.finish(provider.begin(base, Claim.VALID, Map.of()), base);
                assertEquals(303, maxKeyLogin.statusCode(), maxKeyLogin.body());
                for (Claim invalid : List.of(Claim.BAD_SIGNATURE, Claim.BAD_NONCE, Claim.WRONG_SUBJECT))
                    assertCode(provider.finish(provider.begin(base, invalid, Map.of()), base), 401, "OIDC_LOGIN_DENIED");
                for (TokenFormat invalid : List.of(TokenFormat.AMBIGUOUS, TokenFormat.MAXKEY_ERROR)) {
                    provider.tokenFormat = invalid;
                    assertCode(provider.finish(provider.begin(base, Claim.VALID, Map.of()), base), 401, "OIDC_LOGIN_DENIED");
                }
                provider.tokenFormat = TokenFormat.STANDARD;
            }
            try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
                 var server = new ConsoleServer(config, tasks, null, provider.client)) {
                server.start();
                var saved = json(send(provider.client, base + "/api/oidc/settings", "GET", admin(null), null), 200);
                assertTrue(saved.path("enabled").asBoolean());
                assertEquals(303, provider.finish(provider.begin(base, Claim.VALID, Map.of()), base).statusCode());
            }
        }
    }

    private static void configureLocalViewer(PlatformConfig config, Provider provider, String base) throws Exception {
        var enableAccounts = Model.JSON.createObjectNode().put("expectedRevision", revision(provider.client, base));
        json(send(provider.client, base + "/api/accounts/activate", "POST", admin("local_oidc_activate"), enableAccounts), 200);
        var accounts = json(send(provider.client, base + "/api/accounts", "GET", admin(null), null), 200);
        assertTrue(accounts.path("oidcConfiguration").asBoolean(), accounts.toString());
        var input = Model.JSON.createObjectNode().putNull("expectedRevision").put("enabled", true)
                .put("issuer", provider.issuer).put("authorizationEndpoint", provider.issuer + "/authorize")
                .put("tokenEndpoint", provider.issuer + "/token").put("clientId", CLIENT).put("clientSecret", SECRET)
                .put("rsaPublicKey", provider.publicKey).put("keyId", SIGNING_KEY_ID).put("backChannelLogout", false);
        var saved = json(send(provider.client, base + "/api/oidc/settings", "PUT", admin("local_oidc_save"), input), 200);
        assertEquals(provider.redirectOrigin + OidcBrowserLogin.CALLBACK, saved.path("callbackUrl").asText());
        assertEquals(saved, json(send(provider.client, base + "/api/oidc/settings", "PUT", admin("local_oidc_save"), input), 200));
        assertFalse(saved.toString().contains(SECRET));
        assertFalse(Files.readString(Path.of(config.dataDirectory).resolve("controller.json")).contains(SECRET));
        var create = Model.JSON.createObjectNode().put("expectedRevision", revision(provider.client, base))
                .put("id", "local-viewer").put("role", "VIEWER").put("enabled", true).put("token", VIEWER_TOKEN);
        json(send(provider.client, base + "/api/accounts", "POST", admin("local_oidc_viewer"), create), 201);
        var bind = Model.JSON.createObjectNode().put("expectedRevision", revision(provider.client, base))
                .put("issuer", provider.issuer).put("subject", SUBJECT);
        json(send(provider.client, base + ACCOUNT, "PUT", admin("local_oidc_bind"), bind), 200);
    }

    @Test void concurrentCallbacksAfterMigrationKeepTenantChoicesBoundToEachTab() throws Exception {
        var config = new PlatformConfig();
        try (var port = new java.net.ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config.port = port.getLocalPort();
        }
        var root = directory.resolve("data");
        config.authToken = PlatformTest.TOKEN;
        config.sessions.secureCookie = false;
        config.dataDirectory = root.toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        String base = "http://127.0.0.1:" + config.port;
        try (var provider = new Provider(directory,false)) {
            provider.redirectOrigin = base;
            var client = provider.client;
            try (var tasks = new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());
                 var server = new ConsoleServer(config,tasks,null,client)) {
                server.start();
                configureLocalViewer(config,provider,base);
            }
            Files.createDirectories(root.resolve("connections"));
            Files.createDirectories(root.resolve("managed-files"));
            var stage = directory.resolve("stage");
            TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
            Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
            try (var tasks = new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers());
                 var server = new ConsoleServer(config,tasks,null,client)) {
                server.start();
                for (String id : List.of("north","south")) {
                    var tenant = Model.JSON.createObjectNode().put("name",id).put("status","ACTIVE")
                            .put("expectedRevision",revision(client,base));
                    tenant.putArray("loginMethods").add("OIDC");
                    tenant.putObject("members").putArray("local-viewer").add("TENANT_ADMIN");
                    json(send(client,base+"/api/platform/tenants/"+id,"PUT",admin("invite_"+id),tenant),200);
                }
                var first = provider.begin(base,Claim.VALID,Map.of());
                var second = provider.begin(base,Claim.VALID,Map.of());
                var callbacks = List.of(first,second).stream().map(attempt ->
                        client.sendAsync(request(base+OidcBrowserLogin.CALLBACK+"?"+attempt.query(),"GET",
                                Map.of("Cookie",attempt.cookie()),null),HttpResponse.BodyHandlers.ofString())).toList();
                String cookieName = ConsoleAddress.cookieName("session",false,"");
                var sessions = new java.util.ArrayList<String>();
                for (var callback : callbacks) {
                    var reply = callback.get(15,TimeUnit.SECONDS);
                    assertEquals(303,reply.statusCode());
                    assertEquals("/",reply.headers().firstValue("Location").orElseThrow());
                    sessions.add(cookie(reply,cookieName));
                }
                assertNotEquals(sessions.getFirst(),sessions.getLast());
                // A browser shares the last session cookie across tabs. Each tab keeps its own URL and revision.
                var tabs = new java.util.HashMap<String,String>();
                for (var session : sessions) {
                    var identity = json(send(client,base+"/api/session","GET",Map.of("Cookie",session),null),200);
                    assertEquals("local-viewer",identity.required("id").asText());
                    assertEquals(2,identity.required("tenantChoices").size());
                    for (var choice : identity.required("tenantChoices")) {
                        var id = choice.required("id").asText();
                        var rev = choice.required("revision").asText();
                        assertEquals(rev,tabs.computeIfAbsent(id,ignored -> rev));
                    }
                }
                assertEquals(java.util.Set.of("north","south"),tabs.keySet());
                var shared = sessions.getLast();
                for (var tab : tabs.entrySet()) {
                    var headers = Map.of("Cookie",shared,"X-Authorization-Revision",tab.getValue());
                    String path = base+"/api/tenants/";
                    var own = json(send(client,path+tab.getKey()+"/tasks","GET",headers,null),200);
                    assertEquals(tab.getKey(),own.required("tenantId").asText());
                    var other = tab.getKey().equals("north") ? "south" : "north";
                    assertCode(send(client,path+other+"/tasks","GET",headers,null),409,"AUTHORIZATION_CHANGED");
                    assertCode(send(client,path+"default/tasks","GET",headers,null),403,"FORBIDDEN");
                }
                assertCode(provider.finish(first,base),401,"OIDC_LOGIN_DENIED");
                assertCode(provider.finish(second,base),401,"OIDC_LOGIN_DENIED");
            }
        }
    }

    @Test void stockMaxKeyBindsOnlineTicketsAndConfirmsNativeTokens() throws Exception {
        String ticket = "fixture-online-ticket-9290";
        String aesKey = "fixtureKey123456";
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        try (var port = new java.net.ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config.port = port.getLocalPort();
        }
        var base = "http://127.0.0.1:" + config.port;
        var stillOnline = new java.util.concurrent.atomic.AtomicBoolean(true);
        var userInfoRequests = new AtomicInteger();
        try (var provider = new Provider(directory, false);
             var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks, null, provider.client)) {
            provider.redirectOrigin = base;
            provider.sid.set(null);
            provider.tokenFormat = TokenFormat.MAXKEY;
            provider.server.createContext("/oidc/api/connect/v10/userinfo", exchange -> {
                try (exchange) {
                    userInfoRequests.incrementAndGet();
                    if (!"Bearer unused".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                        exchange.sendResponseHeaders(401, -1);
                        return;
                    }
                    reply(exchange, Model.JSON.writeValueAsString(Map.of(
                            "sub", SUBJECT, "aud", List.of(CLIENT), "online_ticket", ticket, "userId", SUBJECT)), "application/json");
                }
            });
            provider.server.createContext("/oidc/onlineticket/validate", exchange -> {
                try (exchange) {
                    if (!ticket.equals(form(exchange.getRequestURI().getRawQuery()).get("ticket"))) {
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    reply(exchange, stillOnline.get() ? ticket : "", "text/plain");
                }
            });
            server.start();
            var client = provider.client;
            var create = Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))
                    .put("id", "local-viewer").put("role", "VIEWER").put("enabled", true).put("token", VIEWER_TOKEN);
            json(send(client, base + "/api/accounts", "POST", admin("stock_maxkey_actor"), create), 201);
            var authorization = provider.issuer + "/authz/oauth/v20/authorize";
            var input = Model.JSON.createObjectNode().putNull("expectedRevision").put("enabled", true)
                    .put("issuer", provider.issuer).put("authorizationEndpoint", authorization)
                    .put("tokenEndpoint", provider.issuer + "/authz/oauth/v20/token")
                    .put("clientId", CLIENT).put("clientSecret", SECRET)
                    .put("rsaPublicKey", provider.publicKey).put("keyId", SIGNING_KEY_ID).put("backChannelLogout", false);
            var saved = json(send(client, base + "/api/oidc/settings", "PUT", admin("stock_maxkey_oidc"), input), 200);
            var bind = Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))
                    .put("issuer", provider.issuer).put("subject", SUBJECT);
            json(send(client, base + ACCOUNT, "PUT", admin("stock_maxkey_bind"), bind), 200);
            assertCode(provider.finish(provider.begin(base, Claim.BAD_SIGNATURE, Map.of()), base), 401, "OIDC_LOGIN_DENIED");
            provider.tokenFormat = TokenFormat.STANDARD;
            var standard = provider.finish(provider.begin(base, Claim.VALID, Map.of()), base);
            assertEquals(303, standard.statusCode(), standard.body());
            assertEquals(0, userInfoRequests.get());
            provider.tokenFormat = TokenFormat.MAXKEY;
            var login = provider.finish(provider.begin(base, Claim.VALID, Map.of()), base);
            assertEquals(303, login.statusCode(), login.body());
            assertEquals(1, userInfoRequests.get());
            var session = cookie(login, "rivomesh-dev-session");
            assertEquals(200, send(client, base + "/api/session", "GET", Map.of("Cookie", session), null).statusCode());
            stillOnline.set(false);
            assertCode(send(client, base + "/api/session", "GET", Map.of("Cookie", session), null), 401, "UNAUTHORIZED");
            stillOnline.set(true);
            assertCode(send(client, base + "/api/session", "GET", Map.of("Cookie", session), null), 401, "UNAUTHORIZED");
            input.put("expectedRevision", saved.path("revision").asText()).put("protocol", "TOKEN_BASED")
                    .put("maxKeyAuthorizationEndpoint", authorization)
                    .put("authorizationEndpoint", provider.issuer + "/tokenbased")
                    .put("maxKeyTokenKey", aesKey);
            saved = json(send(client, base + "/api/oidc/settings", "PUT", admin("stock_maxkey_token"), input), 200);
            assertTrue(saved.path("maxKeyTokenKeyConfigured").asBoolean());
            assertFalse(saved.toString().contains(aesKey));
            // Issue the shared token after both attempts start, so replay reaches the one-use check.
            String first = beginNativeToken(provider,base);
            String replay = beginNativeToken(provider,base);
            String nativeToken = maxKeyToken(aesKey, SUBJECT, ticket);
            assertEquals(303, finishNativeToken(provider, base, first, nativeToken).statusCode());
            assertCode(finishNativeToken(provider, base, replay, nativeToken), 401, "OIDC_LOGIN_DENIED");
            assertCode(finishNativeToken(provider, base, beginNativeToken(provider,base),
                    maxKeyToken(aesKey, "another-user", ticket)), 401, "OIDC_LOGIN_DENIED");
            assertCode(finishNativeToken(provider, base, beginNativeToken(provider,base),
                    maxKeyToken(aesKey, SUBJECT, "another-valid-ticket")), 401, "OIDC_LOGIN_DENIED");
        }
    }

    private static String maxKeyToken(String key, String subject, String ticket) throws Exception {
        var now = Instant.now();
        var fields = Map.of("userId", subject, "online_ticket", ticket, "randomId", UUID.randomUUID().toString(),
                "at", now.toString(), "expires", now.plusSeconds(100).toString());
        var cipher = javax.crypto.Cipher.getInstance("AES/ECB/PKCS5Padding");
        cipher.init(javax.crypto.Cipher.ENCRYPT_MODE,
                new javax.crypto.spec.SecretKeySpec(key.getBytes(StandardCharsets.US_ASCII), "AES"));
        String message = java.util.HexFormat.of().formatHex(Model.JSON.writeValueAsBytes(fields));
        return URL64.encodeToString(cipher.doFinal(message.getBytes(StandardCharsets.US_ASCII)));
    }

    private static String beginNativeToken(Provider provider, String base) throws Exception {
        var start = send(provider.client, base + OidcBrowserLogin.START, "GET", Map.of(), null);
        assertEquals(302,start.statusCode());
        return cookie(start, "rivomesh-dev-oidc");
    }

    private static HttpResponse<String> finishNativeToken(Provider provider, String base, String binding, String token) throws Exception {
        var asserted = postLogin(provider.client, base + OidcBrowserLogin.CALLBACK, "token=" + token,
                binding, URI.create(provider.issuer).resolve("/").toString().replaceAll("/$", ""));
        assertEquals(303, asserted.statusCode(), asserted.body());
        assertTrue(asserted.headers().allValues("Set-Cookie").stream().noneMatch(value -> value.startsWith("rivomesh-dev-session")));
        var authorize = send(provider.client, asserted.headers().firstValue("Location").orElseThrow(), "GET", Map.of(), null);
        assertEquals(302,authorize.statusCode());
        return send(provider.client, authorize.headers().firstValue("Location").orElseThrow(), "GET",
                Map.of("Cookie", cookie(asserted, "rivomesh-dev-oidc")), null);
    }

    @Test void standaloneFirstSignInRegistersAnOrganizationMemberAndRemembersRevocation() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        try (var port = new java.net.ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config.port = port.getLocalPort();
        }
        String base = "http://127.0.0.1:" + config.port;
        String accountPath;
        String accountId;
        try (var provider = new Provider(directory, false)) {
            provider.redirectOrigin = base;
            var matchingSubject = new java.util.concurrent.atomic.AtomicBoolean(false);
            provider.server.createContext("/oidc/userinfo", exchange -> {
                try (exchange) {
                    reply(exchange, Model.JSON.writeValueAsString(Map.of(
                            "sub", matchingSubject.get() ? SUBJECT : "other-user", "name", SUBJECT, "display_name", "组织成员示例")),
                            "application/json");
                }
            });
            try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
                 var server = new ConsoleServer(config, tasks, null, provider.client)) {
                server.start();
                var client = provider.client;
                var profile = enrollmentProfile(provider).put("userInfoEndpoint", provider.issuer + "/userinfo");
                var conflicting = profile.deepCopy().put("protocol","FORM_BASED");
                assertCode(send(client,base+"/api/oidc/settings","PUT",admin("enroll_form_forbidden"),conflicting),
                        400,"OIDC_CONFIG_INVALID");
                json(send(client,base+"/api/oidc/settings","PUT",admin("enroll_local_profile"),profile),200);
                var before = revision(client, base);
                var signedAdmin = send(client,base+"/api/session","POST",admin(null),null);
                String adminCookie = cookie(signedAdmin,"rivomesh-dev-session");
                assertCode(provider.finish(provider.begin(base,Claim.BAD_SIGNATURE,Map.of()),base),401,"OIDC_LOGIN_DENIED");
                assertEquals(1,json(send(client,base+"/api/accounts","GET",admin(null),null),200).path("users").size());

                var result = provider.finish(provider.begin(base,Claim.VALID,Map.of()),base);
                assertEquals(303,result.statusCode(),result.body());
                var signed = Map.of("Cookie",cookie(result,"rivomesh-dev-session"));
                var actor = json(send(client,base+"/api/session","GET",signed,null),200);
                accountId = actor.path("id").asText();
                assertTrue(accountId.startsWith("org-"));
                var admission = json(send(client,base+"/api/session/tenants","GET",signed,null),200);
                assertEquals(0,admission.required("tenants").size());
                assertEquals(403,send(client,base+"/api/session/tenants/default","GET",signed,null).statusCode());
                assertEquals("MEMBER",actor.path("role").asText());
                assertTrue(actor.path("permissions").isEmpty(),actor.toString());
                for (var path : List.of("/api/tasks","/api/accounts","/api/nodes","/api/audit","/api/connection-status",
                        "/api/query-connections","/api/capabilities","/api/operations/pipeline","/api/oidc/settings"))
                    assertCode(send(client,base+path,"GET",signed,null),403,"FORBIDDEN");
                json(send(client,base+"/api/accounts","GET",Map.of("Cookie",adminCookie),null),200);
                var directoryView = json(send(client,base+"/api/accounts","GET",admin(null),null),200);
                assertEquals(before,directoryView.path("revision").asText());
                assertEquals(2,directoryView.path("users").size());
                var row = directoryView.path("users").get(1);
                assertTrue(row.path("organizationEnrolled").asBoolean());
                assertEquals(SUBJECT,row.path("displayName").asText());
                assertEquals(5,directoryView.path("defaultRoles").size());
                assertFalse(row.has("tokenHash"));
                assertFalse(row.has("passwordVerifier"));

                accountPath = "/api/accounts/" + accountId;
                var grants = Model.JSON.createObjectNode().put("expectedRevision",before);
                grants.putArray("grants").addObject().put("permission","CONNECTORS_READ").put("scope","ALL").putArray("resourceIds");
                json(send(client,base+accountPath+"/grants","PUT",admin("enroll_local_grant"),grants),200);
                var refresh = send(client,base+"/api/session","GET",
                        Map.of("Cookie", signed.get("Cookie"), "X-Rivomesh-Session-Refresh", "1"),null);
                var updatedActor = json(refresh,200);
                assertEquals(accountId, updatedActor.path("id").asText());
                assertEquals("CONNECTORS_READ", updatedActor.path("permissions").get(0).asText());
                var updatedSession = Map.of("Cookie", cookie(refresh, "rivomesh-dev-session"));
                json(send(client,base+"/api/capabilities","GET",updatedSession,null),200);
                assertCode(send(client,base+"/api/session","GET",signed,null),401,"UNAUTHORIZED");
                matchingSubject.set(true);
                var renamed = provider.finish(provider.begin(base,Claim.VALID,Map.of()),base);
                var renamedSession = Map.of("Cookie",cookie(renamed,"rivomesh-dev-session"));
                var renamedActor = json(send(client,base+"/api/session","GET",renamedSession,null),200);
                assertEquals(accountId,renamedActor.path("id").asText());
                assertEquals("组织成员示例",renamedActor.path("displayName").asText());
                assertEquals("组织成员示例",json(send(client,base+"/api/accounts","GET",admin(null),null),
                        200).path("users").get(1).path("displayName").asText());
                var granted = provider.finish(provider.begin(base,Claim.VALID,Map.of()),base);
                var newSession = Map.of("Cookie",cookie(granted,"rivomesh-dev-session"));
                assertEquals(accountId,json(send(client,base+"/api/session","GET",newSession,null),200).path("id").asText());
                json(send(client,base+"/api/capabilities","GET",newSession,null),200);
                var revoke = Model.JSON.createObjectNode().put("expectedRevision",revision(client,base));
                json(send(client,base+accountPath+"/external-identity","DELETE",admin("enroll_local_unbind"),revoke),200);
                assertCode(send(client,base+"/api/session","GET",newSession,null),401,"UNAUTHORIZED");
                assertCode(provider.finish(provider.begin(base,Claim.VALID,Map.of()),base),401,"OIDC_LOGIN_DENIED");
                var log = json(send(client,base+"/api/audit","GET",admin(null),null),200).toString();
                assertTrue(log.contains("ACCOUNT_EXTERNAL_ENROLL"));
                assertFalse(log.contains(SUBJECT));
            }
            try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
                 var server = new ConsoleServer(config, tasks, null, provider.client)) {
                server.start();
                var client = provider.client;
                assertCode(provider.finish(provider.begin(base,Claim.VALID,Map.of()),base),401,"OIDC_LOGIN_DENIED");
                var bind = Model.JSON.createObjectNode().put("expectedRevision",revision(client,base))
                        .put("issuer",provider.issuer).put("subject",SUBJECT);
                json(send(client,base+accountPath+"/external-identity","PUT",admin("enroll_local_rebind"),bind),200);
                var restored = provider.finish(provider.begin(base,Claim.VALID,Map.of()),base);
                assertEquals(accountId,json(send(client,base+"/api/session","GET",
                        Map.of("Cookie",cookie(restored,"rivomesh-dev-session")),null),200).path("id").asText());
                var update = Model.JSON.createObjectNode().put("expectedRevision",revision(client,base))
                        .put("enabled",false).put("role","MEMBER").put("displayName","Organization member");
                json(send(client,base+accountPath,"PUT",admin("enroll_local_disable"),update),200);
                assertCode(provider.finish(provider.begin(base,Claim.VALID,Map.of()),base),401,"OIDC_LOGIN_DENIED");
                var unlink = Model.JSON.createObjectNode().put("expectedRevision",revision(client,base));
                json(send(client,base+accountPath+"/external-identity","DELETE",admin("enroll_local_revoke_first"),unlink),200);
                var remove = Model.JSON.createObjectNode().put("expectedRevision",revision(client,base));
                json(send(client,base+accountPath,"DELETE",admin("enroll_local_delete"),remove),200);
                assertCode(provider.finish(provider.begin(base,Claim.VALID,Map.of()),base),401,"OIDC_LOGIN_DENIED");
                assertEquals(2,json(send(client,base+"/api/accounts","GET",admin(null),null),200).path("users").size());

                var deniedAttempt = provider.begin(base, Claim.VALID, Map.of());
                assertCode(provider.finish(deniedAttempt, base), 401, "OIDC_LOGIN_DENIED");
                int exchangesAfterDenial = provider.exchanges.get();
                var deniedPage = send(client, base + OidcBrowserLogin.CALLBACK + "?" + deniedAttempt.query,
                        "GET", Map.of("Cookie", deniedAttempt.cookie, "Accept", "text/html"), null);
                assertEquals(303, deniedPage.statusCode());
                assertEquals(exchangesAfterDenial, provider.exchanges.get());
                var pageLocation = deniedPage.headers().firstValue("Location").orElseThrow();
                assertTrue(pageLocation.matches("/auth/oidc/sign-in-help\\?reason=account&reference=[0-9a-f-]{36}"));
                assertFalse(pageLocation.contains(deniedAttempt.code));
                var help = send(client, base + pageLocation, "GET", Map.of("Accept-Language", "zh-CN"), null);
                assertEquals(200, help.statusCode());
                assertTrue(help.body().contains("恢复组织登录"));
                assertTrue(help.body().contains("排查编号"));

                String recoverUrl = base + accountPath + "/organization-login-recovery";
                var recovery = Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))
                        .put("issuer", provider.issuer);
                assertCode(send(client, recoverUrl, "POST", admin("enroll_recovery_unconfirmed"), recovery),
                        400, "ACCOUNT_ORGANIZATION_RECOVERY_CONFIRMATION_REQUIRED");
                recovery.put("confirmed", true);
                assertCode(send(client, recoverUrl, "POST", Map.of(), recovery), 401, "UNAUTHORIZED");
                assertCode(send(client, base + "/api/accounts/legacy-admin/organization-login-recovery", "POST",
                                admin("enroll_recovery_unknown"), recovery),
                        409, "ACCOUNT_ORGANIZATION_LOGIN_NOT_REVOKED");
                assertCode(send(client, recoverUrl, "POST", admin("enroll_recovery_manual"),
                                recovery.deepCopy().put("subject", "unrelated-identity")),
                        400, "ACCOUNT_REQUEST_INVALID");
                var recoveredDirectory = json(send(client, recoverUrl, "POST", admin("enroll_recovery"), recovery), 200);
                assertEquals(2, recoveredDirectory.path("users").size());
                assertTrue(recoveredDirectory.path("users").get(1).path("deleted").asBoolean());
                var reenrolled = provider.finish(provider.begin(base, Claim.VALID, Map.of()), base);
                assertEquals(303, reenrolled.statusCode(), reenrolled.body());
                var newIdentity = json(send(client, base + "/api/session", "GET",
                        Map.of("Cookie", cookie(reenrolled, "rivomesh-dev-session")), null), 200);
                assertNotEquals(accountId, newIdentity.path("id").asText());
                assertEquals("MEMBER", newIdentity.path("role").asText());
                assertTrue(newIdentity.path("permissions").isEmpty());
                var audit = json(send(client, base + "/api/audit?order=desc&action=ACCOUNT_RECOVER_ORGANIZATION_LOGIN",
                        "GET", admin(null), null), 200).toString();
                assertTrue(audit.contains("ACCOUNT_RECOVER_ORGANIZATION_LOGIN"), audit);
                assertFalse(audit.contains(SUBJECT));
            }
        }
    }

    @Test void historicalOrganizationRecoveryRequiresAnUnambiguousDeletionReceipt() throws Exception {
        var state = AccountDirectory.configured(PlatformTest.config(directory));
        var actor = new AccessControl.Principal("legacy-admin", PlatformConfig.Role.ADMIN);
        state = AccountDirectory.mutate(state, "ACTIVATE", null,
                Model.JSON.createObjectNode().put("expectedRevision", state.revision), "legacy_org_activate", actor, null).state;
        var identity = AccountDirectory.ExternalIdentity.of("https://identity.example.test", SUBJECT);
        var enrolled = AccountDirectory.enrollOrganization(state, identity, "Historical display name");
        var firstDeleted = AccountDirectory.mutate(enrolled.state, "DELETE", enrolled.userId,
                Model.JSON.createObjectNode().put("expectedRevision", enrolled.state.revision),
                "legacy_org_first_delete", actor, null).state;
        var firstRecovery = AccountDirectory.mutate(firstDeleted, AccountDirectory.RECOVER_ORGANIZATION_LOGIN,
                enrolled.userId, Model.JSON.createObjectNode().put("expectedRevision", firstDeleted.revision)
                        .put("issuer", identity.issuer()).put("confirmed", true), "legacy_org_first_restore", actor, null);
        assertNull(firstRecovery.state.users.get(enrolled.userId).revokedOrganizationIdentity);
        var reenrolled = AccountDirectory.enrollOrganization(firstRecovery.state, identity, "Historical display name");
        String accountId = reenrolled.userId;
        var revoked = AccountDirectory.mutate(reenrolled.state, "EXTERNAL_REVOKE", accountId,
                Model.JSON.createObjectNode().put("expectedRevision", reenrolled.state.revision),
                "legacy_org_revoke", actor, null).state;
        assertEquals(identity, revoked.users.get(accountId).revokedOrganizationIdentity);
        var deleted = AccountDirectory.mutate(revoked, "DELETE", accountId,
                Model.JSON.createObjectNode().put("expectedRevision", revoked.revision),
                "legacy_org_delete", actor, null).state;
        assertEquals(identity, deleted.users.get(accountId).revokedOrganizationIdentity);
        deleted.users.get(accountId).revokedOrganizationIdentity = null;
        var request = Model.JSON.createObjectNode().put("expectedRevision", deleted.revision)
                .put("issuer", identity.issuer()).put("confirmed", true);

        var unrelated = new AccountDirectory.Receipt();
        unrelated.action = "EXTERNAL_REVOKE";
        unrelated.userId = "legacy-admin";
        deleted.requests.put("legacy_org_other", unrelated);
        assertThrows(TaskService.Conflict.class, () -> AccountDirectory.mutate(deleted,
                AccountDirectory.RECOVER_ORGANIZATION_LOGIN, accountId, request, "legacy_org_ambiguous", actor, null));
        assertTrue(deleted.revokedOrganizationIdentities.contains(identity.bindingDigest()));

        deleted.requests.remove("legacy_org_other");
        var recovered = AccountDirectory.mutate(deleted, AccountDirectory.RECOVER_ORGANIZATION_LOGIN,
                accountId, request, "legacy_org_recover", actor, null);
        assertEquals(accountId, recovered.userId);
        assertTrue(recovered.state.users.get(accountId).deleted);
        assertTrue(recovered.state.revokedOrganizationIdentities.isEmpty());
    }

    private static ObjectNode enrollmentProfile(Provider provider) {
        return Model.JSON.createObjectNode().putNull("expectedRevision").put("enabled",true)
                .put("issuer",provider.issuer).put("authorizationEndpoint",provider.issuer+"/authorize")
                .put("tokenEndpoint",provider.issuer+"/token").put("clientId",CLIENT).put("clientSecret",SECRET)
                .put("rsaPublicKey",provider.publicKey).put("keyId",SIGNING_KEY_ID).put("backChannelLogout",false)
                .put("enrollOnFirstSignIn",true);
    }

    @Test void standaloneUsesEachConfiguredOrganizationProtocol() throws Exception {
        var config = new PlatformConfig();
        try (var port = new java.net.ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config.port = port.getLocalPort();
        }
        config.authToken = PlatformTest.TOKEN;
        config.sessions.secureCookie = false;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        String base = "http://127.0.0.1:" + config.port;
        String callback = base + OidcBrowserLogin.CALLBACK;

        try (var provider = new Provider(directory, false);
             var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks, null, provider.client)) {
            provider.redirectOrigin = base;
            server.start();
            var client = provider.client;
            json(send(client, base + "/api/accounts/activate", "POST", admin("protocol_activate"),
                    Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))), 200);
            json(send(client, base + "/api/accounts", "POST", admin("protocol_create"),
                    Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))
                            .put("id", "local-viewer").put("role", "VIEWER").put("enabled", true).put("token", VIEWER_TOKEN)), 201);
            String previous = null;
            String providerOrigin = provider.issuer.substring(0, provider.issuer.lastIndexOf('/'));
            String settingsUrl = base + "/api/oidc/settings";
            var userInfoIdKey = new java.util.concurrent.atomic.AtomicReference<>("userId");
            provider.server.createContext("/oidc/me", exchange -> {
                try (exchange) {
                    assertEquals("Bearer fixture-access", exchange.getRequestHeaders().getFirst("Authorization"));
                    reply(exchange, Model.JSON.writeValueAsString(Map.of(userInfoIdKey.get(), SUBJECT,
                            "username", "legacy-admin")), "application/json");
                }
            });
            var ticketAvailable = new java.util.concurrent.atomic.AtomicBoolean(true);
            provider.server.createContext("/oidc/cas-validate", exchange -> {
                try (exchange) {
                    var body = form(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                    assertEquals(callback, body.get("service"));
                    boolean allowed = "ST-fixture".equals(body.get("ticket")) && ticketAvailable.getAndSet(false);
                    reply(exchange, "<cas:serviceResponse xmlns:cas=\"http://www.yale.edu/tp/cas\">"
                            + (allowed ? "<cas:authenticationSuccess><cas:user>" + SUBJECT + "</cas:user></cas:authenticationSuccess>"
                            : "<cas:authenticationFailure/>") + "</cas:serviceResponse>", "application/xml");
                }
            });

            for (var protocol : List.of("OAUTH2", "CAS", "JWT", "SAML", "TOKEN_BASED", "FORM_BASED")) {
                var input = Model.JSON.createObjectNode().put("expectedRevision", previous).put("enabled", true)
                        .put("protocol", protocol).put("issuer", provider.issuer)
                        .put("authorizationEndpoint", provider.issuer + "/authorize").put("backChannelLogout", false);
                switch (protocol) {
                    case "OAUTH2" -> input.put("tokenEndpoint", provider.issuer + "/token")
                            .put("userInfoEndpoint", provider.issuer + "/me").put("clientId", CLIENT).put("clientSecret", SECRET);
                    case "CAS" -> input.put("tokenEndpoint", provider.issuer + "/cas-validate");
                    case "JWT", "TOKEN_BASED" -> input.put("clientId", CLIENT).put("keyId", SIGNING_KEY_ID)
                            .put("rsaPublicKey", provider.publicKey);
                    case "SAML" -> input.put("clientId", base + "/saml").put("rsaPublicKey", provider.publicKey);
                }
                var saved = json(send(client, settingsUrl, "PUT", admin("protocol_" + protocol), input), 200);
                previous = saved.path("revision").asText();
                assertEquals(protocol, saved.path("protocol").asText());
                assertFalse(saved.toString().contains(SECRET));
                if (protocol.equals("OAUTH2")) {
                    json(send(client, base + ACCOUNT, "PUT", admin("protocol_bind"),
                            Model.JSON.createObjectNode().put("expectedRevision", revision(client, base))
                                    .put("issuer", provider.issuer).put("subject", SUBJECT)), 200);
                    provider.tokenFormat = TokenFormat.OAUTH2;
                    var attempt = provider.begin(base, Claim.VALID, Map.of());
                    assertViewer(client, base, provider.finishTogether(attempt, base));
                    assertCode(provider.finish(attempt, base), 401, "OIDC_LOGIN_DENIED");
                    userInfoIdKey.set("userid");
                    var browser = provider.begin(base, Claim.VALID, Map.of());
                    String callbackAddress = base + OidcBrowserLogin.CALLBACK + "?" + browser.query;
                    var headers = Map.of("Cookie", browser.cookie, "Accept", "text/html");
                    int exchanges = provider.exchanges.get();
                    var completion = send(client, callbackAddress, "GET", headers, null);
                    assertEquals(200, completion.statusCode(), completion.body());
                    assertTrue(completion.body().contains("url=/"));
                    assertTrue(completion.headers().firstValue("Location").isEmpty());
                    String session = cookie(completion, "rivomesh-dev-session");
                    for (int retry = 0; retry < 3; retry++) {
                        var repeated = send(client, callbackAddress, "GET", headers, null);
                        assertEquals(200, repeated.statusCode(), repeated.body());
                        assertEquals(session, cookie(repeated, "rivomesh-dev-session"));
                    }
                    assertEquals(exchanges + 1, provider.exchanges.get());
                    var browserDenied = send(client, callbackAddress, "GET", Map.of("Accept", "text/html"), null);
                    assertEquals(303, browserDenied.statusCode());
                    assertTrue(browserDenied.headers().firstValue("Location").orElseThrow()
                            .startsWith("/auth/oidc/sign-in-help?reason=attempt&reference="));
                    assertCode(provider.finish(browser, base), 401, "OIDC_LOGIN_DENIED");
                    assertEquals("local-viewer", json(send(client, base + "/api/session", "GET",
                            Map.of("Cookie", session), null), 200).path("id").asText());
                    continue;
                }
                var start = send(client, base + OidcBrowserLogin.START, "GET", Map.of(), null);
                assertEquals(302, start.statusCode(), protocol);
                String binding = cookie(start, "rivomesh-dev-oidc");
                String location = start.headers().firstValue("Location").orElseThrow();
                if (protocol.equals("CAS")) {
                    var query = form(URI.create(location).getRawQuery());
                    assertEquals(callback, query.get("service"));
                    String cas = callback + "?ticket=ST-fixture&state=" + query.get("state");
                    assertViewer(client, base, send(client, cas, "GET", Map.of("Cookie", binding), null));
                    assertCode(send(client, cas, "GET", Map.of("Cookie", binding), null), 401, "OIDC_LOGIN_DENIED");
                    continue;
                }
                String body;
                switch (protocol) {
                    case "SAML" -> {
                        var query = form(URI.create(location).getRawQuery());
                        assertNotNull(query.get("SAMLRequest"));
                        String state = query.get("RelayState");
                        body = "RelayState=" + state + "&SAMLResponse=" + encoded(saml(provider, base, state));
                    }
                    case "FORM_BASED" -> body = "username=local-viewer&password=" + encoded(VIEWER_TOKEN);
                    default -> {
                        long now = Instant.now().getEpochSecond();
                        var claims = Model.JSON.createObjectNode().put("iss", provider.issuer).put("aud", CLIENT)
                                .put("sub", SUBJECT).put("iat", now).put("exp", now + 120)
                                .put("jti", UUID.randomUUID().toString()).put("kid", SIGNING_KEY_ID);
                        boolean token = protocol.equals("TOKEN_BASED");
                        body = (token ? "token=" : "jwt=") + provider.sign(claims, false,
                                token ? Map.of("alg", "RS256", "kid", SIGNING_KEY_ID, "typ", "rivomesh-token+jwt")
                                        : Map.of("alg", "RS256"));
                    }
                }
                assertCode(postLogin(client, callback, body, binding, "https://foreign.example"), 401, "OIDC_LOGIN_DENIED");
                assertViewer(client, base, postLogin(client, callback, body, binding, providerOrigin));
                var fresh = send(client, base + OidcBrowserLogin.START, "GET", Map.of(), null);
                String freshBinding = cookie(fresh, "rivomesh-dev-oidc");
                if (protocol.equals("FORM_BASED")) {
                    assertCode(postLogin(client, callback, "username=legacy-admin&password=" + PlatformTest.TOKEN,
                            freshBinding, providerOrigin), 401, "OIDC_LOGIN_DENIED");
                } else {
                    assertCode(postLogin(client, callback, body, freshBinding, providerOrigin), 401, "OIDC_LOGIN_DENIED");
                }
            }
        }
    }

    private static void reply(HttpExchange exchange, String body, String type) throws java.io.IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static HttpResponse<String> postLogin(HttpClient client, String callback, String body,
                                                   String cookie, String origin) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(callback)).header("Cookie", cookie).header("Origin", origin)
                .header("Content-Type", "application/x-www-form-urlencoded").POST(HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void assertViewer(HttpClient client, String base, HttpResponse<String> result) throws Exception {
        assertEquals(303, result.statusCode(), result.body());
        var session = json(send(client, base + "/api/session", "GET",
                Map.of("Cookie", cookie(result, "rivomesh-dev-session")), null), 200);
        assertEquals("local-viewer", session.path("id").asText());
        assertEquals("VIEWER", session.path("role").asText());
        assertTrue(Instant.parse(session.path("expiresAt").asText()).isAfter(Instant.now().plusSeconds(300)));
    }

    private static String saml(Provider provider, String base, String state) throws Exception {
        String callback = base + OidcBrowserLogin.CALLBACK;
        String expires = Instant.now().plusSeconds(120).toString();
        var xml = """
                <p:Response xmlns:p="urn:oasis:names:tc:SAML:2.0:protocol"
                  xmlns:a="urn:oasis:names:tc:SAML:2.0:assertion" Destination="%1$s" InResponseTo="_%2$s">
                  <p:Status><p:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></p:Status>
                  <a:Assertion ID="1234567890123">
                    <a:Issuer>%3$s</a:Issuer>
                    <a:Subject><a:NameID>%4$s</a:NameID>
                      <a:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><a:SubjectConfirmationData
                        Recipient="%1$s" InResponseTo="_%2$s" NotOnOrAfter="%5$s" Address="127.0.0.1"/></a:SubjectConfirmation>
                    </a:Subject>
                    <a:Conditions NotOnOrAfter="%5$s">
                      <a:AudienceRestriction><a:Audience>%6$s</a:Audience></a:AudienceRestriction>
                    </a:Conditions>
                    <a:AuthnStatement/>
                  </a:Assertion>
                </p:Response>
                """.formatted(callback, state, provider.issuer, SUBJECT, expires, base + "/saml");
        var builder = javax.xml.parsers.DocumentBuilderFactory.newInstance();
        builder.setNamespaceAware(true);
        var doc = builder.newDocumentBuilder().parse(new java.io.ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
        var assertion = (org.w3c.dom.Element) doc.getElementsByTagNameNS("urn:oasis:names:tc:SAML:2.0:assertion", "Assertion").item(0);
        var signer = javax.xml.crypto.dsig.XMLSignatureFactory.getInstance("DOM");
        var context = new javax.xml.crypto.dsig.dom.DOMSignContext(provider.signingKey, assertion);
        context.setIdAttributeNS(assertion, null, "ID");
        var transforms = List.of(signer.newTransform(javax.xml.crypto.dsig.Transform.ENVELOPED,
                        (javax.xml.crypto.dsig.spec.TransformParameterSpec) null),
                signer.newTransform(javax.xml.crypto.dsig.CanonicalizationMethod.EXCLUSIVE,
                        (javax.xml.crypto.dsig.spec.TransformParameterSpec) null));
        var reference = signer.newReference("#1234567890123",
                signer.newDigestMethod(javax.xml.crypto.dsig.DigestMethod.SHA256, null), transforms, null, null);
        var signedInfo = signer.newSignedInfo(signer.newCanonicalizationMethod(javax.xml.crypto.dsig.CanonicalizationMethod.EXCLUSIVE,
                        (javax.xml.crypto.dsig.spec.C14NMethodParameterSpec) null),
                signer.newSignatureMethod(javax.xml.crypto.dsig.SignatureMethod.RSA_SHA256, null), List.of(reference));
        signer.newXMLSignature(signedInfo, null).sign(context);
        var output = new java.io.ByteArrayOutputStream();
        javax.xml.transform.TransformerFactory.newInstance().newTransformer().transform(
                new javax.xml.transform.dom.DOMSource(doc), new javax.xml.transform.stream.StreamResult(output));
        return Base64.getEncoder().encodeToString(output.toByteArray());
    }

    @Test void crossControllerLoginRejectsReplayAndForeignClaimsAndSharesLocalRevocation()throws Exception{
        try(Provider provider=new Provider(directory)){
            GlobalControlHttpTest cluster=new GlobalControlHttpTest();
            cluster.directory=directory;
            PlatformConfig a=configure(cluster.config("a"),provider),b=configure(cluster.config("b"),provider);
            try(TaskService first=new TaskService(a,new PlatformTest.Backend(),new PlatformTest.Workers());
                TaskService second=new TaskService(b,new PlatformTest.Backend(),new PlatformTest.Workers());
                ConsoleServer one=new ConsoleServer(a,first,null,provider.client);
                ConsoleServer two=new ConsoleServer(b,second,null,provider.client)){
                one.start();two.start();
                String left=cluster.base(one),right=cluster.base(two);
                assertTrue(json(send(provider.client,left+"/auth/oidc/available","GET",Map.of(),null),200).path("enabled").asBoolean());
                JsonNode directoryPage=json(send(provider.client,left+"/api/accounts","GET",admin(null),null),200);
                assertEquals(provider.issuer,directoryPage.path("externalIdentityIssuer").textValue());
                assertTrue(directoryPage.path("oidcDeploymentEnabled").asBoolean());
                assertFalse(directoryPage.path("oidcConfiguration").asBoolean());
                assertEquals("RATIS_MANAGED_ACCOUNTS",directoryPage.path("oidcConfigurationBlockers").get(0).asText());
                assertFalse(directoryPage.toString().contains(SECRET));
                assertFalse(directoryPage.toString().contains(provider.publicKey));
                cluster.create(left,"allowed","b");
                PlatformTest.await(()->cluster.completed(left,"allowed","global_create_allowed"));
                io.github.rivomesh.PipelineConfig outside=PlatformTest.task("outside");
                outside.source.serverId=910002;
                ObjectNode outsideRequest=Model.JSON.createObjectNode().put("ownerNodeId","a");
                outsideRequest.set("config",Model.JSON.valueToTree(outside));
                json(send(provider.client,right+"/api/tasks","POST",admin("global_create_outside"),outsideRequest),202);
                PlatformTest.await(()->cluster.completed(right,"outside","global_create_outside"));

                ObjectNode create=Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                        .put("id","local-viewer").put("role","VIEWER").put("enabled",true).put("token",VIEWER_TOKEN);
                create.putArray("taskIds").add("allowed");
                create.putArray("nodeIds").add("b");
                json(send(provider.client,left+"/api/accounts","POST",admin("oidc_fixture_create_viewer"),create),201);

                ObjectNode bind=Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                        .put("issuer",provider.issuer).put("subject",SUBJECT);
                ObjectNode untrusted=bind.deepCopy().put("issuer","https://external.example/issuer");
                assertCode(send(provider.client,right+ACCOUNT,"PUT",admin("oidc_fixture_untrusted_issuer"),untrusted),
                        400,"ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED");

                HttpResponse<String> adminLogin=send(provider.client,left+"/api/session","POST",admin(null),null);
                String adminCookie=cookie(adminLogin,"__Host-rivomesh-session");
                String csrf=json(adminLogin,200).path("csrfToken").textValue();
                Map<String,String> browserAdmin=Map.of("Cookie",adminCookie,"Origin",ORIGIN,"X-Request-ID","oidc_fixture_bind");
                assertCode(send(provider.client,right+ACCOUNT,"PUT",browserAdmin,bind),403,"CSRF_REJECTED");
                Map<String,String> checkedAdmin=new HashMap<>(browserAdmin);
                checkedAdmin.put("X-CSRF-Token",csrf);
                JsonNode bound=json(send(provider.client,right+ACCOUNT,"PUT",checkedAdmin,bind),200);
                assertFalse(bound.toString().contains(SUBJECT));
                assertEquals(provider.issuer,bound.path("externalIdentityIssuer").textValue());
                JsonNode mapping=bound.path("users").get(1).path("externalIdentity");
                assertEquals(provider.issuer,mapping.path("issuer").textValue());
                assertEquals(AccountDirectory.hash(SUBJECT),mapping.path("subjectSha256").textValue());
                json(send(provider.client,left+"/api/session","GET",Map.of("Cookie",adminCookie),null),200);

                HttpResponse<String> oldViewer=send(provider.client,right+"/api/session","POST",Map.of("Authorization","Bearer "+VIEWER_TOKEN),null);
                assertEquals(200,oldViewer.statusCode(),oldViewer.body());
                String oldSession=cookie(oldViewer,"__Host-rivomesh-session");
                BrowserAttempt attempt=provider.begin(left,Claim.VALID,Map.of("Cookie",oldSession));
                String callback=right+OidcBrowserLogin.CALLBACK+"?"+attempt.query;
                assertCode(send(provider.client,callback,"GET",Map.of(),null),401,"OIDC_LOGIN_DENIED");
                assertCode(send(provider.client,right+OidcBrowserLogin.CALLBACK+"?"+attempt.query+"&state=repeat","GET",
                        Map.of("Cookie",attempt.cookie),null),401,"OIDC_LOGIN_DENIED");
                assertEquals(0,provider.exchanges.get());

                HttpResponse<String> signedIn=provider.finish(attempt,right);
                assertEquals(303,signedIn.statusCode(),signedIn.body());
                assertEquals("/",signedIn.headers().firstValue("Location").orElseThrow());
                assertEquals(1,provider.exchanges.get());
                assertTrue(signedIn.headers().allValues("Set-Cookie").stream().anyMatch(h->h.startsWith(OidcBrowserLogin.COOKIE+"=;")&&h.contains("Max-Age=0")));
                assertTrue(signedIn.headers().allValues("Set-Cookie").stream().anyMatch(h->h.startsWith("__Host-rivomesh-session=")&&h.contains("SameSite=Strict")&&h.contains("Secure")&&h.contains("HttpOnly")));
                String session=cookie(signedIn,"__Host-rivomesh-session");
                assertNotEquals(oldSession,session);
                Map<String,String> signed=Map.of("Cookie",session);
                assertCode(send(provider.client,left+"/api/session","GET",Map.of("Cookie",oldSession),null),401,"UNAUTHORIZED");
                for(String entry:new String[]{left,right}){
                    JsonNode identity=json(send(provider.client,entry+"/api/session","GET",signed,null),200);
                    assertEquals("local-viewer",identity.path("id").textValue());
                    assertEquals("VIEWER",identity.path("role").textValue());
                    assertEquals("allowed",identity.path("taskScope").get(0).textValue());
                    assertEquals("b",identity.path("nodeScope").get(0).textValue());
                    assertEquals(attempt.expiresAt,Instant.parse(identity.path("expiresAt").textValue()));
                    assertEquals(1,json(send(provider.client,entry+"/api/tasks","GET",signed,null),200).path("total").asInt());
                    assertCode(send(provider.client,entry+"/api/tasks/outside","GET",signed,null),404,"TASK_NOT_FOUND");
                    assertCode(send(provider.client,entry+"/api/accounts","GET",signed,null),403,"FORBIDDEN");
                }
                assertCode(provider.finish(attempt,left),401,"OIDC_LOGIN_DENIED");
                assertEquals(1,provider.exchanges.get());

                for(Claim malformed:new Claim[]{Claim.BAD_NONCE,Claim.BAD_ISSUER,Claim.BAD_SIGNATURE,Claim.WRONG_SUBJECT,Claim.WRONG_AUDIENCE,Claim.EXPIRED}){
                    BrowserAttempt wrong=provider.begin(left,malformed,Map.of());
                    assertCode(provider.finish(wrong,right),401,"OIDC_LOGIN_DENIED");
                }
                assertEquals(7,provider.exchanges.get());

                ObjectNode revoke=Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,right));
                JsonNode revoked=json(send(provider.client,right+ACCOUNT,"DELETE",admin("oidc_fixture_revoke"),revoke),200);
                assertFalse(revoked.path("users").get(1).has("externalIdentity"));
                assertCode(send(provider.client,left+"/api/session","GET",signed,null),401,"UNAUTHORIZED");
                assertCode(send(provider.client,right+"/api/session","GET",signed,null),401,"UNAUTHORIZED");
                assertCode(provider.finish(provider.begin(left,Claim.VALID,Map.of()),right),401,"OIDC_LOGIN_DENIED");

                JsonNode audit=json(send(provider.client,right+"/api/audit/export?limit=1000","GET",admin(null),null),200);
                String log=audit.toString();
                assertTrue(log.contains("ACCOUNT_EXTERNAL_BIND"));
                assertTrue(log.contains("ACCOUNT_EXTERNAL_REVOKE"));
                assertTrue(log.contains("GET_OIDC_CALLBACK"));
                assertTrue(log.contains("OIDC_LOGIN_DENIED"));
                assertFalse(log.contains(attempt.code));
                assertFalse(log.contains(attempt.cookie.substring(attempt.cookie.indexOf('=')+1)));
                assertFalse(log.contains(SUBJECT));
                assertFalse(log.contains(SECRET));
                assertEquals("VIEWER",json(send(provider.client,left+"/api/session","GET",Map.of("Authorization","Bearer "+VIEWER_TOKEN),null),200).path("role").textValue());
            }
        }
    }

    @Test void fixedHttpsProfileRejectsUnsupportedEndpointsAndModes()throws Exception{
        try(Provider provider=new Provider(directory)){
            GlobalControlHttpTest cluster=new GlobalControlHttpTest();
            cluster.directory=directory;
            PlatformConfig config=configure(cluster.config("a"),provider);
            config.validate();
            config.oidc.tokenEndpoint=provider.issuer.replace("https:","http:")+"/token";
            assertEquals("OIDC_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
            config.oidc.tokenEndpoint="https://different.example/token";
            assertEquals("OIDC_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
            config.oidc.tokenEndpoint=provider.issuer+"/token";
            config.sessions.secureCookie=false;
            config.sessions.publicOrigin="http://console.example.test";
            assertEquals("OIDC_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
            config.sessions.secureCookie=true;
            config.sessions.publicOrigin=ORIGIN;
            config.cluster.sharedTasks=false;
            config.cluster.taskKey=null;
            assertEquals("OIDC_CONFIG_INVALID",assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        }
    }

    @Test void signedProviderLogoutRevokesOnlyItsSessionAcrossEntriesAndFencesDelayedLogin()throws Exception{
        try(Provider provider=new Provider(directory)){
            GlobalControlHttpTest cluster=new GlobalControlHttpTest();
            cluster.directory=directory;
            PlatformConfig a=configure(cluster.config("a"),provider),b=configure(cluster.config("b"),provider);
            a.oidc.backChannelLogout=true;
            b.oidc.backChannelLogout=true;
            try(TaskService first=new TaskService(a,new PlatformTest.Backend(),new PlatformTest.Workers());
                TaskService second=new TaskService(b,new PlatformTest.Backend(),new PlatformTest.Workers());
                ConsoleServer one=new ConsoleServer(a,first,null,provider.client);
                ConsoleServer two=new ConsoleServer(b,second,null,provider.client)){
                one.start();two.start();
                String left=cluster.base(one),right=cluster.base(two);
                ObjectNode create=Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                        .put("id","local-viewer").put("role","VIEWER").put("enabled",true).put("token",VIEWER_TOKEN);
                json(send(provider.client,left+"/api/accounts","POST",admin("logout_fixture_create"),create),201);
                ObjectNode bind=Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                        .put("issuer",provider.issuer).put("subject",SUBJECT);
                json(send(provider.client,right+ACCOUNT,"PUT",admin("logout_fixture_bind"),bind),200);
                String local=cookie(send(provider.client,right+"/api/session","POST",
                        Map.of("Authorization","Bearer "+VIEWER_TOKEN),null),"__Host-rivomesh-session");
                String revoked=cookie(provider.finish(provider.begin(left,Claim.VALID,Map.of()),right),
                        "__Host-rivomesh-session");
                String sameSid=cookie(provider.finish(provider.begin(right,Claim.VALID,Map.of()),left),
                        "__Host-rivomesh-session");
                var delayed=provider.begin(left,Claim.VALID,Map.of());
                provider.sid.set(SECOND_SID);
                String independent=cookie(provider.finish(provider.begin(right,Claim.VALID,Map.of()),left),
                        "__Host-rivomesh-session");

                ObjectNode logout=provider.logoutClaims(FIRST_SID);
                for(String claim:new String[]{"sid","exp","events","jti"}){
                    ObjectNode absent=logout.deepCopy();
                    absent.remove(claim);
                    assertCode(provider.sendLogout(right,provider.sign(absent,false)),400,"OIDC_LOGOUT_DENIED");
                }
                assertCode(provider.sendLogout(left,provider.sign(logout.deepCopy().put("nonce","prohibited"),false)),
                        400,"OIDC_LOGOUT_DENIED");
                assertCode(provider.sendLogout(left,provider.sign(logout.deepCopy().put("aud","other-client"),false)),
                        400,"OIDC_LOGOUT_DENIED");
                assertCode(provider.sendLogout(left,provider.sign(logout,true)),400,"OIDC_LOGOUT_DENIED");
                json(send(provider.client,left+"/api/session","GET",Map.of("Cookie",revoked),null),200);

                String valid=provider.sign(logout,false);
                json(provider.sendLogout(right,valid),200);
                json(provider.sendLogout(left,valid),200);
                assertCode(provider.finish(delayed,right),409,"OIDC_PROVIDER_SESSION_REVOKED");
                for(String entry:new String[]{left,right}){
                    for(String expired:new String[]{revoked,sameSid}){
                        assertCode(send(provider.client,entry+"/api/session","GET",Map.of("Cookie",expired),null),
                                401,"UNAUTHORIZED");
                    }
                    for(String active:new String[]{independent,local}){
                        json(send(provider.client,entry+"/api/session","GET",Map.of("Cookie",active),null),200);
                    }
                }
                String audit=json(send(provider.client,left+"/api/audit/export?limit=1000","GET",admin(null),null),200)
                        .toString();
                assertTrue(audit.contains("POST_OIDC_BACKCHANNEL_LOGOUT"));
                assertFalse(audit.contains(valid));
                assertFalse(audit.contains(FIRST_SID));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings={ORIGIN,"https://10.20.30.40:30196","http://10.20.30.40:30196","https://mesh.example.test:9443/tools/rivo","http://10.20.30.40:30196/rivo"})
    void ratisPublishesOidcSettingsRotatesTheSecretAndRevokesProviderSessions(String external) throws Exception {
        var address = URI.create(external);
        String origin = address.getScheme()+"://"+address.getRawAuthority();
        Map<String,Integer> peers;
        try (var first = new java.net.ServerSocket(0); var second = new java.net.ServerSocket(0)) {
            peers = Map.of("a",first.getLocalPort(),"b",second.getLocalPort());
        }
        var first = ratis("a",peers);
        var second = ratis("b",peers);
        boolean secure=origin.startsWith("https:");
        for (var node : List.of(first,second)) {
            node.sessions.publicOrigin=external;
            node.sessions.secureCookie=secure;
            node.sessions.allowInsecureHttp=!secure;
        }
        String sessionName=ConsoleAddress.cookieName("session",secure,address.getRawPath());
        try (var provider = new Provider(directory);
             var firstTasks = new TaskService(first,new PlatformTest.Backend(),new PlatformTest.Workers());
             var secondTasks = new TaskService(second,new PlatformTest.Backend(),new PlatformTest.Workers());
             var one = new ConsoleServer(first,firstTasks,null,provider.client);
             var two = new ConsoleServer(second,secondTasks,null,provider.client)) {
            provider.redirectOrigin=external;
            one.start(); two.start();
            String left = "http://127.0.0.1:" + one.port();
            String right = "http://127.0.0.1:" + two.port();
            PlatformTest.await(() -> send(provider.client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(provider.client,right+"/readyz","GET",Map.of(),null).statusCode()==200);

            String adminPassword = "claim-oidc-admin-password";
            var claim = Model.JSON.createObjectNode().put("code","S".repeat(43)).put("id","initial-admin").put("password",adminPassword);
            json(send(provider.client,left+"/api/setup","POST",Map.of("Origin",origin),claim),201);
            var loggedIn = send(provider.client,right+"/api/session/password","POST",Map.of("Origin",origin),
                    Model.JSON.createObjectNode().put("id","initial-admin").put("password",adminPassword));
            String initialCookie = cookie(loggedIn,sessionName);
            String csrf = json(loggedIn,200).path("csrfToken").textValue();
            var account = json(send(provider.client,left+"/api/accounts","GET",Map.of("Cookie",initialCookie),null),200);
            assertTrue(account.path("oidcConfiguration").asBoolean());
            assertTrue(account.path("oidcConfigurationBlockers").isArray());
            assertTrue(account.path("oidcConfigurationBlockers").isEmpty());
            var delegate = Model.JSON.createObjectNode().put("id","automation").put("role","ADMIN").put("enabled",true)
                    .put("token",PlatformTest.TOKEN).put("expectedRevision",account.path("revision").textValue());
            json(send(provider.client,right+"/api/accounts","POST",Map.of("Origin",origin,"Cookie",initialCookie,
                    "X-CSRF-Token",csrf,"X-Request-ID","ratis_oidc_delegate"),delegate),201);

            var proposed = Model.JSON.createObjectNode().putNull("expectedRevision").put("enabled",true)
                    .put("issuer",provider.issuer).put("authorizationEndpoint",provider.issuer+"/authorize")
                    .put("tokenEndpoint",provider.issuer+"/token").put("clientId",CLIENT).put("clientSecret",SECRET)
                    .put("rsaPublicKey",provider.publicKey).put("keyId",SIGNING_KEY_ID).put("backChannelLogout",true);
            JsonNode configured = json(send(provider.client,left+"/api/oidc/settings","PUT",admin("ratis_oidc_configure"),proposed),200);
            assertFalse(configured.toString().contains(SECRET));
            assertEquals("APPLIED",configured.path("status").asText());
            assertEquals(external+OidcBrowserLogin.CALLBACK,configured.path("callbackUrl").asText());
            assertEquals(external+OidcBrowserLogin.BACK_CHANNEL_LOGOUT,configured.path("backChannelLogoutUrl").asText());
            if (!address.getRawPath().isEmpty()) {
                for (String path : List.of("/",address.getRawPath()+"/")) {
                    var page = send(provider.client,right+path,"GET",Map.of(),null);
                    assertEquals(200,page.statusCode());
                    assertTrue(page.body().contains("content=\""+address.getRawPath()+"\""));
                    assertTrue(page.body().contains(address.getRawPath()+"/app.js"));
                }
            }
            assertEquals(configured,json(send(provider.client,right+"/api/oidc/settings","GET",admin(null),null),200));

            var viewer = Model.JSON.createObjectNode().put("id","local-viewer").put("role","VIEWER").put("enabled",true)
                    .put("token",VIEWER_TOKEN).put("expectedRevision",revision(provider.client,right));
            json(send(provider.client,right+"/api/accounts","POST",admin("ratis_oidc_viewer"),viewer),201);
            var bind = Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                    .put("issuer",provider.issuer).put("subject",SUBJECT);
            json(send(provider.client,left+ACCOUNT,"PUT",admin("ratis_oidc_bind"),bind),200);

            var originalAttempt = provider.begin(left,Claim.VALID,Map.of());
            String originalCookie = cookie(provider.finish(originalAttempt,right),sessionName);
            assertEquals("local-viewer",json(send(provider.client,left+"/api/session","GET",
                    Map.of("Cookie",originalCookie),null),200).path("id").textValue());
            assertCode(provider.finish(originalAttempt,left),401,"OIDC_LOGIN_DENIED");
            var waiting = provider.begin(right,Claim.VALID,Map.of());
            String newSecret = "rotated-oidc-client-fixture-secret";
            var replacement = proposed.deepCopy().put("expectedRevision",configured.path("revision").textValue()).put("clientSecret",newSecret);
            var rotated = json(send(provider.client,right+"/api/oidc/settings","PUT",admin("ratis_oidc_rotate"),replacement),200);
            assertNotEquals(configured.path("revision"),rotated.path("revision"));
            assertFalse(rotated.toString().contains(newSecret));
            assertCode(send(provider.client,left+"/api/oidc/settings","PUT",admin("ratis_oidc_stale"),proposed),
                    409,"OIDC_PROFILE_REVISION_CHANGED");
            assertCode(provider.finish(waiting,left),401,"OIDC_LOGIN_DENIED");
            assertEquals(1,provider.exchanges.get());
            assertCode(send(provider.client,left+"/api/session","GET",Map.of("Cookie",originalCookie),null),401,"UNAUTHORIZED");

            provider.clientSecret.set(newSecret);
            var firstSid = provider.begin(left,Claim.VALID,Map.of());
            String linked = cookie(provider.finish(firstSid,right),sessionName);
            var delayed = provider.begin(left,Claim.VALID,Map.of());
            provider.sid.set(SECOND_SID);
            String independent = cookie(provider.finish(provider.begin(right,Claim.VALID,Map.of()),left),
                    sessionName);
            String signed = provider.sign(provider.logoutClaims(FIRST_SID),false);
            json(provider.sendLogout(left,signed),200);
            assertCode(send(provider.client,right+"/api/session","GET",Map.of("Cookie",linked),null),401,"UNAUTHORIZED");
            assertCode(provider.finish(delayed,right),409,"OIDC_PROVIDER_SESSION_REVOKED");
            json(send(provider.client,right+"/api/session","GET",Map.of("Cookie",independent),null),200);

            var disable = Model.JSON.createObjectNode().put("expectedRevision",rotated.path("revision").textValue()).put("enabled",false);
            json(send(provider.client,left+"/api/oidc/settings","PUT",admin("ratis_oidc_disable"),disable),200);
            assertFalse(json(send(provider.client,right+"/auth/oidc/available","GET",Map.of(),null),200).path("enabled").asBoolean());
            assertCode(send(provider.client,right+"/api/session","GET",Map.of("Cookie",independent),null),401,"UNAUTHORIZED");
            String audit = json(send(provider.client,left+"/api/cluster/audit","GET",admin(null),null),200).toString();
            var chronology = json(send(provider.client,left+"/api/cluster/audit?order=desc&limit=5","GET",admin(null),null),200);
            assertFalse(chronology.path("events").isEmpty());
            java.time.Instant lastAt = java.time.Instant.MAX;
            for (var entry : chronology.path("events")) {
                var at = java.time.Instant.parse(entry.path("at").asText());
                assertFalse(at.isAfter(lastAt));
                lastAt = at;
            }
            assertTrue(audit.contains("ACCOUNT_OIDC_PROFILE"));
            assertFalse(audit.contains(SECRET));
            assertFalse(audit.contains(newSecret));
        }
    }

    @Test void ratisConfigCannotActivateALocalAccountDirectory() throws Exception {
        var config = ratis("a",Map.of("a",19111));
        config.accessMode = PlatformConfig.AccessMode.CONFIG;
        config.authToken = PlatformTest.TOKEN;
        config.cluster.ratis.managedAccess = false;
        config.cluster.ratis.bootstrapCodeSha256 = null;
        config.cluster.ratis.bootstrapTenant = true;
        assertThrows(IllegalArgumentException.class,config::validate);
        config.cluster.ratis.bootstrapTenant = false;
        try (var service = new TaskService(config,new PlatformTest.Backend(),new PlatformTest.Workers())) {
            var admin = service.authenticate("Bearer "+PlatformTest.TOKEN);
            var view = service.accountView(admin);
            assertEquals(true,view.get("ratisLocalAccess"));
            var body = Model.JSON.createObjectNode().put("expectedRevision",view.get("revision").toString());
            var denied = assertThrows(TaskService.Conflict.class, () ->
                    service.mutateAccounts("ACTIVATE",null,body,"activate_local_test",admin));
            assertEquals("RATIS_SHARED_ACCOUNT_REQUIRED",denied.getMessage());
            assertEquals("CONFIG",service.accountView(admin).get("mode"));
        }
    }

    @Test void ratisTenantHttpNeedsExplicitFixedOrigin() throws Exception {
        var config = ratis("a",Map.of("a",19111,"b",19112,"c",19113));
        config.bind="0.0.0.0";
        config.sessions.publicOrigin="https://10.20.30.40:30196";
        config.validate();
        config.sessions.secureCookie=false;
        config.sessions.publicOrigin="http://10.20.30.40:30196";
        assertEquals("RATIS_ACCESS_SECURE_ORIGIN_REQUIRED",
                assertThrows(IllegalArgumentException.class,config::validate).getMessage());
        config.sessions.allowInsecureHttp=true;
        config.validate();
        config.sessions.publicOrigin=null;
        assertThrows(IllegalArgumentException.class,config::validate);
        config.sessions.publicOrigin="http://user@10.20.30.40:30196";
        assertThrows(IllegalArgumentException.class,config::validate);
    }

    @Test void ratisHttpApprovalIsVisibleAcrossNodesBeforeRestart() throws Exception {
        Map<String,Integer> peers;
        try (var a = new java.net.ServerSocket(0); var b = new java.net.ServerSocket(0); var c = new java.net.ServerSocket(0)) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var a = ratis("a",peers);
        var b = ratis("b",peers);
        var c = ratis("c",peers);
        for (var node : java.util.List.of(a,b,c)) {
            node.cluster.ratis.bootstrapTenant = true;
            node.cluster.tenantNodes = Map.of("a",List.of("default","other"),"b",List.of("default","other"),"c",List.of("default"));
        }
        try (var provider = new Provider(directory);
             var first = new TaskService(a,new PlatformTest.Backend(),new PlatformTest.Workers());
             var second = new TaskService(b,new PlatformTest.Backend(),new PlatformTest.Workers());
             var third = new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());
             var serverA = new ConsoleServer(a,first,null,provider.client);
             var serverB = new ConsoleServer(b,second,null,provider.client);
             var serverC = new ConsoleServer(c,third,null,provider.client)) {
            serverA.start();
            serverB.start();
            serverC.start();
            String left = "http://127.0.0.1:"+serverA.port();
            String middle = "http://127.0.0.1:"+serverB.port();
            String right = "http://127.0.0.1:"+serverC.port();
            var client = provider.client;
            PlatformTest.await(() -> send(client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,middle+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,right+"/readyz","GET",Map.of(),null).statusCode()==200);
            var password = "enrollment-fixture-admin-password";
            var claim = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password).put("code","S".repeat(43));
            json(send(client,left+"/api/setup","POST",Map.of("Origin",ORIGIN),claim),201);
            var credentials = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password);
            var initial = send(client,middle+"/api/session/password","POST",Map.of("Origin",ORIGIN),credentials);
            String initialCookie = cookie(initial,"__Host-rivomesh-session");
            var headers = Map.of("Cookie",initialCookie,"Origin",ORIGIN,"X-CSRF-Token",json(initial,200).path("csrfToken").asText(),
                    "X-Request-ID","publish_http_entry");
            var route = "/api/session/browser-entry";
            var payload = Model.JSON.createObjectNode().put("expectedRevision","").put("publicOrigin","http://10.0.0.1:30196")
                    .put("secureCookie",false).put("allowDirectAccess",true).put("allowInsecureHttp",false);
            assertCode(send(client,left+route+"/validate","POST",headers,payload),400,"RATIS_SETTINGS_BROWSER_ENTRY_INVALID");
            payload.put("allowInsecureHttp",true);
            json(send(client,left+route+"/validate","POST",headers,payload),200);
            var release = json(send(client,middle+route,"PUT",headers,payload),202);
            var status = json(send(client,right+route,"GET",Map.of("Cookie",initialCookie),null),200);
            assertTrue(status.at("/published/allowInsecureHttp").asBoolean());
            assertTrue(status.at("/effective/secureCookie").asBoolean());
            payload.put("expectedRevision",release.path("revision").asText());
            assertCode(send(client,right+route+"/validate","POST",headers,payload),409,"RATIS_SETTINGS_UNCHANGED");
        }
    }

    @Test void ratisTenantClaimAndSessionReachEveryEntry() throws Exception {
        Map<String,Integer> peers;
        try (var a = new java.net.ServerSocket(0); var b = new java.net.ServerSocket(0); var c = new java.net.ServerSocket(0)) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var a = ratis("a",peers);
        var b = ratis("b",peers);
        var c = ratis("c",peers);
        for (var node : java.util.List.of(a,b,c)) {
            node.cluster.ratis.bootstrapTenant = true;
            node.cluster.tenantNodes = Map.of("a",List.of("default","other"),"b",List.of("default","other"),"c",List.of("default"));
        }
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        backend.initialize("orders_sync");
        backend.states.get("orders_sync").put("generation","generation-1");
        backend.states.get("orders_sync").put("pending_transactions",7L);
        try (var provider = new Provider(directory);
             var first = new TaskService(a,backend,workers);
             var second = new TaskService(b,new PlatformTest.Backend(),new PlatformTest.Workers());
             var third = new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());
             var serverA = new ConsoleServer(a,first,null,provider.client);
             var serverB = new ConsoleServer(b,second,null,provider.client);
             var serverC = new ConsoleServer(c,third,null,provider.client)) {
            serverA.start();
            serverB.start();
            serverC.start();
            String left = "http://127.0.0.1:"+serverA.port();
            String middle = "http://127.0.0.1:"+serverB.port();
            String right = "http://127.0.0.1:"+serverC.port();
            var client = provider.client;
            PlatformTest.await(() -> send(client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,middle+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,right+"/readyz","GET",Map.of(),null).statusCode()==200);
            var password = "enrollment-fixture-admin-password";
            var claim = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password).put("code","S".repeat(43));
            json(send(client,left+"/api/setup","POST",Map.of("Origin",ORIGIN),claim),201);
            var credentials = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password);
            var initial = send(client,middle+"/api/session/password","POST",Map.of("Origin",ORIGIN),credentials);
            String initialCookie = cookie(initial,"__Host-rivomesh-session");
            var headers = Map.of("Cookie",initialCookie,"X-Rivomesh-Session-Refresh","1");
            for (String entry : java.util.List.of(left,middle,right)) {
                var identity = json(send(client,entry+"/api/session","GET",headers,null),200);
                assertTrue(identity.path("platformOnly").asBoolean());
                assertEquals("default", identity.at("/platformTenants/0/id").asText());
                var scoped = Map.of("Cookie",initialCookie,"X-Rivomesh-Tenant","default");
                var settings = json(send(client,entry+"/api/tenants/default/settings","GET",scoped,null),200);
                assertEquals("TENANT_ADMIN",settings.at("/tenant/members/initial-admin/0").asText());
                json(send(client,entry+"/api/tenants/unknown/settings","GET",
                        Map.of("Cookie",initialCookie,"X-Rivomesh-Tenant","unknown"),null),403);
            }
            var scoped = Map.of("Cookie",initialCookie,"X-Rivomesh-Tenant","default");
            String path = "/api/tenants/default/settings";
            String root = "/api/tenants/default/";
            var current = json(send(client,left+"/api/session","GET",scoped,null),200);
            String revision = current.at("/tenantChoices/0/revision").asText();
            var tenantHeaders = new java.util.HashMap<>(scoped);
            tenantHeaders.put("Origin",ORIGIN);
            tenantHeaders.put("X-Authorization-Revision",revision);
            tenantHeaders.put("X-CSRF-Token",current.path("csrfToken").asText());
            assertTrue(current.at("/tenantChoices/0/sharedResources").asBoolean());
            assertTrue(current.path("realtime").asBoolean());
            var stream = client.send(request(right+root+"realtime?revision="+revision,"GET",tenantHeaders,null),
                    HttpResponse.BodyHandlers.ofLines());
            try (var lines = stream.body()) {
                assertEquals(200,stream.statusCode());
                var firstEvent = Model.JSON.readTree(lines.findFirst().orElseThrow().substring(6));
                assertTrue(firstEvent.path("ready").asBoolean());
                assertFalse(firstEvent.has("offline") || firstEvent.has("nodes") || firstEvent.has("notices"));
            }
            var page = json(send(client,right+root+"tasks","GET",tenantHeaders,null),200);
            assertTrue(page.path("tasks").isEmpty());
            json(send(client,middle+root+"tasks/unowned","GET",tenantHeaders,null),403);
            json(send(client,right+root+"query-connections","GET",tenantHeaders,null),403);
            assertTrue(json(send(client,right+root+"v1/connections","GET",tenantHeaders,null),200)
                    .path("connections").isEmpty());
            tenantHeaders.put("X-Request-ID","create_connection_ct04");
            var port = System.getenv("RIVOMESH_MT27_TEST_PORT");
            var connection = Model.JSON.valueToTree(Map.of("id","owned","name","owned","product","POSTGRESQL",
                    "endpoint","jdbc:postgresql://127.0.0.1:"+(port == null ? "1" : port)+"/reporting",
                    "username","writer","credential",port == null ? "example" : System.getenv("RIVOMESH_MT27_TEST_PASSWORD"),
                    "roles",Map.of("SINK",Map.of("businessSchema","public"))));
            json(send(client,left+root+"connections","POST",tenantHeaders,connection),201);
            json(send(client,right+root+"connections","POST",tenantHeaders,connection),201);
            var listed = json(send(client,middle+root+"connections","GET",tenantHeaders,null),200);
            assertEquals("owned",listed.at("/connections/0/id").asText());
            assertTrue(listed.at("/connections/0/canEdit").asBoolean());
            json(send(client,right+root+"query-connections","GET",tenantHeaders,null),200);
            var nativePage = json(send(client,right+root+"v1/connections","GET",tenantHeaders,null),200);
            assertEquals("owned",nativePage.at("/connections/0/id").asText());
            assertTrue(nativePage.at("/connections/0/nativeSql").asBoolean());
            long detailSequence = 0;
            if (port != null) {
                tenantHeaders.put("X-Request-ID","execute_sql_ct07");
                var statement = Model.JSON.createObjectNode().put("revision",nativePage.at("/connections/0/revision").asText())
                        .put("role","SINK").put("sql","SELECT 818 AS ct_probe").put("limit",10);
                json(send(client,right+root+"v1/connections/owned/sql","POST",tenantHeaders,statement),200);
                PlatformTest.await(() -> {
                    var events = json(send(client,left+root+"audit?type=SQL_EXECUTION&limit=100","GET",tenantHeaders,null),200);
                    return "EXECUTE_NATIVE_SQL".equals(events.at("/events/0/action").asText());
                });
                var events = json(send(client,left+root+"audit?type=SQL_EXECUTION&limit=100","GET",tenantHeaders,null),200);
                var seq = events.at("/events/0/detailSequence").asLong();
                assertTrue(seq > 0);
                detailSequence = seq;
                var detail = json(send(client,middle+root+"audit/sql-details/shared-"+seq,"GET",tenantHeaders,null),200);
                assertTrue(detail.toString().contains("SELECT 818 AS ct_probe"));
                for (String endpoint : List.of(left,middle,right)) {
                    var history = json(send(client,endpoint+root+"v1/connections/owned/sql/history?role=SINK&revision="
                            +nativePage.at("/connections/0/revision").asText(),"GET",tenantHeaders,null),200);
                    assertEquals(1,history.required("entries").size());
                }
                var slow = statement.deepCopy().put("executionId","ct_cancel_818").put("sql","SELECT pg_sleep(8)");
                tenantHeaders.put("X-Request-ID","start_slow_ct07");
                String sqlPath = root+"v1/connections/owned/sql";
                var running = client.sendAsync(request(right+sqlPath,"POST",tenantHeaders,slow),HttpResponse.BodyHandlers.ofString());
                try (var db = java.sql.DriverManager.getConnection("jdbc:postgresql://127.0.0.1:"+port+"/reporting",
                        "writer",System.getenv("RIVOMESH_MT27_TEST_PASSWORD")); var check = db.createStatement()) {
                    PlatformTest.await(() -> {
                        try (var rows = check.executeQuery("SELECT 1 FROM pg_stat_activity WHERE state='active' AND query LIKE 'SELECT pg_sleep(8)%'")) {
                            return rows.next();
                        }
                    });
                }
                tenantHeaders.put("X-Request-ID","cancel_slow_ct07");
                var cancel = Model.JSON.createObjectNode().put("executionId","ct_cancel_818");
                assertTrue(json(send(client,left+sqlPath+"/cancel","POST",tenantHeaders,cancel),200).path("requested").asBoolean());
                assertCode(running.get(),422,"SQL_WORKSPACE_CANCELLED");
                tenantHeaders.put("X-Request-ID","reuse_ct07_id");
                json(send(client,middle+sqlPath,"POST",tenantHeaders,statement.deepCopy().put("executionId","ct_cancel_818")),200);
            }
            tenantHeaders.put("X-Request-ID","create_file_ct06");
            var file = Model.JSON.createObjectNode().put("kind","CSV").put("name","test.csv").put("base64","YQo=");
            var created = json(send(client,middle+root+"managed-files","POST",tenantHeaders,file),201);
            assertEquals(created,json(send(client,left+root+"managed-files","POST",tenantHeaders,file),201));
            var files = json(send(client,right+root+"managed-files","GET",tenantHeaders,null),200);
            assertEquals(created.get("id"),files.at("/files/0/id"));
            var before = json(send(client,left+path,"GET",scoped,null),200);
            var update = Model.JSON.createObjectNode().put("expectedRevision",before.path("revision").asText())
                    .put("name","Development").put("status","ACTIVE");
            update.set("members",before.at("/tenant/members"));
            update.set("loginMethods",before.at("/tenant/loginMethods"));
            var changed = json(send(client,middle+path,"PUT",Map.of("Cookie",initialCookie,"Origin",ORIGIN,
                    "X-Rivomesh-Tenant","default","X-Request-ID","rename_default_test",
                    "X-CSRF-Token",json(initial,200).path("csrfToken").asText()),update),200);
            var after = json(send(client,right+path,"GET",scoped,null),200);
            assertEquals("Development",after.at("/tenant/name").asText());
            assertEquals(changed.path("revision"),after.path("revision"));
            json(send(client,right+root+"connections","GET",tenantHeaders,null),409);
            json(send(client,left+root+"managed-files","GET",tenantHeaders,null),409);
            var other = update.deepCopy().put("expectedRevision",after.path("revision").asText())
                    .put("name","Other").put("confirmed",true);
            json(send(client,right+"/api/platform/tenants/other","PUT",Map.of("Origin",ORIGIN,"Cookie",initialCookie,
                    "X-Request-ID","create_other_test","X-CSRF-Token",tenantHeaders.get("X-CSRF-Token")),other),200);
            var otherContext = json(send(client,left+"/api/session/tenants/other","GET",headers,null),200);
            var otherHeaders = Map.of("Cookie",initialCookie,"X-Rivomesh-Tenant","other",
                    "X-Authorization-Revision",otherContext.required("revision").asText());
            var otherRoot = middle+"/api/tenants/other/";
            assertTrue(json(send(client,otherRoot+"v1/connections","GET",otherHeaders,null),200)
                    .required("connections").isEmpty());
            assertTrue(json(send(client,otherRoot+"managed-files","GET",otherHeaders,null),200)
                    .required("files").isEmpty());
            if (detailSequence > 0)
                json(send(client,otherRoot+"audit/sql-details/shared-"+detailSequence,"GET",otherHeaders,null),404);
            var adminHeaders = new java.util.HashMap<>(tenantHeaders);
            adminHeaders.remove("X-Rivomesh-Tenant");
            adminHeaders.remove("X-Authorization-Revision");
            adminHeaders.put("X-Request-ID","add_review_user");
            var directory = json(send(client,left+"/api/accounts","GET",headers,null),200);
            var reviewer = Model.JSON.createObjectNode().put("id","reviewer").put("role","MEMBER").put("enabled",true)
                    .put("token",VIEWER_TOKEN).put("expectedRevision",directory.required("revision").asText());
            json(send(client,left+"/api/accounts","POST",adminHeaders,reviewer),201);
            directory = json(send(client,middle+"/api/accounts","GET",headers,null),200);
            var grant = update.deepCopy().put("expectedRevision",directory.required("revision").asText()).put("confirmed",true);
            ((com.fasterxml.jackson.databind.node.ObjectNode)grant.required("members")).putArray("reviewer").add("TENANT_ADMIN");
            grant.putObject("quotas").put("FILES",1).put("FILE_BYTES",4).put("CONNECTIONS",2).put("TASKS",1);
            adminHeaders.put("X-Request-ID","grant_review_user");
            json(send(client,middle+"/api/platform/tenants/default","PUT",adminHeaders,grant),200);
            var ctx = json(send(client,left+"/api/session/tenants/default","GET",headers,null),200);
            tenantHeaders.put("X-Authorization-Revision",ctx.required("revision").asText());
            String versions = root+"managed-files/"+created.required("id").asText()+"/versions";
            tenantHeaders.put("X-Request-ID","upload_version_ct06");
            json(send(client,middle+versions,"POST",tenantHeaders,file.deepCopy().put("expectedVersion",1)),201);
            assertEquals(2,json(send(client,right+versions,"GET",tenantHeaders,null),200).size());
            tenantHeaders.put("X-Request-ID","overflow_version_ct06");
            assertCode(send(client,left+versions,"POST",tenantHeaders,file.deepCopy().put("expectedVersion",2)),409,
                    "TENANT_QUOTA_FILE_BYTES");
            json(send(client,otherRoot+versions.substring(root.length()),"GET",otherHeaders,null),403);
            tenantHeaders.put("X-Request-ID","submit_review_sql");
            String intents = root+"v1/connections/owned/write-intents";
            var submit = Model.JSON.createObjectNode().put("expectedRevision",nativePage.at("/connections/0/revision").asText())
                    .put("sql","UPDATE public.reports SET id=818 WHERE id=818");
            var proposal = json(send(client,left+intents,"POST",tenantHeaders,submit),201);
            String id = proposal.required("id").asText();
            String decision = intents+"/"+id;
            var reviewContext = json(send(client,right+"/api/session/tenants/default","GET",
                    Map.of("Authorization","Bearer "+VIEWER_TOKEN),null),200);
            var approval = Model.JSON.createObjectNode().put("action","APPROVE").put("expectedVersion",1);
            var reviewHeaders = Map.of("Authorization","Bearer "+VIEWER_TOKEN,"X-Request-ID","approve_review_sql",
                    "X-Authorization-Revision",reviewContext.required("revision").asText());
            assertCode(send(client,right+decision,"POST",tenantHeaders,approval),409,"WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED");
            assertEquals("APPROVED",json(send(client,middle+decision,"POST",reviewHeaders,approval),200).required("state").asText());
            assertEquals("APPROVED",json(send(client,right+decision,"GET",tenantHeaders,null),200).required("state").asText());
            var read = Model.JSON.createObjectNode();
            read.putArray("keys").add(id+"@APPROVED");
            tenantHeaders.put("X-Request-ID","mark_review_read");
            assertEquals(id+"@APPROVED",json(send(client,right+root+"notifications/read","POST",tenantHeaders,read),200)
                    .at("/seen/0").asText());
            var inbox = client.send(request(middle+root+"realtime?revision="+tenantHeaders.get("X-Authorization-Revision"),
                    "GET",tenantHeaders,null),HttpResponse.BodyHandlers.ofLines());
            try (var lines = inbox.body()) {
                assertEquals(200,inbox.statusCode());
                var event = Model.JSON.readTree(lines.findFirst().orElseThrow().substring(6));
                assertTrue(event.path("seen").toString().contains(id+"@APPROVED"));
            }
            if (port != null) {
                tenantHeaders.put("X-Request-ID","execute_review_sql");
                var execute = Model.JSON.createObjectNode().put("action","EXECUTE").put("expectedVersion",2);
                assertEquals("COMMITTED",json(send(client,right+decision,"POST",tenantHeaders,execute),200).required("state").asText());
            }
            var source = Model.JSON.valueToTree(Map.of("id","orders","name","Orders","product","MYSQL",
                    "endpoint","jdbc:mysql://example.test:3306/orders","username","reader","credential","test-only",
                    "roles",Map.of("SOURCE",Map.of("database","orders"))));
            tenantHeaders.put("X-Request-ID","create_source_ct05");
            json(send(client,left+root+"connections","POST",tenantHeaders,source),201);
            tenantHeaders.put("X-Request-ID","overflow_connections_ct04");
            var extra = ((com.fasterxml.jackson.databind.node.ObjectNode)source.deepCopy()).put("id","extra");
            assertCode(send(client,right+root+"connections","POST",tenantHeaders,extra),409,"TENANT_QUOTA_CONNECTIONS");
            var all = json(send(client,middle+root+"connections","GET",tenantHeaders,null),200);
            assertEquals(2,all.required("connections").size());
            var createdSource = java.util.stream.StreamSupport.stream(all.required("connections").spliterator(),false)
                    .filter(row -> "orders".equals(row.path("id").asText())).findFirst().orElseThrow();
            var draft = Model.JSON.valueToTree(Map.of("id","orders_sync","sourceScope","orders","table","invoice",
                    "targetScope","public","source",Map.of("id","orders","revision",createdSource.required("revision")),
                    "target",Map.of("id","owned","revision",listed.at("/connections/0/revision"))));
            tenantHeaders.put("X-Request-ID","create_task_ct05");
            json(send(client,left+root+"tasks","POST",tenantHeaders,draft),201);
            String detail = root+"tasks/orders_sync";
            var task = json(send(client,middle+detail,"GET",tenantHeaders,null),200).at("/tasks/0");
            assertEquals("orders_sync",task.required("id").asText());
            assertTrue(task.required("canDiagnose").asBoolean());
            assertTrue(task.path("actions").toString().contains("START"));
            var history = json(send(client,right+detail+"/configuration","GET",tenantHeaders,null),200);
            assertEquals(task.required("revision"),history.required("revision"));
            assertEquals("orders",history.at("/config/connectionBindings/source/id").asText());
            var start = Model.JSON.createObjectNode().put("action","START").put("expectedRevision",task.required("revision").asText());
            tenantHeaders.put("X-Request-ID","start_task_ct05");
            json(send(client,right+detail+"/actions","POST",tenantHeaders,start),202);
            PlatformTest.await(() -> "RUNNING".equals(json(send(client,middle+detail,"GET",tenantHeaders,null),200)
                    .at("/tasks/0/desired").asText()));
            json(send(client,otherRoot+"tasks/orders_sync","GET",otherHeaders,null),403);
            json(send(client,right+detail+"/diagnostics","GET",tenantHeaders,null),200);
            json(send(client,otherRoot+"tasks/orders_sync/capture-recovery","GET",otherHeaders,null),403);
            PlatformTest.await(() -> workers.active.get()==1 && first.workspaceMetricsSubject("orders_sync",null)!=null);
            var metrics = json(send(client,middle+detail+"/metrics?metric=pending_transactions&days=1","GET",tenantHeaders,null),200);
            assertEquals("a",metrics.path("nodeId").asText());
            var runningTask = json(send(client,right+detail,"GET",tenantHeaders,null),200).at("/tasks/0");
            var stop = start.deepCopy().put("action","STOP").put("expectedRevision",runningTask.required("revision").asText());
            tenantHeaders.put("X-Request-ID","stop_task_ct05");
            json(send(client,middle+detail+"/actions","POST",tenantHeaders,stop),202);
            PlatformTest.await(() -> "STOPPED".equals(json(send(client,right+detail,"GET",tenantHeaders,null),200)
                    .at("/tasks/0/desired").asText()));
            PlatformTest.await(() -> workers.active.get()==0);
            assertEquals(1,workers.starts.get());
            PlatformTest.await(() -> json(send(client,middle+detail,"GET",tenantHeaders,null),200)
                    .at("/tasks/0/canTune").asBoolean());
            var stopped = json(send(client,middle+detail,"GET",tenantHeaders,null),200).at("/tasks/0");
            var patch = Model.JSON.valueToTree(Map.of("expectedRevision",stopped.required("revision").asText(),
                    "tuning",Map.of("chunkSize",999)));
            tenantHeaders.put("X-Request-ID","tune_task_ct05");
            json(send(client,right+detail+"/tuning","PUT",tenantHeaders,patch),202);
            PlatformTest.await(() -> json(send(client,middle+detail,"GET",tenantHeaders,null),200)
                    .at("/tasks/0/tuning/chunkSize").asInt()==999);
            json(send(client,right+detail+"/tuning","PUT",tenantHeaders,patch),202);
            assertEquals(1,workers.starts.get());
            String receipt = "/control-commands/tune_task_ct05";
            PlatformTest.await(() -> "SUCCEEDED".equals(json(send(client,middle+detail+receipt,"GET",
                    tenantHeaders,null),200).path("phase").asText()));
            json(send(client,otherRoot+"tasks/orders_sync"+receipt,"GET",otherHeaders,null),403);
            var saved=json(send(client,middle+detail+"/configuration","GET",tenantHeaders,null),200);
            var config=(ObjectNode)saved.required("config");
            config.put("chunkSize",998);
            var edit=Model.JSON.valueToTree(Map.of("expectedRevision",saved.required("revision"),"config",config));
            tenantHeaders.put("X-Request-ID","preview_edit_ct05");
            var preview=json(send(client,right+detail+"/configuration/validate","POST",tenantHeaders,edit),200);
            assertTrue(preview.path("changedPaths").toString().contains("chunkSize"));
            tenantHeaders.put("X-Request-ID","edit_config_ct05");
            json(send(client,right+detail+"/configuration","PUT",tenantHeaders,edit),202);
            PlatformTest.await(() -> "SUCCEEDED".equals(json(send(client,middle+detail+"/control-commands/edit_config_ct05",
                    "GET",tenantHeaders,null),200).path("phase").asText()));
            json(send(client,right+detail+"/configuration","PUT",tenantHeaders,edit),202);
            json(send(client,otherRoot+"tasks/orders_sync/configuration/validate","POST",otherHeaders,edit),403);
            serverA.close();
            first.close();
            PlatformTest.await(() -> send(client,middle+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,right+"/readyz","GET",Map.of(),null).statusCode()==200);
            awaitSharedSession(client,middle,headers);
            awaitSharedSession(client,right,headers);
            try (var restarted = new TaskService(a,backend,workers);
                 var entry = new ConsoleServer(a,restarted,null,provider.client)) {
                entry.start();
                String recovered = "http://127.0.0.1:"+entry.port();
                PlatformTest.await(() -> send(client,recovered+"/readyz","GET",Map.of(),null).statusCode()==200);
                awaitSharedSession(client,recovered,headers);
                PlatformTest.await(() -> {
                    var response = send(client,middle+detail,"GET",tenantHeaders,null);
                    return response.statusCode()==200 && json(response,200).at("/tasks/0/tuning/chunkSize").asInt()==998;
                });
                assertEquals(1,workers.starts.get());
                json(send(client,right+"/api/session/logout","POST",Map.of("Origin",ORIGIN,"Cookie",initialCookie,
                        "X-CSRF-Token",json(initial,200).path("csrfToken").asText()),null),200);
                json(send(client,recovered+"/api/session","GET",headers,null),401);
            }
        }
    }

    private static void awaitSharedSession(HttpClient client,String entry,Map<String,String> headers) throws Exception {
        PlatformTest.await(() -> {
            var response = send(client,entry+"/api/session","GET",headers,null);
            if (response.statusCode()==503) {
                assertEquals("CONTROL_STORE_UNAVAILABLE",json(response,503).path("code").asText());
                return false;
            }
            assertTrue(json(response,200).path("platformOnly").asBoolean());
            return true;
        });
    }

    @Test void concurrentOrganizationCallbacksCreateOneMemberAcrossThreeRatisNodes() throws Exception {
        Map<String,Integer> peers;
        try (var a = new java.net.ServerSocket(0); var b = new java.net.ServerSocket(0); var c = new java.net.ServerSocket(0)) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var a = ratis("a",peers);
        var b = ratis("b",peers);
        var c = ratis("c",peers);
        try (var provider = new Provider(directory);
             var first = new TaskService(a,new PlatformTest.Backend(),new PlatformTest.Workers());
             var second = new TaskService(b,new PlatformTest.Backend(),new PlatformTest.Workers());
             var third = new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());
             var serverA = new ConsoleServer(a,first,null,provider.client);
             var serverB = new ConsoleServer(b,second,null,provider.client);
             var serverC = new ConsoleServer(c,third,null,provider.client)) {
            serverA.start();
            serverB.start();
            serverC.start();
            String left = "http://127.0.0.1:"+serverA.port();
            String middle = "http://127.0.0.1:"+serverB.port();
            String right = "http://127.0.0.1:"+serverC.port();
            var client = provider.client;
            PlatformTest.await(() -> send(client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,middle+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(client,right+"/readyz","GET",Map.of(),null).statusCode()==200);
            var password = "enrollment-fixture-admin-password";
            var claim = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password).put("code","S".repeat(43));
            json(send(client,left+"/api/setup","POST",Map.of("Origin",ORIGIN),claim),201);
            var credentials = Model.JSON.createObjectNode().put("id","initial-admin").put("password",password);
            var initial = send(client,middle+"/api/session/password","POST",Map.of("Origin",ORIGIN),credentials);
            String initialCookie = cookie(initial,"__Host-rivomesh-session");
            var initialDirectory = json(send(client,left+"/api/accounts","GET",Map.of("Cookie",initialCookie),null),200);
            var adminAccount = Model.JSON.createObjectNode().put("id","automation").put("role","ADMIN").put("enabled",true)
                    .put("token",PlatformTest.TOKEN).put("expectedRevision",initialDirectory.path("revision").asText());
            json(send(client,left+"/api/accounts","POST",Map.of("Origin",ORIGIN,"Cookie",initialCookie,
                    "X-CSRF-Token",json(initial,200).path("csrfToken").asText(),"X-Request-ID","cluster_enroll_admin"),adminAccount),201);
            json(send(client,left+"/api/oidc/settings","PUT",admin("cluster_enroll_profile"),enrollmentProfile(provider)),200);
            var before = json(send(client,right+"/api/accounts","GET",admin(null),null),200);
            var signedAdmin = send(client,right+"/api/session","POST",admin(null),null);
            var operator = Map.of("Cookie",cookie(signedAdmin,"__Host-rivomesh-session"));
            var loginA = provider.begin(left,Claim.VALID,Map.of());
            var loginB = provider.begin(middle,Claim.VALID,Map.of());
            var resultA = client.sendAsync(request(middle+OidcBrowserLogin.CALLBACK+"?"+loginA.query(),"GET",
                    Map.of("Cookie",loginA.cookie()),null),HttpResponse.BodyHandlers.ofString());
            var resultB = client.sendAsync(request(left+OidcBrowserLogin.CALLBACK+"?"+loginB.query(),"GET",
                    Map.of("Cookie",loginB.cookie()),null),HttpResponse.BodyHandlers.ofString());
            var replyA = resultA.get(20,TimeUnit.SECONDS);
            var replyB = resultB.get(20,TimeUnit.SECONDS);
            assertEquals(303,replyA.statusCode(),replyA.body());
            assertEquals(303,replyB.statusCode(),replyB.body());
            var memberA = Map.of("Cookie",cookie(replyA,"__Host-rivomesh-session"));
            var memberB = Map.of("Cookie",cookie(replyB,"__Host-rivomesh-session"));
            var principal = json(send(client,right+"/api/session","GET",memberA,null),200);
            assertTrue(principal.path("permissions").isEmpty());
            assertEquals(principal.path("id"),json(send(client,right+"/api/session","GET",memberB,null),200).path("id"));
            var after = json(send(client,right+"/api/accounts","GET",operator,null),200);
            assertEquals(before.path("revision"),after.path("revision"));
            assertEquals(before.path("version").asLong()+1,after.path("version").asLong());
            assertEquals(before.path("users").size()+1,after.path("users").size());
            var log = json(send(client,right+"/api/cluster/audit","GET",admin(null),null),200);
            int registrations = 0;
            for (var event : log.path("events"))
                if ("ACCOUNT_EXTERNAL_ENROLL".equals(event.path("action").asText())) registrations++;
            assertEquals(1,registrations,log.toString());
            assertFalse(log.toString().contains(SUBJECT));
            var revoke = Model.JSON.createObjectNode().put("expectedRevision",after.path("revision").asText());
            json(send(client,right+"/api/accounts/"+principal.path("id").asText()+"/external-identity","DELETE",
                    admin("cluster_enroll_unbind"),revoke),200);
            assertCode(send(client,left+"/api/session","GET",memberA,null),401,"UNAUTHORIZED");
            assertCode(provider.finish(provider.begin(right,Claim.VALID,Map.of()),middle),401,"OIDC_LOGIN_DENIED");
        }
    }

    PlatformConfig ratis(String member, Map<String,Integer> peers) {
        var config = new PlatformConfig();
        config.port = 0;
        config.tasksDirectory = directory.resolve(member).resolve("tasks").toString();
        config.dataDirectory = directory.resolve(member).resolve("control").toString();
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.publicOrigin = ORIGIN;
        config.sessions.rememberBrowser = true;
        config.cluster = new ClusterConfig();
        config.cluster.id = "oidc-ratis-fixture";
        config.cluster.nodeId = member;
        config.cluster.heartbeatMillis = 250;
        config.cluster.leaseMillis = 3500;
        config.cluster.ratis = new ClusterConfig.Ratis();
        config.cluster.ratis.peers = peers;
        config.cluster.ratis.commandKey = Base64.getEncoder().encodeToString(new byte[32]);
        config.cluster.ratis.managedAccess = true;
        config.cluster.ratis.bootstrapCodeSha256 = AccountDirectory.hash("S".repeat(43));
        return config;
    }

    private static PlatformConfig configure(PlatformConfig config,Provider provider){
        config.sessions.publicOrigin=ORIGIN;
        config.sessions.secureCookie=true;
        config.sessions.rememberBrowser=true;
        config.oidc=new PlatformConfig.Oidc();
        config.oidc.issuer=provider.issuer;
        config.oidc.authorizationEndpoint=provider.issuer+"/authorize";
        config.oidc.tokenEndpoint=provider.issuer+"/token";
        config.oidc.clientId=CLIENT;
        config.oidc.clientSecret=SECRET;
        config.oidc.keyId=SIGNING_KEY_ID;
        config.oidc.rsaPublicKey=provider.publicKey;
        return config;
    }
    private static String revision(HttpClient client,String base)throws Exception{
        return json(send(client,base+"/api/accounts","GET",admin(null),null),200).path("revision").textValue();
    }
    private static Map<String,String> admin(String request){
        return request==null?Map.of("Authorization","Bearer "+PlatformTest.TOKEN):
                Map.of("Authorization","Bearer "+PlatformTest.TOKEN,"X-Request-ID",request);
    }
    private static HttpRequest request(String address,String method,Map<String,String> headers,JsonNode data){
        HttpRequest.Builder builder=HttpRequest.newBuilder(URI.create(address)).timeout(Duration.ofSeconds(12));
        headers.forEach(builder::header);
        if(data!=null)builder.header("Content-Type","application/json");
        return builder.method(method,data==null?HttpRequest.BodyPublishers.noBody():HttpRequest.BodyPublishers.ofString(data.toString())).build();
    }
    static HttpResponse<String> send(HttpClient client,String address,String method,Map<String,String> headers,JsonNode data)throws Exception{
        return client.send(request(address,method,headers,data),HttpResponse.BodyHandlers.ofString());
    }
    static JsonNode json(HttpResponse<String> response,int status)throws Exception{
        assertEquals(status,response.statusCode(),response.body());
        return Model.JSON.readTree(response.body());
    }
    private static void assertCode(HttpResponse<String> response,int status,String code)throws Exception{
        assertEquals(code,json(response,status).path("code").textValue());
    }
    static String cookie(HttpResponse<String> response,String name){
        return response.headers().allValues("Set-Cookie").stream().filter(h->h.startsWith(name+"=")).findFirst().orElseThrow().split(";",2)[0];
    }
    private static String encoded(String value){return URLEncoder.encode(value,StandardCharsets.UTF_8);}
    private static Map<String,String> form(String encoded){
        return java.util.Arrays.stream(encoded.split("&"))
                .map(field->field.split("=",2))
                .collect(Collectors.toMap(pair->pair[0],pair->URLDecoder.decode(pair[1],StandardCharsets.UTF_8)));
    }

    private static final class Provider implements AutoCloseable {
        private final HttpServer server;
        private String redirectOrigin = ORIGIN;
        private final HttpClient client;
        private final String issuer,publicKey;
        private final PrivateKey signingKey;
        private final Map<String,Grant> grants=new ConcurrentHashMap<>();
        private final AtomicReference<Claim> next=new AtomicReference<>(Claim.VALID);
        private final AtomicReference<String> sid=new AtomicReference<>(FIRST_SID);
        private final AtomicReference<String> clientSecret=new AtomicReference<>(SECRET);
        private final AtomicInteger exchanges=new AtomicInteger();
        private volatile TokenGate tokenGate;
        private volatile TokenFormat tokenFormat=TokenFormat.STANDARD;
        private volatile String displayName;

        Provider(Path directory)throws Exception{
            this(directory, true);
        }

        Provider(Path directory, boolean tlsProvider)throws Exception{
            Path keyFile=directory.resolve("fixture.p12");
            String pass="fixture-passphrase";
            Process keytool=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","keytool").toString(),
                    "-genkeypair","-alias","mock-oidc","-keyalg","RSA","-keysize","2048","-validity","1",
                    "-dname","CN=localhost","-ext","SAN=dns:localhost,ip:127.0.0.1","-storetype","PKCS12",
                    "-keystore",keyFile.toString(),"-storepass",pass,"-keypass",pass,"-noprompt")
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
            assertTrue(keytool.waitFor(10,TimeUnit.SECONDS));
            assertEquals(0,keytool.exitValue(),"Create the ephemeral TLS fixture key");
            KeyStore keys=KeyStore.getInstance("PKCS12");
            try(InputStream input=Files.newInputStream(keyFile)){keys.load(input,pass.toCharArray());}
            signingKey=(PrivateKey)keys.getKey("mock-oidc",pass.toCharArray());
            publicKey=Base64.getEncoder().encodeToString(keys.getCertificate("mock-oidc").getPublicKey().getEncoded());
            KeyManagerFactory km=KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            km.init(keys,pass.toCharArray());
            SSLContext tls=SSLContext.getInstance("TLS");
            tls.init(km.getKeyManagers(),null,null);
            KeyStore trusted=KeyStore.getInstance("PKCS12");
            trusted.load(null,null);
            trusted.setCertificateEntry("mock-oidc",keys.getCertificate("mock-oidc"));
            TrustManagerFactory trust=TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(trusted);
            SSLContext clientTls=SSLContext.getInstance("TLS");
            clientTls.init(null,trust.getTrustManagers(),null);
            client=HttpClient.newBuilder().sslContext(clientTls).followRedirects(HttpClient.Redirect.NEVER).build();
            var bind = new InetSocketAddress(InetAddress.getByName("127.0.0.1"),0);
            if (tlsProvider) {
                var secure = HttpsServer.create(bind, 8);
                secure.setHttpsConfigurator(new HttpsConfigurator(tls));
                server = secure;
            } else {
                server = HttpServer.create(bind, 8);
            }
            issuer=(tlsProvider ? "https" : "http")+"://127.0.0.1:"+server.getAddress().getPort()+"/oidc";
            server.createContext("/oidc/authorize",this::authorize);
            server.createContext("/oidc/token",this::token);
            server.createContext("/oidc/authz/oauth/v20/authorize",this::authorize);
            server.createContext("/oidc/authz/oauth/v20/token",this::token);
            server.start();
        }

        BrowserAttempt begin(String entry,Claim claim,Map<String,String> headers)throws Exception{
            next.set(claim);
            HttpResponse<String> start=send(client,entry+OidcBrowserLogin.START,"GET",headers,null);
            assertEquals(302,start.statusCode(),start.body());
            String cookie=start.headers().firstValue("Set-Cookie").orElseThrow();
            assertTrue(cookie.contains("Path=" + URI.create(redirectOrigin).getRawPath() + "/; HttpOnly"));
            assertTrue(cookie.contains("SameSite=Lax; Max-Age=300"));
            assertEquals(redirectOrigin.startsWith("https:"), cookie.contains("; Secure"));
            String authorization=start.headers().firstValue("Location").orElseThrow();
            assertFalse(authorization.contains("code_verifier"));
            assertTrue(authorization.startsWith(issuer+"/authorize?")
                    || authorization.startsWith(issuer+"/authz/oauth/v20/authorize?"));
            HttpResponse<String> authorize=send(client,authorization,"GET",Map.of(),null);
            assertEquals(302,authorize.statusCode(),authorize.body());
            URI destination=URI.create(authorize.headers().firstValue("Location").orElseThrow());
            assertTrue(destination.toString().startsWith(redirectOrigin+OidcBrowserLogin.CALLBACK+"?"));
            String query=destination.getRawQuery(),code=form(query).get("code");
            return new BrowserAttempt(cookie.split(";",2)[0],query,grants.get(code).expiresAt,code);
        }
        HttpResponse<String> finish(BrowserAttempt attempt,String entry)throws Exception{
            return send(client,entry+OidcBrowserLogin.CALLBACK+"?"+attempt.query,"GET",Map.of("Cookie",attempt.cookie),null);
        }
        HttpResponse<String> finishTogether(BrowserAttempt attempt, String entry) throws Exception {
            int before = exchanges.get();
            var gate = new TokenGate(new CompletableFuture<>(), new CompletableFuture<>());
            tokenGate = gate;
            String address = entry + OidcBrowserLogin.CALLBACK + "?" + attempt.query;
            Map<String, String> cookies = Map.of("Cookie", attempt.cookie);
            var callback = request(address, "GET", cookies, null);
            var first = client.sendAsync(callback, HttpResponse.BodyHandlers.ofString());
            CompletableFuture<HttpResponse<String>> duplicate;
            try {
                gate.entered().get(5, TimeUnit.SECONDS);
                assertCode(send(client, address, "GET", Map.of(), null), 401, "OIDC_LOGIN_DENIED");
                var alternate = request(entry + OidcBrowserLogin.CALLBACK + "?"
                        + attempt.query.replace(attempt.code, UUID.randomUUID().toString()), "GET", cookies, null);
                duplicate = client.sendAsync(alternate, HttpResponse.BodyHandlers.ofString());
                assertThrows(TimeoutException.class, () -> duplicate.get(750, TimeUnit.MILLISECONDS));
            } finally {
                gate.release().complete(null);
                tokenGate = null;
            }
            var response = first.get(5, TimeUnit.SECONDS);
            var repeated = duplicate.get(5, TimeUnit.SECONDS);
            assertEquals(303, response.statusCode(), response.body());
            assertEquals(303, repeated.statusCode(), repeated.body());
            assertEquals(response.headers().allValues("Set-Cookie"), repeated.headers().allValues("Set-Cookie"));
            assertEquals(response.headers().firstValue("Location"), repeated.headers().firstValue("Location"));
            assertEquals(before + 1, exchanges.get());
            return response;
        }
        private void authorize(HttpExchange request){
            try(request){
                Map<String,String> query=form(request.getRequestURI().getRawQuery());
                if(!"GET".equals(request.getRequestMethod())||!CLIENT.equals(query.get("client_id"))
                        ||!"code".equals(query.get("response_type"))
                        ||!(tokenFormat==TokenFormat.OAUTH2?"read":"openid profile").equals(query.get("scope"))
                        ||!"S256".equals(query.get("code_challenge_method"))
                        ||!(redirectOrigin+OidcBrowserLogin.CALLBACK).equals(query.get("redirect_uri"))){
                    request.sendResponseHeaders(400,-1);return;
                }
                String code=UUID.randomUUID().toString();
                Claim claim=next.getAndSet(Claim.VALID);
                Instant expiry=Instant.ofEpochSecond(Instant.now().getEpochSecond()+(claim==Claim.EXPIRED?-5:120));
                grants.put(code,new Grant(query.get("nonce"),query.get("code_challenge"),claim,expiry,sid.get()));
                request.getResponseHeaders().set("Location",query.get("redirect_uri")+"?code="+code+"&state="+query.get("state")+"&iss="+encoded(issuer));
                request.sendResponseHeaders(302,-1);
            }catch(Exception unexpected){throw new IllegalStateException(unexpected);}
        }
        private void token(HttpExchange request){
            try(request){
                exchanges.incrementAndGet();
                var gate = tokenGate;
                if (gate != null) {
                    gate.entered().complete(null);
                    gate.release().get(6, TimeUnit.SECONDS);
                }
                Map<String,String> fields=form(new String(request.getRequestBody().readAllBytes(),StandardCharsets.UTF_8));
                Grant grant=grants.remove(fields.get("code"));
                String authorization="Basic "+Base64.getEncoder().encodeToString((encoded(CLIENT)+":"+encoded(clientSecret.get())).getBytes(StandardCharsets.US_ASCII));
                String verifier=fields.get("code_verifier");
                if(!"POST".equals(request.getRequestMethod())||grant==null||!authorization.equals(request.getRequestHeaders().getFirst("Authorization"))
                        ||!"authorization_code".equals(fields.get("grant_type"))||!(redirectOrigin+OidcBrowserLogin.CALLBACK).equals(fields.get("redirect_uri"))
                        ||verifier==null||!grant.challenge.equals(URL64.encodeToString(MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII))))){
                    request.sendResponseHeaders(400,-1);return;
                }
                String idToken=signedToken(grant);
                ObjectNode reply=Model.JSON.createObjectNode();
                switch(tokenFormat){
                    case OAUTH2 -> reply.put("value", "fixture-access").put("expiresIn", 300);
                    case STANDARD -> reply.put("id_token",idToken).put("access_token","unused");
                    case MAXKEY -> reply.putNull("OAuth2Exception").put("value","unused")
                            .putObject("additionalInformation").put("id_token",idToken);
                    case AMBIGUOUS -> reply.put("id_token",idToken).putObject("additionalInformation").put("id_token",idToken);
                    case MAXKEY_ERROR -> {
                        reply.putObject("OAuth2Exception").put("error","invalid_grant");
                        reply.putObject("additionalInformation").put("id_token",idToken);
                    }
                }
                byte[] token=Model.JSON.writeValueAsBytes(reply);
                request.getResponseHeaders().set("Content-Type","application/json;charset=utf-8");
                request.sendResponseHeaders(200,token.length);
                request.getResponseBody().write(token);
            }catch(Exception unexpected){throw new IllegalStateException(unexpected);}
        }
        private String signedToken(Grant grant)throws Exception{
            ObjectNode claims=Model.JSON.createObjectNode().put("iss",grant.claim==Claim.BAD_ISSUER?"https://foreign.example":issuer)
                    .put("sub",grant.claim==Claim.WRONG_SUBJECT?"another-user":SUBJECT)
                    .put("aud",grant.claim==Claim.WRONG_AUDIENCE?"another-client":CLIENT)
                    .put("nonce",grant.claim==Claim.BAD_NONCE?"incorrect":grant.nonce)
                    .put("iat",Instant.now().getEpochSecond()-10).put("exp",grant.expiresAt.getEpochSecond())
                    .put("role","ADMIN").put("email","legacy-admin@example.test");
            if (grant.sid() != null) claims.put("sid", grant.sid());
            if (displayName != null) claims.put("name", displayName);
            claims.putArray("groups").add("ADMIN");
            return sign(claims,grant.claim==Claim.BAD_SIGNATURE);
        }
        ObjectNode logoutClaims(String sid){
            long now=Instant.now().getEpochSecond();
            ObjectNode claims=Model.JSON.createObjectNode().put("iss",issuer).put("aud",CLIENT).put("sid",sid)
                    .put("iat",now).put("exp",now+120).put("jti",UUID.randomUUID().toString());
            claims.putObject("events").putObject("http://schemas.openid.net/event/backchannel-logout");
            return claims;
        }
        HttpResponse<String> sendLogout(String entry,String token)throws Exception{
            HttpRequest request=HttpRequest.newBuilder(URI.create(entry+OidcBrowserLogin.BACK_CHANNEL_LOGOUT))
                    .header("Content-Type","application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("logout_token="+encoded(token))).build();
            return client.send(request,HttpResponse.BodyHandlers.ofString());
        }
        String sign(ObjectNode claims,boolean badSignature)throws Exception{
            return sign(claims,badSignature,Map.of("alg","RS256","kid",SIGNING_KEY_ID));
        }
        String sign(ObjectNode claims,boolean badSignature,Map<String,String> fields)throws Exception{
            String header=URL64.encodeToString(Model.JSON.writeValueAsBytes(fields));
            String content=header+"."+URL64.encodeToString(Model.JSON.writeValueAsBytes(claims));
            Signature signer=Signature.getInstance("SHA256withRSA");
            signer.initSign(signingKey);
            signer.update(content.getBytes(StandardCharsets.US_ASCII));
            byte[] signature=signer.sign();
            if(badSignature)signature[0]^=1;
            return content+"."+URL64.encodeToString(signature);
        }
        @Override public void close(){server.stop(0);}
    }
}
