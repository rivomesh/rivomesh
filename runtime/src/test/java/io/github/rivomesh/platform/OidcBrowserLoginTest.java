package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
    private record BrowserAttempt(String cookie,String query,Instant expiresAt,String code){}
    private record Grant(String nonce,String challenge,Claim claim,Instant expiresAt,String sid){}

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
                assertCode(send(provider.client,left+"/api/session","GET",Map.of("Cookie",adminCookie),null),401,"UNAUTHORIZED");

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

    @Test void ratisPublishesOidcSettingsRotatesTheSecretAndRevokesProviderSessions() throws Exception {
        Map<String,Integer> peers;
        try (var first = new java.net.ServerSocket(0); var second = new java.net.ServerSocket(0)) {
            peers = Map.of("a",first.getLocalPort(),"b",second.getLocalPort());
        }
        var first = ratis("a",peers);
        var second = ratis("b",peers);
        try (var provider = new Provider(directory);
             var firstTasks = new TaskService(first,new PlatformTest.Backend(),new PlatformTest.Workers());
             var secondTasks = new TaskService(second,new PlatformTest.Backend(),new PlatformTest.Workers());
             var one = new ConsoleServer(first,firstTasks,null,provider.client);
             var two = new ConsoleServer(second,secondTasks,null,provider.client)) {
            one.start(); two.start();
            String left = "http://127.0.0.1:" + one.port();
            String right = "http://127.0.0.1:" + two.port();
            PlatformTest.await(() -> send(provider.client,left+"/readyz","GET",Map.of(),null).statusCode()==200
                    && send(provider.client,right+"/readyz","GET",Map.of(),null).statusCode()==200);

            String adminPassword = "claim-oidc-admin-password";
            var claim = Model.JSON.createObjectNode().put("code","S".repeat(43)).put("id","initial-admin").put("password",adminPassword);
            json(send(provider.client,left+"/api/setup","POST",Map.of("Origin",ORIGIN),claim),201);
            var loggedIn = send(provider.client,right+"/api/session/password","POST",Map.of("Origin",ORIGIN),
                    Model.JSON.createObjectNode().put("id","initial-admin").put("password",adminPassword));
            String initialCookie = cookie(loggedIn,"__Host-rivomesh-session");
            String csrf = json(loggedIn,200).path("csrfToken").textValue();
            var account = json(send(provider.client,left+"/api/accounts","GET",Map.of("Cookie",initialCookie),null),200);
            assertTrue(account.path("oidcConfiguration").asBoolean());
            assertTrue(account.path("oidcConfigurationBlockers").isArray());
            assertTrue(account.path("oidcConfigurationBlockers").isEmpty());
            var delegate = Model.JSON.createObjectNode().put("id","automation").put("role","ADMIN").put("enabled",true)
                    .put("token",PlatformTest.TOKEN).put("expectedRevision",account.path("revision").textValue());
            json(send(provider.client,right+"/api/accounts","POST",Map.of("Origin",ORIGIN,"Cookie",initialCookie,
                    "X-CSRF-Token",csrf,"X-Request-ID","ratis_oidc_delegate"),delegate),201);

            var proposed = Model.JSON.createObjectNode().putNull("expectedRevision").put("enabled",true)
                    .put("issuer",provider.issuer).put("authorizationEndpoint",provider.issuer+"/authorize")
                    .put("tokenEndpoint",provider.issuer+"/token").put("clientId",CLIENT).put("clientSecret",SECRET)
                    .put("rsaPublicKey",provider.publicKey).put("keyId",SIGNING_KEY_ID).put("backChannelLogout",true);
            JsonNode configured = json(send(provider.client,left+"/api/oidc/settings","PUT",admin("ratis_oidc_configure"),proposed),200);
            assertFalse(configured.toString().contains(SECRET));
            assertEquals("APPLIED",configured.path("status").asText());
            assertEquals(ORIGIN+OidcBrowserLogin.CALLBACK,configured.path("callbackUrl").asText());
            assertEquals(configured,json(send(provider.client,right+"/api/oidc/settings","GET",admin(null),null),200));

            var viewer = Model.JSON.createObjectNode().put("id","local-viewer").put("role","VIEWER").put("enabled",true)
                    .put("token",VIEWER_TOKEN).put("expectedRevision",revision(provider.client,right));
            json(send(provider.client,right+"/api/accounts","POST",admin("ratis_oidc_viewer"),viewer),201);
            var bind = Model.JSON.createObjectNode().put("expectedRevision",revision(provider.client,left))
                    .put("issuer",provider.issuer).put("subject",SUBJECT);
            json(send(provider.client,left+ACCOUNT,"PUT",admin("ratis_oidc_bind"),bind),200);

            var originalAttempt = provider.begin(left,Claim.VALID,Map.of());
            String originalCookie = cookie(provider.finish(originalAttempt,right),"__Host-rivomesh-session");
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
            String linked = cookie(provider.finish(firstSid,right),"__Host-rivomesh-session");
            var delayed = provider.begin(left,Claim.VALID,Map.of());
            provider.sid.set(SECOND_SID);
            String independent = cookie(provider.finish(provider.begin(right,Claim.VALID,Map.of()),left),
                    "__Host-rivomesh-session");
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
            assertTrue(audit.contains("ACCOUNT_OIDC_PROFILE"));
            assertFalse(audit.contains(SECRET));
            assertFalse(audit.contains(newSecret));
        }
    }

    private PlatformConfig ratis(String member, Map<String,Integer> peers) {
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
    private static HttpResponse<String> send(HttpClient client,String address,String method,Map<String,String> headers,JsonNode data)throws Exception{
        return client.send(request(address,method,headers,data),HttpResponse.BodyHandlers.ofString());
    }
    private static JsonNode json(HttpResponse<String> response,int status)throws Exception{
        assertEquals(status,response.statusCode(),response.body());
        return Model.JSON.readTree(response.body());
    }
    private static void assertCode(HttpResponse<String> response,int status,String code)throws Exception{
        assertEquals(code,json(response,status).path("code").textValue());
    }
    private static String cookie(HttpResponse<String> response,String name){
        return response.headers().allValues("Set-Cookie").stream().filter(h->h.startsWith(name+"=")).findFirst().orElseThrow().split(";",2)[0];
    }
    private static String encoded(String value){return URLEncoder.encode(value,StandardCharsets.UTF_8);}
    private static Map<String,String> form(String encoded){
        return java.util.Arrays.stream(encoded.split("&"))
                .map(field->field.split("=",2))
                .collect(Collectors.toMap(pair->pair[0],pair->URLDecoder.decode(pair[1],StandardCharsets.UTF_8)));
    }

    private static final class Provider implements AutoCloseable {
        private final HttpsServer server;
        private final HttpClient client;
        private final String issuer,publicKey;
        private final PrivateKey signingKey;
        private final Map<String,Grant> grants=new ConcurrentHashMap<>();
        private final AtomicReference<Claim> next=new AtomicReference<>(Claim.VALID);
        private final AtomicReference<String> sid=new AtomicReference<>(FIRST_SID);
        private final AtomicReference<String> clientSecret=new AtomicReference<>(SECRET);
        private final AtomicInteger exchanges=new AtomicInteger();

        Provider(Path directory)throws Exception{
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
            server=HttpsServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"),0),8);
            server.setHttpsConfigurator(new HttpsConfigurator(tls));
            issuer="https://127.0.0.1:"+server.getAddress().getPort()+"/oidc";
            server.createContext("/oidc/authorize",this::authorize);
            server.createContext("/oidc/token",this::token);
            server.start();
        }

        BrowserAttempt begin(String entry,Claim claim,Map<String,String> headers)throws Exception{
            next.set(claim);
            HttpResponse<String> start=send(client,entry+OidcBrowserLogin.START,"GET",headers,null);
            assertEquals(302,start.statusCode(),start.body());
            String cookie=start.headers().firstValue("Set-Cookie").orElseThrow();
            assertTrue(cookie.contains("Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=300"));
            String authorization=start.headers().firstValue("Location").orElseThrow();
            assertFalse(authorization.contains("code_verifier"));
            assertTrue(authorization.startsWith(issuer+"/authorize?"));
            HttpResponse<String> authorize=send(client,authorization,"GET",Map.of(),null);
            assertEquals(302,authorize.statusCode(),authorize.body());
            URI destination=URI.create(authorize.headers().firstValue("Location").orElseThrow());
            assertTrue(destination.toString().startsWith(ORIGIN+OidcBrowserLogin.CALLBACK+"?"));
            String query=destination.getRawQuery(),code=form(query).get("code");
            return new BrowserAttempt(cookie.split(";",2)[0],query,grants.get(code).expiresAt,code);
        }
        HttpResponse<String> finish(BrowserAttempt attempt,String entry)throws Exception{
            return send(client,entry+OidcBrowserLogin.CALLBACK+"?"+attempt.query,"GET",Map.of("Cookie",attempt.cookie),null);
        }
        private void authorize(HttpExchange request){
            try(request){
                Map<String,String> query=form(request.getRequestURI().getRawQuery());
                if(!"GET".equals(request.getRequestMethod())||!CLIENT.equals(query.get("client_id"))
                        ||!"code".equals(query.get("response_type"))||!"openid".equals(query.get("scope"))
                        ||!"S256".equals(query.get("code_challenge_method"))
                        ||!(ORIGIN+OidcBrowserLogin.CALLBACK).equals(query.get("redirect_uri"))){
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
                Map<String,String> fields=form(new String(request.getRequestBody().readAllBytes(),StandardCharsets.UTF_8));
                Grant grant=grants.remove(fields.get("code"));
                String authorization="Basic "+Base64.getEncoder().encodeToString((encoded(CLIENT)+":"+encoded(clientSecret.get())).getBytes(StandardCharsets.US_ASCII));
                String verifier=fields.get("code_verifier");
                if(!"POST".equals(request.getRequestMethod())||grant==null||!authorization.equals(request.getRequestHeaders().getFirst("Authorization"))
                        ||!"authorization_code".equals(fields.get("grant_type"))||!(ORIGIN+OidcBrowserLogin.CALLBACK).equals(fields.get("redirect_uri"))
                        ||verifier==null||!grant.challenge.equals(URL64.encodeToString(MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII))))){
                    request.sendResponseHeaders(400,-1);return;
                }
                byte[] token=Model.JSON.writeValueAsBytes(Map.of("id_token",signedToken(grant),"access_token","unused"));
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
                    .put("role","ADMIN").put("email","legacy-admin@example.test").put("sid",grant.sid());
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
            String header=URL64.encodeToString(Model.JSON.writeValueAsBytes(Map.of("alg","RS256","kid",SIGNING_KEY_ID)));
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
