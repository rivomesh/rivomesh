package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantAlertsTest {
    @Test void platformSeesAuthorizedNodeHealthWithoutRemoteTasks() {
        var task = new ControlStore.Task();
        task.id = "hidden";
        task.workerState = "ERROR";
        var remote = new NodeDirectory.LiveNode("OFFLINE",List.of(task));
        var nodes = Map.of("allowed",remote,"denied",remote);
        var visible = new HashMap<String,TaskService.ConsoleTask>();
        var platform = new AccessControl.Principal("admin",PlatformConfig.Role.ADMIN,null,"r1",List.of("allowed"),
                new AccountGrants.Effective(List.of()),"Admin","b1","Admin",true);
        assertEquals(Map.of("allowed","OFFLINE"),NodeDirectory.visibleNodeStates(platform,visible,"local",nodes));
        assertTrue(visible.isEmpty());
        var member = new AccessControl.Principal("member",PlatformConfig.Role.VIEWER,null,"r1",null,
                new AccountGrants.Effective(List.of()),"Member","b1","Member",true);
        assertThrows(SecurityException.class,() -> NodeDirectory.visibleNodeStates(member,visible,"local",nodes));
        assertTrue(visible.isEmpty());
        var original = new AccessControl.Principal("admin",PlatformConfig.Role.ADMIN);
        assertEquals(2,NodeDirectory.visibleNodeStates(original,visible,"local",nodes).size());
        assertTrue(visible.get(task.id).failed());
    }

    @Test void taskAndCertificateWarningsRequireCurrentMembershipAndOwnership(@TempDir Path dir) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            var user = user(tasks,"reader","VIEWER",OP);
            user.putArray("taskIds").add("allowed");
            change(tasks,ROOT,"CREATE",null,user,"create_alert_reader");
        }
        var registry = TenantPreflight.read(root.resolve("controller.json"));
        registry.tasks.put("allowed",new TaskService.Control());
        registry.tasks.put("denied",new TaskService.Control());
        Files.write(root.resolve("controller.json"),Model.JSON.writeValueAsBytes(registry));
        Files.createDirectories(root.resolve("connections"));
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        var ca = ManagedFilesTest.testCa();
        var body = Model.JSON.createObjectNode().put("name","allowed.crt").put("kind","CA")
                .put("base64",Base64.getEncoder().encodeToString(ca.getEncoded()));
        var cert = files.upload(null,body,null);
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        files.upload(null,body.put("name","unassigned.crt"),null);
        var expiry = ca.getNotAfter().toInstant();
        assertEquals(2,files.certificateAlerts(expiry).size());
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            var actor = tasks.authenticate("Bearer "+OP);
            var old = new TenantDirectory.SessionScope("default",TOKEN,
                    http(base,"GET","/api/session",OP,null,null).json.at("/tenantChoices/0/revision").asText());
            var before = tasks.tenantStream(actor,old);
            assertEquals(java.util.Set.of("allowed"),before.tasks().ids());
            assertTrue(files.certificateAlerts(expiry,before.files()).isEmpty());
            var edit = request(revision(tasks)).put("name","Default").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            var members = edit.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("reader").add("TENANT_MEMBER").add("FILE_USER").add("TENANT_VIEWER");
            var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"alert_roles_changed");
            assertEquals(200,saved.status,saved.json.toString());
            var refreshed = tasks.authenticate("Bearer "+OP);
            assertThrows(TaskService.Conflict.class,()->tasks.tenantStream(refreshed,old));
            var current = new TenantDirectory.SessionScope("default",TOKEN,
                    http(base,"GET","/api/session",OP,null,null).json.at("/tenantChoices/0/revision").asText());
            var stream = tasks.tenantStream(refreshed,current);
            assertEquals(java.util.Set.of("allowed"),stream.tasks().ids());
            assertEquals(List.of(cert.id()),files.certificateAlerts(expiry,stream.files()).stream()
                    .map(ManagedFiles.CertificateAlert::id).toList());
            assertThrows(SecurityException.class,()->tasks.tenantStream(tasks.authenticate("Bearer "+ROOT),current));
        }
    }

    @Test @org.junit.jupiter.api.Timeout(45)
    void platformStreamOnlyPublishesNodeHealth(@TempDir Path dir) throws Exception {
        var fixture = new AccountManagementTest();
        var a = PlatformTest.config(dir.resolve("a"));
        var b = PlatformTest.config(dir.resolve("b"));
        var c = PlatformTest.config(dir.resolve("c"));
        a.sessions.secureCookie = false;
        try (var tasks = fixture.service(a)) { activate(tasks); }
        Path root = Path.of(a.dataDirectory);
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        var loopback = java.net.InetAddress.getByName("127.0.0.1");
        try (var one = new java.net.ServerSocket(0,10,loopback);
             var two = new java.net.ServerSocket(0,10,loopback);
             var three = new java.net.ServerSocket(0,10,loopback)) {
            var peers = Map.of("a",one.getLocalPort(),"b",two.getLocalPort(),"c",three.getLocalPort());
            for (var config : List.of(a,b,c)) {
                var cluster = config.cluster = new ClusterConfig();
                cluster.id = "tenant-alerts";
                cluster.nodeId = config == a ? "a" : config == b ? "b" : "c";
                cluster.heartbeatMillis = 200;
                cluster.leaseMillis = 2000;
                cluster.ratis = new ClusterConfig.Ratis();
                cluster.ratis.peers = peers;
                config.validate();
            }
        }
        try (var first = fixture.service(a); var second = fixture.service(b); var third = fixture.service(c);
             var one = new ConsoleServer(a,first); var two = new ConsoleServer(b,second);
             var three = new ConsoleServer(c,third); var client = java.net.http.HttpClient.newHttpClient()) {
            one.start();two.start();three.start();
            for (var server : List.of(one,two,three))
                PlatformTest.await(() -> PlatformTest.http("http://127.0.0.1:"+server.port(),"/readyz",null,null,null).status==200);
            var login = BrowserSessionsTest.login(one,ROOT);
            assertEquals(200,login.status);
            var identity = Model.JSON.readTree(login.text);
            assertTrue(identity.path("platformOnly").asBoolean() && identity.path("realtime").asBoolean());
            var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+one.port()+"/api/realtime"))
                    .header("Cookie",login.cookie()).header("X-CSRF-Token",login.csrf()).build();
            var response = client.send(request,java.net.http.HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200,response.statusCode());
            try (var reader = new java.io.BufferedReader(new java.io.InputStreamReader(response.body(),java.nio.charset.StandardCharsets.UTF_8))) {
                var ready = Model.JSON.readTree(reader.readLine().substring(6));
                assertTrue(ready.path("ready").asBoolean());
                assertTrue(ready.path("offline").isArray());
                assertFalse(ready.has("inbox") || ready.has("tasks") || ready.has("faults") || ready.has("certificates"));
                three.close();
                for (int i=0;i<5;i++) {
                    assertEquals("",reader.readLine());
                    var event = Model.JSON.readTree(reader.readLine().substring(6));
                    if (event.path("offline").toString().contains("\"c\"")) return;
                }
                fail("No offline alert for node c");
            }
        }
    }
}
