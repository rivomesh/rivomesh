package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static io.github.rivomesh.platform.TenantOwnership.Kind.*;
import static io.github.rivomesh.platform.TenantSharedStoreTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantExecutionTrustTest {
    @TempDir Path home;

    private static TenantOwnership.Assignment owner(TenantOwnership.Kind kind,String id,String tenant) {
        return new TenantOwnership.Assignment(new TenantOwnership.Resource(kind,id),tenant);
    }

    private static TenantDirectory.Tenant tenant() {
        return new TenantDirectory.Tenant("Team",TenantDirectory.Status.ACTIVE,Set.of(TOKEN),
                Map.of("legacy-admin",Set.of("TENANT_ADMIN"),
                        "operator",Set.of("CONNECTION_ADMIN","FILE_MANAGER","FILE_USER")),Map.of(),Map.of(),1);
    }

    private static TenantDirectory.ConnectionAccess access(AccountDirectory.State state,String tenant) {
        var actor = AccountDirectory.authenticate(state,"Bearer "+OP);
        var member = TenantDirectory.membership(state,actor.id,TOKEN,tenant);
        return new TenantDirectory.ConnectionAccess(tenant,new TenantOwnership(state.tenantOwners),
                TaskService.queryReaderKey(state,actor.id),actor.grants,new AccountGrants.Effective(member.selectedGrants()),
                member.permissions(),member.roles());
    }

    @Test void leaderChangeKeepsTrustPinnedAndRevocationFencesPendingWrites() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        var config = fixture.config();
        var shared = new TenantSharedStoreTest();
        shared.home = home.resolve("cluster");
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var policy = Map.of("a",List.of("default"),"b",List.of("default"),"c",List.of("north"));
        var live = new ArrayList<TenantSharedStoreTest.Peer>();
        try (var local = fixture.service(config)) {
            activate(local);
            change(local,ROOT,"CREATE",null,user(local,"operator","MEMBER",OP),"create_operator");
            var grant = request(revision(local));
            var rows = grant.putArray("grants");
            for (var permission : List.of(CONNECTION_TEST,CONNECTION_ARCHIVE,CONNECTION_CREDENTIAL_ROTATE))
                rows.addObject().put("permission",permission.name()).put("scope","ALL").putArray("resourceIds");
            change(local,ROOT,"DIRECT_GRANTS_SAVE","operator",grant,"grant_operator");
            var state = TenantPreflight.read(Path.of(config.dataDirectory,"controller.json")).accounts;
            var key = GlobalTaskStoreFixture.key(1);
            var fileCipher = new ControlCipher(key,"mt-ratis","managed-files");
            var connectionCipher = new ControlCipher(key,"mt-ratis","connections");
            for (String id : peers.keySet()) live.add(shared.new Peer(local,id,peers,policy));
            var initial = leader(live);
            var store = initial.directory.controlStore();
            var files = new ManagedFiles(null,store,fileCipher,()->{});
            var upload = Model.JSON.createObjectNode().put("name","root.crt").put("kind","CA")
                    .put("base64",Base64.getEncoder().encodeToString(ManagedFilesTest.testCa().getEncoded()));
            String ca = files.upload(null,upload,null).id();
            String foreign = files.upload(null,upload.deepCopy().put("name","other.crt"),null).id();
            files.upload(ca,upload.put("expectedVersion",1),null);
            var url = "jdbc:mysql://db.example:3306/orders?trustCertificateKeyStoreUrl=rivomesh://files/"+ca+"@1";
            String revision;
            try (var connections = new ConnectionRegistry(null,store,connectionCipher,()->{},files)) {
                var saved = connections.save(null,Model.JSON.valueToTree(Map.of("id","db","name","Orders",
                        "product","MYSQL","endpoint",url,"username","reader","roles",Map.of("SOURCE",Map.of("database","orders")))));
                revision = saved.get("revision").toString();
                connections.save(null,Model.JSON.valueToTree(Map.of("id","foreign-ca","name","Other",
                        "product","MYSQL","endpoint",url.replace(ca,foreign),"username","reader",
                        "roles",Map.of("SOURCE",Map.of("database","orders")))));
            }
            state.tenants.put("default",tenant());
            state.tenants.put("north",tenant());
            state.tenantOwners = List.of(owner(FILE,ca,"default"),owner(CONNECTION,"db","default"),
                    owner(TASK,"pipeline","default"),owner(FILE,foreign,"north"),owner(CONNECTION,"foreign-ca","default"));
            AccountDirectory.validate(state);
            initial.seed(state);
            live.remove(initial);
            initial.close();
            var next = leader(live);
            var node = live.stream().filter(p -> !p.node.id.equals("c")).findFirst().orElseThrow();
            var current = node.access.accounts();
            var binding = TenantExecution.require(current,"pipeline",node.node.id,"run",policy);
            assertThrows(TaskService.Conflict.class,()->TenantExecution.require(current,"pipeline","c","run",policy));
            var reader = new ManagedFiles(null,node.directory.controlStore(),fileCipher,()->{});
            try (var connections = new ConnectionRegistry(null,node.directory.controlStore(),connectionCipher,()->{},reader)) {
                for (var permission : List.of(CONNECTION_TEST,CONNECTION_ARCHIVE,CONNECTION_CREDENTIAL_ROTATE)) {
                    connections.requireTenantAccess(access(current,"default"),"db",permission);
                    assertThrows(SecurityException.class,()->connections.requireTenantAccess(access(current,"north"),"db",permission));
                    assertThrows(SecurityException.class,()->connections.requireTenantAccess(access(current,"default"),"foreign-ca",permission));
                }
                var doc = ConnectionTaskBindings.materialize(Model.JSON.readTree("""
                        {"formatVersion":1,"pipelineId":"pipeline","source":{"type":"MYSQL","database":"orders"}}
                        """),Model.JSON.valueToTree(Map.of("source",Map.of("id","db","revision",revision))),connections);
                assertEquals("VERIFY_IDENTITY",doc.at("/source/sslMode").asText());
                assertEquals(url.substring(url.indexOf('?')+1),doc.at("/source/jdbcOptions").asText());
                var bytes = Model.JSON.writeValueAsBytes(doc);
                var manifest = WorkerJdbcTrust.prepare(doc,bytes,reader);
                assertEquals(Set.of(ca+"@1"),manifest.certificates().keySet());
                verifyWorker(bytes,manifest,url);

                var old = node.access.guard(AccountDirectory.authenticate(current,"Bearer "+OP));
                var edit = request(current.revision).put("name","Team").put("status","ACTIVE");
                edit.putArray("loginMethods").add("TOKEN");
                edit.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
                next.access.mutate(TenantDirectory.SAVE,"default",edit,"revoke_operator",
                        AccountDirectory.authenticate(current,"Bearer "+ROOT),true);
                assertFalse(TenantExecution.current(node.access.accounts(),binding,"pipeline",node.node.id,"run"));
                var rotate = Model.JSON.createObjectNode().put("expectedRevision",revision).put("credential","replacement");
                assertThrows(TaskService.Conflict.class,()->connections.rotateDelegatedCredential("db",rotate,
                        AccountGrants.ResourceScope.selected(List.of("db")),old));
                assertEquals(revision,connections.jdbcBinding("db",revision).revision());
                assertThrows(TaskService.Conflict.class,()->reader.upload(ca,upload.put("expectedVersion",2),old));
                assertEquals(2,reader.entry(ca).version());
                assertNull(node.directory.controlStore().value("managed-files/content/"+ca+"/3").value());
            }
        } finally {
            live.forEach(TenantSharedStoreTest.Peer::close);
        }
    }

    @Test void recoveryDoesNotDiscardReservationsWhoseOwnershipWasCommitted() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = home;
        var config = fixture.config();
        try (var local = fixture.service(config)) {
            activate(local);
            change(local,ROOT,"CREATE",null,user(local,"operator","MEMBER",OP),"create_operator");
            var grant = request(revision(local));
            grant.putArray("grants").addObject().put("permission","CONNECTION_CREATE").put("scope","ALL").putArray("resourceIds");
            change(local,ROOT,"DIRECT_GRANTS_SAVE","operator",grant,"grant_operator");
        }
        var root = Path.of(config.dataDirectory);
        var controller = root.resolve("controller.json");
        var state = TenantPreflight.read(controller);
        state.accounts.tenants.put("default",tenant());
        var initial = access(state.accounts,"default");
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        var input = Model.JSON.createObjectNode().put("kind","CSV").put("name","data.csv").put("base64","YSxiCg==");
        String id = UUID.randomUUID().toString();
        var create = Model.JSON.createObjectNode().put("id","db").put("name","Orders").put("product","MYSQL")
                .put("endpoint","jdbc:mysql://db.example:3306/orders").put("username","reader");
        create.putObject("roles").putObject("SOURCE").put("database","orders");
        try (var connections = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            assertThrows(IOException.class,()->connections.createDelegated(create,"create_db",initial.accountKey(),null,
                    initial,(ignored,writes) ->{ throw new IOException("interrupted"); }));
        }
        assertThrows(IOException.class,()->files.upload(id,input,null,(published,writes) ->{ throw new IOException("interrupted"); }));
        state.accounts.tenantOwners = List.of(owner(FILE,id,"default"),owner(CONNECTION,"db","default"));
        Files.write(controller,Model.JSON.writeValueAsBytes(state));
        var out = home.resolve("out");
        assertThrows(IOException.class,()->TenantStagingRecovery.prepare(root,out));
        assertFalse(Files.exists(out));
        files.upload(id,input,null,(published,writes) ->assertFalse(published));
        assertThrows(IOException.class,()->TenantStagingRecovery.prepare(root,out));
        assertFalse(Files.exists(out));
        var published = access(state.accounts,"default");
        try (var connections = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            connections.createDelegated(create,"create_db",published.accountKey(),null,published,(key,writes) ->assertEquals("db",key));
        }
        var result = TenantStagingRecovery.prepare(root,out);
        assertEquals(0,result.get("excludedConnections"));
        assertEquals(0,result.get("excludedVersions"));
        assertEquals(1,result.get("files"));
        assertEquals(1,result.get("connections"));
    }

    // Exercise the worker's real one-use grant without mutating the test JVM's static trust state.
    private void verifyWorker(byte[] projection,WorkerJdbcTrust.Manifest grant,String url) throws Exception {
        var path = home.resolve("manifest.json");
        PrivateFiles.write(path,Model.JSON.writeValueAsBytes(grant));
        var job = home.resolve("projection.json");
        PrivateFiles.write(job,projection);
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-cp",System.getProperty("java.class.path"),"-D"+WorkerJdbcTrust.PROPERTY+"="+path,
                getClass().getName(),job.toString(),url).inheritIO().start();
        try {
            assertTrue(process.waitFor(20,TimeUnit.SECONDS));
            assertEquals(0,process.exitValue());
            assertFalse(Files.exists(path));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    public static void main(String[] args) throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of(args[0]));
        var doc = Model.JSON.readTree(bytes);
        assertThrows(IllegalArgumentException.class,()->WorkerJdbcTrust.install(new byte[]{1},doc));
        WorkerJdbcTrust.install(bytes,doc);
        assertNotNull(WorkerJdbcTrust.mysqlSocketFactory(args[1]));
        assertThrows(java.sql.SQLException.class,()->WorkerJdbcTrust.mysqlSocketFactory(args[1].replace("@1","@2")));
    }
}
