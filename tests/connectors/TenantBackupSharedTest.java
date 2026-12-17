package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantBackupSharedTest {
    @TempDir Path home;

    record Pins(String ca,String digest,String source,String target) {}

    private static Pins populate(ManagedFiles files,ConnectionRegistry connections) throws Exception {
        var ca = ManagedFilesTest.testCa().getEncoded();
        var upload = Model.JSON.createObjectNode().put("name","root.crt").put("kind","CA")
                .put("base64",Base64.getEncoder().encodeToString(ca));
        var file = files.upload(null,upload,null);
        var source = connections.save(null,Model.JSON.valueToTree(Map.of("id","source","name","Orders",
                "product","MYSQL","endpoint","jdbc:mysql://example.test:3306/orders","username","reader",
                "roles",Map.of("SOURCE",Map.of("database","orders")))));
        var target = connections.save(null,Model.JSON.valueToTree(Map.of("id","warehouse","name","Warehouse",
                "product","POSTGRESQL","endpoint","jdbc:postgresql://example.test:5432/warehouse?sslmode=verify-full&sslrootcert=rivomesh://files/"+file.id()+"@1",
                "username","writer","roles",Map.of("SINK",Map.of("businessSchema","reporting")))));
        files.upload(file.id(),upload.put("expectedVersion",1),null);
        return new Pins(file.id(),ManagedFiles.digest(ca),source.get("revision").toString(),target.get("revision").toString());
    }

    private static String materialize(ManagedFiles files,ConnectionRegistry connections,Pins pins) throws Exception {
        assertEquals(2,files.entry(pins.ca).version());
        assertEquals(pins.digest,files.download(pins.ca,1).metadata().sha256());
        var draft = DelegatedTaskCreation.read(Model.JSON.valueToTree(Map.of(
                "id","orders_sync","sourceScope","orders","table","invoice","targetScope","reporting",
                "source",Map.of("id","source","revision",pins.source),
                "target",Map.of("id","warehouse","revision",pins.target))));
        String yaml = draft.materialize(connections,AccountGrants.ResourceScope.ALL);
        var document = Model.JSON.readTree(yaml);
        assertEquals(pins.target,document.at("/connectionBindings/targets/target-1/revision").asText());
        assertTrue(document.at("/targets/0/url").asText().contains(pins.ca+"@1"));
        assertEquals(1,WorkerJdbcTrust.prepare(document,yaml.getBytes(java.nio.charset.StandardCharsets.UTF_8),files)
                .certificates().size());
        return yaml;
    }

    private static PlatformConfig shared(String node) {
        var c = new PlatformConfig();
        c.cluster = new ClusterConfig();
        c.cluster.id = "tenant-cold-restore";
        c.cluster.nodeId = node;
        c.cluster.sharedAccess = true;
        c.cluster.tenantNodes = Map.of("a",List.of("default"),"b",List.of("default"));
        c.cluster.driver = "org.h2.Driver";
        c.cluster.url = "jdbc:h2:mem:tenant-"+UUID.randomUUID()+";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";
        c.cluster.username = "sa";
        c.cluster.password = "";
        return c;
    }

    @Test void coldCopyRestoresSharedDirectoryTaskAndNodeLocalPins() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = home;
        var config = fixture.config();
        var root = Path.of(config.dataDirectory);
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        Pins pins;
        try (var tasks = fixture.service(config);
             var connections = new ConnectionRegistry(root.resolve("connections"),null,null,()->{},files)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_backup_reader");
            var grants = request(revision(tasks));
            var rows = grants.putArray("grants");
            rows.addObject().put("permission","TASK_READ").put("scope","SELECTED").putArray("resourceIds").add("orders_sync");
            rows.addObject().put("permission","CONNECTION_USE").put("scope","SELECTED").putArray("resourceIds").add("source");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","reader",grants,"grant_backup_reader");
            pins = populate(files,connections);
            tasks.create(materialize(files,connections,pins),"create_orders");
        }
        var stage = home.resolve("stage");
        var result = Model.JSON.valueToTree(TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN));
        assertEquals(2,result.at("/resources/verifiedTaskBindings").asInt());
        assertEquals(1,result.at("/resources/verifiedTaskCertificates").asInt());
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        var head = candidate.tasks.get("orders_sync");
        var document = ConfigurationVersions.readBackup(root.resolve("config-versions"),"orders_sync",
                head.configurationVersion,head.configurationHash);
        var a = shared("a");
        var authority = new SharedAccessStore(a,candidate.accounts,null,Map.of());
        var imported = authority.accounts();
        var key = GlobalTaskStoreFixture.key(1);
        var tasks = new GlobalTaskStore(a.cluster,authority,key,null,100);
        var created = tasks.create("orders_sync","a",UUID.randomUUID().toString(),document.yaml,"import_task",
                AccountDirectory.authenticate(imported,"Bearer "+ROOT));

        // No workers or open JDBC handles. Restore both the shared DB and the node-local encrypted resources.
        var copy = home.resolve("restored");
        try (var paths = Files.walk(root)) {
            for (var path : paths.toList()) Files.copy(path,copy.resolve(root.relativize(path)));
        }
        var b = shared("b");
        // H2 control stores accept only an in-memory test endpoint. Restore a logical backup into a fresh DB.
        try (var source = java.sql.DriverManager.getConnection(a.cluster.url,"sa","");
             var destination = java.sql.DriverManager.getConnection(b.cluster.url,"sa","");
             var read = source.createStatement(); var write = destination.createStatement();
             var backup = read.executeQuery("SCRIPT NOPASSWORDS")) {
            while (backup.next()) write.execute(backup.getString(1));
        }
        var reopened = new SharedAccessStore(b,candidate.accounts,authority.identity,Map.of());
        var saved = reopened.accounts();
        assertEquals(imported.revision,saved.revision);
        assertEquals(candidate.accounts.tenantOwners,saved.tenantOwners);
        assertEquals(candidate.accounts.tenants,saved.tenants);
        var owners = new TenantOwnership(saved.tenantOwners);
        assertTrue(owners.owns("default",TenantOwnership.Kind.FILE,pins.ca));
        assertTrue(owners.owns("default",TenantOwnership.Kind.CONNECTION,"warehouse"));
        var member = TenantDirectory.membership(saved,"reader",TOKEN,"default");
        assertEquals(Set.of("orders_sync"),member.tasks(owners).read().ids());
        assertFalse(member.tasks(owners).control().available());
        assertEquals(Set.of("source"),new AccountGrants.Effective(member.selectedGrants())
                .scope(AccountGrants.Permission.CONNECTION_USE).ids());
        var restored = new GlobalTaskStore(b.cluster,reopened,key,tasks.identity,100);
        var task = restored.get("orders_sync",AccountDirectory.authenticate(saved,"Bearer "+ROOT));
        assertEquals(created.configurationVersion,task.configurationVersion);
        assertEquals(created.revision,task.revision);
        assertEquals(document.yaml,task.yaml);
        var restoredFiles = new ManagedFiles(copy.resolve("managed-files"),null,null,()->{});
        try (var connections = new ConnectionRegistry(copy.resolve("connections"),null,null,()->{},restoredFiles)) {
            var current = Model.JSON.readTree(materialize(restoredFiles,connections,pins));
            assertEquals(current.get("connectionBindings"),TaskDefinition.validatedDocument(task.yaml).get("connectionBindings"));
        }
    }

    @Test void onlyCurrentLiveBindingsGateMigration() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = home;
        var config = fixture.config();
        var root = Path.of(config.dataDirectory);
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        try (var tasks = fixture.service(config);
             var connections = new ConnectionRegistry(root.resolve("connections"),null,null,()->{},files)) {
            activate(tasks);
            var pins = populate(files,connections);
            tasks.create(materialize(files,connections,pins),"create_orders");
        }
        var file = root.resolve("controller.json");
        var registry = TenantPreflight.read(file);
        var task = registry.tasks.get("orders_sync");
        var versions = new ConfigurationVersions(root);
        var first = versions.read("orders_sync",task.configurationVersion,task.configurationHash);
        var doc = TaskDefinition.validatedDocument(first.yaml);
        var ref = (com.fasterxml.jackson.databind.node.ObjectNode)doc.at("/connectionBindings/source");
        var rejected = home.resolve("rejected");
        for (String id : List.of("missing","source")) {
            ref.put("id",id).put("revision",UUID.randomUUID().toString());
            var changed = versions.create("orders_sync",doc.toString(),"EDIT_CONFIG","edit_"+id,null,
                    task.configurationVersion,task.configurationHash);
            task.configurationVersion = changed.version.id;
            task.configurationHash = changed.hash;
            Files.write(file,Model.JSON.writeValueAsBytes(registry));
            String expected = id.equals("missing") ? "TENANT_TASK_CONNECTION_MISSING" : "TENANT_TASK_REVISION_CHANGED";
            assertEquals(expected,assertThrows(IOException.class,
                    () -> TenantMigration.rehearse(root,rejected,"legacy-admin",TOKEN)).getMessage());
            assertFalse(Files.exists(rejected));
        }
        task.desired = "ARCHIVED";
        task.archivedAt = "2026-01-01T00:00:00Z";
        task.archivedBy = "legacy-admin";
        Files.write(file,Model.JSON.writeValueAsBytes(registry));
        TenantMigration.rehearse(root,home.resolve("archived"),"legacy-admin",TOKEN);
        task.desired = "STOPPED";
        task.archivedAt = task.archivedBy = null;
        var corrected = versions.create("orders_sync",first.yaml,"EDIT_CONFIG","correct",null,
                task.configurationVersion,task.configurationHash);
        task.configurationVersion = corrected.version.id;
        task.configurationHash = corrected.hash;
        Files.write(file,Model.JSON.writeValueAsBytes(registry));
        var summary = Model.JSON.valueToTree(TenantMigration.rehearse(root,home.resolve("corrected"),"legacy-admin",TOKEN));
        assertEquals(4,summary.at("/resources/verifiedConfigurationVersions").asInt());
        assertEquals(2,summary.at("/resources/verifiedTaskBindings").asInt());

        // The current connection's CA still exists, but the materialized task pins an absent version.
        var invalid = versions.create("orders_sync",first.yaml.replace("@1","@3"),"EDIT_CONFIG","bad_pin",null,
                task.configurationVersion,task.configurationHash);
        task.configurationVersion = invalid.version.id;
        task.configurationHash = invalid.hash;
        Files.write(file,Model.JSON.writeValueAsBytes(registry));
        assertEquals("TENANT_TASK_CA_UNAVAILABLE",assertThrows(IOException.class,
                () -> TenantMigration.rehearse(root,rejected,"legacy-admin",TOKEN)).getMessage());
        assertFalse(Files.exists(rejected));
    }

    @Test void ratisRetainsConnectionRevisionsAndPinnedCertificateAcrossRestart() throws Exception {
        int port;
        try (var socket = new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"))) { port = socket.getLocalPort(); }
        var peer = RaftPeer.newBuilder().setId("backup").setAddress("127.0.0.1:"+port).build();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(),peer);
        var key = GlobalTaskStoreFixture.key(1);
        var fileCipher = new ControlCipher(key,"cluster","managed-files");
        var connectionCipher = new ControlCipher(key,"cluster","connections");
        Pins pins;
        String original;
        try (var store = new RatisControlStore(home,group,peer,2)) {
            var files = new ManagedFiles(null,store,fileCipher,()->{});
            try (var connections = new ConnectionRegistry(null,store,connectionCipher,()->{},files)) {
                pins = populate(files,connections);
                original = materialize(files,connections,pins);
            }
        }
        try (var store = new RatisControlStore(home,group,peer,2)) {
            var files = new ManagedFiles(null,store,fileCipher,()->{});
            try (var connections = new ConnectionRegistry(null,store,connectionCipher,()->{},files)) {
                assertEquals(Model.JSON.readTree(original),Model.JSON.readTree(materialize(files,connections,pins)));
            }
        }
    }
}
