package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantBackupTest {
    @TempDir Path dir;

    @Test void verifiesAncestryAndTaskIdentityWithoutRecreatingMissingBackupDirectories() throws Exception {
        var registry = new TaskService.Registry();
        var control = new TaskService.Control();
        registry.tasks.put("orders",control);
        control.configurationFile = "orders.yml";
        var versions = new ConfigurationVersions(dir);
        String yaml = Model.JSON.writeValueAsString(PlatformTest.pipeline("orders"));
        var initial = versions.create("orders",yaml,"CREATE","create",null,null,null);
        var current = versions.create("orders",yaml,"UPDATE","update",null,initial.version.id,initial.hash);
        control.configurationHash = current.hash;
        control.configurationVersion = current.version.id;
        Files.createDirectories(dir.resolve("connections"));
        Files.createDirectories(dir.resolve("managed-files"));
        var counts = TenantPreflight.inspectResources(dir,registry,new ArrayList<>(),new TreeMap<>());
        assertEquals(2,counts.get("verifiedConfigurationVersions"));
        assertEquals(1,counts.get("verifiedTaskConfigurations"));
        var mismatch = versions.create("orders",Model.JSON.writeValueAsString(PlatformTest.pipeline("other")),
                "UPDATE","replacement",null,current.version.id,current.hash);
        control.configurationHash = mismatch.hash;
        control.configurationVersion = mismatch.version.id;
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(dir,registry,new ArrayList<>(),new TreeMap<>()));
        control.configurationHash = current.hash;
        control.configurationVersion = current.version.id;
        Files.writeString(initial.document,"modified");
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(dir,registry,new ArrayList<>(),new TreeMap<>()));
        var folder = initial.document.getParent();
        Files.move(folder,dir.resolve("detached"));
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(dir,registry,new ArrayList<>(),new TreeMap<>()));
        assertFalse(Files.exists(folder));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void offlineCandidateUnifiesOldRolesWithoutMutatingTheRollbackCopy(int format) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_role_reader");
            tasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")),"create_role_orders");
        }
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        var source = root.resolve("controller.json");
        var backup = TenantPreflight.read(source);
        var state = backup.accounts;
        state.formatVersion = format;
        state.users.get("reader").role = PlatformConfig.Role.TASK_MEMBER;
        state.roles.put("orders",new AccountGrants.Role("Existing",List.of(),List.of()));
        var taskRole = new AccountDirectory.TaskRole(List.of("orders"),
                AccountDirectory.TaskPermission.CONTROL,List.of("reader"));
        var imported = ImportedAccountRole.of("orders",taskRole);
        if (format == 1) state.taskRoles.put("orders",taskRole);
        else state.importedRoles.put(imported.key(),imported);
        var original = Model.JSON.writeValueAsBytes(backup);
        Files.write(source,original);
        var stage = dir.resolve("canonical");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        assertArrayEquals(original,Files.readAllBytes(source));
        var candidate = stage.resolve("controller.candidate");
        var canonical = TenantPreflight.read(candidate).accounts;
        assertFalse(canonical.requiresRoleDirectoryMigration());
        assertEquals(state.unifiedRoles(),canonical.roles);
        assertEquals(PlatformConfig.Role.MEMBER,canonical.users.get("reader").role);
        assertTrue(AccountDirectory.principal(canonical,canonical.users.get("reader")).operatesTask("orders"));
        var rollback = stage.resolve("controller.original");
        assertArrayEquals(original,Files.readAllBytes(rollback));
        var restored = TenantPreflight.read(rollback).accounts;
        AccountDirectory.validateForMigration(restored);
        assertThrows(IllegalArgumentException.class, () -> AccountDirectory.validate(restored));
        assertEquals(format,restored.formatVersion);
        assertEquals(state.unifiedRoles(),restored.unifiedRoles());

        var tree = (com.fasterxml.jackson.databind.node.ObjectNode) Model.JSON.readTree(candidate.toFile()).required("accounts");
        for (String name : List.of("workspaceRoles","taskRoles","importedRoles")) {
            assertFalse(tree.has(name));
            tree.putObject(name);
            var invalid = Model.JSON.treeToValue(tree,AccountDirectory.State.class);
            assertThrows(IllegalArgumentException.class,() -> AccountDirectory.validate(invalid));
            tree.remove(name);
        }
        canonical.formatVersion = AccountDirectory.LEGACY_FORMAT;
        assertThrows(IllegalArgumentException.class,() -> AccountDirectory.validate(canonical));
        canonical.formatVersion = AccountDirectory.CANONICAL_FORMAT;
        canonical.users.get("reader").role = PlatformConfig.Role.TASK_MEMBER;
        assertThrows(IllegalArgumentException.class,() -> AccountDirectory.validate(canonical));
        canonical.users.get("reader").role = PlatformConfig.Role.MEMBER;
        canonical.importedRoles.put(imported.key(),imported);
        assertThrows(IllegalArgumentException.class,() -> AccountDirectory.validate(canonical));
        var replay = TenantPreflight.read(candidate);
        replay.accounts = canonical;
        Files.write(source,Model.JSON.writeValueAsBytes(replay));
        assertThrows(IllegalArgumentException.class,() ->
                TenantMigration.rehearse(root,dir.resolve("tampered"),"legacy-admin",TOKEN));
        assertFalse(Files.exists(dir.resolve("tampered")));
    }

    @Test void nodeScopedAccessRequiresReviewBeforeProducingAnyCandidate() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        var root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            var user = user(tasks,"restricted","MEMBER",OP);
            change(tasks,ROOT,"CREATE",null,user,"create_restricted_user");
        }
        // Standalone account APIs reject node scopes. Exercise a restored directory carrying one.
        var controller = root.resolve("controller.json");
        var backup = TenantPreflight.read(controller);
        backup.accounts.users.get("restricted").nodeIds = List.of("worker-a");
        Files.write(controller,Model.JSON.writeValueAsBytes(backup));
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        var report = Model.JSON.valueToTree(TenantPreflight.inspect(root.resolve("controller.json"),true));
        assertEquals(1,report.at("/permissionReview/nodeScopedAccounts").asInt());
        assertFalse(report.toString().contains("worker-a"));
        var stage = dir.resolve("review");
        assertEquals("TENANT_NODE_REVIEW_REQUIRED",assertThrows(IOException.class,
                () -> TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN)).getMessage());
        assertFalse(Files.exists(stage));
    }

    @Test void offlineCandidateAndRollbackKeepCommittedButUnacknowledgedTransaction() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        var root = Path.of(config.dataDirectory);
        var controller = root.resolve("controller.json");
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_backup_user");
            var grants = request(revision(tasks));
            var rows = grants.putArray("grants");
            for (String permission : List.of("GUIDE_READ","TASK_CREATE"))
                rows.addObject().put("permission",permission).put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","reader",grants,"grant_backup_user");
            ObjectNode tree = Model.JSON.valueToTree(PlatformTest.pipeline("fanout"));
            ((ObjectNode)tree.get("journal")).remove("path");
            tasks.create(tree.toString(),"create_fanout");
        }
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        var original = Files.readAllBytes(controller);
        var pipeline = PipelineConfig.load(Path.of(config.tasksDirectory,"fanout.yml"));
        pipeline.prepareLocalDirectory();
        var target = new JdbcSink.Settings();
        target.id = "pg";
        target.pipelineId = pipeline.pipelineId;
        target.generation = "generation";
        target.fingerprint = pipeline.fingerprint();
        target.driver = "org.h2.Driver";
        target.product = TargetProduct.fromName("H2");
        target.url = "jdbc:h2:file:"+dir.resolve("target")+";WRITE_DELAY=0";
        target.databases.put("orders","fanout_orders");
        var tx = new SourceTransaction();
        tx.id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1";
        tx.streamGeneration = target.generation;
        tx.position = new SourcePosition(1,"MYSQL","source",Map.of("gtidSet",tx.id));
        String receipt;
        try (var journal = new JdbcJournal(pipeline.journalSettings()); var sink = new JdbcSink(target)) {
            journal.initialize(target.fingerprint,target.generation,pipeline.subscribers());
            var lease = journal.claim("owner",30000);
            var table = new TableSchema();
            table.database = "orders";
            table.name = "items";
            table.id = TableSchema.identity(table.database,"",table.name);
            var id = new TableSchema.Column();
            id.name = "id";
            id.type = TableSchema.Type.INT64;
            id.nullable = false;
            table.columns.add(id);
            table.primaryKey.add("id");
            journal.saveSchema(lease,table);
            var snapshot = journal.beginSnapshot(lease,"source",table,
                    new SourcePosition(1,"MYSQL","source",Map.of("gtidSet","")));
            journal.finishSnapshot(lease,snapshot);
            sink.activate(1);
            sink.prepare(1,table);
            sink.beginSnapshot(1,table,snapshot);
            sink.finishSnapshot(1,table,snapshot);
            journal.acknowledgeSnapshot(lease,target.id,snapshot);
            var insert = new Change();
            insert.operation = Change.Operation.INSERT;
            insert.tableId = table.id;
            insert.eventId = tx.id+":0";
            insert.after = List.of(Cell.value("1"));
            tx.changes.add(insert);
            sink.apply(1,journal.append(lease,tx),tx);
            receipt = sink.checkpoint().transactionHash;
            assertNotNull(receipt);
            journal.release(lease);
        }

        var report = Model.JSON.valueToTree(TenantPreflight.inspect(controller,true));
        assertFalse(report.required("requiresDrain").asBoolean());
        assertEquals(1,report.at("/defaultResourcePreview/verifiedTaskConfigurations").asInt());
        assertEquals(1,report.at("/permissionReview/unmappedPermissionCounts/GUIDE_READ").asInt());
        assertFalse(report.toString().contains("reader"));
        var stage = dir.resolve("stage");
        var summary = TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        assertFalse(summary.toString().contains("reader"));
        var review = Model.JSON.readTree(stage.resolve("permission-review.json").toFile());
        assertEquals("GUIDE_READ",review.at("/reader/unmappedPermissions/0").asText());
        assertEquals("TASK_CREATOR",review.at("/reader/tenantRoles/0").asText());
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        var member = TenantDirectory.membership(candidate.accounts,"reader",TOKEN,"default");
        assertEquals(Set.of(AccountGrants.Permission.TASK_CREATE),member.permissions());
        assertTrue(member.selectedGrants().isEmpty());
        assertEquals(1,review.at("/legacy-admin/previousTaskRead").asInt());
        assertTrue(review.at("/legacy-admin/platformOnly").asBoolean());
        assertEquals(0,review.at("/legacy-admin/candidateTaskRead").intValue());
        assertFalse(review.toString().contains("tokenHash"));
        assertArrayEquals(original,Files.readAllBytes(controller));
        // Offline rollback is safe only before any new work or audit event is committed.
        for (String image : List.of("controller.candidate","controller.original")) {
            Files.write(controller,Files.readAllBytes(stage.resolve(image)));
            assertEquals(Model.JSON.readTree(original).required("tasks"),Model.JSON.readTree(controller.toFile()).required("tasks"));
            var state = TenantPreflight.read(controller).tasks.get("fanout");
            var stored = ConfigurationVersions.readBackup(root.resolve("config-versions"),"fanout",
                    state.configurationVersion,state.configurationHash);
            var restored = PipelineConfig.load(stored.document);
            assertEquals(pipeline.localDirectory(),restored.localDirectory());
            assertEquals(target.fingerprint,restored.fingerprint());
            try (var journal = new JdbcJournal(restored.existingJournalSettings()); var sink = JdbcSink.existing(target)) {
                assertEquals(tx.position.getPayload(),journal.captured().getPayload());
                assertTrue(journal.hasTargetSnapshotReceipt(target.id));
                var record = journal.read(target.id,1).getFirst();
                var checkpoint = sink.checkpoint();
                assertEquals(1,record.sequence);
                assertEquals(record.sequence,checkpoint.sequence);
                assertEquals(tx.id,checkpoint.transactionId);
                assertEquals(receipt,checkpoint.transactionHash);
                if (image.equals("controller.original")) {
                    var lease = journal.claim("restored",30000);
                    sink.activate(2);
                    sink.apply(2,record.sequence,record.transaction);
                    assertEquals(receipt,sink.checkpoint().transactionHash);
                    assertThrows(IllegalStateException.class,()->sink.apply(1,record.sequence,record.transaction));
                    record.transaction.changes.getFirst().after = List.of(Cell.value("2"));
                    assertThrows(IllegalStateException.class,()->sink.apply(2,record.sequence,record.transaction));
                    try (var connection = io.github.rivomesh.JdbcConnections.open(
                            target.driver,target.url,target.username,target.password);
                         var query = connection.prepareStatement("SELECT \"id\" FROM \"fanout_orders\".\"items\"");
                         var rows = query.executeQuery()) {
                        assertTrue(rows.next());
                        assertEquals(1,rows.getInt(1));
                        assertFalse(rows.next());
                    }
                    journal.acknowledgeApplied(lease,target.id,record.sequence);
                    assertTrue(journal.read(target.id,1).isEmpty());
                    journal.release(lease);
                }
            }
        }
        assertArrayEquals(original,Files.readAllBytes(controller));
        var head = TenantPreflight.read(controller).tasks.get("fanout");
        var document = root.resolve("config-versions/fanout/"+head.configurationVersion+".yml");
        Files.writeString(document,"pipelineId: replaced");
        var rejected = dir.resolve("rejected");
        assertThrows(IOException.class,()->TenantMigration.rehearse(root,rejected,"legacy-admin",TOKEN));
        assertFalse(Files.exists(rejected));
    }
}
