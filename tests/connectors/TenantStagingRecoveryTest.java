package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static io.github.rivomesh.platform.AccountManagementTest.activate;
import static org.junit.jupiter.api.Assertions.*;

class TenantStagingRecoveryTest {
    @TempDir Path dir;

    @Test void exportOmitsOnlyUnpublishedContentAndPreservesSourceForRetry() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        try (var tasks = fixture.service(config)) { activate(tasks); }
        Path root = Path.of(config.dataDirectory), output = dir.resolve("reviewed");
        Path connections = Files.createDirectories(root.resolve("connections"));
        var permission = AccountGrants.Permission.CONNECTION_CREATE;
        var grants = new AccountGrants.Effective(List.of(new AccountGrants.Grant(permission,AccountGrants.Scope.ALL,List.of())));
        String account = "a".repeat(64);
        var access = new TenantDirectory.ConnectionAccess("north",new TenantOwnership(List.of()),account,grants,grants,Set.of(permission),Set.of());
        var request = Model.JSON.createObjectNode().put("id","pending-db").put("name","Reports").put("product","POSTGRESQL")
                .put("endpoint","jdbc:postgresql://db.example:5432/app").put("username","writer").put("credential","test");
        request.putObject("roles").putObject("SINK");
        try (var store = new ConnectionRegistry(connections,null,null,()->{})) {
            assertThrows(IOException.class,()->store.createDelegated(request,"test_request",account,null,access,(id,writes) ->{
                throw new IOException("interrupted");
            }));
        }

        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        var csv = Model.JSON.createObjectNode().put("kind","CSV").put("name","first.csv").put("base64","YSxiCg==");
        var committed = files.upload(null,csv,null);
        String id = UUID.randomUUID().toString();
        assertThrows(IOException.class,()->files.upload(id,csv,null,(published,writes) ->{ throw new IOException("interrupted"); }));
        var unexpected = Files.createDirectory(root.resolve("managed-files/unexpected"));
        assertThrows(IOException.class,()->TenantStagingRecovery.prepare(root,output));
        try (var entries = Files.list(dir)) {
            assertFalse(entries.anyMatch(entry -> entry.getFileName().toString().startsWith(".tenant-review-")));
        }
        Files.delete(unexpected);
        var report = TenantStagingRecovery.prepare(root,output);
        assertEquals(1,report.get("excludedVersions"));
        assertEquals(1,report.get("excludedConnections"));
        assertEquals(1,report.get("versions"));
        assertFalse(Files.exists(output.resolve("connections/pending-db.pending")));
        assertTrue(Files.exists(connections.resolve("pending-db.pending")));
        var cleaned = new ManagedFiles(output.resolve("managed-files"),null,null,()->{});
        assertEquals(files.download(committed.id(),1),cleaned.download(committed.id(),1));
        assertFalse(Files.exists(output.resolve("managed-files/content-"+id+"-1")));
        assertThrows(IOException.class,()->TenantStagingRecovery.prepare(root,output));
        assertEquals(id,files.upload(id,csv,null,(published,writes) ->assertFalse(published)).id());
    }
}
