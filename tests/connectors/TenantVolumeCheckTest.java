package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.io.IOException;
import java.nio.file.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantVolumeCheckTest {
    @TempDir Path temp;

    @Test void comparesOfflineVolumesAndRejectsModifiedStateWithoutRewritingEvidence() throws Exception {
        Path backup = temp.resolve("backup"), copy = temp.resolve("copy"), stage = temp.resolve("stage");
        var fixture = new AccountManagementTest();
        fixture.directory = backup;
        var config = fixture.config();
        Path data = backup.resolve("controller");
        config.dataDirectory = data.toString();
        try (var tasks = fixture.service(config); var nodes = new NodeDirectory(config,tasks)) {
            AccountManagementTest.activate(tasks);
            tasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_backup_orders");
        }
        Files.createDirectories(data.resolve("connections"));
        Files.createDirectories(data.resolve("managed-files"));
        Files.writeString(data.resolve("logs/orders.log"), "synthetic-checkpoint");
        Files.writeString(backup.resolve("receipt"),"synthetic-receipt");
        TenantMigration.rehearse(data,stage,"legacy-admin",TOKEN);
        try (var paths = Files.walk(backup)) {
            for (var it = paths.iterator(); it.hasNext();) {
                var file = it.next();
                Files.copy(file,copy.resolve(backup.relativize(file)),StandardCopyOption.COPY_ATTRIBUTES);
            }
        }
        var installed = copy.resolve("controller/controller.json");
        var candidate = stage.resolve("controller.candidate");
        Files.write(installed,Files.readAllBytes(candidate));
        var original = Files.readAllBytes(data.resolve("controller.json"));
        TenantVolumeCheck.verify(backup,copy,stage,"legacy-admin",TOKEN);
        TenantVolumeCheck.verify(backup,copy,stage,"legacy-admin",TOKEN);
        assertArrayEquals(original,Files.readAllBytes(data.resolve("controller.json")));

        for (var file : new Path[]{copy.resolve("receipt"),copy.resolve("controller/logs/orders.log"),
                stage.resolve("permission-review.json"),stage.resolve("controller.original")}) {
            byte[] previous = Files.readAllBytes(file);
            Files.writeString(file,"{}");
            assertThrows(IOException.class, () -> TenantVolumeCheck.verify(backup,copy,stage,"legacy-admin",TOKEN));
            assertEquals("{}",Files.readString(file));
            Files.write(file,previous);
        }
        for (String blocker : new String[]{"RUNNING","PENDING"}) {
            var state = Model.JSON.readTree(original);
            if ("RUNNING".equals(blocker)) state.withObject("/tasks/orders").put("desired",blocker);
            else state.withObject("/tasks/orders").withArray("operations").addObject().put("status",blocker);
            Files.write(data.resolve("controller.json"),Model.JSON.writeValueAsBytes(state));
            var error = assertThrows(IOException.class, () -> TenantVolumeCheck.verify(backup,copy,stage,"legacy-admin",TOKEN));
            assertEquals("TENANT_OFFLINE_LOCAL_REQUIRED",error.getMessage());
        }
        Files.write(data.resolve("controller.json"),original);
        var altered = Model.JSON.readTree(Files.readAllBytes(candidate));
        altered.withObject("/tasks/orders").put("desired","RUNNING");
        Files.write(candidate,Model.JSON.writeValueAsBytes(altered));
        Files.write(installed,Files.readAllBytes(candidate));
        assertThrows(IOException.class, () -> TenantVolumeCheck.verify(backup,copy,stage,"legacy-admin",TOKEN));
    }
}
