package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SourceDdlRoutesTest {
    private static final String REVISION = "1159555d-2d99-48e1-a40e-a4ea29d4746a";
    private static final String DIGEST = "a".repeat(64);

    @Test void installedRoutesPreserveTheirExistingOwnerRequestAndAuditNames() throws Exception {
        var reviews = Map.of("mysql-ddl", "MYSQL_DDL_REVIEW", "postgres-truncate", "POSTGRES_TRUNCATE_REVIEW",
                "oracle-column", "ORACLE_COLUMN_REVIEW", "gauss-ddl", "GAUSS_DDL_REVIEW");
        for (var entry : reviews.entrySet()) {
            var route = SourceDdlRoutes.find(entry.getKey(), "review");
            var request = TaskRequest.sourceDdlReview(route, "task-1");
            request.revision = REVISION;
            request.errorCount = 2;
            var stored = Model.JSON.readTree(Model.JSON.writeValueAsBytes(request));
            assertEquals(entry.getValue(), stored.path("kind").asText());
            assertFalse(stored.has("sourceDdlReview"));
            var restored = Model.JSON.treeToValue(stored, TaskRequest.class);
            assertEquals(route, restored.ddlRoute());
            assertEquals(entry.getValue(), restored.snapshot().kindWire());
            assertEquals("POST_" + entry.getValue(), SourceDdlRoutes.audit("POST",
                    "/api/tasks/task-1/" + entry.getKey() + "/review"));
        }
        assertNull(SourceDdlRoutes.find("other-ddl", "review"));
    }

    @Test void oldPendingApprovalsKeepTheExactPlanHashProperty() throws Exception {
        var approvals = Map.of("MYSQL_DDL_APPLY", "mysqlDdlPlanHash", "POSTGRES_TRUNCATE_APPROVE", "postgresTruncatePlanHash",
                "ORACLE_COLUMN_APPLY", "oracleColumnPlanHash", "GAUSS_DDL_APPLY", "gaussDdlPlanHash");
        for (var entry : approvals.entrySet()) {
            var original = Model.JSON.createObjectNode().put("action", entry.getKey()).put(entry.getValue(), DIGEST);
            var operation = Model.JSON.treeToValue(original, TaskService.Operation.class);
            var stored = Model.JSON.valueToTree(operation);
            assertEquals(DIGEST, stored.path(entry.getValue()).asText());
            assertFalse(stored.has("sourceDdlPlans"));
            var request = TaskRequest.of(TaskRequest.Kind.ACTION, "task-1");
            request.action = entry.getKey();
            assertEquals(!"GAUSS_DDL_APPLY".equals(request.action), RecoveryReceipts.supports(request));
        }
    }
}
