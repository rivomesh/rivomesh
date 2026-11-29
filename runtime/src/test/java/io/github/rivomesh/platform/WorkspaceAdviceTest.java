package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig.SyncMode;
import io.github.rivomesh.cdc.TargetProduct;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class WorkspaceAdviceTest {
    private static final String EXECUTOR = "local-workspace";
    private static final String PRIVATE_EVIDENCE = "jdbc:mysql://internal/inventory private-user private-secret";
    private static final AccessControl.Principal ADMIN = new AccessControl.Principal("tester", PlatformConfig.Role.ADMIN);
    private static final String SOURCE_ID = "sensitive-source";
    private static final String SINK_ID = "sensitive-destination";

    @Test void sendsOnlyReviewedCodesAfterAuthorizationAndRechecksBeforeDelivering() throws IOException {
        var providerCalls = new AtomicInteger();
        var rechecks = new AtomicInteger();
        var service = new WorkspaceAdvice(evidence -> {
            providerCalls.incrementAndGet();
            assertEquals(4, rechecks.get());
            assertEquals(List.of(WorkspaceAdvice.CheckId.MYSQL_GTID),
                    evidence.signals().stream().map(WorkspaceAdvice.Signal::checkId).toList());
            String serialized = Model.JSON.writeValueAsString(evidence);
            for (String privateValue : List.of(PRIVATE_EVIDENCE, SOURCE_ID, SINK_ID, "raw-log", "password", "private-field")) {
                assertFalse(serialized.contains(privateValue), serialized);
            }
            return answer("SNAPSHOT_AND_INCREMENTAL", "USE_EXISTING");
        });
        var input = input("DIAGNOSE");
        var result = service.propose(input, ADMIN, EXECUTOR, inspector(rechecks), () -> rechecks.incrementAndGet());
        assertNull(result.draft());
        assertEquals(List.of(WorkspaceAdvice.Tip.REVIEW_CAPTURE_CONFIGURATION, WorkspaceAdvice.Tip.RUN_TASK_PREFLIGHT,
                WorkspaceAdvice.Tip.REVIEW_EXISTING_STRUCTURE), result.tips());
        assertEquals(1, providerCalls.get());
        assertEquals(7, rechecks.get());
    }

    @Test void rejectsUnconfirmedUnauthorizedAndUnreviewedInputBeforeAnyModelCall() {
        var service = new WorkspaceAdvice(evidence -> { throw new AssertionError("Unexpected model access"); });
        var viewer = new AccessControl.Principal("viewer", PlatformConfig.Role.VIEWER);
        var restricted = new AccessControl.Principal("restricted", PlatformConfig.Role.ADMIN, null, null, List.of("other"));
        var inspector = inspector(new AtomicInteger());
        Runnable authorize = () -> { throw new AssertionError("Unexpected inspection"); };

        assertThrows(SecurityException.class, () -> service.propose(input("DRAFT"), viewer, EXECUTOR, inspector, authorize));
        assertThrows(SecurityException.class, () -> service.propose(input("DRAFT"), restricted, EXECUTOR, inspector, authorize));
        assertEquals("WORKSPACE_ADVICE_CONSENT_REQUIRED", assertThrows(IllegalArgumentException.class,
                () -> service.propose(input("DRAFT").put("consent", false), ADMIN, EXECUTOR, inspector, authorize)).getMessage());
        assertEquals("WORKSPACE_ADVICE_REQUEST_INVALID", assertThrows(IllegalArgumentException.class,
                () -> service.propose(input("DRAFT").put("prompt", "raw-log"), ADMIN, EXECUTOR, inspector, authorize)).getMessage());

        var changed = inspector(new AtomicInteger());
        var moved = new WorkspaceAdvice.Inspector() {
            @Override public WorkspaceAdvice.Observation inspect(WorkspaceAdvice.Reference ref, ConnectionRegistry.Role role, boolean preflight)
                    throws IOException {
                return changed.inspect(ref, role, preflight);
            }
            @Override public void recheck(WorkspaceAdvice.Reference ref, ConnectionRegistry.Role role) {
                throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
            }
        };
        assertEquals("CONNECTION_REVISION_CHANGED", assertThrows(TaskService.Conflict.class,
                () -> service.propose(input("DRAFT"), ADMIN, EXECUTOR, moved, () -> {})).getMessage());
    }

    @Test void acceptsOnlyCapabilityCompatibleDraftsAndSanitizesModelErrors() throws IOException {
        var inspector = inspector(new AtomicInteger());
        var valid = new WorkspaceAdvice(evidence -> answer("SNAPSHOT_AND_INCREMENTAL", "USE_EXISTING"));
        var result = valid.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {});
        assertEquals(SyncMode.SNAPSHOT_AND_INCREMENTAL, result.draft().syncMode());

        var unsupported = new WorkspaceAdvice(evidence -> answer("INCREMENTAL_ONLY", "USE_EXISTING"));
        assertEquals("WORKSPACE_ADVICE_MODEL_INVALID", assertThrows(TaskService.Conflict.class,
                () -> unsupported.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {})).getMessage());
        var unsafe = new WorkspaceAdvice(evidence -> answer("SNAPSHOT_AND_INCREMENTAL", "USE_EXISTING").put("sql", "DROP TABLE x"));
        assertEquals("WORKSPACE_ADVICE_MODEL_INVALID", assertThrows(TaskService.Conflict.class,
                () -> unsafe.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {})).getMessage());
        var failed = new WorkspaceAdvice(evidence -> { throw new IOException(PRIVATE_EVIDENCE); });
        var error = assertThrows(TaskService.Conflict.class, () -> failed.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {}));
        assertEquals("WORKSPACE_ADVICE_MODEL_UNAVAILABLE", error.getMessage());
        assertNull(error.getCause());
    }

    @Test void sendsAClosedJsonRequestToALoopbackStubAndRejectsDuplicateResponseFields() throws IOException {
        var body = new AtomicReference<JsonNode>();
        var authentication = new AtomicReference<String>();
        var output = new AtomicReference<>(answer("SNAPSHOT_AND_INCREMENTAL", "USE_EXISTING").toString());
        var stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stub.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                authentication.set(exchange.getRequestHeaders().getFirst("Authorization"));
                body.set(Model.JSON.readTree(exchange.getRequestBody()));
                var response = Model.JSON.createObjectNode();
                response.putArray("choices").addObject().put("finish_reason", "stop")
                        .putObject("message").put("content", output.get());
                byte[] encoded = response.toString().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, encoded.length);
                exchange.getResponseBody().write(encoded);
            }
        });
        stub.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + stub.getAddress().getPort() + "/v1/chat/completions");
            var agent = new WorkspaceAdvice(new OpenAiAdviceProvider(endpoint, "fixture-model", "private-service-key"));
            var inspector = inspector(new AtomicInteger());
            agent.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {});
            assertEquals("Bearer private-service-key", authentication.get());
            assertFalse(body.get().get("store").booleanValue());
            var sent = Model.JSON.readTree(body.get().get("messages").get(1).get("content").textValue());
            assertEquals("MYSQL", sent.get("sourceProduct").textValue());
            assertEquals("POSTGRESQL", sent.get("sinkProduct").textValue());
            assertEquals(0, sent.get("signals").size());
            assertFalse(body.get().toString().contains(SOURCE_ID));
            assertFalse(body.get().toString().contains(PRIVATE_EVIDENCE));
            assertFalse(body.get().toString().contains("private-service-key"));

            output.set("""
                    {"syncMode":"SNAPSHOT_AND_INCREMENTAL","syncMode":"SNAPSHOT_ONLY",
                     "businessStructurePolicy":"USE_EXISTING","tips":[]}
                    """);
            assertEquals("WORKSPACE_ADVICE_MODEL_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> agent.propose(input("DRAFT"), ADMIN, EXECUTOR, inspector, () -> {})).getMessage());
        } finally {
            stub.stop(0);
        }
    }

    private static WorkspaceAdvice.Inspector inspector(AtomicInteger rechecks) {
        return new WorkspaceAdvice.Inspector() {
            @Override public WorkspaceAdvice.Observation inspect(WorkspaceAdvice.Reference ref, ConnectionRegistry.Role role, boolean preflight) {
                if (role == ConnectionRegistry.Role.SOURCE) {
                    assertEquals(SOURCE_ID, ref.id());
                    var checks = List.of(new ConnectionRoleChecks.Check("MYSQL_GTID", ConnectionRoleChecks.Status.FAILED,
                                    PRIVATE_EVIDENCE, "raw-log"),
                            new ConnectionRoleChecks.Check("private-field", ConnectionRoleChecks.Status.FAILED,
                                    PRIVATE_EVIDENCE, "raw-log"));
                    return new WorkspaceAdvice.Observation(TargetProduct.MYSQL, preflight ? checks : List.of());
                }
                assertEquals(SINK_ID, ref.id());
                return new WorkspaceAdvice.Observation(TargetProduct.POSTGRESQL, List.of());
            }
            @Override public void recheck(WorkspaceAdvice.Reference ref, ConnectionRegistry.Role role) {
                rechecks.incrementAndGet();
            }
        };
    }

    private static ObjectNode input(String intent) {
        var document = Model.JSON.createObjectNode().put("intent", intent).put("consent", true)
                .put("destinationStructure", "EXISTING");
        document.putObject("source").put("id", SOURCE_ID).put("revision", "12345678-1234-1234-1234-123456789012");
        document.putObject("sink").put("id", SINK_ID).put("revision", "11111111-1111-1111-1111-111111111111");
        return document;
    }

    private static ObjectNode answer(String mode, String policy) {
        var response = Model.JSON.createObjectNode().put("syncMode", mode).put("businessStructurePolicy", policy);
        response.putArray("tips").add("REVIEW_CAPTURE_CONFIGURATION");
        return response;
    }
}
