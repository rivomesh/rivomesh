package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RatisConnectionBindingsTest {
    private static final String CONNECTION = "warehouse";
    private static final String STORE_KEY = "connections/" + CONNECTION;
    private static final String ENDPOINT = "jdbc:postgresql://database.example:5432/warehouse";
    private static final String BASE_CREDENTIAL = "synthetic-base-credential";
    private static final String SOURCE_CREDENTIAL = "synthetic-source-credential";
    private static final String SINK_CREDENTIAL = "synthetic-sink-credential";
    private static final String ROTATED_CREDENTIAL = "synthetic-rotated-source-credential";

    @TempDir Path directory;

    @Test
    @Timeout(20)
    void resolvesAndRebindsExactRoleCredentialsAcrossRatisControllers() throws Exception {
        var peers = loopbackPeers();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        String key = Base64.getEncoder().encodeToString(new byte[32]);
        try (var first = new RatisControlStore(directory.resolve("first"), group, peers.getFirst(), 1000);
             var second = new RatisControlStore(directory.resolve("second"), group, peers.getLast(), 1000)) {
            await(() -> first.leader() || second.leader());
            boolean firstLeader = first.leader();
            var leader = firstLeader ? first : second;
            var follower = firstLeader ? second : first;
            try (var creator = registry(leader, key); var observer = registry(follower, key)) {
                var create = Model.JSON.createObjectNode().put("id", CONNECTION).put("name", "Warehouse")
                        .put("product", "POSTGRESQL").put("endpoint", ENDPOINT)
                        .put("username", "shared_login").put("credential", BASE_CREDENTIAL);
                var roles = create.putObject("roles");
                roles.putObject("SOURCE").put("username", "capture_login").put("credential", SOURCE_CREDENTIAL);
                roles.putObject("SINK").put("username", "writer_login").put("credential", SINK_CREDENTIAL);
                var created = creator.save(null, create);
                String initialRevision = created.get("revision").toString();
                assertEquals(created, observer.get(CONNECTION));
                assertPrivate(Model.JSON.writeValueAsString(observer.get(CONNECTION)));

                var confirmedCiphertext = leader.value(STORE_KEY);
                await(() -> follower.appliedIndex() >= confirmedCiphertext.revision());
                assertEquals(confirmedCiphertext, follower.appliedValueHint(STORE_KEY));
                assertTrue(confirmedCiphertext.value().startsWith("v1."));
                assertPrivate(confirmedCiphertext.value());
                byte[] wrongKey = new byte[32];
                wrongKey[0] = 1;
                var unrelatedCipher = cipher(Base64.getEncoder().encodeToString(wrongKey));
                assertThrows(TaskService.Conflict.class, () -> unrelatedCipher.open(STORE_KEY, confirmedCiphertext.value()));

                String account = "a".repeat(64);
                assertTrue(observer.statusPage(account, "", 10, null).connections().isEmpty());
                var grant = Model.JSON.createObjectNode().putNull("expectedRevision");
                grant.putArray("connections").add(CONNECTION);
                var access = creator.grantStatus(account, grant);
                assertEquals(access, observer.statusAccess(account));
                var status = observer.statusPage(account, "", 10, null).connections().getFirst();
                assertEquals(CONNECTION, status.get("id"));
                assertFalse(status.containsKey("endpoint"));
                assertFalse(status.containsKey("username"));
                assertEquals(initialRevision, observer.get(CONNECTION).get("revision"));
                var revoke = Model.JSON.createObjectNode().put("expectedRevision", access.revision());
                revoke.putArray("connections");
                observer.grantStatus(account, revoke);
                assertTrue(creator.statusPage(account, "", 10, null).connections().isEmpty());
                assertEquals("CONNECTION_STATUS_ACCESS_CHANGED", assertThrows(TaskService.Conflict.class,
                        () -> creator.grantStatus(account, grant)).getMessage());

                var pinned = observer.binding(CONNECTION, initialRevision);
                assertEquals("capture_login", pinned.forRole(SOURCE).username());
                assertEquals(SOURCE_CREDENTIAL, pinned.forRole(SOURCE).credential());
                assertEquals("writer_login", pinned.forRole(SINK).username());
                assertEquals(SINK_CREDENTIAL, pinned.forRole(SINK).credential());

                var draft = Model.JSON.readTree("""
                        {"formatVersion":1,"pipelineId":"reporting","source":{"type":"POSTGRESQL","database":"warehouse"},
                         "databases":["business"],"journal":{"mode":"LOCAL","path":"existing-journal"},
                         "targets":[{"id":"analytics","product":"POSTGRESQL",
                                     "metadataSchema":"existing_receipts","mappings":{"business":"analytics"}}]}
                        """);
                var bindings = sourceBinding(initialRevision);
                bindings.putObject("targets").set("analytics", pin(initialRevision, SINK));
                var materialized = ConnectionTaskBindings.materialize(draft, bindings, observer);
                assertEquals(SOURCE_CREDENTIAL, materialized.at("/source/password").textValue());
                assertEquals(SINK_CREDENTIAL, materialized.at("/targets/0/password").textValue());
                assertEquals(initialRevision, materialized.at("/connectionBindings/source/revision").textValue());
                assertEquals(initialRevision, materialized.at("/connectionBindings/targets/analytics/revision").textValue());

                var change = Model.JSON.createObjectNode().put("name", "Rotated Warehouse").put("endpoint", ENDPOINT)
                        .put("username", "shared_login").put("expectedRevision", initialRevision);
                var updatedRoles = change.putObject("roles");
                updatedRoles.putObject("SOURCE").put("credential", ROTATED_CREDENTIAL);
                updatedRoles.putObject("SINK");
                String latest = observer.save(CONNECTION, change).get("revision").toString();
                assertNotEquals(initialRevision, latest);
                assertPrivate(Model.JSON.writeValueAsString(creator.get(CONNECTION)));
                assertEquals("CONNECTION_REVISION_CHANGED", assertThrows(TaskService.Conflict.class,
                        () -> creator.binding(CONNECTION, initialRevision)).getMessage());
                assertEquals("CONNECTION_REVISION_CHANGED", assertThrows(TaskService.Conflict.class,
                        () -> ConnectionTaskBindings.rebind(materialized, sourceBinding(initialRevision), creator)).getMessage());

                var rebound = ConnectionTaskBindings.rebind(materialized, sourceBinding(latest), creator);
                assertEquals(ROTATED_CREDENTIAL, rebound.at("/source/password").textValue());
                assertEquals(SINK_CREDENTIAL, rebound.at("/targets/0/password").textValue());
                assertEquals(latest, rebound.at("/connectionBindings/source/revision").textValue());
                assertEquals(materialized.at("/connectionBindings/targets"), rebound.at("/connectionBindings/targets"));
                assertEquals(materialized.path("journal"), rebound.path("journal"));
                assertEquals(materialized.path("targets"), rebound.path("targets"));
                var sanitized = new ConfigurationDocuments().redact(rebound, "reporting", "task-revision");
                assertTrue(sanitized.at("/source/password").isObject());
                assertTrue(sanitized.at("/targets/0/password").isObject());
                assertPrivate(Model.JSON.writeValueAsString(sanitized));
            }
        }
    }

    private static ConnectionRegistry registry(RatisControlStore store, String key) {
        return new ConnectionRegistry(null, store, cipher(key), () -> {});
    }

    private static ControlCipher cipher(String key) {
        return new ControlCipher(key, "cw05-fixture", "connections");
    }

    private static ObjectNode sourceBinding(String revision) {
        var binding = Model.JSON.createObjectNode();
        binding.set("source", pin(revision, SOURCE));
        return binding;
    }

    private static ObjectNode pin(String revision, ConnectionRegistry.Role role) {
        return Model.JSON.createObjectNode().put("id", CONNECTION).put("revision", revision).put("role", role.name());
    }

    private static void assertPrivate(String output) {
        for (String secret : List.of(BASE_CREDENTIAL, SOURCE_CREDENTIAL, SINK_CREDENTIAL, ROTATED_CREDENTIAL)) {
            assertFalse(output.contains(secret));
        }
    }

    private static List<RaftPeer> loopbackPeers() throws IOException {
        InetAddress loopback = InetAddress.getByName("127.0.0.1");
        try (var first = new ServerSocket(0, 10, loopback); var second = new ServerSocket(0, 10, loopback)) {
            return List.of(peer("controller-a", first), peer("controller-b", second));
        }
    }

    private static RaftPeer peer(String id, ServerSocket socket) {
        return RaftPeer.newBuilder().setId(id).setAddress("127.0.0.1:" + socket.getLocalPort()).build();
    }

    @FunctionalInterface
    private interface State {
        boolean reached() throws IOException;
    }

    private static void await(State state) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        do {
            if (state.reached()) return;
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Ratis did not reach the expected fixture state");
    }
}
