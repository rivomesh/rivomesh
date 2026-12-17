package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceNotificationsTest {
    @TempDir Path directory;

    private AccessControl.Principal member(String name, AccountGrants.Permission permission, String connection) {
        var grant = new AccountGrants.Grant(permission, AccountGrants.Scope.SELECTED, List.of(connection));
        return new AccessControl.Principal(name, PlatformConfig.Role.MEMBER, null, "v1", null,
                new AccountGrants.Effective(List.of(grant)), name);
    }

    @Test void rebuildFromSealedLedgerRespectsConnectionScopeAndSeparationOfDuties() throws Exception {
        var ledger = new WorkspaceWriteStore(directory.resolve("changes"), "local");
        for (var state : List.of("PROPOSED", "APPROVED", "REJECTED", "ROLLED_BACK")) {
            var id = UUID.randomUUID().toString();
            ledger.put("intent-orders!" + id, Map.of("id", id, "connectionId", "orders",
                    "proposer", Map.of("id","alice"), "state", state, "version", 1,
                    "proposedAt","2026-01-01T00:00:00Z", "expiresAt","2099-01-01T00:00:00Z",
                    "change",Map.of("operation","INSERT","values",Map.of("field","private-value"),"expected",Map.of())));
        }
        try (var connections = new ConnectionRegistry(directory, null, null, () -> {})) {
            var writes = new WorkspaceWrites(directory.resolve("changes"), "local", null, null, connections,
                    (id, login, secret) -> fail(), actor -> fail(), event -> fail());
            var review = writes.notifications(member("bob", WORKSPACE_WRITE_APPROVE, "orders"));
            assertEquals(1, review.size());
            var bob = member("bob", WORKSPACE_WRITE_APPROVE, "orders");
            var key = review.getFirst().id() + "@PROPOSED";
            var ack = Model.JSON.createArrayNode().add(key);
            writes.markRead(bob, ack);
            long revision = writes.inboxRevision();
            writes.markRead(bob, ack);
            assertEquals(revision, writes.inboxRevision());
            assertThrows(IllegalArgumentException.class, () -> writes.markRead(bob,
                    Model.JSON.createArrayNode().add(review.getFirst().id() + "@APPROVED")));
            var reopened = new WorkspaceWrites(directory.resolve("changes"), "local", null, null, connections,
                    (id, login, secret) -> fail(), actor -> fail(), event -> fail());
            assertTrue(reopened.readNotices(bob, reopened.notifications(bob)).contains(key));
            assertTrue(reopened.readNotices(member("carol", WORKSPACE_WRITE_APPROVE, "orders"), review).isEmpty());
            var north = new AccessControl.Principal(bob,AccountGrants.ResourceScope.EMPTY,
                    new TenantDirectory.SessionScope("north",TenantDirectory.Login.TOKEN,"rev"),bob.grants);
            var south = new AccessControl.Principal(bob,AccountGrants.ResourceScope.EMPTY,
                    new TenantDirectory.SessionScope("south",TenantDirectory.Login.TOKEN,"rev"),bob.grants);
            assertTrue(reopened.readNotices(north,review).isEmpty());
            assertTrue(reopened.markRead(north,ack).contains(key));
            assertTrue(writes.readNotices(north,review).contains(key));
            assertTrue(writes.readNotices(south,review).isEmpty());
            assertEquals(WorkspaceWrites.State.PROPOSED, review.getFirst().state());
            assertFalse(Model.JSON.writeValueAsString(review).contains("private-value"));
            assertTrue(writes.notifications(member("bob", WORKSPACE_WRITE_APPROVE, "unrelated")).isEmpty());
            assertTrue(writes.notifications(member("alice", WORKSPACE_WRITE_APPROVE, "orders")).isEmpty());
            assertEquals(3, writes.notifications(member("alice", WORKSPACE_WRITE_SUBMIT, "orders")).size());
        }
    }
}
