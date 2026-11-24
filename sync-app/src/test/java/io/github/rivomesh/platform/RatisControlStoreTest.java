package io.github.rivomesh.platform;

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
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.*;
import static org.junit.jupiter.api.Assertions.*;

class RatisControlStoreTest {
    @TempDir Path directory;

    @Test
    void commitsResourceClaimsWithOwnershipAndKeepsThemAfterRestoringASnapshot() throws Exception {
        var peer = peers(1).getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        Path data = directory.resolve("resources");
        String target = "t".repeat(43), source = "s".repeat(43), metadata = "m".repeat(43);
        var original = reservation("original", Map.of(target, 1, source, 4, metadata, 2));
        var targetConflict = reservation("competing", Map.of(target, 2));
        var sourceConflict = reservation("source", Map.of(source, 4));
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            assertEquals(Status.APPLIED, store.mutate(original).status());
            assertEquals(Status.DESTINATION_OVERLAP, store.mutate(targetConflict).status());
            assertEquals(Status.SOURCE_SERVER_ID_IN_USE, store.mutate(sourceConflict).status());
            assertEquals(new Value(0, null), store.value(targetConflict.changes().getFirst().key()));
            assertEquals(Status.APPLIED, store.mutate(reservation("shared-meta", Map.of(metadata, 2))).status());
            await(() -> snapshot(data) != null);
        }
        Files.delete(data.resolve(group.getGroupId().getUuid().toString()).resolve("control-projection/state.mv.db"));
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            assertEquals(Status.DESTINATION_OVERLAP, store.mutate(reservation("replacement", Map.of(target, 1))).status());
            assertEquals(Status.SOURCE_SERVER_ID_IN_USE, store.mutate(sourceConflict).status());
            assertEquals("original", store.value(original.changes().getFirst().key()).value());
        }
    }

    @Test
    void addsUnconfiguredPeersAndRemovesVotersWithCompareAndSet() throws Exception {
        var endpoints = peers(5);
        var seeds = RaftGroup.valueOf(RaftGroupId.randomId(), endpoints.getFirst());
        var members = new ArrayList<RatisControlStore>();
        try {
            var original = new RatisControlStore(directory.resolve("members-0"), seeds, endpoints.getFirst(), 1000);
            members.add(original);
            await(original::leader);
            var request = new Mutation(UUID.randomUUID(), "membership/retained-state", 0, "before-expansion");
            Result before = original.mutate(request);

            for (int size = 2; size <= endpoints.size(); size++) {
                var candidate = RatisControlStore.joining(directory.resolve("members-" + (size - 1)),
                        seeds, endpoints.get(size - 1), 1000, null);
                members.add(candidate);
                assertTrue(candidate.voterConfiguration().voters().isEmpty());
                assertFalse(candidate.leader());
                var expected = List.copyOf(endpoints.subList(0, size));
                original.replaceVoters(endpoints.subList(0, size - 1), expected);
                await(() -> candidate.appliedIndex() >= before.revision());
                await(() -> hasVoters(candidate, expected));
                assertEquals(before, candidate.mutate(request));
                if (size == 3) {
                    assertThrows(IOException.class, () -> original.replaceVoters(endpoints.subList(0, 2), endpoints.subList(0, 1)));
                }
            }

            for (int size = endpoints.size(); size > 3; size--) {
                var expected = List.copyOf(endpoints.subList(0, size - 1));
                original.replaceVoters(endpoints.subList(0, size), expected);
                await(() -> hasVoters(original, expected));
                close(members, size - 1);
            }
            close(members, 2);
            assertEquals("before-expansion", original.value(request.changes().getFirst().key()).value());
            assertEquals(Status.APPLIED, original.mutate(new Mutation(UUID.randomUUID(), "membership/new-write", 0, "confirmed")).status());
        } finally {
            for (int i = members.size() - 1; i >= 0; i--) close(members, i);
        }
    }

    private static boolean hasVoters(RatisControlStore store, List<RaftPeer> expected) throws IOException {
        try {
            return new java.util.HashSet<>(store.voterConfiguration().voters()).equals(new java.util.HashSet<>(expected));
        } catch (IOException pending) {
            if (!"CONTROL_VOTER_CONFIGURATION_PENDING".equals(pending.getMessage())) throw pending;
            return false;
        }
    }

    private static Mutation reservation(String task, Map<String, Integer> claims) {
        return new Mutation(UUID.randomUUID(), List.of(new Change("owners/" + task, 0, task)),
                new ResourcePlan(AuditStore.hash(task), claims));
    }

    @Test
    void acceptsAFullResourcePlanAndChecksItsLastClaim() throws Exception {
        var peer = peers(1).getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        var claims = new HashMap<String, Integer>();
        for (int i = 0; i < TaskResourceClaims.MAX_PLAN; i++) claims.put(String.format(Locale.ROOT, "%043d", i), 1);
        try (var store = new RatisControlStore(directory.resolve("full-plan"), group, peer, 1000)) {
            await(store::leader);
            assertEquals(Status.APPLIED, store.mutate(reservation("wide", claims)).status());
            var last = String.format(Locale.ROOT, "%043d", TaskResourceClaims.MAX_PLAN - 1);
            assertEquals(Status.DESTINATION_OVERLAP, store.mutate(reservation("rival", Map.of(last, 1))).status());
        }
    }

    @Test
    void restoresMetadataAndIdempotentReceiptsFromSnapshot() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        Mutation create = new Mutation(UUID.randomUUID(), "settings/oidc", 0, "disabled");
        Result saved;
        Path data = directory.resolve("single");
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            saved = store.mutate(create);
            assertEquals(Status.APPLIED, saved.status());
            assertEquals(saved, store.mutate(create));
            assertEquals(Status.REVISION_MISMATCH, store.mutate(
                    new Mutation(UUID.randomUUID(), create.changes().getFirst().key(), 0, "different")).status());
            await(() -> snapshot(data) != null);
        }
        Path projection = data.resolve(group.getGroupId().getUuid().toString()).resolve("control-projection");
        Files.delete(projection.resolve("state.mv.db"));
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            assertEquals(new Value(saved.revision(), create.changes().getFirst().value()), store.value(create.changes().getFirst().key()));
            assertEquals(saved, store.mutate(create));
            assertEquals(Status.REQUEST_ID_CONFLICT, store.mutate(
                    new Mutation(create.requestId(), create.changes().getFirst().key(), saved.revision(), "different")).status());
            Result updated = store.mutate(new Mutation(UUID.randomUUID(), create.changes().getFirst().key(), saved.revision(), "enabled"));
            assertEquals(Status.APPLIED, updated.status());
            assertEquals(new Value(updated.revision(), "enabled"), store.value(create.changes().getFirst().key()));
        }
    }

    @Test
    void appliesAllRevisionsTogetherAndScansOneOrderedPage() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        try (var store = new RatisControlStore(directory.resolve("batch"), group, peer, 1000)) {
            await(store::leader);
            var changes = List.of(new Change("registry/nodes/b", 0, "b"), new Change("registry/nodes/a", 0, "a"));
            var batch = new Mutation(UUID.randomUUID(), changes);
            Result saved = store.mutate(batch);
            assertEquals(Status.APPLIED, saved.status());
            assertEquals(saved, store.mutate(batch));
            var rejected = new Mutation(UUID.randomUUID(), List.of(
                    new Change("registry/nodes/c", 0, "c"), new Change("registry/nodes/a", 0, "lost")));
            assertEquals(Status.REVISION_MISMATCH, store.mutate(rejected).status());
            assertEquals(new Value(0, null), store.value("registry/nodes/c"));
            store.mutate(new Mutation(UUID.randomUUID(), "registry/nodes-old", 0, "excluded"));
            assertEquals(List.of(new Item("registry/nodes/a", new Value(saved.revision(), "a"))),
                    store.scan("registry/nodes/", "", 1));
            assertEquals(List.of(new Item("registry/nodes/b", new Value(saved.revision(), "b"))),
                    store.scan("registry/nodes/", "registry/nodes/a", 2));
        }
    }

    @Test
    void nodeHeartbeatUsesItsExpectedRevisionWithoutStoringACommandReceipt() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        try (var store = new RatisControlStore(directory.resolve("heartbeat"), group, peer, 1000)) {
            String key = "registry/nodes/node-0";
            var original = new Mutation(java.util.UUID.randomUUID(), key, 0, "registered");
            var registered = store.mutate(original);
            assertEquals(Status.APPLIED, registered.status());
            var heartbeat = Mutation.heartbeat(new Change(key, registered.revision(), "renewed"));
            var renewal = store.mutate(heartbeat);
            assertEquals(Status.APPLIED, renewal.status());
            assertEquals(Status.REVISION_MISMATCH, store.mutate(heartbeat).status());
            assertEquals("renewed", store.value(key).value());
            assertEquals(registered, store.mutate(original));
        }
    }

    @Test
    void replaysCommittedEntriesAfterLosingLocalProjection() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        Path data = directory.resolve("replay");
        Result accepted;
        try (var store = new RatisControlStore(data, group, peer, 1000)) {
            await(store::leader);
            accepted = store.mutate(new Mutation(UUID.randomUUID(), "cluster/name", 0, "example"));
        }
        assertNull(snapshot(data));
        Files.delete(data.resolve(group.getGroupId().getUuid().toString()).resolve("control-projection/state.mv.db"));
        try (var store = new RatisControlStore(data, group, peer, 1000)) {
            await(store::leader);
            assertEquals(new Value(accepted.revision(), "example"), store.value("cluster/name"));
        }
    }

    @Test
    void refusesToOpenADataDirectoryUnderAnotherMemberOrGroup() throws Exception {
        var peers = peers(2);
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        Path data = directory.resolve("identity");
        try (var store = new RatisControlStore(data, group, peers.getFirst(), 1000)) {
            assertNotNull(store);
        }
        assertEquals("CONTROL_RAFT_STORAGE_IDENTITY_MISMATCH", assertThrows(IOException.class,
                () -> new RatisControlStore(data, group, peers.getLast(), 1000)).getMessage());
        var otherGroup = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        assertEquals("CONTROL_RAFT_STORAGE_IDENTITY_MISMATCH", assertThrows(IOException.class,
                () -> new RatisControlStore(data, otherGroup, peers.getFirst(), 1000)).getMessage());
    }

    @Test
    void rejectsCorruptSnapshotInsteadOfRewinding() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        Path data = directory.resolve("corrupt");
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            store.mutate(new Mutation(UUID.randomUUID(), "cluster/name", 0, "example"));
            store.mutate(new Mutation(UUID.randomUUID(), "cluster/mode", 0, "example"));
            await(() -> snapshot(data) != null);
        }
        Path snapshot = snapshot(data);
        assertNotNull(snapshot);
        Files.writeString(snapshot, "truncated archive");
        IOException failure = assertThrows(IOException.class, () -> {
            try (var store = new RatisControlStore(data, group, peer, 2)) {
                store.value("cluster/name");
            }
        });
        assertTrue(java.util.stream.Stream.iterate((Throwable) failure, error -> error != null, Throwable::getCause)
                .anyMatch(error -> "CONTROL_SNAPSHOT_CHECKSUM_INVALID".equals(error.getMessage())));
    }

    @Test
    void rejectsAnOlderSnapshotIfTheLatestRequiredOneIsRemoved() throws Exception {
        RaftPeer peer = peers(1).getFirst();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        Path data = directory.resolve("incomplete");
        Path first;
        try (var store = new RatisControlStore(data, group, peer, 2)) {
            await(store::leader);
            store.mutate(new Mutation(UUID.randomUUID(), "cluster/name", 0, "before"));
            await(() -> snapshot(data) != null);
            first = snapshot(data);
            store.mutate(new Mutation(UUID.randomUUID(), "cluster/mode", 0, "after"));
            store.mutate(new Mutation(UUID.randomUUID(), "cluster/scope", 0, "after"));
            await(() -> snapshot(data) != null && !snapshot(data).equals(first));
        }
        Path required = snapshot(data);
        Files.delete(required);
        assertNotNull(snapshot(data));
        IOException failure = assertThrows(IOException.class, () -> {
            try (var store = new RatisControlStore(data, group, peer, 2)) {
                store.value("cluster/name");
            }
        });
        assertTrue(java.util.stream.Stream.iterate((Throwable) failure, error -> error != null, Throwable::getCause)
                .anyMatch(error -> "CONTROL_SNAPSHOT_MISSING".equals(error.getMessage())));
    }

    @Test
    void replacesLeaderAndRejectsWritesWithoutMajority() throws Exception {
        List<RaftPeer> peers = peers(3);
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var stores = new ArrayList<RatisControlStore>();
        try {
            for (int i = 0; i < peers.size(); i++) {
                stores.add(new RatisControlStore(directory.resolve("node-" + i), group, peers.get(i), 4));
            }
            await(() -> leader(stores) >= 0);
            int firstLeader = leader(stores);
            var create = new Mutation(UUID.randomUUID(), "cluster/name", 0, "original");
            Result result = stores.get(firstLeader).mutate(create);
            assertEquals(Status.APPLIED, result.status());
            // Ratis excludes blank voters from elections once the candidate has a commit.
            for (var member : stores) {
                await(() -> member.appliedIndex() >= result.revision());
            }
            close(stores, firstLeader);
            await(() -> leader(stores) >= 0);
            int secondLeader = leader(stores);
            assertNotEquals(firstLeader, secondLeader);
            assertEquals(result, stores.get(secondLeader).mutate(create));
            var update = new Mutation(UUID.randomUUID(), create.changes().getFirst().key(), result.revision(), "after-election");
            Result updated = stores.get(secondLeader).mutate(update);
            assertEquals(Status.APPLIED, updated.status());
            int other = 3 - firstLeader - secondLeader;
            close(stores, other);
            var blocked = new Mutation(UUID.randomUUID(), create.changes().getFirst().key(), updated.revision(), "uncertain");
            assertThrows(IOException.class, () -> stores.get(secondLeader).mutate(blocked));
            assertThrows(IOException.class, () -> stores.get(secondLeader).value(create.changes().getFirst().key()));
            // A timed-out request may have reached the old leader. Repeating the same ID
            // after restoring the majority resolves its outcome without applying twice.
            stores.set(other, new RatisControlStore(directory.resolve("node-" + other), group, peers.get(other), 4));
            await(() -> leader(stores) >= 0);
            var recovered = stores.get(leader(stores));
            Result confirmed = recovered.mutate(blocked);
            assertEquals(Status.APPLIED, confirmed.status());
            assertEquals(confirmed, recovered.mutate(blocked));
            assertEquals(new Value(confirmed.revision(), "uncertain"), recovered.value(create.changes().getFirst().key()));
        } finally {
            for (int i = 0; i < stores.size(); i++) {
                close(stores, i);
            }
        }
    }

    @Test
    void aLaggingPeerInstallsSnapshotAndCanServeTheSameStateAfterRestart() throws Exception {
        List<RaftPeer> peers = peers(3);
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        Path aDirectory = directory.resolve("a");
        Path bDirectory = directory.resolve("b");
        Path followerDirectory = directory.resolve("lagging");
        Result latest;
        String key = "settings/large";
        String payload = "a".repeat(190_000);
        try (var a = new RatisControlStore(aDirectory, group, peers.get(0), 4);
             var b = new RatisControlStore(bDirectory, group, peers.get(1), 4)) {
            await(() -> a.leader() || b.leader());
            var leader = a.leader() ? a : b;
            long revision = 0;
            for (int i = 0; i < 18; i++) {
                Result result = leader.mutate(new Mutation(UUID.randomUUID(), key, revision, payload + i));
                assertEquals(Status.APPLIED, result.status());
                revision = result.revision();
            }
            var lastRequest = new Mutation(UUID.randomUUID(), key, revision, "final");
            latest = leader.mutate(lastRequest);
            assertEquals(Status.APPLIED, latest.status());
            Path leaderDirectory = a.leader() ? aDirectory : bDirectory;
            await(() -> snapshot(leaderDirectory) != null);
            try (var follower = new RatisControlStore(followerDirectory, group, peers.get(2), 1000)) {
                await(() -> snapshot(followerDirectory) != null);
                assertEquals(new Value(latest.revision(), "final"), follower.value(key));
                assertEquals(latest, follower.mutate(lastRequest));
            }
            Path projection = followerDirectory.resolve(group.getGroupId().getUuid().toString())
                    .resolve("control-projection/state.mv.db");
            Files.delete(projection);
            try (var restarted = new RatisControlStore(followerDirectory, group, peers.get(2), 1000)) {
                assertEquals(new Value(latest.revision(), "final"), restarted.value(key));
            }
        }
    }

    private static Path snapshot(Path data) throws IOException {
        try (var files = Files.walk(data)) {
            return files.filter(path -> path.getFileName().toString().matches("snapshot\\.[0-9]+_[0-9]+"))
                    .max(java.util.Comparator.comparingLong(path -> Long.parseLong(path.toString()
                            .substring(path.toString().lastIndexOf('_') + 1)))).orElse(null);
        }
    }

    private static List<RaftPeer> peers(int count) throws IOException {
        List<RaftPeer> peers = new ArrayList<>();
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                var socket = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
                sockets.add(socket);
                peers.add(RaftPeer.newBuilder().setId("node-" + i)
                        .setAddress("127.0.0.1:" + socket.getLocalPort()).build());
            }
        } finally {
            for (var socket : sockets) {
                socket.close();
            }
        }
        return peers;
    }

    private static int leader(List<RatisControlStore> stores) throws IOException {
        for (int i = 0; i < stores.size(); i++) {
            var store = stores.get(i);
            if (store != null && store.leader()) {
                return i;
            }
        }
        return -1;
    }

    private static void close(List<RatisControlStore> stores, int index) throws IOException {
        var previous = stores.set(index, null);
        if (previous != null) {
            previous.close();
        }
    }

    @FunctionalInterface
    private interface Check { boolean ready() throws Exception; }

    private static void await(Check check) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!check.ready()) {
            if (System.nanoTime() >= deadline) {
                fail("Raft did not reach the expected state");
            }
            Thread.sleep(50);
        }
    }
}
