package io.github.rivomesh.platform;

import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import io.github.rivomesh.Model;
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
    void legacyConnectionNeedsNoSeparateWorkspaceGrant() throws Exception {
        var peer = peers(1).getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        var cipher = new ControlCipher(java.util.Base64.getEncoder().encodeToString(new byte[32]),"test","registry");
        var row = new ConnectionRegistry.Definition("events","rev","events","KAFKA","local","","","t","t",null,
                Map.of(ConnectionRegistry.Role.SOURCE,new ConnectionRegistry.RoleSettings(null,null,null,null,null,Map.of())));
        String key = "connections/events";
        String original = SavedConnectionV1.encode(row);
        try (var store = new RatisControlStore(directory.resolve("access"),group,peer,20);
             var registry = new ConnectionRegistry(directory,store,cipher,()->{})) {
            await(store::leader);
            assertEquals(Status.APPLIED,store.mutate(new Mutation(UUID.randomUUID(),
                    List.of(new Change(key,0,cipher.seal(key,original))))).status());
            var saved=registry.jdbcBinding("events","rev");
            assertNull(saved.workspaceAccess());
            assertTrue(WorkspaceReadAccess.operations(saved).contains(WorkspaceReadAccess.DIRECTORY));
            assertFalse(registry.page("",1).connections().getFirst().containsKey("workspaceRead"));
        }
    }

    @Test
    void executionPolicySurvivesExactlyTheRaftMajorityForOneThroughFiveVoters() throws Exception {
        var administrator = new AccessControl.Principal("admin", PlatformConfig.Role.ADMIN, null);
        for (int voters = 1; voters <= 5; voters++) {
            var members = peers(voters);
            var group = RaftGroup.valueOf(RaftGroupId.randomId(), members);
            var stores = new ArrayList<RatisControlStore>();
            Path groupDirectory = directory.resolve("execution-" + voters);
            try {
                for (var member : members) {
                    stores.add(new RatisControlStore(groupDirectory.resolve(member.getId().toString()), group, member, 1000));
                }
                await(() -> leader(stores) >= 0);
                var policy = new RatisExecutionPolicy(stores.get(leader(stores)), "fixture");
                var stop = Model.JSON.createObjectNode().put("action", "STOP_ALL").put("expectedRevision", "0");
                var receipt = policy.change(stop, "stop_all_test", administrator);
                long revision = Long.parseLong((String) receipt.get("revision"));
                for (var store : stores) await(() -> store.appliedIndex() >= revision);

                int failures = (voters - 1) / 2;
                for (int lost = 0; lost < failures; lost++) close(stores, lost);
                await(() -> leader(stores) >= 0);
                var survivor = new RatisExecutionPolicy(stores.get(leader(stores)), "fixture");
                assertEquals(receipt, survivor.change(stop, "stop_all_test", administrator));
                assertEquals(RatisExecutionPolicy.CLUSTER_STOPPED, survivor.read().policy().hold("node-0"));
                var resume = Model.JSON.createObjectNode().put("action", "RESUME_ALL").put("expectedRevision", Long.toString(revision));
                assertThrows(TaskService.Conflict.class, () -> survivor.change(resume, "stop_all_test", administrator));

                close(stores, failures);
                if (voters > 1) {
                    var minority = new RatisExecutionPolicy(stores.get(failures + 1), "fixture");
                    assertThrows(IOException.class, () -> minority.change(resume, "resume_all_test", administrator));
                }
                var restoredMember = members.get(failures);
                stores.set(failures, new RatisControlStore(groupDirectory.resolve(restoredMember.getId().toString()), group,
                        restoredMember, 1000));
                await(() -> leader(stores) >= 0);
                var recovered = new RatisExecutionPolicy(stores.get(leader(stores)), "fixture");
                assertEquals(receipt, recovered.change(stop, "stop_all_test", administrator));
                var scoped = new AccessControl.Principal("scoped", PlatformConfig.Role.ADMIN, List.of("one"));
                assertThrows(SecurityException.class, () -> recovered.change(resume, "resume_all_test", scoped));
                assertEquals("COMMITTED", recovered.change(resume, "resume_all_test", administrator).get("status"));
                assertFalse(recovered.read().policy().stopped());
                System.out.println("PASS " + voters + " execution voters at majority boundary");
            } finally {
                for (int index = 0; index < stores.size(); index++) close(stores, index);
            }
        }
    }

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
    void physicalResourceReadChecksBothAppliedReservationTablesAndExcludesTheTaskItself() throws Exception {
        var peer=peers(1).getFirst();
        var group=RaftGroup.valueOf(RaftGroupId.randomId(),peer);
        String topic="A".repeat(43), owner=AuditStore.hash("resource-owner"), request=AuditStore.hash("reservation");
        var rival=new PhysicalClaim(topic,AuditStore.hash("rival"));
        var self=new PhysicalClaim(topic,owner);
        try(var store=new RatisControlStore(directory.resolve("physical-claim-review"),group,peer,1000)){
            await(store::leader);
            assertFalse(topicOccupied(store,rival));
            var staged=new ResourcePlan(owner,Map.of(topic,1),new MaintenanceClaims(request,false));
            var installed=store.mutate(new Mutation(UUID.randomUUID(),List.of(new Change("operation/pending",0,"staged")),staged));
            assertEquals(Status.APPLIED,installed.status());
            assertTrue(topicOccupied(store,rival));
            assertFalse(topicOccupied(store,self));
            var settled=new ResourcePlan(owner,Map.of(topic,1),new MaintenanceClaims(request,true));
            assertEquals(Status.APPLIED,store.mutate(new Mutation(UUID.randomUUID(),
                    List.of(new Change("operation/pending",installed.revision(),"settled")),settled)).status());
            assertTrue(topicOccupied(store,rival));
            assertFalse(topicOccupied(store,self));
        }
    }

    private static boolean topicOccupied(RatisControlStore store,PhysicalClaim claim) throws Exception {
        return store.physicalClaimOccupied(claim,System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(3));
    }

    @Test void successfulHashReshapeReleasesOnlyOldBusinessClaimsInItsOwnReservation() throws Exception {
        var peer = peers(1).getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        String task = "reshape", owner = AuditStore.hash(task), request = AuditStore.hash("reshape-request");
        String retired = "A".repeat(43), retained = "B".repeat(43), future = "C".repeat(43);
        String historic = "D".repeat(43), mixed = "E".repeat(43), other = "F".repeat(43);
        var initial = Map.of(retired, 1, retained, 1, historic, 1, mixed, 3, other, 1);
        var staged = new ResourcePlan(owner, Map.of(retired, 1, retained, 1, future, 1, mixed, 3),
                new MaintenanceClaims(request, false));
        var separate = new ResourcePlan(owner, Map.of(other, 1), new MaintenanceClaims(AuditStore.hash("other-request"), false));
        var settled = new ResourcePlan(owner, Map.of(retained, 1, future, 1), new MaintenanceClaims(request, true, true));
        String key = "operation/reshape";
        String rival = AuditStore.hash("new-owner");
        try (var store = new RatisControlStore(directory.resolve("retired-hash-claim"), group, peer, 1000)) {
            await(store::leader);
            assertEquals(Status.APPLIED, store.mutate(reservation(task, initial)).status());
            assertEquals(Status.APPLIED, store.mutate(new Mutation(UUID.randomUUID(),
                    List.of(new Change("operation/other", 0, "staged")), separate)).status());
            var installed = store.mutate(new Mutation(UUID.randomUUID(), List.of(new Change(key, 0, "staged")), staged));
            assertEquals(Status.APPLIED, installed.status());
            assertEquals(Status.REVISION_MISMATCH, store.mutate(new Mutation(UUID.randomUUID(),
                    List.of(new Change(key, 0, "finished")), settled)).status());
            assertTrue(topicOccupied(store, new PhysicalClaim(retired, rival)));
            assertEquals(Status.APPLIED, store.mutate(new Mutation(UUID.randomUUID(),
                    List.of(new Change(key, installed.revision(), "finished")), settled)).status());
            assertFalse(topicOccupied(store, new PhysicalClaim(retired, rival)));
            for (String hash : List.of(retained, future, historic, mixed, other)) {
                assertTrue(topicOccupied(store, new PhysicalClaim(hash, rival)));
            }
            assertEquals(Status.APPLIED, store.mutate(reservation("new-owner", Map.of(retired, 1))).status());
        }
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
            store.mutate(new Mutation(UUID.randomUUID(), "registry/nodes0", 0, "excluded above the prefix"));
            assertEquals(List.of(new Item("registry/nodes/a", new Value(saved.revision(), "a"))),
                    store.scan("registry/nodes/", "", 1));
            var secondPage = List.of(new Item("registry/nodes/b", new Value(saved.revision(), "b")));
            assertEquals(secondPage, store.scan("registry/nodes/", "registry/nodes/a", 2));
            assertEquals(secondPage, store.appliedPageHint("registry/nodes/", "registry/nodes/a", 2));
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
            assertEquals(new Value(updated.revision(), "after-election"),
                    stores.get(secondLeader).appliedValueHint(create.changes().getFirst().key()));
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
