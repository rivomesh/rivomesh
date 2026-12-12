package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/** Majority-committed intent and replay for single-voter changes. */
final class RatisVoterMembership {
    static final String KEY = "registry/voter-membership";
    private final RatisControlStore store;
    private final RatisCommandAudit audit;

    record Voter(String id, String address, String certificateSha256) {
        Voter {
            if (id == null || !id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || certificateSha256 == null || !certificateSha256.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("CONTROL_VOTER_IDENTITY_INVALID");
            }
            ClusterConfig.Ratis.endpointPort(address);
        }

        RaftPeer raftPeer() {
            return RaftPeer.newBuilder().setId(RaftPeerId.valueOf(id)).setAddress(address).build();
        }
    }

    record Plan(String requestId, String voterId, Voter joining, String pairingDigest, String administrator) {
        Plan {
            if (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")
                    || voterId == null || !voterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || joining != null && (!joining.id().equals(voterId)
                            || pairingDigest == null || !pairingDigest.matches("[a-f0-9]{64}"))
                    || joining == null && pairingDigest != null
                    || administrator == null || !administrator.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
                throw new IllegalArgumentException("CONTROL_VOTER_CHANGE_INVALID");
            }
        }
    }

    record State(Map<String, Voter> voters, Map<String, String> retired, Plan pending) {
        State {
            if (voters == null || voters.isEmpty() || voters.size() > 1000) {
                throw new IllegalArgumentException("CONTROL_VOTERS_REQUIRED");
            }
            voters = java.util.Collections.unmodifiableMap(new TreeMap<>(voters));
            retired = java.util.Collections.unmodifiableMap(new TreeMap<>(retired));
            if (retired.size() > 1000) throw new IllegalArgumentException("CONTROL_VOTER_RETIREMENT_LIMIT");
            for (var entry : retired.entrySet()) {
                if (!entry.getKey().matches("[a-f0-9]{64}") || !entry.getValue().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
                    throw new IllegalArgumentException("CONTROL_VOTER_RETIREMENT_INVALID");
                }
            }
            var addresses = new HashSet<String>();
            var certificates = new HashSet<>(retired.keySet());
            for (var entry : voters.entrySet()) {
                var voter = entry.getValue();
                if (!entry.getKey().equals(voter.id()) || !addresses.add(voter.address())
                        || !certificates.add(voter.certificateSha256())) {
                    throw new IllegalArgumentException("CONTROL_VOTER_IDENTITY_INVALID");
                }
            }
        }
    }

    record Version(long revision, State state) {}
    record Receipt(Plan plan, String status) {}
    private record Recorded(long revision, Receipt receipt) {}

    RatisVoterMembership(RatisControlStore store, String clusterId) {
        this.store = store;
        audit = new RatisCommandAudit(store, clusterId);
    }

    Version initialize(Map<String, Voter> bootstrap) throws IOException {
        var before = read();
        if (before != null) return before;
        try {
            return save(0, new State(bootstrap, Map.of(), null));
        } catch (TaskService.Conflict raced) {
            return requireState();
        }
    }

    Version read() throws IOException {
        var value = store.value(KEY);
        return value.revision() == 0 ? null : new Version(value.revision(), Model.JSON.readValue(value.value(), State.class));
    }

    Receipt receipt(String id) throws IOException {
        var saved = recorded(id);
        return saved.receipt();
    }

    Receipt stage(long expected, Plan operation) throws IOException {
        var saved = recorded(operation.requestId());
        if (saved.receipt() != null) {
            if (saved.receipt().plan().equals(operation)) return saved.receipt();
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        }
        var previous = requireState();
        var state = previous.state();
        if (state.pending() != null) throw new TaskService.Conflict("CONTROL_VOTER_CHANGE_PENDING");
        if (expected != previous.revision()) throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_CHANGED");
        desired(state, operation);
        var receipt = new Receipt(operation, "PENDING");
        record(previous.revision(), new State(state.voters(), state.retired(), operation), 0, receipt);
        return receipt;
    }

    Version reconcile() throws IOException {
        var previous = requireState();
        var state = previous.state();
        var pending = state.pending();
        if (pending == null) return previous;
        var saved = recorded(pending.requestId());
        if (saved.receipt() == null || !pending.equals(saved.receipt().plan()) || !"PENDING".equals(saved.receipt().status())) {
            throw new TaskService.Conflict("CONTROL_VOTER_RECEIPT_MISSING");
        }
        var desired = desired(state, pending);
        var current = store.voterConfiguration();
        if (!matches(current.voters(), desired.voters())) {
            if (!matches(current.voters(), state.voters())) {
                throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_UNEXPECTED");
            }
            store.replaceVoters(raftPeers(state.voters()), raftPeers(desired.voters()));
            current = store.voterConfiguration();
            if (!matches(current.voters(), desired.voters())) {
                throw new IOException("CONTROL_VOTER_CONFIGURATION_PENDING");
            }
        }
        var applied = new Receipt(pending, pending.joining() == null ? "REMOVED" : "JOINED");
        return record(previous.revision(), desired, saved.revision(), applied);
    }

    RatisControlStore.Change accountMigrationGuard(Set<String> expected) throws IOException {
        var current = store.value(KEY);
        var version = requireState();
        var state = version.state();
        if (current.revision() != version.revision() || state.pending() != null
                || !expected.equals(state.voters().keySet())
                || !matches(store.voterConfiguration().voters(), state.voters())) {
            throw new TaskService.Conflict("ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED");
        }
        return new RatisControlStore.Change(KEY, current.revision(), current.value());
    }

    RatisControlStore.Change placementGuard(String node) throws IOException {
        var current = store.value(KEY);
        var version = requireState();
        if (current.revision() != version.revision()) throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_CHANGED");
        var state = version.state();
        if (!state.voters().containsKey(node) || state.pending() != null && state.pending().joining() == null
                && state.pending().voterId().equals(node)) {
            throw new TaskService.Conflict("CONTROL_VOTER_DRAINING");
        }
        return new RatisControlStore.Change(KEY, current.revision(), current.value());
    }

    private Version record(long revision, State next, long receiptRevision, Receipt receipt) throws IOException {
        var operation = receipt.plan();
        var event = new AuditStore.Event();
        event.kind = "RATIS_VOTER_CHANGE";
        event.action = operation.joining() == null ? "REMOVE_VOTER" : "JOIN_VOTER";
        event.clientRequestHash = AuditStore.hash(operation.requestId());
        event.subjectId = operation.voterId();
        event.actorId = operation.administrator();
        event.actorRole = "ADMIN";
        event.status = receipt.status();
        var changes = new java.util.ArrayList<>(audit.append(event));
        changes.add(new RatisControlStore.Change(receiptKey(operation.requestId()),
                receiptRevision, Model.JSON.writeValueAsString(receipt)));
        return save(revision, next, changes.toArray(RatisControlStore.Change[]::new));
    }

    private Recorded recorded(String id) throws IOException {
        var value = store.value(receiptKey(id));
        return new Recorded(value.revision(),
                value.revision() == 0 ? null : Model.JSON.readValue(value.value(), Receipt.class));
    }

    private static String receiptKey(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("CONTROL_VOTER_REQUEST_INVALID");
        }
        return "registry/voter-changes/" + AuditStore.hash(id);
    }

    private Version requireState() throws IOException {
        var previous = read();
        if (previous == null) throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_REQUIRED");
        return previous;
    }

    private Version save(long revision, State next, RatisControlStore.Change... guards) throws IOException {
        var changes = new java.util.ArrayList<>(List.of(guards));
        changes.add(new RatisControlStore.Change(KEY, revision, Model.JSON.writeValueAsString(next)));
        var reply = store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), changes));
        if (reply.status() != RatisControlStore.Status.APPLIED) {
            throw new TaskService.Conflict("CONTROL_VOTER_CONFIGURATION_CHANGED");
        }
        return new Version(reply.revision(), next);
    }

    private static State desired(State state, Plan operation) {
        var wanted = new TreeMap<>(state.voters());
        var retired = new TreeMap<>(state.retired());
        if (operation.joining() != null) {
            if (retired.containsKey(operation.joining().certificateSha256())) {
                throw new TaskService.Conflict("CONTROL_VOTER_CERTIFICATE_RETIRED");
            }
            if (wanted.putIfAbsent(operation.voterId(), operation.joining()) != null) {
                throw new TaskService.Conflict("CONTROL_VOTER_EXISTS");
            }
        } else {
            var removed = wanted.remove(operation.voterId());
            if (removed == null || wanted.isEmpty()) {
                throw new TaskService.Conflict("CONTROL_VOTER_REMOVAL_INVALID");
            }
            retired.put(removed.certificateSha256(), removed.id());
        }
        return new State(wanted, retired, null);
    }

    private static List<RaftPeer> raftPeers(Map<String, Voter> voters) {
        return voters.values().stream().map(Voter::raftPeer).toList();
    }

    private static boolean matches(List<RaftPeer> actual, Map<String, Voter> wanted) {
        return new HashSet<>(actual).equals(new HashSet<>(raftPeers(wanted)));
    }
}
