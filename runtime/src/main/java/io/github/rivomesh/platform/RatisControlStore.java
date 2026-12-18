package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.SetConfigurationRequest;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.SizeInBytes;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Replicated control metadata. Business event payloads use the task journal. */
final class RatisControlStore implements AutoCloseable {
    static final int MAX_VALUE_BYTES = 256 * 1024;
    static final int MAX_MUTATION_BYTES = MAX_VALUE_BYTES * 6 + TaskResourceClaims.MAX_PLAN * 52 + 4096;
    private static final String LOOPBACK = "127.0.0.1";

    enum Status { APPLIED, REVISION_MISMATCH, REQUEST_ID_CONFLICT, RESOURCE_CAPACITY,
        DESTINATION_OVERLAP, SOURCE_SERVER_ID_IN_USE }

    record Change(String key, long expectedRevision, String value) {
        Change {
            validateKey(key);
            int limit = key.startsWith(ManagedFiles.CONTENT) ? ManagedFiles.MAX_SEALED_CONTENT_BYTES : MAX_VALUE_BYTES;
            if (expectedRevision < 0 || value == null
                    || value.getBytes(StandardCharsets.UTF_8).length > limit) {
                throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
            }
        }
    }

    record MaintenanceClaims(String requestHash, boolean settle,
                             @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                             boolean pruneRetiredBusiness) {
        MaintenanceClaims(String requestHash, boolean settle) {
            this(requestHash, settle, false);
        }

        MaintenanceClaims {
            if (requestHash == null || !requestHash.matches("[a-f0-9]{64}") || pruneRetiredBusiness && !settle) {
                throw new IllegalArgumentException("RESOURCE_PLAN_INVALID");
            }
        }
    }

    record ResourcePlan(String taskHash, Map<String, Integer> claims,
                        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                        MaintenanceClaims maintenance) {
        ResourcePlan(String taskHash, Map<String,Integer> claims) {
            this(taskHash, claims, null);
        }
        ResourcePlan {
            if (taskHash == null || !taskHash.matches("[a-f0-9]{64}") || claims == null
                    || claims.size() > TaskResourceClaims.MAX_PLAN) {
                throw new IllegalArgumentException("RESOURCE_PLAN_INVALID");
            }
            for (var entry : claims.entrySet()) {
                if (entry.getKey() == null || !entry.getKey().matches("[A-Za-z0-9_-]{43}")
                        || entry.getValue() == null || entry.getValue() < 1 || entry.getValue() > 7) {
                    throw new IllegalArgumentException("RESOURCE_PLAN_INVALID");
                }
            }
            claims = java.util.Collections.unmodifiableMap(new TreeMap<>(claims));
        }
    }

    private static final int LEASE_HEARTBEAT_UUID_VERSION = 8;

    record Mutation(UUID requestId, List<Change> changes,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    ResourcePlan resources,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                    Map<String,Long> tenantChecks) {
        static final int MAX_CHECKS = 1200;

        Mutation(UUID requestId, List<Change> changes, ResourcePlan resources) {
            this(requestId,changes,resources,Map.of());
        }

        static Mutation heartbeat(Change update) {
            UUID nonce = UUID.randomUUID();
            // UUID v8 reserves an application-defined request scope without changing the Raft wire format.
            UUID id = new UUID((nonce.getMostSignificantBits() & ~0xf000L) | 0x8000L, nonce.getLeastSignificantBits());
            return new Mutation(id, List.of(update));
        }

        boolean leaseHeartbeat() {
            return requestId.version() == LEASE_HEARTBEAT_UUID_VERSION && resources == null && changes.size() == 1
                    && changes.getFirst().key().startsWith("registry/nodes/") && changes.getFirst().expectedRevision() > 0;
        }

        Mutation(UUID requestId, List<Change> changes) {
            this(requestId, changes, null);
        }

        Mutation(UUID requestId, String key, long revision, String value) {
            this(requestId, List.of(new Change(key, revision, value)));
        }

        Mutation {
            if (requestId == null || changes == null || changes.isEmpty() || changes.size() > 11
                    || changes.size() > 9 && changes.stream().filter(c -> !TenantTaskSlots.slotKey(c.key())).count() > 9) {
                throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
            }
            changes = List.copyOf(changes);
            tenantChecks = tenantChecks == null ? Map.of() : java.util.Collections.unmodifiableMap(new TreeMap<>(tenantChecks));
            if (!tenantChecks.isEmpty() && (tenantChecks.size() > MAX_CHECKS || changes.size() > 9 || resources != null ||
                    changes.stream().noneMatch(c -> c.key().equals("security/account-directory")
                            || c.key().startsWith("tenant/drain/"))))
                throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
            Set<String> keys = new HashSet<>();
            tenantChecks.forEach((key,expected) -> {
                validateKey(key);
                if (expected == null || expected < 0) throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
                keys.add(key);
            });
            int bytes = 0;
            boolean hasFileContent = false;
            for (var change : changes) {
                if (change.key().startsWith(ManagedFiles.CONTENT)) {
                    if (hasFileContent) throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
                    hasFileContent = true;
                } else {
                    bytes += change.value().getBytes(StandardCharsets.UTF_8).length;
                }
                if (bytes > MAX_VALUE_BYTES || !keys.add(change.key())) {
                    throw new IllegalArgumentException("CONTROL_MUTATION_INVALID");
                }
            }
        }
    }

    record PhysicalClaim(String resourceHash,String taskHash) {
        PhysicalClaim {
            if (resourceHash == null || !resourceHash.matches("[A-Za-z0-9_-]{43}")
                    || taskHash == null || !taskHash.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("CONTROL_QUERY_INVALID");
            }
        }
    }

    record Query(String key,String after,int limit,
                 @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                 PhysicalClaim physicalClaim) {
        Query(String key,String after,int limit) {
            this(key,after,limit,null);
        }
        Query {
            validateKey(key);
            if (after == null || limit < 0 || limit > 51 || !after.isEmpty() && !after.startsWith(key)
                    || physicalClaim != null && (!"resources/physical-claim".equals(key) || !after.isEmpty() || limit != 0)) {
                throw new IllegalArgumentException("CONTROL_QUERY_INVALID");
            }
            if (!after.isEmpty()) {
                validateKey(after);
            }
        }
    }

    record Result(Status status, long revision) {}
    record Value(long revision, String value) {}
    record Item(String key, Value value) {}
    record Page(List<Item> items) {}

    private final RaftServer server;
    private final RaftClient client;
    private final RatisControlStateMachine stateMachine;

    RatisControlStore(Path data, RaftGroup group, RaftPeer local, long snapshotThreshold) throws IOException {
        this(data, group, local, snapshotThreshold, null);
    }

    RatisControlStore(Path data, RaftGroup group, RaftPeer local, long snapshotThreshold, ClusterConfig.Tls tls)
            throws IOException {
        this(data, group, local, snapshotThreshold, tls, false);
    }

    static RatisControlStore joining(Path data, RaftGroup seeds, RaftPeer local, long snapshotThreshold,
                                    ClusterConfig.Tls tls) throws IOException {
        return new RatisControlStore(data, seeds, local, snapshotThreshold, tls, true);
    }

    private RatisControlStore(Path data, RaftGroup group, RaftPeer local, long snapshotThreshold,
                              ClusterConfig.Tls tls, boolean joining) throws IOException {
        this(data, group, local, snapshotThreshold, tls, joining, null);
    }

    RatisControlStore(Path data, RaftGroup group, RaftPeer local, long snapshotThreshold,
                      ClusterConfig.Tls tls, boolean joining, ClusterConfig membership) throws IOException {
        boolean dynamic = membership != null;
        RaftGroup addresses = group;
        if (joining) {
            if (group.getPeers().isEmpty() || group.getPeer(local.getId()) != null) {
                throw new IllegalArgumentException("CONTROL_JOIN_SEED_INVALID");
            }
            var configured = new ArrayList<>(group.getPeers());
            configured.add(local);
            addresses = RaftGroup.valueOf(group.getGroupId(), configured);
        }
        int port = validatePeers(addresses, local, tls != null);
        RaftGroup serverGroup = joining ? RaftGroup.valueOf(group.getGroupId(), List.of()) : group;
        if (snapshotThreshold < 1) {
            throw new IllegalArgumentException("CONTROL_SNAPSHOT_THRESHOLD_INVALID");
        }
        String storageCertificate = dynamic ? tls.peerCertificateSha256.get(local.getId().toString()) : null;
        bindStorage(data, group, local, storageCertificate);
        RaftProperties properties = new RaftProperties();
        RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
        GrpcConfigKeys.Server.setHost(properties, tls == null ? LOOPBACK : "0.0.0.0");
        var parameters = new Parameters();
        RatisPeerAdmission admission = null;
        if (tls != null) {
            GrpcConfigKeys.TLS.setConf(parameters, new GrpcTlsConfig(Path.of(tls.privateKey).toFile(),
                    Path.of(tls.certificate).toFile(), Path.of(tls.caCertificate).toFile(), true));
            var certificates = tls.peerCertificateSha256;
            if (certificates != null) {
                String fingerprint = RatisPeerAdmission.fingerprint(Path.of(tls.certificate));
                if (!fingerprint.equals(certificates.get(local.getId().toString()))) {
                    throw new IOException("CONTROL_RATIS_LOCAL_CERTIFICATE_MISMATCH");
                }
                var trusted = new HashSet<>(certificates.values());
                if (joining && dynamic) trusted.remove(fingerprint);
                var pinned = new RatisPeerAdmission(trusted, joining && dynamic ? fingerprint : null);
                admission = pinned;
                GrpcConfigKeys.Server.setServicesCustomizer(parameters, (builder, type) -> {
                    builder.intercept(pinned);
                    if (joining && dynamic && type.contains(org.apache.ratis.grpc.server.GrpcServices.Type.SERVER)) {
                        var voter = new RatisVoterMembership.Voter(membership.nodeId, local.getAddress(), fingerprint);
                        var cipher = new ControlCipher(membership.ratis.commandKey, membership.id, "ratis-peer-pairing");
                        builder.addService(RatisPeerPairing.service(membership.id, voter, membership.ratis.joinCodeSha256,
                                cipher, () -> pinned.previouslyAdmitted(fingerprint)));
                    }
                    return builder;
                });
            }
        }
        GrpcConfigKeys.Server.setPort(properties, port);
        RaftServerConfigKeys.setStorageDir(properties, List.of(data.toFile()));
        // Short default election windows were unstable while peers performed native I/O and replayed state.
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(1250, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(2500, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
        RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, false);
        RaftServerConfigKeys.Log.setForceSyncNum(properties, 1);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("1MB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, true);
        RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, false);
        RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, snapshotThreshold);
        RaftServerConfigKeys.Snapshot.setRetentionFileNum(properties, 2);
        if (dynamic && admission == null) throw new IllegalArgumentException("CONTROL_RATIS_PEER_CERTIFICATES_REQUIRED");
        stateMachine = new RatisControlStateMachine(dynamic ? admission : null);
        server = RaftServer.newBuilder().setServerId(local.getId()).setGroup(serverGroup)
                .setProperties(properties).setParameters(parameters).setOption(RaftStorage.StartupOption.RECOVER)
                .setStateMachineRegistry(id -> {
                    if (!id.equals(group.getGroupId())) {
                        throw new IllegalArgumentException("CONTROL_RAFT_GROUP_MISMATCH");
                    }
                    return stateMachine;
                }).build();
        try {
            server.start();
            var recovered = dynamic ? server.getDivision(group.getGroupId()).getRaftConf().getCurrentPeers() : List.<RaftPeer>of();
            var initialClientGroup = recovered.isEmpty() ? group : RaftGroup.valueOf(group.getGroupId(), recovered);
            client = RaftClient.newBuilder().setRaftGroup(initialClientGroup).setProperties(properties).setParameters(parameters)
                    .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                            24, TimeDuration.valueOf(150, TimeUnit.MILLISECONDS)))
                    .build();
        } catch (IOException | RuntimeException failure) {
            try {
                server.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw new IOException("CONTROL_RAFT_START_FAILED", failure);
        }
    }

    private static void bindStorage(Path data, RaftGroup group, RaftPeer local, String certificate) throws IOException {
        PrivateFiles.directory(data);
        Path identity = data.resolve("identity");
        String expected = group.getGroupId().getUuid() + "\n" + local.getId() + "\n"
                + (certificate == null ? "" : certificate + "\n");
        try (var lock = FileChannel.open(data.resolve("identity.lock"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             var held = lock.lock()) {
            if (Files.exists(identity)) {
                if (!expected.equals(new String(PrivateFiles.read(identity, 1024), StandardCharsets.UTF_8))) {
                    throw new IOException("CONTROL_RAFT_STORAGE_IDENTITY_MISMATCH");
                }
                return;
            }
            try (var files = Files.list(data)) {
                if (files.anyMatch(Files::isDirectory)) {
                    throw new IOException("CONTROL_RAFT_STORAGE_IDENTITY_MISSING");
                }
            }
            PrivateFiles.write(identity, expected.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static int validatePeers(RaftGroup group, RaftPeer local, boolean secure) {
        Set<String> addresses = new HashSet<>();
        int localPort = -1;
        for (RaftPeer peer : group.getPeers()) {
            String address = peer.getAddress();
            if (address == null || !secure && !address.startsWith(LOOPBACK + ":")
                    || peer.getClientAddress() != null || peer.getAdminAddress() != null
                    || peer.getDataStreamAddress() != null) {
                throw new IllegalArgumentException("CONTROL_PEER_ADDRESS_INVALID");
            }
            int port = ClusterConfig.Ratis.endpointPort(address);
            if (!addresses.add(address)) {
                throw new IllegalArgumentException("CONTROL_PEER_ADDRESS_INVALID");
            }
            if (peer.getId().equals(local.getId()) && address.equals(local.getAddress())) {
                localPort = port;
            }
        }
        if (localPort < 0) {
            throw new IllegalArgumentException("CONTROL_LOCAL_PEER_MISSING");
        }
        return localPort;
    }

    void replaceVoters(List<RaftPeer> current, List<RaftPeer> desired) throws IOException {
        if (current.isEmpty() || desired.isEmpty()) throw new IllegalArgumentException("CONTROL_VOTERS_REQUIRED");
        var arguments = SetConfigurationRequest.Arguments.newBuilder()
                .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET)
                .setServersInCurrentConf(List.copyOf(current))
                .setServersInNewConf(List.copyOf(desired))
                .build();
        var reply = client.admin().setConfiguration(arguments);
        if (!reply.isSuccess()) {
            if (reply.getException() != null) throw reply.getException();
            throw new IOException("CONTROL_VOTER_CONFIGURATION_UNCONFIRMED");
        }
    }

    record VoterConfiguration(long index, List<RaftPeer> voters) {}

    static final class VoterConfigurationPending extends IOException {
        VoterConfigurationPending() { super("CONTROL_VOTER_CONFIGURATION_PENDING"); }
    }

    VoterConfiguration voterConfiguration() throws IOException {
        var division = server.getDivision(client.getGroupId());
        var current = division.getRaftConf();
        if (!current.getPreviousPeers().isEmpty()
                || current.getLogEntryIndex() > division.getStateMachine().getLastAppliedTermIndex().getIndex()) {
            throw new VoterConfigurationPending();
        }
        return new VoterConfiguration(current.getLogEntryIndex(), List.copyOf(current.getCurrentPeers()));
    }

    Result mutate(Mutation mutation) throws IOException {
        RaftClientReply reply = client.io().send(message(mutation));
        return decode(reply, Result.class);
    }

    Value value(String key) throws IOException {
        return decode(client.io().sendReadOnly(message(new Query(key, "", 0))), Value.class);
    }

    boolean physicalClaimOccupied(PhysicalClaim claim,long deadline) throws IOException, InterruptedException {
        long remaining=deadline-System.nanoTime();
        if(remaining<=0)throw new IOException("CONTROL_QUERY_DEADLINE");
        var response=client.async().sendReadOnly(message(new Query("resources/physical-claim","",0,claim)));
        try{
            return decode(response.get(remaining,TimeUnit.NANOSECONDS),Boolean.class);
        }catch(java.util.concurrent.ExecutionException|java.util.concurrent.TimeoutException unavailable){
            throw new IOException("CONTROL_PHYSICAL_CLAIM_UNAVAILABLE",unavailable);
        }finally{
            if(!response.isDone())response.cancel(true);
        }
    }

    List<Item> scan(String prefix, String after, int limit) throws IOException {
        if (limit < 1) {
            throw new IllegalArgumentException("CONTROL_QUERY_INVALID");
        }
        return decode(client.io().sendReadOnly(message(new Query(prefix, after, limit))), Page.class).items();
    }

    /** Local committed entries are only scheduling hints. They can lag a majority-confirmed read. */
    List<Item> appliedPageHint(String prefix, String after, int limit) throws IOException {
        return stateMachine.appliedHint(new Query(prefix, after, limit), Page.class).items();
    }

    Value appliedValueHint(String key) throws IOException {
        return stateMachine.appliedHint(new Query(key, "", 0), Value.class);
    }

    boolean leader() throws IOException {
        return server.getDivision(client.getGroupId()).getInfo().isLeader();
    }

    long appliedIndex() throws IOException {
        return server.getDivision(client.getGroupId()).getStateMachine().getLastAppliedTermIndex().getIndex();
    }

    static Message message(Object value) throws IOException {
        return Message.valueOf(ByteString.copyFrom(Model.JSON.writeValueAsBytes(value)));
    }

    private static <T> T decode(RaftClientReply reply, Class<T> type) throws IOException {
        if (!reply.isSuccess()) {
            throw new IOException("CONTROL_STORE_UNAVAILABLE", reply.getException());
        }
        return Model.JSON.readValue(reply.getMessage().getContent().toByteArray(), type);
    }

    static void validateKey(String key) {
        if (key == null || !key.matches("[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}")) {
            throw new IllegalArgumentException("CONTROL_KEY_INVALID");
        }
    }

    @Override
    public void close() throws IOException {
        try (server) {
            client.close();
        }
    }
}
