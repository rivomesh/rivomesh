package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Optional shared control namespace; omission keeps the local controller behavior. */
public final class ClusterConfig {
    public String id, nodeId, url, username, password;
    public Ratis ratis;
    /** Explicit worker allowlists. A single "*" shares a worker across active tenants. */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    public Map<String,List<String>> tenantNodes = Map.of();

    boolean servesTenant(String node,String tenant) {
        var allowed = tenantNodes.get(node);
        return allowed != null && (allowed.contains("*") || allowed.contains(tenant));
    }

    String tenantNodePolicy() {
        if (tenantNodes == null) throw new IllegalArgumentException("TENANT_NODE_POLICY_INVALID");
        var ordered = new java.util.TreeMap<String,List<String>>();
        tenantNodes.forEach((node,ids) -> {
            if (node == null || !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}") || ids == null || ids.isEmpty()
                    || !ids.equals(List.of("*")) && ids.stream().anyMatch(id -> !TenantDirectory.validId(id))
                    || new HashSet<>(ids).size() != ids.size())
                throw new IllegalArgumentException("TENANT_NODE_POLICY_INVALID");
            ordered.put(node,ids.stream().sorted().toList());
        });
        tenantNodes = Map.copyOf(ordered);
        return ordered.isEmpty() ? "" : AuditStore.hash(ordered.toString());
    }

    @com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
    public static final class Ratis {
        /** Use either local loopback ports or TLS-protected advertised addresses. */
        public Map<String, Integer> peers;
        public Map<String, String> peerAddresses;
        public Tls tls;
        public String commandKey;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
        public List<String> voterOnlyNodes = List.of();
        RatisDeploymentCredentials.Active runtimeCredentials;
        public boolean managedAccess;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean bootstrapTenant;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean workspaceWriteRouting;
        public boolean fixedMessageRoutes;
        public boolean dynamicVoters;
        public String joinAddress;
        public String joinCodeSha256;
        public Map<String, JoinProfile> joiningNodes;

        public static final class JoinProfile {
            public String address, codeSha256;
            public Map<String, String> seeds;
        }

        void selectLocalPairing(String nodeId) {
            if (joiningNodes == null) return;
            if (!dynamicVoters || joinAddress != null || joinCodeSha256 != null || tls == null
                    || tls.peerCertificateSha256 == null|| peerAddresses == null) {
                throw new IllegalArgumentException("CONTROL_RATIS_JOIN_PROFILES_INVALID");
            }
            var joining = joiningNodes.get(nodeId);
            if (joining != null) {
                joinAddress = joining.address;
                joinCodeSha256 = joining.codeSha256;
                peerAddresses = joining.seeds;
            }
            if (peerAddresses == null) throw new IllegalArgumentException("CONTROL_RATIS_JOIN_PROFILES_INVALID");
            var required = new HashSet<>(peerAddresses.keySet());
            if (joining != null) required.add(nodeId);
            var pins = new java.util.TreeMap<>(tls.peerCertificateSha256);
            pins.keySet().retainAll(required);
            tls.peerCertificateSha256 = pins;
            joiningNodes = null;
        }

        public String bootstrapCodeSha256;
        public String recoveryCodeSha256;

        static int endpointPort(String address) {
            if (address == null || !address.matches("[a-z0-9][a-z0-9.-]{0,252}:[1-9][0-9]{0,4}")) {
                throw new IllegalArgumentException("CONTROL_PEER_ADDRESS_INVALID");
            }
            URI endpoint = URI.create("grpc://" + address);
            if (endpoint.getHost() == null || "0.0.0.0".equals(endpoint.getHost()) || endpoint.getPort() > 65535) {
                throw new IllegalArgumentException("CONTROL_PEER_ADDRESS_INVALID");
            }
            return endpoint.getPort();
        }
    }

    public static final class Tls {
        public String certificate, privateKey, caCertificate;
        public Map<String, String> peerCertificateSha256;

        void resolve(Path base) {
            if (certificate != null) certificate = base.resolve(certificate).normalize().toString();
            if (privateKey != null) privateKey = base.resolve(privateKey).normalize().toString();
            if (caCertificate != null) caCertificate = base.resolve(caCertificate).normalize().toString();
        }

        private void validate() {
            for (String asset : new String[]{certificate, privateKey, caCertificate}) {
                if (asset == null || asset.isBlank() || !java.nio.file.Files.isRegularFile(Path.of(asset))) {
                    throw new IllegalArgumentException("CONTROL_RATIS_TLS_MATERIAL_REQUIRED");
                }
            }
        }
    }
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    public List<String> authorizationMigrationNodes = List.of();
    public boolean sharedAccess=false;
    public boolean sharedTasks=false;
    /** Protocol5 opt-in; old execution members must stop before enabling new review requests. */
    public boolean recoveryReview=false;
    /** Protocol6 opt-in for evidence-bound native commit acknowledgment. */
    public boolean recoveryCommit=false;
    /** Protocol7 opt-in for controlled transaction skipping and durable gaps. */
    public boolean recoverySkip=false;
    public enum Role {COMBINED,CONTROLLER,AGENT}
    public boolean separateExecution=false;
    public Role role=Role.COMBINED;
    public String taskKey;
    /** Existing private shared mount on an execution Agent, used only during a handoff evidence probe. */
    public String handoffEvidenceRoot;
    public int maximumTasks=10000,maximumCommands=1000;
    public String driver=ControlStoreJdbcDialect.JDBC_DRIVER, namespace="rivomesh_control", advertiseUrl;
    public long heartbeatMillis=2000, leaseMillis=15000;
    public int maximumNodes=1000;
    void validate() {
        tenantNodePolicy();
        if(recoveryReview&&!sharedTasks)throw new IllegalArgumentException("RECOVERY_REVIEW_POLICY_INVALID");
        if(recoveryCommit&&!recoveryReview)throw new IllegalArgumentException("RECOVERY_COMMIT_POLICY_INVALID");
        if(recoverySkip&&!recoveryCommit)throw new IllegalArgumentException("RECOVERY_SKIP_POLICY_INVALID");
        if(role==null||separateExecution&&!sharedTasks||role!=Role.COMBINED&&!separateExecution)throw new IllegalArgumentException("EXECUTION_ROLE_POLICY_INVALID");
        if(handoffEvidenceRoot!=null&&(!sharedTasks||!separateExecution||!executes()
                ||!Path.of(handoffEvidenceRoot).isAbsolute()||!Path.of(handoffEvidenceRoot).normalize().toString().equals(handoffEvidenceRoot)))
            throw new IllegalArgumentException("HANDOFF_ARCHIVE_MOUNT_INVALID");
        if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||nodeId==null||!nodeId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))throw new IllegalArgumentException("CLUSTER_ID_INVALID");
        if (ratis == null) {
            if(namespace==null||!namespace.matches("[a-z][a-z0-9_]{0,62}")||url==null||username==null||password==null||username.contains("${")||password.contains("${"))throw new IllegalArgumentException("CONTROL_STORE_CONFIG_INVALID");
            if(!JdbcControlStore.acceptsEndpoint(driver,url))throw new IllegalArgumentException("CONTROL_STORE_DRIVER_INVALID");
        } else {
            validateRatis();
        }
        validateAuthorizationMigrationNodes();
        if(heartbeatMillis<100||heartbeatMillis>30000||leaseMillis<heartbeatMillis*3||leaseMillis<1000||leaseMillis>300000||maximumNodes<1||maximumNodes>10000)throw new IllegalArgumentException("CLUSTER_LIMITS_INVALID");
        if(sharedTasks){
            if(!sharedAccess||maximumTasks<1||maximumTasks>200000||maximumCommands<1||maximumCommands>100000)throw new IllegalArgumentException("GLOBAL_TASK_POLICY_INVALID");
            try{byte[] decoded=java.util.Base64.getDecoder().decode(taskKey);if(decoded.length!=32||!java.util.Base64.getEncoder().encodeToString(decoded).equals(taskKey))throw new IllegalArgumentException();}catch(RuntimeException invalid){throw new IllegalArgumentException("CONTROL_KEY_INVALID");}
        }else if(taskKey!=null)throw new IllegalArgumentException("GLOBAL_TASK_POLICY_INVALID");
        if(advertiseUrl!=null){URI uri;try{uri=URI.create(advertiseUrl);}catch(Exception e){throw new IllegalArgumentException("NODE_URL_INVALID");}
            if(!Arrays.asList("http","https").contains(uri.getScheme())||uri.getHost()==null||uri.getRawUserInfo()!=null||uri.getRawQuery()!=null||uri.getRawFragment()!=null||!"".equals(uri.getRawPath()))throw new IllegalArgumentException("NODE_URL_INVALID");}
    }
    private void validateAuthorizationMigrationNodes() {
        var members = authorizationMigrationNodes;
        if (members == null || members.size() > maximumNodes || members.stream().anyMatch(id -> !validPeerId(id))
                || new HashSet<>(members).size() != members.size()) {
            throw new IllegalArgumentException("ACCOUNT_MIGRATION_NODE_LIST_INVALID");
        }
        if (members.isEmpty()) return;
        if (ratis == null ? !sharedAccess : !ratis.managedAccess) {
            throw new IllegalArgumentException("ACCOUNT_MIGRATION_TOPOLOGY_UNSUPPORTED");
        }
        var expected = new HashSet<>(members);
        if (!expected.contains(nodeId) || ratis != null && !ratis.dynamicVoters
                && !expected.equals(ratis.peers == null ? ratis.peerAddresses.keySet() : ratis.peers.keySet())) {
            throw new IllegalArgumentException("ACCOUNT_MIGRATION_NODE_LIST_INVALID");
        }
    }

    private void validateRatis() {
        if (ratis.workspaceWriteRouting && (!ratis.managedAccess || ratis.commandKey == null))
            throw new IllegalArgumentException("WORKSPACE_WRITE_ROUTING_CONFIG_INVALID");
        if (sharedAccess || sharedTasks || separateExecution || taskKey != null
                || url != null || username != null || password != null) {
            throw new IllegalArgumentException("CONTROL_RATIS_REGISTRY_ONLY");
        }
        if ((ratis.peers == null) == (ratis.peerAddresses == null)) {
            throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
        }
        if (ratis.voterOnlyNodes == null || ratis.voterOnlyNodes.size() > maximumNodes
                || ratis.voterOnlyNodes.stream().anyMatch(id -> !validPeerId(id))
                || new HashSet<>(ratis.voterOnlyNodes).size() != ratis.voterOnlyNodes.size()
                || !ratis.voterOnlyNodes.isEmpty() && ratis.commandKey == null) {
            throw new IllegalArgumentException("CONTROL_RATIS_VOTER_ONLY_INVALID");
        }
        if (ratis.dynamicVoters && (ratis.peerAddresses == null || ratis.tls == null
                || ratis.tls.peerCertificateSha256 == null || ratis.commandKey == null)
                || !ratis.dynamicVoters && (ratis.joinAddress != null || ratis.joinCodeSha256 != null)
                || ratis.joinAddress != null && (ratis.joinCodeSha256 == null || !ratis.joinCodeSha256.matches("[a-f0-9]{64}"))
                || ratis.joinAddress == null && ratis.joinCodeSha256 != null) {
            throw new IllegalArgumentException("CONTROL_RATIS_DYNAMIC_PROFILE_INVALID");
        }
        if (ratis.peerAddresses != null) {
            if (ratis.tls == null) throw new IllegalArgumentException("CONTROL_RATIS_TLS_REQUIRED");
            ratis.tls.validate();
            var certificates = ratis.tls.peerCertificateSha256;
            var configuredIds = new HashSet<>(ratis.peerAddresses.keySet());
            if (ratis.joinAddress != null) configuredIds.add(nodeId);
            if (certificates != null && (!certificates.keySet().equals(configuredIds)
                    || certificates.values().stream().anyMatch(value -> value == null || !value.matches("[a-f0-9]{64}"))
                    || new HashSet<>(certificates.values()).size() != certificates.size())) {
                throw new IllegalArgumentException("CONTROL_RATIS_PEER_CERTIFICATES_INVALID");
            }
            if (ratis.peerAddresses.isEmpty() || configuredIds.size() > maximumNodes
                    || ratis.peerAddresses.containsKey(nodeId) == (ratis.joinAddress != null)) {
                throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
            }
            var addresses = new HashSet<String>();
            for (var peer : ratis.peerAddresses.entrySet()) {
                if (!validPeerId(peer.getKey()) || !addresses.add(peer.getValue())) {
                    throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
                }
                Ratis.endpointPort(peer.getValue());
            }
            if (ratis.joinAddress != null) {
                Ratis.endpointPort(ratis.joinAddress);
                if (!addresses.add(ratis.joinAddress)) throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
            }
        } else if (ratis.tls != null || !ratis.peers.containsKey(nodeId) || ratis.peers.size() > maximumNodes) {
            throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
        }
        if (ratis.commandKey != null) {
            new ControlCipher(ratis.commandKey, id, "ratis-task-commands");
            if (maximumCommands < 1 || maximumCommands > 1000) {
                throw new IllegalArgumentException("GLOBAL_TASK_POLICY_INVALID");
            }
        }
        if (ratis.peers == null) return;
        var ports = new HashSet<Integer>();
        for (var peer : ratis.peers.entrySet()) {
            Integer port = peer.getValue();
            if (!validPeerId(peer.getKey())
                    || port == null || port < 1 || port > 65535 || !ports.add(port)) {
                throw new IllegalArgumentException("CONTROL_RATIS_PEERS_INVALID");
            }
        }
    }
    private static boolean validPeerId(String value) {
        return value != null && value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    }

    private boolean voterOnly(){return ratis!=null&&ratis.voterOnlyNodes!=null&&ratis.voterOnlyNodes.contains(nodeId);}
    boolean executes(){return role!=Role.CONTROLLER&&!voterOnly();}
    String roleName(){return voterOnly()?"CONTROLLER":role==Role.COMBINED?"CONTROLLER_WORKER":role.name();}
    String observationRole(){return separateExecution||voterOnly()?roleName():null;}
}
