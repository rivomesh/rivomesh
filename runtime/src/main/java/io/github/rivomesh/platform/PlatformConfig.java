package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.regex.*;
import java.util.*;

@com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
public final class PlatformConfig {
    public String bind = "127.0.0.1";
    public int port = 8080;
    public String authToken;
    public enum AccessMode {CONFIG,MANAGED}
    public AccessMode accessMode=AccessMode.CONFIG;
    public enum Role {
        VIEWER, OPERATOR, ADMIN, WORKSPACE_READER, AUDITOR, TASK_MEMBER, MEMBER;

        boolean readsTasks() { return this == VIEWER || this == OPERATOR || this == ADMIN; }
        boolean retired() { return this == TASK_MEMBER || this == WORKSPACE_READER; }
        Role effective() { return retired() ? MEMBER : this; }
    }
    public static final class User {public String id,token;public Role role=Role.VIEWER;public List<String> taskIds;}
    public List<User> users=new ArrayList<>();
    public String tasksDirectory = "tasks";
    public String dataDirectory = "../data/platform";
    public int maxTasks = 20;
    public int maxRunningTasks = 2;
    public int workerHeapMiB = 256;
    public int controlThreads = 4;
    public long pollMillis = 3000;
    public boolean autoStart = false;
    public int auditMaxEvents = 1000000;
    public int validationRetentionMinimumDays;
    public String validationArchiveDirectory;
    public boolean validationArchiveReclaim;
    final WorkspaceQueryTrust workspaceQueryTrust = new WorkspaceQueryTrust();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String workspaceWriteCaDirectory;

    @com.fasterxml.jackson.annotation.JsonAnySetter
    void legacyWorkspaceTrust(String key, String value) {
        if (!workspaceQueryTrust.accepts(key)) throw new IllegalArgumentException("PLATFORM_CONFIGURATION_OPTION_UNKNOWN");
        workspaceQueryTrust.put(key, value);
    }

    @com.fasterxml.jackson.annotation.JsonSetter("workspaceAdvice")
    void protectRetiredAdviceCredential(com.fasterxml.jackson.databind.JsonNode legacy) {
        String variable = legacy == null ? null : legacy.path("apiKeyEnvironment").asText(null);
        if (variable != null && variable.matches("[A-Za-z_][A-Za-z0-9_]{0,127}"))
            protectedEnvironment.add(variable);
    }

    @com.fasterxml.jackson.annotation.JsonIgnore
    public final Set<String> protectedEnvironment=new LinkedHashSet<>();
    public Map<String,List<String>> workerSecretReferences;
    public String workerEnvironmentFile;
    public String dataReplicaProfile;
    RatisDataArchiveCommand.WorkerProfile dataReplicaWorker;
    private Map<String,String> recoveredWorkerEnvironment=Map.of();
    String ratisSettingsRevision;
    String ratisBrowserRevision;
    String deploymentDigest;
    public boolean publicationOwnershipEvidence;
    public List<MessageNoticeWriter> messageNoticeWriters=new ArrayList<>();
    public static final class MessageNoticeWriter {
        public String taskId,targetId,clusterSha256,topicId,username,password;
        public List<String> bootstrapServers;
    }
    public ClusterConfig cluster;
    public Sessions sessions = new Sessions();
    public Oidc oidc;
    public static final class Oidc {
        public enum Protocol {OIDC, OAUTH2, CAS, JWT, SAML, TOKEN_BASED, FORM_BASED}
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Protocol protocol;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String userInfoEndpoint;
        public String issuer, authorizationEndpoint, tokenEndpoint, clientId, clientSecret, keyId, rsaPublicKey;
        public boolean backChannelLogout;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean enrollOnFirstSignIn;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String maxKeyAuthorizationEndpoint, maxKeyTicketEndpoint, maxKeyTokenKey;

        boolean nativeMaxKeyToken() { return method() == Protocol.TOKEN_BASED && maxKeyAuthorizationEndpoint != null; }

        Protocol method() { return protocol == null ? Protocol.OIDC : protocol; }
    }

    public static final class Sessions {
        public boolean enabled = true;
        public boolean secureCookie = true;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean allowInsecureHttp;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public boolean allowDirectAccess;
        boolean explicitHttp() {
            return allowInsecureHttp && enabled && !secureCookie && publicOrigin != null
                    && publicAddress().origin().startsWith("http://");
        }
        public boolean rememberBrowser = false;
        public int idleSeconds = 1800;
        public int absoluteSeconds = 28800;
        public int maximum = 1000;
        /** Explicit external address, optionally including a reverse proxy path. */
        public String publicOrigin;
        ConsoleAddress publicAddress() {
            return publicOrigin == null ? null : ConsoleAddress.parse(publicOrigin, secureCookie);
        }
        String publicPath() {
            return publicOrigin == null ? "" : publicAddress().path();
        }
        void validate() {
            if (idleSeconds < 30 || idleSeconds > 86400 || absoluteSeconds < idleSeconds || absoluteSeconds > 604800 || maximum < 1 || maximum > 10000)
                throw new IllegalArgumentException("SESSION_LIMITS_INVALID");
            if (allowDirectAccess && publicOrigin == null) throw new IllegalArgumentException("SESSION_ORIGIN_INVALID");
            if (publicOrigin != null) publicAddress();
            if (allowInsecureHttp && !explicitHttp()) throw new IllegalArgumentException("SESSION_ORIGIN_INVALID");
        }
    }

    static PlatformConfig readDraft(byte[] input) throws java.io.IOException {
        return new ObjectMapper(new YAMLFactory())
                .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(input, PlatformConfig.class);
    }

    private String deploymentJson() throws java.io.IOException {
        var mapper = io.github.rivomesh.Model.JSON;
        com.fasterxml.jackson.databind.node.ObjectNode properties = mapper.valueToTree(this);
        var canonical = mapper.createObjectNode();
        properties.fields().forEachRemaining(entry -> {
            canonical.set(entry.getKey(), entry.getValue());
            // Preserve the deployed V1 signature, including null trust settings and field order.
            if ("validationArchiveReclaim".equals(entry.getKey())) workspaceQueryTrust.appendLegacyFields(canonical);
        });
        return mapper.writeValueAsString(canonical);
    }

    public static PlatformConfig load(Path path) throws Exception {
        PlatformConfig c = readDraft(Files.readAllBytes(path));
        String deployment = c.cluster == null || c.cluster.ratis == null ? null
                : c.deploymentJson();
        c.protectReference(c.authToken);c.authToken=resolveToken(c.authToken);
        if(c.users!=null)for(User user:c.users)if(user!=null){c.protectReference(user.token);user.token=resolveToken(user.token);}
        if(c.cluster!=null){c.protectReference(c.cluster.url);c.protectReference(c.cluster.username);c.protectReference(c.cluster.password);c.protectReference(c.cluster.taskKey);c.cluster.url=resolveToken(c.cluster.url);c.cluster.nodeId=resolveToken(c.cluster.nodeId);c.cluster.advertiseUrl=resolveToken(c.cluster.advertiseUrl);c.cluster.username=resolveToken(c.cluster.username);c.cluster.password=resolveToken(c.cluster.password);c.cluster.taskKey=resolveToken(c.cluster.taskKey);}
        if (c.cluster != null && c.cluster.ratis != null && c.cluster.ratis.commandKey != null) {
            c.protectReference(c.cluster.ratis.commandKey);
            c.cluster.ratis.commandKey = resolveToken(c.cluster.ratis.commandKey);
            c.cluster.ratis.selectLocalPairing(c.cluster.nodeId);
            if (c.cluster.ratis.commandKey == null) throw new IllegalArgumentException("CONTROL_KEY_INVALID");
            c.deploymentDigest = new ControlCipher(c.cluster.ratis.commandKey, c.cluster.id, "ratis-deployment-profile")
                    .signature(deployment);
        }
        if(c.oidc!=null){
            c.protectReference(c.oidc.clientSecret);
            c.oidc.clientSecret=resolveToken(c.oidc.clientSecret);
        }
        if(c.messageNoticeWriters!=null)for(MessageNoticeWriter writer:c.messageNoticeWriters)if(writer!=null){
            c.protectReference(writer.username);c.protectReference(writer.password);
            writer.username=resolveToken(writer.username);writer.password=resolveToken(writer.password);
        }
        Path parent = path.toAbsolutePath().normalize().getParent();
        if (c.cluster != null && c.cluster.ratis != null && c.cluster.ratis.tls != null) c.cluster.ratis.tls.resolve(parent);
        c.tasksDirectory = parent.resolve(c.tasksDirectory).normalize().toString();
        c.dataDirectory = parent.resolve(c.dataDirectory).normalize().toString();
        if(c.validationArchiveDirectory!=null&&!c.validationArchiveDirectory.isBlank())
            c.validationArchiveDirectory=parent.resolve(c.validationArchiveDirectory).normalize().toString();
        c.workspaceQueryTrust.resolve(parent, c::protectReference, PlatformConfig::resolveToken);
        if (c.workspaceWriteCaDirectory != null) {
            if (c.workspaceWriteCaDirectory.isBlank() || c.workspaceWriteCaDirectory.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("WORKSPACE_WRITE_TRUST_REQUIRED");
            c.workspaceWriteCaDirectory = parent.resolve(c.workspaceWriteCaDirectory).normalize().toString();
        }
        RatisNodeSettings.load(c);
        if (c.dataReplicaProfile != null) {
            if (c.dataReplicaProfile.isBlank() || c.cluster == null || c.cluster.ratis == null || c.cluster.ratis.commandKey == null) {
                throw new IllegalArgumentException("DATA_REPLICA_PROFILE_REQUIRED");
            }
            c.dataReplicaProfile = parent.resolve(c.dataReplicaProfile).normalize().toString();
            c.dataReplicaWorker = RatisDataArchiveCommand.WorkerProfile.load(Path.of(c.dataReplicaProfile), c.cluster.ratis.commandKey);
            WorkerSecretReferences.validate(Map.of("data-replica", List.of(c.dataReplicaWorker.keyVariable())), c.protectedEnvironment);
            c.protectedEnvironment.add(c.dataReplicaWorker.keyVariable());
        }
        c.validate();
        if (c.workerEnvironmentFile != null) {
            if (c.workerSecretReferences == null || c.workerEnvironmentFile.isBlank()) {
                throw new IllegalArgumentException("RATIS_RECOVERY_WORKER_ENVIRONMENT_INVALID");
            }
            var values = new ObjectMapper()
                    .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(PrivateFiles.read(parent.resolve(c.workerEnvironmentFile).normalize(), 256 * 1024));
            var allowed = new HashSet<String>();
            c.workerSecretReferences.values().forEach(allowed::addAll);
            if (values == null || !values.isObject()) {
                throw new IllegalArgumentException("RATIS_RECOVERY_WORKER_ENVIRONMENT_INVALID");
            }
            var restored = new LinkedHashMap<String,String>();
            values.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isTextual() || !allowed.contains(entry.getKey())
                        || entry.getValue().textValue().indexOf(0) >= 0) {
                    throw new IllegalArgumentException("RATIS_RECOVERY_WORKER_ENVIRONMENT_INVALID");
                }
                restored.put(entry.getKey(), entry.getValue().textValue());
            });
            c.recoveredWorkerEnvironment = Map.copyOf(restored);
        }
        return c;
    }

    Map<String,String> workerEnvironment() {
        if (recoveredWorkerEnvironment.isEmpty()) return System.getenv();
        Map<String,String> combined = new LinkedHashMap<>(recoveredWorkerEnvironment);
        combined.putAll(System.getenv());
        return combined;
    }
    boolean ratisManagedAccess() {
        return cluster != null && cluster.ratis != null && cluster.ratis.managedAccess;
    }

    public void validate() throws Exception {
        validateAccess();
        if(validationRetentionMinimumDays<0||validationRetentionMinimumDays>io.github.rivomesh.validation.ValidationRetention.MAXIMUM_DAYS)
            throw new IllegalArgumentException("VALIDATION_RETENTION_POLICY_INVALID");
        if(validationArchiveDirectory!=null&&(validationArchiveDirectory.isBlank()
                ||validationArchiveDirectory.chars().anyMatch(character->character<32)))
            throw new IllegalArgumentException("VALIDATION_ARCHIVE_PATH_INVALID");
        if(validationArchiveReclaim&&validationArchiveDirectory==null)
            throw new IllegalArgumentException("VALIDATION_ARCHIVE_PATH_INVALID");
        workspaceQueryTrust.validate();
        WorkerSecretReferences.validate(workerSecretReferences,protectedEnvironment);
        MessageRecoveryHttp.validateNoticeWriters(messageNoticeWriters);
        if (sessions == null) throw new IllegalArgumentException("SESSION_CONFIG_REQUIRED");
        sessions.validate();
        if(cluster!=null)cluster.validate();
        if (cluster != null && cluster.ratis != null) {
            var ratis = cluster.ratis;
            if (ratis.fixedMessageRoutes && !publicationOwnershipEvidence) {
                throw new IllegalArgumentException(MessageRecoveryV1.RATIS_FIXED_MESSAGE_PROFILE_REQUIRED);
            }
            if (publicationOwnershipEvidence && ratis.commandKey == null) {
                throw new IllegalArgumentException("RATIS_TASK_COMMANDS_REQUIRED");
            }
            if (ratis.managedAccess && (accessMode != AccessMode.MANAGED || authToken != null || !users.isEmpty()
                    || ratis.commandKey == null || !sessions.enabled
                    || ratis.bootstrapCodeSha256 == null || !ratis.bootstrapCodeSha256.matches("[a-f0-9]{64}"))) {
                throw new IllegalArgumentException("RATIS_ACCESS_CONFIG_INVALID");
            }
            if (!ratis.managedAccess && (ratis.bootstrapTenant || ratis.bootstrapCodeSha256 != null || ratis.recoveryCodeSha256 != null)
                    || ratis.recoveryCodeSha256 != null && (!ratis.recoveryCodeSha256.matches("[a-f0-9]{64}")
                    || ratis.recoveryCodeSha256.equals(ratis.bootstrapCodeSha256))) {
                throw new IllegalArgumentException("RATIS_ACCESS_CONFIG_INVALID");
            }
        }
        if (oidc != null) {
            if (oidc.enrollOnFirstSignIn) throw new IllegalArgumentException("OIDC_CONFIG_INVALID");
            OidcBrowserLogin.validate(this);
        }
        if (bind == null || bind.isEmpty()) throw new IllegalArgumentException("BIND_REQUIRED");
        InetAddress address = InetAddress.getByName(bind);
        if (ratisManagedAccess() && !sessions.secureCookie && !sessions.explicitHttp() && !address.isLoopbackAddress()) {
            throw new IllegalArgumentException("RATIS_ACCESS_SECURE_ORIGIN_REQUIRED");
        }
        if (port < 0 || port > 65535 || maxTasks < 1 || maxTasks > 200 || maxRunningTasks < 1 || maxRunningTasks > maxTasks || workerHeapMiB < 64
                || workerHeapMiB > 65536 || controlThreads < 1 || controlThreads > 32 || pollMillis < 100 || auditMaxEvents < 1000 || auditMaxEvents > 10000000)
            throw new IllegalArgumentException("PLATFORM_LIMITS_INVALID");
        if (tasksDirectory == null || dataDirectory == null || Paths.get(tasksDirectory).toAbsolutePath().normalize().equals(Paths.get(dataDirectory).toAbsolutePath().normalize()))
            throw new IllegalArgumentException("PLATFORM_DIRECTORIES_INVALID");
    }
    private static final Pattern ENV_REFERENCE = Pattern.compile("^\\$\\{([A-Za-z_][A-Za-z0-9_]*)}$");
    private static String environmentName(String value) {
        if (value == null) return null;
        var match = ENV_REFERENCE.matcher(value);
        return match.matches() ? match.group(1) : null;
    }
    private void protectReference(String value) {
        String name = environmentName(value);
        if (name != null) protectedEnvironment.add(name);
    }
    private static String resolveToken(String value) {
        String name = environmentName(value);
        return name == null ? value : System.getenv(name);
    }
    private static void validateToken(String value){if(value==null||value.getBytes(StandardCharsets.UTF_8).length<24||value.length()>4096||value.contains("${")||!value.chars().allMatch(ch->ch>=33&&ch<=126))throw new IllegalArgumentException("RIVOMESH_TOKEN_REQUIRED_MIN_24_BYTES");}
    void validateAccess(){
        if(accessMode==null||users==null||users.size()>32)throw new IllegalArgumentException("PLATFORM_USERS_INVALID");Set<String> ids=new HashSet<>(),tokens=new HashSet<>();boolean administrator=false;
        if(authToken!=null){validateToken(authToken);ids.add("legacy-admin");tokens.add(authToken);administrator=true;}
        for(User user:users){if(user==null||user.id==null||!user.id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")||user.role==null||user.role.retired()||!ids.add(user.id))throw new IllegalArgumentException("PLATFORM_USERS_INVALID");if(user.taskIds!=null){if(user.role==Role.AUDITOR||user.role==Role.ADMIN||user.taskIds.size()>10000)throw new IllegalArgumentException("PLATFORM_TASK_SCOPE_INVALID");Set<String> grants=new HashSet<>();for(String task:user.taskIds)if(task==null||!task.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")||!grants.add(task))throw new IllegalArgumentException("PLATFORM_TASK_SCOPE_INVALID");}validateToken(user.token);if(!tokens.add(user.token))throw new IllegalArgumentException("PLATFORM_USER_TOKEN_COLLISION");if(user.role==Role.ADMIN)administrator=true;}
        if(!administrator&&!(accessMode==AccessMode.MANAGED&&authToken==null&&users.isEmpty()))throw new IllegalArgumentException("PLATFORM_ADMIN_REQUIRED");
    }
}
