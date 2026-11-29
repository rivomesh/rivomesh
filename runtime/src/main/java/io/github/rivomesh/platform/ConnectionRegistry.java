package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.Model;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.KafkaCdcSource;
import io.github.rivomesh.cdc.NatsJetStreamCdcSource;
import io.github.rivomesh.cdc.PulsarCdcSource;
import io.github.rivomesh.cdc.RabbitMqQueueCdcSource;
import io.github.rivomesh.cdc.RocketMqCdcSource;
import io.github.rivomesh.cdc.RedisStreamsCdcSource;
import io.github.rivomesh.cdc.TargetProduct;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Validated connection definitions with write-only credentials and revision-checked changes. */
final class ConnectionRegistry implements AutoCloseable {
    private static final String PREFIX = "connections/";
    private static final String ACCESS_PREFIX = "connection-status-access/";
    private static final int MAX_STATUS_CONNECTIONS = 200;
    private static final int MAX_RECORD_BYTES = 128 * 1024;
    private static final Pattern ID = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");
    private static final Map<String, String> ENDPOINTS = Map.ofEntries(
            Map.entry("MYSQL", "jdbc:mysql://"), Map.entry("POSTGRESQL", "jdbc:postgresql://"),
            Map.entry("ORACLE", "jdbc:oracle:thin:@"), Map.entry("SQLSERVER", "jdbc:sqlserver://"),
            Map.entry("OPENGAUSS", "jdbc:postgresql://"),
            Map.entry("GAUSSDB", "jdbc:postgresql://"), Map.entry("KINGBASE", "jdbc:kingbase8://"),
            Map.entry("DM", "jdbc:dm://"), Map.entry("OCEANBASE", "jdbc:mysql://"),
            Map.entry("GBASE_8A", "jdbc:gbase://"), Map.entry("GBASE_8C", "jdbc:gbase8c://"),
            Map.entry("GBASE_8S", "jdbc:gbasedbt-sqli://"), Map.entry("HIVE", "jdbc:hive2://"),
            Map.entry("RABBITMQ", "amqps?://"), Map.entry("NATS_JETSTREAM", "nats://|tls://"),
            Map.entry("RABBITMQ_QUEUE", "amqps?://"),
            Map.entry("RABBITMQ_STREAM", "rabbitmq-stream://"),
            Map.entry("KAFKA", "kafka://"), Map.entry("REDIS_STREAMS", "rediss?://"),
            Map.entry("PULSAR", "pulsar(?:\\+ssl)?://"), Map.entry("ROCKETMQ", "rocketmq://"),
            Map.entry("ACTIVEMQ_ARTEMIS", "artemis://"), Map.entry("ACTIVEMQ_CLASSIC", "activemq://"),
            Map.entry("CLICKHOUSE", "https?://"), Map.entry("DORIS", "jdbc:mysql://"));
    private static final Pattern ORACLE_ENDPOINT = Pattern.compile(
            "jdbc:oracle:thin:@(?://[^/\\s@]+/[A-Za-z0-9._-]+|[^:\\s@]+:[0-9]{1,5}:[A-Za-z0-9._-]+)");

    private static final Pattern REPORTED_VERSION = Pattern.compile("(?im)(?:^|\\bVersion +)([0-9]{1,3}(?:[.][0-9]{1,8}){1,4})(?![.0-9])");
    private static final Set<String> JDBC_PROBES = Set.of("MYSQL", "POSTGRESQL", "ORACLE", "SQLSERVER",
            "OPENGAUSS", "GAUSSDB", "KINGBASE", "DM", "OCEANBASE", "GBASE_8C", "GBASE_8S");
    private static final Map<String, List<Map<String, String>>> PRODUCT_ROLES = new LinkedHashMap<>();

    static {
        for (var row : AdapterCatalog.entries()) {
            String product = row.get("id");
            if (!ENDPOINTS.containsKey(product)
                    || "PLANNED".equals(row.get("status")) && !"GAUSSDB".equals(product)) continue;
            var role = new LinkedHashMap<>(row);
            role.remove("id");
            PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>()).add(Map.copyOf(role));
        }
    }

    enum Role { SOURCE, SINK }

    record KafkaSourceSettings(List<String> additionalBootstrapServers, String securityProtocol,
                               String saslMechanism, String tlsTrustCertsFilePath) {
        private static final KafkaSourceSettings DEFAULT = new KafkaSourceSettings(List.of(), "PLAINTEXT", "PLAIN", null);

        KafkaSourceSettings { additionalBootstrapServers = List.copyOf(additionalBootstrapServers); }

        Map<String, Object> view() {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("additionalBootstrapServers", additionalBootstrapServers);
            result.put("securityProtocol", securityProtocol);
            result.put("saslMechanism", saslMechanism);
            if (tlsTrustCertsFilePath != null) result.put("tlsTrustCertsFilePath", tlsTrustCertsFilePath);
            return result;
        }
    }

    record PulsarSourceSettings(String adminUrl, String cluster, String listenerName, String tlsTrustCertsFilePath) {
        Map<String, Object> view() {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("adminUrl", adminUrl);
            result.put("cluster", cluster);
            if (listenerName != null) result.put("listenerName", listenerName);
            if (tlsTrustCertsFilePath != null) result.put("tlsTrustCertsFilePath", tlsTrustCertsFilePath);
            return result;
        }
    }

    record NatsSourceSettings(List<String> endpoints) {
        NatsSourceSettings { endpoints = List.copyOf(endpoints); }
    }

    record MysqlGroupSettings(List<String> additionalMembers) {
        MysqlGroupSettings { additionalMembers = List.copyOf(additionalMembers); }
    }

    record RabbitQueueSourceSettings(String adminUrl) {}

    record RocketSourceSettings(String cluster, String broker, List<String> endpoints) {
        RocketSourceSettings { endpoints = List.copyOf(endpoints); }
    }

    record ArtemisSourceSettings(String brokerName) {}

    record ClassicSourceSettings(String brokerName, String adminUrl) {}

    record RoleSettings(String username, String credential, String database, String businessSchema,
                        String managementSchema, String listenerName, KafkaSourceSettings kafka,
                        PulsarSourceSettings pulsar, NatsSourceSettings natsJetStream, MysqlGroupSettings mysqlGroup,
                        RabbitQueueSourceSettings rabbitQueue, RocketSourceSettings rocketmq,
                        ArtemisSourceSettings artemis, ClassicSourceSettings classic, String expectedVersion) {
        private static final RoleSettings SHARED = new RoleSettings(null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null);

        Map<String, Object> view(String sharedCredential) {
            var view = new LinkedHashMap<String, Object>();
            if (username != null) view.put("username", username);
            view.put("credentialConfigured", credential != null || sharedCredential != null);
            view.put("credentialOverride", credential != null);
            if (database != null) view.put("database", database);
            if (businessSchema != null) view.put("businessSchema", businessSchema);
            if (managementSchema != null) view.put("managementSchema", managementSchema);
            if (listenerName != null) view.put("listenerName", listenerName);
            if (kafka != null) view.put("kafka", kafka.view());
            if (pulsar != null) view.put("pulsar", pulsar.view());
            if (natsJetStream != null) view.put("natsJetStream", Map.of("endpoints", natsJetStream.endpoints()));
            if (mysqlGroup != null) view.put("mysqlGroup", mysqlGroup);
            if (rabbitQueue != null) view.put("rabbitQueue", rabbitQueue);
            if (rocketmq != null) view.put("rocketmq", rocketmq);
            if (artemis != null) view.put("artemis", artemis);
            if (classic != null) view.put("classic", classic);
            if (expectedVersion != null) view.put("expectedVersion", expectedVersion);
            return view;
        }
    }

    record ProbeObservation(String status, String code, String nodeId, String observedAt, String revision, long elapsedMillis,
                            Role role, String serverVersion) {}

    record Definition(String id, String revision, String name, String product, String endpoint, String username,
                      String credential, String createdAt, String updatedAt, ProbeObservation lastTest,
                      Map<Role, RoleSettings> roles) {
        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, null);
        }

        Definition {
            if (roles != null) roles = Map.copyOf(roles);
        }

        private Map<Role, RoleSettings> enabledRoles() {
            return roles == null ? implicitRoles(product) : roles;
        }

        RoleSettings roleSettings(Role role) {
            RoleSettings settings = enabledRoles().get(role);
            if (settings == null) throw new TaskService.Conflict("CONNECTION_ROLE_DISABLED");
            return settings;
        }

        Definition forRole(Role role) {
            RoleSettings settings = roleSettings(role);
            return new Definition(id, revision, name, product, endpoint,
                    settings.username == null ? username : settings.username,
                    settings.credential == null ? credential : settings.credential,
                    createdAt, updatedAt, lastTest, roles);
        }

        Map<String, Object> view() {
            Map<String, Object> view = new LinkedHashMap<>(Map.of("id", id, "revision", revision, "name", name,
                    "product", product, "endpoint", endpoint, "username", username, "credentialConfigured", credential != null,
                    "createdAt", createdAt, "updatedAt", updatedAt, "status", lastTest == null ? "UNTESTED" : lastTest.status));
            if (lastTest != null) view.put("lastTest", lastTest);
            Map<Role, Map<String, Object>> enabled = new EnumMap<>(Role.class);
            enabledRoles().forEach((role, settings) -> enabled.put(role, settings.view(credential)));
            view.put("roles", enabled);
            return view;
        }
    }

    record Page(List<Map<String, Object>> connections, String next) {}
    record StatusAccess(String revision, List<String> connections) {
        StatusAccess { connections = List.copyOf(connections); }
    }
    private record Current(Definition definition, long revision) {}
    private record AccessState(StatusAccess access, long revision) {}

    private final Path directory;
    private final RatisControlStore ratis;
    private final ControlCipher clusterCipher;
    private final Runnable authorizeStore;
    private ControlCipher localCipher;
    private final ThreadPoolExecutor probes = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), job -> {
                Thread thread = new Thread(job, "rivomesh-connection-probe");
                thread.setDaemon(true);
                return thread;
            });

    ConnectionRegistry(Path directory, RatisControlStore ratis, ControlCipher clusterCipher, Runnable authorizeStore) {
        this.directory = directory;
        this.ratis = ratis;
        this.clusterCipher = clusterCipher;
        this.authorizeStore = authorizeStore;
    }

    Page page(String after, int limit) throws IOException {
        if (!after.isEmpty()) requireId(after);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
        authorizeStore.run();
        List<Definition> matches = new ArrayList<>();
        if (ratis != null) {
            for (var item : ratis.scan(PREFIX, after.isEmpty() ? "" : PREFIX + after, limit + 1))
                matches.add(decode(item.key().substring(PREFIX.length()), item.value().value()));
        } else if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            try (var paths = Files.list(directory)) {
                List<String> ids = paths.map(Path::getFileName).map(Path::toString)
                        .filter(name -> name.endsWith(".connection"))
                        .map(name -> name.substring(0, name.length() - ".connection".length()))
                        .filter(id -> ID.matcher(id).matches() && id.compareTo(after) > 0)
                        .sorted().limit(limit + 1L).toList();
                for (String id : ids) matches.add(readLocal(id));
            }
        }
        int end = Math.min(limit, matches.size());
        return new Page(matches.subList(0, end).stream().map(Definition::view).toList(),
                end < matches.size() ? matches.get(end - 1).id : null);
    }

    Map<String, Object> get(String id) throws IOException {
        requireId(id);
        authorizeStore.run();
        return require(read(id)).view();
    }

    StatusAccess statusAccess(String accountKey) throws IOException {
        authorizeStore.run();
        return readStatusAccess(accountKey).access();
    }

    synchronized StatusAccess grantStatus(String accountKey, JsonNode request) throws IOException {
        if (accountKey == null || !accountKey.matches("[a-f0-9]{64}") || !request.isObject()
                || request.size() != 2 || !request.has("expectedRevision")
                || !request.path("connections").isArray() || request.path("connections").size() > MAX_STATUS_CONNECTIONS)
            throw new IllegalArgumentException("CONNECTION_STATUS_ACCESS_INVALID");
        String expected = request.get("expectedRevision").isNull() ? null : text(request, "expectedRevision", 36, false);
        authorizeStore.run();
        var current = readStatusAccess(accountKey);
        if (!Objects.equals(expected, current.access().revision())) throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        var ids = new java.util.TreeSet<String>();
        for (JsonNode value : request.path("connections")) {
            if (!value.isTextual() || !ids.add(value.textValue())) throw new IllegalArgumentException("CONNECTION_STATUS_ACCESS_INVALID");
            requireId(value.textValue());
            if (java.util.Collections.binarySearch(current.access().connections(), value.textValue()) < 0) require(read(value.textValue()));
        }
        var next = new StatusAccess(UUID.randomUUID().toString(), List.copyOf(ids));
        String key = ACCESS_PREFIX + accountKey;
        String sealed = cipher().seal(key, Model.JSON.writeValueAsString(next));
        if (ratis == null) {
            PrivateFiles.write(statusAccessPath(accountKey), sealed.getBytes(StandardCharsets.US_ASCII));
        } else if (ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), key, current.revision(), sealed)).status()
                != RatisControlStore.Status.APPLIED) {
            throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        }
        return next;
    }

    Page statusPage(String accountKey, String after, int limit, Set<String> allowedNodes) throws IOException {
        if (!after.isEmpty()) requireId(after);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
        var access = statusAccess(accountKey);
        var rows = new ArrayList<Map<String, Object>>();
        String last = null;
        boolean more = false;
        for (String id : access.connections()) {
            if (id.compareTo(after) <= 0) continue;
            var definition = read(id).definition();
            if (definition == null) continue;
            if (rows.size() == limit) {
                more = true;
                break;
            }
            var observation = definition.lastTest();
            boolean visibleObservation = observation != null && (allowedNodes == null || allowedNodes.contains(observation.nodeId()));
            var row = new LinkedHashMap<String, Object>(Map.of("id", id, "product", definition.product(), "name", definition.name(),
                    "roles", definition.enabledRoles().keySet().stream().sorted().toList(),
                    "status", visibleObservation ? observation.status() : "UNTESTED"));
            if (visibleObservation) row.put("lastTest", observation);
            rows.add(row);
            last = id;
        }
        if (!Objects.equals(access.revision(), statusAccess(accountKey).revision()))
            throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        return new Page(List.copyOf(rows), more ? last : null);
    }

    private Path statusAccessPath(String accountKey) {
        return directory.resolve(accountKey + ".status-access");
    }

    private AccessState readStatusAccess(String accountKey) throws IOException {
        var empty = new AccessState(new StatusAccess(null, List.of()), 0);
        if (accountKey == null || !accountKey.matches("[a-f0-9]{64}")) return empty;
        String key = ACCESS_PREFIX + accountKey;
        String sealed;
        long revision = 0;
        if (ratis == null) {
            Path file = statusAccessPath(accountKey);
            if (Files.isSymbolicLink(file)) throw new IOException("CONNECTION_STORAGE_INVALID");
            try {
                sealed = new String(PrivateFiles.read(file, MAX_RECORD_BYTES), StandardCharsets.US_ASCII);
            } catch (NoSuchFileException absent) { return empty; }
        } else {
            var state = ratis.value(key);
            revision = state.revision();
            if (revision == 0) return empty;
            sealed = state.value();
        }
        var saved = Model.JSON.readValue(cipher().open(key, sealed), StatusAccess.class);
        if (saved.revision() == null || saved.connections().size() > MAX_STATUS_CONNECTIONS
                || !saved.connections().equals(saved.connections().stream().distinct().sorted().toList())
                || saved.connections().stream().anyMatch(id -> !ID.matcher(id).matches()))
            throw new IOException("CONNECTION_STORAGE_INVALID");
        return new AccessState(saved, revision);
    }

    Definition binding(String id, String expectedRevision) throws IOException {
        requireId(id);
        authorizeStore.run();
        Definition entry = require(read(id));
        if (!entry.revision.equals(expectedRevision)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        return entry;
    }

    synchronized Map<String, Object> save(String id, JsonNode request) throws IOException {
        boolean create = id == null;
        Set<String> allowed = new HashSet<>(List.of("name", "endpoint", "username", "credential", "roles"));
        allowed.addAll(create ? List.of("id", "product") : List.of("expectedRevision"));
        if (!request.isObject()) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        for (var fields = request.fieldNames(); fields.hasNext();)
            if (!allowed.contains(fields.next())) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        id = create ? text(request, "id", 64, false) : id;
        requireId(id);
        authorizeStore.run();
        var current = read(id);
        Definition prior = current.definition;
        if (create && prior != null) throw new TaskService.Conflict("CONNECTION_EXISTS");
        if (!create && !require(current).revision.equals(text(request, "expectedRevision", 36, false)))
            throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");

        String name = text(request, "name", 120, false);
        String product = create ? text(request, "product", 32, false) : prior.product;
        String endpoint = text(request, "endpoint", 4096, false);
        if ("ORACLE".equals(product)) endpoint = OracleTcpsAddress.withRequiredIdentity(endpoint);
        String username = text(request, "username", 256, true);
        validateEndpoint(product, endpoint);
        String credential = request.has("credential") ? credential(request.get("credential")) : prior == null ? null : prior.credential;
        if (prior != null && !request.has("credential") && prior.credential != null
                && (!endpoint.equals(prior.endpoint) || !username.equals(prior.username)))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        Map<Role, RoleSettings> roles = readRoles(product, request.get("roles"), prior);
        if ("ORACLE".equals(product) && OracleTcpsAddress.isValid(endpoint) && roles.containsKey(Role.SOURCE))
            throw new IllegalArgumentException("CONNECTION_ORACLE_TCPS_DESTINATION_ONLY");
        if (prior != null) protectRoleCredentials(prior, endpoint, username, credential, roles, request);
        String now = Instant.now().toString();
        var changed = new Definition(id, UUID.randomUUID().toString(), name, product, endpoint, username,
                credential, prior == null ? now : prior.createdAt, now, null, roles);
        if ("KAFKA".equals(product) && roles.containsKey(Role.SOURCE)) validateKafkaSource(changed, prior, request);
        if ("REDIS_STREAMS".equals(product) && roles.containsKey(Role.SOURCE))
            RedisStreamsCdcSource.validateEndpoint(endpoint);
        if ("PULSAR".equals(product) && roles.containsKey(Role.SOURCE)) validatePulsarSource(changed, prior, request);
        if ("NATS_JETSTREAM".equals(product) && roles.containsKey(Role.SOURCE)) validateNatsSource(changed, prior, request);
        if ("RABBITMQ_QUEUE".equals(product) && roles.containsKey(Role.SOURCE)) validateRabbitQueueSource(changed, prior, request);
        if ("RABBITMQ_STREAM".equals(product) && roles.containsKey(Role.SOURCE)) rabbitStreamSource(changed.forRole(Role.SOURCE));
        if ("ROCKETMQ".equals(product) && roles.containsKey(Role.SOURCE))
            RocketMqCdcSource.validateConnection(rocketSource(changed.forRole(Role.SOURCE)));
        if ("ACTIVEMQ_ARTEMIS".equals(product) && roles.containsKey(Role.SOURCE))
            io.github.rivomesh.cdc.ArtemisCdcSource.validateConnection(artemisSource(changed.forRole(Role.SOURCE)));
        if ("ACTIVEMQ_CLASSIC".equals(product) && roles.containsKey(Role.SOURCE))
            validateClassicSource(changed, prior, request);
        if ("MYSQL".equals(product) && roles.containsKey(Role.SOURCE)) validateMysqlGroup(changed, prior, request);
        store(changed, current.revision, create ? "CONNECTION_EXISTS" : "CONNECTION_REVISION_CHANGED");
        return changed.view();
    }

    private void store(Definition changed, long expected, String conflict) throws IOException {
        String id = changed.id;
        String sealed = cipher().seal(PREFIX + id, Model.JSON.writeValueAsString(changed));
        if (ratis == null) {
            PrivateFiles.write(path(id), sealed.getBytes(StandardCharsets.US_ASCII));
        } else {
            var write = new RatisControlStore.Change(PREFIX + id, expected, sealed);
            var result = ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), List.of(write)));
            if (result.status() != RatisControlStore.Status.APPLIED)
                throw new TaskService.Conflict(conflict);
        }
    }

    record ProbeRequest(String revision, Role role, String executorNodeId) {
        static ProbeRequest read(JsonNode request) {
            if (!request.isObject() || request.size() != 1 + (request.has("role") ? 1 : 0)
                    + (request.has("executorNodeId") ? 1 : 0))
                throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
            String expected = text(request, "expectedRevision", 36, false);
            Role role = request.has("role") ? ConnectionRegistry.role(text(request, "role", 6, false)) : null;
            String node = request.has("executorNodeId") ? text(request, "executorNodeId", 64, false) : null;
            if (node != null && !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))
                throw new IllegalArgumentException("CONNECTION_EXECUTOR_INVALID");
            return new ProbeRequest(expected, role, node);
        }
    }

    @FunctionalInterface
    interface ProbeGuard {
        void check() throws IOException;
    }

    Definition test(String id, JsonNode request, String executor) throws IOException {
        var probe = ProbeRequest.read(request);
        if (probe.executorNodeId() != null && !probe.executorNodeId().equals(executor))
            throw new IllegalArgumentException("CONNECTION_EXECUTOR_INVALID");
        return test(id, probe.revision(), probe.role(), executor, () -> {});
    }

    Definition test(String id, String expected, Role role, String executor, ProbeGuard guard) throws IOException {
        requireId(id);
        guard.check();
        authorizeStore.run();
        Definition defined = require(read(id));
        if (!defined.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        boolean kafkaSource = "KAFKA".equals(defined.product) && role == Role.SOURCE;
        boolean redisSource = "REDIS_STREAMS".equals(defined.product) && role == Role.SOURCE;
        boolean pulsarSource = "PULSAR".equals(defined.product) && role == Role.SOURCE;
        boolean natsSource = "NATS_JETSTREAM".equals(defined.product) && role == Role.SOURCE;
        boolean rabbitQueue = "RABBITMQ_QUEUE".equals(defined.product) && role == Role.SOURCE;
        boolean rabbitStream = "RABBITMQ_STREAM".equals(defined.product) && role == Role.SOURCE;
        boolean rocketSource = "ROCKETMQ".equals(defined.product) && role == Role.SOURCE;
        boolean artemisSource = "ACTIVEMQ_ARTEMIS".equals(defined.product) && role == Role.SOURCE;
        boolean classicSource = "ACTIVEMQ_CLASSIC".equals(defined.product) && role == Role.SOURCE;
        if (!kafkaSource && !redisSource && !pulsarSource && !natsSource && !rabbitQueue && !rabbitStream && !rocketSource
                && !artemisSource && !classicSource && !JDBC_PROBES.contains(defined.product))
            throw new TaskService.Conflict("CONNECTION_PROBE_UNAVAILABLE");
        Definition login = role == null ? defined : defined.forRole(role);

        long started = System.nanoTime();
        ProbeResult result = observe(() -> {
            if (kafkaSource) return new ProbeResult(kafkaObservation(login));
            if (redisSource) return new ProbeResult(redisObservation(login));
            if (pulsarSource) return new ProbeResult(pulsarObservation(login));
            if (natsSource) return new ProbeResult(natsObservation(login));
            if (rabbitQueue) return new ProbeResult(rabbitQueueObservation(login));
            if (rabbitStream) return new ProbeResult(rabbitStreamObservation(login));
            if (rocketSource) return new ProbeResult(rocketSourceObservation(login));
            if (artemisSource || classicSource) return new ProbeResult(activeMqObservation(login));
            return jdbcObservation(login);
        }, () -> new ProbeResult("CONNECTION_TIMEOUT"));
        String code = result.code();
        ProbeObservation observation = new ProbeObservation(code.equals("CONNECTION_REACHABLE") ? "REACHABLE" : "FAILED",
                code, executor, Instant.now().toString(), expected,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), role, result.serverVersion());
        synchronized (this) {
            guard.check();
            authorizeStore.run();
            Current current = read(id);
            Definition latest = require(current);
            if (!latest.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
            var tested = new Definition(id, expected, latest.name, latest.product, latest.endpoint, latest.username,
                    latest.credential, latest.createdAt, latest.updatedAt, observation, latest.roles);
            store(tested, current.revision, "CONNECTION_TEST_SUPERSEDED");
            return tested;
        }
    }

    Map<String, Object> preflight(String id, JsonNode request, String executor) throws IOException {
        if (!request.isObject() || request.size() != 2) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        Role role = role(text(request, "role", 6, false));
        Definition defined = binding(id, expected);
        RoleSettings settings = defined.roleSettings(role);
        if (!ConnectionRoleChecks.supports(defined.product))
            throw new TaskService.Conflict("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        var login = defined.forRole(role);
        var checks = observe(() -> roleChecks(login, role, settings), () -> failedLogin("CONNECTION_TIMEOUT"));
        binding(id, expected);
        return Map.of("role", role, "nodeId", executor, "revision", expected, "observedAt", Instant.now().toString(), "checks", checks);
    }

    private <T> T observe(Callable<T> inspect, Supplier<T> timeout) {
        try {
            var attempt = probes.submit(inspect);
            try {
                return attempt.get(8, TimeUnit.SECONDS);
            } catch (TimeoutException expired) {
                attempt.cancel(true);
                return timeout.get();
            } catch (InterruptedException interrupted) {
                attempt.cancel(true);
                Thread.currentThread().interrupt();
                throw new ControlStore.Unavailable(interrupted);
            } catch (ExecutionException failed) {
                throw new ControlStore.Unavailable(failed);
            }
        } catch (RejectedExecutionException busy) {
            throw new TaskService.Conflict("CONNECTION_PROBE_BUSY");
        }
    }

    /** Checks the existing destination's native engine without updating the saved connection. */
    void verifyOpenGauss(Definition connection) throws IOException {
        if (!"OPENGAUSS".equals(connection.product)) throw new IllegalArgumentException("CONNECTION_PRODUCT_MISMATCH");
        String code = observe(() -> jdbcObservation(connection), () -> new ProbeResult("CONNECTION_TIMEOUT")).code();
        if (!"CONNECTION_REACHABLE".equals(code)) throw new TaskService.Conflict(code);
        binding(connection.id, connection.revision);
    }

    private static Connection open(Definition connection, TargetProduct product) throws SQLException {
        return JdbcConnections.open(PipelineConfig.driver(product), connection.endpoint,
                connection.username.isEmpty() ? null : connection.username, connection.credential,
                ConnectionExplorer.timeoutProperties(connection.product));
    }

    private record ProbeResult(String code, String serverVersion) {
        ProbeResult(String code) { this(code, null); }
    }

    private static ProbeResult jdbcObservation(Definition connection) {
        TargetProduct product = TargetProduct.valueOf(connection.product);
        try (var database = open(connection, product)) {
            if (product.explicitGaussProduct()) GaussTargetProfile.check(database, product);
            return new ProbeResult("CONNECTION_REACHABLE", serverVersion(database));
        } catch (SQLException rejected) {
            return new ProbeResult(jdbcError(product, rejected));
        } catch (IllegalArgumentException | IllegalStateException profile) {
            return new ProbeResult(product.explicitGaussProduct() ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED");
        }
    }

    private static String serverVersion(Connection database) {
        try {
            var metadata = database.getMetaData();
            String raw = metadata.getDatabaseProductVersion();
            var reported = REPORTED_VERSION.matcher(raw == null ? "" : raw);
            if (reported.find()) return reported.group(1);
            int major = metadata.getDatabaseMajorVersion();
            int minor = metadata.getDatabaseMinorVersion();
            return major > 0 && minor >= 0 ? major + "." + minor : null;
        } catch (SQLException unavailable) {
            return null;
        }
    }

    private static String kafkaObservation(Definition login) {
        try {
            KafkaCdcSource.probeConnection(kafkaSource(login));
            return "CONNECTION_REACHABLE";
        } catch (Exception rejected) {
            Throwable cause = rejected instanceof ExecutionException ? rejected.getCause() : rejected;
            if (cause instanceof org.apache.kafka.common.errors.AuthenticationException)
                return "CONNECTION_AUTHENTICATION_FAILED";
            if (cause instanceof org.apache.kafka.common.errors.AuthorizationException)
                return "CONNECTION_AUTHORIZATION_FAILED";
            if (cause instanceof org.apache.kafka.common.errors.RetriableException || cause instanceof TimeoutException)
                return "CONNECTION_TIMEOUT";
            return "CONNECTION_PROBE_FAILED";
        }
    }

    static Config.Source kafkaSource(Definition login) {
        var source = new Config.Source();
        var configured = login.roleSettings(Role.SOURCE).kafka();
        if (configured == null) configured = KafkaSourceSettings.DEFAULT;
        source.username = login.username;
        source.password = login.credential;
        source.kafka = new Config.KafkaSource();
        source.kafka.bootstrapServers.add(KafkaCdcSource.bootstrapAddress(login.endpoint));
        source.kafka.bootstrapServers.addAll(configured.additionalBootstrapServers());
        source.kafka.securityProtocol = configured.securityProtocol();
        source.kafka.saslMechanism = configured.saslMechanism();
        source.kafka.tlsTrustCertsFilePath = configured.tlsTrustCertsFilePath();
        return source;
    }

    private static String redisObservation(Definition login) {
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.redisStreams = new Config.RedisStreamsSource();
        source.redisStreams.url = login.endpoint;
        try {
            RedisStreamsCdcSource.probeConnection(source);
            return "CONNECTION_REACHABLE";
        } catch (redis.clients.jedis.exceptions.JedisAccessControlException rejected) {
            return "CONNECTION_AUTHENTICATION_FAILED";
        } catch (redis.clients.jedis.exceptions.JedisDataException rejected) {
            return "CONNECTION_AUTHORIZATION_FAILED";
        } catch (IllegalArgumentException | IllegalStateException unsupported) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    static Config.Source pulsarSource(Definition login) {
        var configured = login.roleSettings(Role.SOURCE).pulsar();
        if (configured == null) throw new IllegalArgumentException("CONNECTION_PULSAR_SOURCE_PROFILE_REQUIRED");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.pulsar = new Config.PulsarSource();
        source.pulsar.url = login.endpoint;
        source.pulsar.adminUrl = configured.adminUrl();
        source.pulsar.cluster = configured.cluster();
        source.pulsar.listenerName = configured.listenerName();
        source.pulsar.tlsTrustCertsFilePath = configured.tlsTrustCertsFilePath();
        return source;
    }

    private static String pulsarObservation(Definition login) {
        try {
            PulsarCdcSource.probeConnection(pulsarSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.transport.pulsar.PulsarTransport.Failure rejected) {
            return switch (rejected.code) {
                case "BROKER_AUTHENTICATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "BROKER_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
            };
        } catch (IllegalArgumentException | IllegalStateException unsupported) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validatePulsarSource(Definition changed, Definition prior, JsonNode request) {
        var login = changed.forRole(Role.SOURCE);
        PulsarCdcSource.validateConnection(pulsarSource(login));
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE) || login.credential == null) return;
        boolean explicitlyEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        if (!explicitlyEntered && !Objects.equals(prior.roleSettings(Role.SOURCE).pulsar(), changed.roleSettings(Role.SOURCE).pulsar()))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    static Config.Source natsSource(Definition login) {
        var configured = login.roleSettings(Role.SOURCE).natsJetStream();
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.natsJetStream = new Config.NatsJetStreamSource();
        source.natsJetStream.url = login.endpoint;
        if (configured != null) source.natsJetStream.endpoints.addAll(configured.endpoints());
        return source;
    }

    private static String natsObservation(Definition login) {
        try {
            NatsJetStreamCdcSource.probeConnection(natsSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.nats.client.JetStreamApiException rejected) {
            return rejected.getErrorCode() == 401 || rejected.getErrorCode() == 403
                    ? "CONNECTION_AUTHORIZATION_FAILED" : "CONNECTION_PROBE_FAILED";
        } catch (javax.net.ssl.SSLException rejected) {
            return "CONNECTION_TLS_REJECTED";
        } catch (IOException unavailable) {
            return "CONNECTION_NETWORK_UNAVAILABLE";
        } catch (IllegalArgumentException | IllegalStateException unavailable) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validateNatsSource(Definition changed, Definition prior, JsonNode request) {
        var login = changed.forRole(Role.SOURCE);
        var configured = natsSource(login);
        NatsJetStreamCdcSource.validateConnection(configured);
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE) || login.credential == null) return;
        boolean explicitlyEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        var original = natsSource(prior.forRole(Role.SOURCE));
        if (!explicitlyEntered && !original.natsJetStream.endpoints.equals(configured.natsJetStream.endpoints))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    static Config.Source rabbitQueueSource(Definition login) {
        var profile = login.roleSettings(Role.SOURCE).rabbitQueue();
        if (profile == null) throw new IllegalArgumentException("CONNECTION_RABBIT_QUEUE_PROFILE_REQUIRED");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.rabbitQueue = new Config.RabbitQueueSource();
        source.rabbitQueue.url = login.endpoint;
        source.rabbitQueue.adminUrl = profile.adminUrl();
        return source;
    }

    static Config.Source artemisSource(Definition login) {
        var profile = login.roleSettings(Role.SOURCE).artemis();
        if (profile == null) throw new IllegalArgumentException("CONNECTION_ARTEMIS_SOURCE_PROFILE_REQUIRED");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.artemis = new Config.ArtemisSource();
        source.artemis.url = login.endpoint;
        source.artemis.brokerName = profile.brokerName();
        return source;
    }

    static Config.Source classicSource(Definition login) {
        var profile = login.roleSettings(Role.SOURCE).classic();
        if (profile == null) throw new IllegalArgumentException("CONNECTION_CLASSIC_SOURCE_PROFILE_REQUIRED");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.classic = new Config.ClassicSource();
        source.classic.url = login.endpoint;
        source.classic.adminUrl = profile.adminUrl();
        source.classic.brokerName = profile.brokerName();
        return source;
    }

    private static void validateClassicSource(Definition changed, Definition prior, JsonNode request) {
        io.github.rivomesh.cdc.ClassicCdcSource.validateConnection(classicSource(changed.forRole(Role.SOURCE)));
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE)
                || Objects.equals(prior.roleSettings(Role.SOURCE).classic(), changed.roleSettings(Role.SOURCE).classic()))
            return;
        boolean credentialEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        if (!credentialEntered) throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static String activeMqObservation(Definition login) {
        try {
            if ("ACTIVEMQ_ARTEMIS".equals(login.product))
                io.github.rivomesh.cdc.ArtemisCdcSource.probeConnection(artemisSource(login));
            else io.github.rivomesh.cdc.ClassicCdcSource.probeConnection(classicSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.transport.artemis.ArtemisTransport.Failure rejected) {
            return switch (rejected.code) {
                case "ARTEMIS_SECURITY_EXCEPTION" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "ARTEMIS_MANAGEMENT_REJECTED" -> "CONNECTION_AUTHORIZATION_FAILED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
            };
        } catch (io.github.rivomesh.transport.classic.ClassicTransport.Failure rejected) {
            return switch (rejected.code) {
                case "CLASSIC_AUTHORIZATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "CLASSIC_ADMIN_AUTHORIZATION_REJECTED" -> "CONNECTION_AUTHORIZATION_FAILED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
            };
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static String rabbitQueueObservation(Definition login) {
        try {
            RabbitMqQueueCdcSource.probeConnection(rabbitQueueSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.SyncFailure rejected) {
            return rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
        } catch (IllegalStateException rejected) {
            return switch (rejected.getMessage()) {
                case "RABBIT_QUEUE_SOURCE_AUTHENTICATION_FAILED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "RABBIT_QUEUE_SOURCE_MANAGEMENT_ACCESS_REQUIRED" -> "CONNECTION_AUTHORIZATION_FAILED";
                default -> "CONNECTION_PROFILE_MISMATCH";
            };
        } catch (IllegalArgumentException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validateRabbitQueueSource(Definition changed, Definition prior, JsonNode request) {
        RabbitMqQueueCdcSource.validateConnection(rabbitQueueSource(changed.forRole(Role.SOURCE)));
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE)
                || Objects.equals(prior.roleSettings(Role.SOURCE).rabbitQueue(), changed.roleSettings(Role.SOURCE).rabbitQueue()))
            return;
        boolean explicitlyEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        if (!explicitlyEntered) throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    static Config.Source rabbitStreamSource(Definition login) {
        var address = java.net.URI.create(login.endpoint);
        String host = address.getHost();
        int port = address.getPort();
        String rawPath = address.getRawPath();
        if (!"rabbitmq-stream".equals(address.getScheme()) || host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,253}")
                || port == 0 || port > 65_535 || address.getRawUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || !(rawPath.isEmpty() || rawPath.matches("/[^/]*"))
                || login.username.isBlank() || login.credential == null)
            throw new IllegalArgumentException("CONNECTION_RABBIT_STREAM_PROFILE_INVALID");
        String vhost = rawPath.isEmpty() || "/".equals(rawPath) ? "/" : address.getPath().substring(1);
        if (vhost.isBlank() || vhost.length() > 128 || vhost.chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_RABBIT_STREAM_PROFILE_INVALID");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.rabbitStream = new Config.RabbitStreamSource();
        source.rabbitStream.host = host;
        source.rabbitStream.port = port < 0 ? 5552 : port;
        source.rabbitStream.vhost = vhost;
        return source;
    }

    private static String rabbitStreamObservation(Definition login) {
        var source = rabbitStreamSource(login);
        var profile = source.rabbitStream;
        var settings = new io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Settings(profile.host, profile.port,
                profile.vhost, source.username, source.password, "rivomesh_connection_probe", profile.maxMessageBytes);
        try (var transport = new io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress(settings)) {
            transport.extent();
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Failure rejected) {
            return switch (rejected.code) {
                case "RABBIT_STREAM_SOURCE_STREAM_NOT_FOUND" -> "CONNECTION_REACHABLE";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
            };
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    static Config.Source rocketSource(Definition login) {
        var profile = login.roleSettings(Role.SOURCE).rocketmq();
        if (profile == null) throw new IllegalArgumentException("CONNECTION_ROCKET_SOURCE_PROFILE_REQUIRED");
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.rocketmq = new Config.RocketMqSource();
        source.rocketmq.url = login.endpoint;
        source.rocketmq.cluster = profile.cluster();
        source.rocketmq.broker = profile.broker();
        source.rocketmq.endpoints.addAll(profile.endpoints());
        return source;
    }

    private static String rocketSourceObservation(Definition login) {
        try {
            RocketMqCdcSource.probeConnection(rocketSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.SyncFailure rejected) {
            return rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validateKafkaSource(Definition changed, Definition prior, JsonNode request) {
        var login = changed.forRole(Role.SOURCE);
        KafkaCdcSource.validateConnection(kafkaSource(login));
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE)) return;
        var old = prior.forRole(Role.SOURCE);
        boolean explicitlyEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        if (login.credential == null || explicitlyEntered) return;
        var previous = kafkaSource(old).kafka;
        var updated = kafkaSource(login).kafka;
        if (!previous.bootstrapServers.equals(updated.bootstrapServers)
                || !previous.securityProtocol.equals(updated.securityProtocol)
                || !previous.saslMechanism.equals(updated.saslMechanism)
                || !Objects.equals(previous.tlsTrustCertsFilePath, updated.tlsTrustCertsFilePath))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static List<ConnectionRoleChecks.Check> roleChecks(Definition login, Role role, RoleSettings settings) {
        TargetProduct product = TargetProduct.valueOf(login.product);
        try (var connection = open(login, product)) {
            try { connection.setNetworkTimeout(Runnable::run, 5000); }
            catch (SQLFeatureNotSupportedException unsupported) { /* Read operations also have statement deadlines. */ }
            try { connection.setReadOnly(true); }
            catch (SQLFeatureNotSupportedException unsupported) { /* The observed statements are fixed SELECTs. */ }
            ConnectionRoleChecks.Role checked = role == Role.SOURCE ? ConnectionRoleChecks.Role.SOURCE
                    : ConnectionRoleChecks.Role.DESTINATION;
            return ConnectionRoleChecks.inspect(login.product, checked, connection, settings.database,
                    settings.businessSchema, settings.managementSchema);
        } catch (SQLException failure) {
            return failedLogin(jdbcError(product, failure));
        }
    }

    private static List<ConnectionRoleChecks.Check> failedLogin(String code) {
        return List.of(new ConnectionRoleChecks.Check("LOGIN", ConnectionRoleChecks.Status.FAILED, code, "REVIEW_CONNECTION_LOGIN"));
    }

    private static String jdbcError(TargetProduct product, SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "CONNECTION_DRIVER_UNAVAILABLE";
        if (product == TargetProduct.ORACLE && OracleTcpsAddress.tlsRejected(failure)) return "CONNECTION_TLS_REJECTED";
        String state = failure.getSQLState();
        if (state != null && state.startsWith("28") || product == TargetProduct.ORACLE && failure.getErrorCode() == 1017)
            return "CONNECTION_AUTHENTICATION_REJECTED";
        if (failure instanceof SQLTimeoutException || "HYT00".equals(state) || "HYT01".equals(state)) return "CONNECTION_TIMEOUT";
        if (state != null && state.startsWith("08")) return "CONNECTION_NETWORK_UNAVAILABLE";
        if (product.explicitGaussProduct() && "0A000".equals(state)) return "CONNECTION_PROFILE_MISMATCH";
        return "CONNECTION_PROBE_FAILED";
    }

    static List<Map<String, Object>> products() {
        return PRODUCT_ROLES.entrySet().stream().map(product -> Map.<String, Object>of(
                "id", product.getKey(), "roles", List.copyOf(product.getValue()),
                "connectionProbe", probeCapability(product.getKey()),
                "connectionPreflight", ConnectionRoleChecks.supports(product.getKey()) ? "LOCAL_JDBC" : "UNAVAILABLE",
                "connectionExplorer", ConnectionExplorer.capability(product.getKey()))).toList();
    }

    private static String probeCapability(String product) {
        if ("GAUSSDB".equals(product)) return "LOCAL_IDENTITY";
        if ("KAFKA".equals(product)) return "LOCAL_KAFKA_SOURCE";
        if ("REDIS_STREAMS".equals(product)) return "LOCAL_REDIS_SOURCE";
        if ("PULSAR".equals(product)) return "LOCAL_PULSAR_SOURCE";
        if ("NATS_JETSTREAM".equals(product)) return "LOCAL_NATS_SOURCE";
        if ("RABBITMQ_QUEUE".equals(product)) return "LOCAL_RABBIT_QUEUE_SOURCE";
        if ("RABBITMQ_STREAM".equals(product)) return "LOCAL_RABBIT_STREAM_SOURCE";
        if ("ROCKETMQ".equals(product)) return "LOCAL_ROCKET_SOURCE";
        if ("ACTIVEMQ_ARTEMIS".equals(product) || "ACTIVEMQ_CLASSIC".equals(product)) return "LOCAL_ACTIVEMQ_SOURCE";
        return JDBC_PROBES.contains(product) ? "LOCAL_JDBC" : "UNAVAILABLE";
    }

    static Role role(String value) {
        if (value == null) throw new IllegalArgumentException("CONNECTION_ROLE_INVALID");
        try { return Role.valueOf(value); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("CONNECTION_ROLE_INVALID"); }
    }

    static boolean bindingAvailable(String product, Role role) {
        return PRODUCT_ROLES.getOrDefault(product, List.of()).stream()
                .anyMatch(profile -> role.name().equals(profile.get("role")) && !"PLANNED".equals(profile.get("status")));
    }

    private static Map<Role, RoleSettings> defaultRoles(String product) {
        Map<Role, RoleSettings> roles = new EnumMap<>(Role.class);
        for (var profile : PRODUCT_ROLES.getOrDefault(product, List.of()))
            roles.put(role(profile.get("role")), RoleSettings.SHARED);
        return roles;
    }

    private static Map<Role, RoleSettings> implicitRoles(String product) {
        if (Set.of("PULSAR", "NATS_JETSTREAM", "ROCKETMQ", "ACTIVEMQ_ARTEMIS", "ACTIVEMQ_CLASSIC").contains(product))
            return Map.of(Role.SINK, RoleSettings.SHARED);
        return defaultRoles(product);
    }

    private static Map<Role, RoleSettings> readRoles(String product, JsonNode requested, Definition prior) {
        var supported = defaultRoles(product);
        var previous = prior == null ? Map.<Role, RoleSettings>of() : prior.enabledRoles();
        if (supported.isEmpty()) throw new IllegalArgumentException("CONNECTION_PRODUCT_UNAVAILABLE");
        if (requested == null) return prior == null ? implicitRoles(product) : previous;
        if (!requested.isObject() || requested.isEmpty() || requested.size() > Role.values().length)
            throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
        Map<Role, RoleSettings> result = new EnumMap<>(Role.class);
        for (var fields = requested.fields(); fields.hasNext();) {
            var field = fields.next();
            Role role = role(field.getKey());
            if (!supported.containsKey(role)) throw new IllegalArgumentException("CONNECTION_ROLE_UNAVAILABLE");
            JsonNode options = field.getValue();
            if (!options.isObject()) throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
            Set<String> allowed = allowedRoleFields(product, role);
            for (var keys = options.fieldNames(); keys.hasNext();)
                if (!allowed.contains(keys.next())) throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
            RoleSettings settings = previous.getOrDefault(role, RoleSettings.SHARED);
            result.put(role, new RoleSettings(
                    !options.has("username") ? settings.username
                            : options.hasNonNull("username") ? text(options, "username", 256, true) : null,
                    options.has("credential") ? credential(options.get("credential")) : settings.credential,
                    scope(options, "database", settings.database, 128),
                    scope(options, "businessSchema", settings.businessSchema, 63),
                    scope(options, "managementSchema", settings.managementSchema, 63),
                    pulsarListenerName(options, settings.listenerName), kafkaSourceSettings(options, settings.kafka),
                    pulsarSourceSettings(options, settings.pulsar), natsSourceSettings(options, settings.natsJetStream),
                    mysqlGroupSettings(options, settings.mysqlGroup), rabbitQueueSourceSettings(options, settings.rabbitQueue),
                    rocketSourceSettings(options, settings.rocketmq),
                    artemisSourceSettings(options, settings.artemis), classicSourceSettings(options, settings.classic),
                    sourceVersion(product, options, settings.expectedVersion)));
        }
        return result;
    }

    private static Set<String> allowedRoleFields(String product, Role role) {
        if (role == Role.SOURCE) return switch (product) {
            case "KAFKA" -> Set.of("username", "credential", "kafka");
            case "MYSQL" -> Set.of("username", "credential", "database", "mysqlGroup", "expectedVersion");
            case "POSTGRESQL", "ORACLE", "SQLSERVER" -> Set.of("username", "credential", "database", "expectedVersion");
            case "REDIS_STREAMS" -> Set.of("username", "credential");
            case "PULSAR" -> Set.of("credential", "pulsar");
            case "NATS_JETSTREAM" -> Set.of("username", "credential", "natsJetStream");
            case "RABBITMQ_QUEUE" -> Set.of("username", "credential", "rabbitQueue");
            case "RABBITMQ_STREAM" -> Set.of("username", "credential");
            case "ROCKETMQ" -> Set.of("rocketmq");
            case "ACTIVEMQ_ARTEMIS" -> Set.of("username", "credential", "artemis");
            case "ACTIVEMQ_CLASSIC" -> Set.of("username", "credential", "classic");
            default -> Set.of("username", "credential", "database");
        };
        return "PULSAR".equals(product) ? Set.of("username", "credential", "businessSchema", "managementSchema", "listenerName")
                : Set.of("username", "credential", "businessSchema", "managementSchema");
    }

    private static String sourceVersion(String product, JsonNode options, String previous) {
        String value = scope(options, "expectedVersion", previous, 40);
        if (value == null) return null;
        String pattern = switch (product) {
            case "MYSQL" -> "[1-9][0-9]{0,2}[.](?:0|[1-9][0-9]{0,2})(?:[.](?:0|[1-9][0-9]{0,3}))?";
            case "POSTGRESQL" -> "(?:17|18)(?:[.][0-9]{1,3})?";
            case "ORACLE" -> "(?:19|21)(?:[.][0-9]{1,8}){4}|19|21|23[.]26(?:(?:[.][0-9]{1,8}){3})?";
            case "SQLSERVER" -> "(?:14|15|16|17)(?:[.][0-9]{1,8}){0,3}";
            default -> "";
        };
        if (!value.matches(pattern)) throw new IllegalArgumentException("CONNECTION_SOURCE_VERSION_INVALID");
        return value;
    }

    private static RocketSourceSettings rocketSourceSettings(JsonNode options, RocketSourceSettings previous) {
        if (!options.has("rocketmq")) return previous;
        JsonNode requested = options.get("rocketmq");
        if (!requested.isObject() || requested.size() != 2 + (requested.has("endpoints") ? 1 : 0))
            throw new IllegalArgumentException("CONNECTION_ROCKET_SOURCE_PROFILE_INVALID");
        var endpoints = new ArrayList<String>();
        if (requested.has("endpoints")) {
            JsonNode addresses = requested.get("endpoints");
            if (!addresses.isArray() || addresses.size() > 9)
                throw new IllegalArgumentException("CONNECTION_ROCKET_SOURCE_PROFILE_INVALID");
            for (JsonNode address : addresses) {
                if (!address.isTextual() || address.textValue().length() > 4096)
                    throw new IllegalArgumentException("CONNECTION_ROCKET_SOURCE_PROFILE_INVALID");
                endpoints.add(address.textValue());
            }
        }
        return new RocketSourceSettings(text(requested, "cluster", 127, false), text(requested, "broker", 127, false), endpoints);
    }

    private static RabbitQueueSourceSettings rabbitQueueSourceSettings(JsonNode options, RabbitQueueSourceSettings previous) {
        if (!options.has("rabbitQueue")) return previous;
        JsonNode requested = options.get("rabbitQueue");
        if (!requested.isObject() || requested.size() != 1 || !requested.hasNonNull("adminUrl"))
            throw new IllegalArgumentException("CONNECTION_RABBIT_QUEUE_PROFILE_INVALID");
        return new RabbitQueueSourceSettings(text(requested, "adminUrl", 4096, false));
    }

    private static ArtemisSourceSettings artemisSourceSettings(JsonNode options, ArtemisSourceSettings previous) {
        if (!options.has("artemis")) return previous;
        JsonNode requested = options.get("artemis");
        if (!requested.isObject() || requested.size() != 1)
            throw new IllegalArgumentException("CONNECTION_ARTEMIS_SOURCE_PROFILE_INVALID");
        return new ArtemisSourceSettings(text(requested, "brokerName", 128, false));
    }

    private static ClassicSourceSettings classicSourceSettings(JsonNode options, ClassicSourceSettings previous) {
        if (!options.has("classic")) return previous;
        JsonNode requested = options.get("classic");
        if (!requested.isObject() || requested.size() != 2)
            throw new IllegalArgumentException("CONNECTION_CLASSIC_SOURCE_PROFILE_INVALID");
        return new ClassicSourceSettings(text(requested, "brokerName", 128, false), text(requested, "adminUrl", 4096, false));
    }

    private static MysqlGroupSettings mysqlGroupSettings(JsonNode options, MysqlGroupSettings previous) {
        if (!options.has("mysqlGroup")) return previous;
        var requested = options.get("mysqlGroup");
        if (requested.isNull()) return null;
        JsonNode members = requested.path("additionalMembers");
        if (!requested.isObject() || requested.size() != 1 || !members.isArray()
                || members.isEmpty() || members.size() > 19)
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        var distinct = new java.util.LinkedHashSet<String>();
        for (JsonNode member : members) {
            if (!member.isTextual() || !distinct.add(mysqlGroupMember(member.textValue())))
                throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        }
        return new MysqlGroupSettings(List.copyOf(distinct));
    }

    static String mysqlGroupMember(String member) {
        java.net.URI address;
        try { address = java.net.URI.create("mysql://" + member); }
        catch (IllegalArgumentException failure) { throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID"); }
        if (address.getHost() == null || address.getPort() < 1 || address.getPort() > 65535
                || address.getUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || !address.getRawPath().isEmpty())
            throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        return address.getHost().toLowerCase(java.util.Locale.ROOT) + ":" + address.getPort();
    }

    private static void validateMysqlGroup(Definition changed, Definition prior, JsonNode request) {
        var group = changed.roleSettings(Role.SOURCE).mysqlGroup();
        if (group != null) {
            java.net.URI primary;
            try { primary = java.net.URI.create(changed.endpoint.substring("jdbc:".length())); }
            catch (IllegalArgumentException failure) { throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID"); }
            int port = primary.getPort() == -1 ? 3306 : primary.getPort();
            if (primary.getHost() == null || primary.getUserInfo() != null || primary.getRawFragment() != null
                    || group.additionalMembers().contains(mysqlGroupMember(primary.getHost() + ":" + port)))
                throw new IllegalArgumentException("CONNECTION_MYSQL_GROUP_INVALID");
        }
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE)
                || Objects.equals(group, prior.roleSettings(Role.SOURCE).mysqlGroup())) return;
        var login = changed.forRole(Role.SOURCE);
        boolean entered = changed.roleSettings(Role.SOURCE).credential() == null ? request.hasNonNull("credential")
                : request.path("roles").path("SOURCE").hasNonNull("credential");
        if (login.credential() != null && !entered)
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static NatsSourceSettings natsSourceSettings(JsonNode options, NatsSourceSettings previous) {
        if (!options.has("natsJetStream")) return previous;
        JsonNode requested = options.get("natsJetStream");
        if (requested.isNull()) return null;
        JsonNode addresses = requested.path("endpoints");
        if (!requested.isObject() || requested.size() != 1 || !addresses.isArray() || addresses.size() > 19)
            throw new IllegalArgumentException("CONNECTION_NATS_SOURCE_PROFILE_INVALID");
        var endpoints = new ArrayList<String>();
        for (JsonNode address : addresses) {
            if (!address.isTextual() || address.textValue().length() > 4096)
                throw new IllegalArgumentException("CONNECTION_NATS_SOURCE_PROFILE_INVALID");
            endpoints.add(address.textValue());
        }
        return new NatsSourceSettings(endpoints);
    }

    private static PulsarSourceSettings pulsarSourceSettings(JsonNode options, PulsarSourceSettings previous) {
        if (!options.has("pulsar")) return previous;
        JsonNode requested = options.get("pulsar");
        if (!requested.isObject()) throw new IllegalArgumentException("CONNECTION_PULSAR_SOURCE_PROFILE_REQUIRED");
        var allowed = Set.of("adminUrl", "cluster", "listenerName", "tlsTrustCertsFilePath");
        for (var names = requested.fieldNames(); names.hasNext();)
            if (!allowed.contains(names.next())) throw new IllegalArgumentException("CONNECTION_PULSAR_SOURCE_PROFILE_INVALID");
        return new PulsarSourceSettings(scope(requested, "adminUrl", previous == null ? null : previous.adminUrl(), 4096),
                scope(requested, "cluster", previous == null ? null : previous.cluster(), 128),
                scope(requested, "listenerName", previous == null ? null : previous.listenerName(), 128),
                scope(requested, "tlsTrustCertsFilePath", previous == null ? null : previous.tlsTrustCertsFilePath(), 4096));
    }

    private static KafkaSourceSettings kafkaSourceSettings(JsonNode options, KafkaSourceSettings previous) {
        if (!options.has("kafka")) return previous;
        JsonNode requested = options.get("kafka");
        if (requested.isNull()) return null;
        var allowed = Set.of("additionalBootstrapServers", "securityProtocol", "saslMechanism", "tlsTrustCertsFilePath");
        if (!requested.isObject()) throw new IllegalArgumentException("CONNECTION_KAFKA_PROFILE_INVALID");
        for (var names = requested.fieldNames(); names.hasNext();)
            if (!allowed.contains(names.next())) throw new IllegalArgumentException("CONNECTION_KAFKA_PROFILE_INVALID");
        var defaults = previous == null ? KafkaSourceSettings.DEFAULT : previous;
        var additional = new ArrayList<>(defaults.additionalBootstrapServers());
        if (requested.has("additionalBootstrapServers")) {
            var addresses = requested.get("additionalBootstrapServers");
            if (!addresses.isArray() || addresses.size() > 19)
                throw new IllegalArgumentException("CONNECTION_KAFKA_PROFILE_INVALID");
            additional.clear();
            for (JsonNode address : addresses) {
                if (!address.isTextual() || address.textValue().length() > 255)
                    throw new IllegalArgumentException("CONNECTION_KAFKA_PROFILE_INVALID");
                additional.add(address.textValue());
            }
        }
        return new KafkaSourceSettings(additional, scope(requested, "securityProtocol", defaults.securityProtocol(), 32),
                scope(requested, "saslMechanism", defaults.saslMechanism(), 32),
                scope(requested, "tlsTrustCertsFilePath", defaults.tlsTrustCertsFilePath(), 4096));
    }

    private static String pulsarListenerName(JsonNode options, String previous) {
        if (!options.has("listenerName")) return previous;
        // Null input clears the listener on subsequent task bindings; an absent option leaves task-level settings alone.
        JsonNode option = options.get("listenerName");
        if (option.isNull()) return "";
        String value = option.textValue();
        if (!io.github.rivomesh.transport.pulsar.PulsarTransport.Settings.validListenerName(value))
            throw new IllegalArgumentException("CONNECTION_PULSAR_LISTENER_NAME_INVALID");
        return value;
    }

    private static String scope(JsonNode options, String name, String previous, int maxBytes) {
        if (!options.has(name)) return previous;
        if (!options.hasNonNull(name)) return null;
        String value = options.get(name).textValue();
        if (value == null || value.isBlank() || value.length() > maxBytes
                || value.getBytes(StandardCharsets.UTF_8).length > maxBytes || value.chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_ROLE_SCOPE_INVALID");
        return value;
    }

    private static void protectRoleCredentials(Definition prior, String endpoint, String username, String credential,
                                               Map<Role, RoleSettings> roles, JsonNode request) {
        var previous = prior.enabledRoles();
        for (var entry : roles.entrySet()) {
            RoleSettings settings = entry.getValue();
            JsonNode requested = request.path("roles").path(entry.getKey().name());
            boolean retainedSecret = settings.credential != null ? !requested.hasNonNull("credential")
                    : credential != null && !request.has("credential");
            RoleSettings old = previous.getOrDefault(entry.getKey(), RoleSettings.SHARED);
            String oldUsername = old.username == null ? prior.username : old.username;
            String newUsername = settings.username == null ? username : settings.username;
            boolean sameLogin = settings.credential != null ? newUsername.equals(oldUsername)
                    : newUsername.equals(prior.username) || old.credential == null && newUsername.equals(oldUsername);
            if (retainedSecret && (!endpoint.equals(prior.endpoint) || !sameLogin))
                throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        }
    }

    @Override public void close() { probes.shutdownNow(); }

    private static void validateEndpoint(String product, String endpoint) {
        String prefix = ENDPOINTS.get(product);
        if (prefix == null || !endpoint.matches("(?:" + prefix + ")[^\\s]+")
                || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        if (product.equals("ORACLE") && !ORACLE_ENDPOINT.matcher(endpoint).matches() && !OracleTcpsAddress.isValid(endpoint)) {
            throw new IllegalArgumentException(OracleTcpsAddress.isTcps(endpoint)
                    ? "CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED" : "CONNECTION_ORACLE_SERVICE_REQUIRED");
        }
    }

    private static String text(JsonNode document, String field, int maximum, boolean optional) {
        var value = document.path(field);
        if (optional && value.isMissingNode()) return "";
        if (!value.isTextual() || value.textValue().length() > maximum || (!optional && value.textValue().isBlank())
                || value.textValue().chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        return value.textValue().strip();
    }

    private static String credential(JsonNode value) {
        if (value.isNull()) return null;
        if (!value.isTextual() || value.textValue().isEmpty() || value.textValue().length() > 4096
                || value.textValue().indexOf(0) >= 0) throw new IllegalArgumentException("CONNECTION_CREDENTIAL_INVALID");
        return value.textValue();
    }

    private static void requireId(String id) {
        if (id == null || !ID.matcher(id).matches()) throw new IllegalArgumentException("CONNECTION_ID_INVALID");
    }

    private static Definition require(Current value) {
        if (value.definition == null) throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        return value.definition;
    }

    private Current read(String id) throws IOException {
        if (ratis == null) {
            try { return new Current(readLocal(id), 0); }
            catch (NoSuchFileException absent) { return new Current(null, 0); }
        }
        var value = ratis.value(PREFIX + id);
        return new Current(value.revision() == 0 ? null : decode(id, value.value()), value.revision());
    }

    private Path path(String id) {
        return directory.resolve(id + ".connection");
    }

    private Definition readLocal(String id) throws IOException {
        Path path = path(id);
        if (Files.isSymbolicLink(path)) throw new IOException("CONNECTION_STORAGE_INVALID");
        return decode(id, new String(PrivateFiles.read(path, MAX_RECORD_BYTES), StandardCharsets.US_ASCII));
    }

    private Definition decode(String id, String value) throws IOException {
        var definition = Model.JSON.readValue(cipher().open(PREFIX + id, value), Definition.class);
        if (!Objects.equals(id, definition.id)) throw new IOException("CONNECTION_STORAGE_INVALID");
        return definition;
    }

    private synchronized ControlCipher cipher() throws IOException {
        if (clusterCipher != null) return clusterCipher;
        if (localCipher != null) return localCipher;
        PrivateFiles.directory(directory);
        Path path = directory.resolve("registry.key");
        if (Files.isSymbolicLink(path)) throw new IOException("CONNECTION_STORAGE_INVALID");
        String encoded;
        try {
            encoded = new String(PrivateFiles.read(path, 128), StandardCharsets.US_ASCII);
        } catch (NoSuchFileException absent) {
            try (var definitions = Files.newDirectoryStream(directory, "*.connection")) {
                if (definitions.iterator().hasNext()) throw new IOException("CONNECTION_KEY_MISSING");
            }
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            encoded = Base64.getEncoder().encodeToString(key);
            java.util.Arrays.fill(key, (byte) 0);
            PrivateFiles.write(path, encoded.getBytes(StandardCharsets.US_ASCII));
        }
        localCipher = new ControlCipher(encoded, "local", "connection-registry");
        return localCipher;
    }
}
