package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.Model;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleJdbcAddress;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.KafkaCdcSource;
import io.github.rivomesh.cdc.NatsSourceBinding;
import io.github.rivomesh.cdc.PulsarCdcSource;
import io.github.rivomesh.cdc.RabbitMqQueueCdcSource;
import io.github.rivomesh.cdc.RocketMqCdcSource;
import io.github.rivomesh.cdc.RedisStreamsCdcSource;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.ClickHouseCatalog;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.AnalyticalTargetProvider;

import io.github.rivomesh.transport.ibmmq.IbmMqAddress;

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
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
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
            Map.entry("MYSQL", "jdbc:mysql://"),
            Map.entry("POLARDB", "jdbc:mysql://"), Map.entry("MARIADB", "jdbc:mysql://"), Map.entry("PERCONA_SERVER", "jdbc:mysql://"), Map.entry("TIDB", "jdbc:mysql://"), Map.entry("POSTGRESQL", "jdbc:postgresql://"),
            Map.entry("ORACLE", "jdbc:oracle:thin:@"), Map.entry("SQLSERVER", "jdbc:sqlserver://"),
            Map.entry("OPENGAUSS", "jdbc:postgresql://"),
            Map.entry("GAUSSDB", "jdbc:postgresql://"), Map.entry("KINGBASE", "jdbc:kingbase8://"),
            Map.entry("DM", "jdbc:dm://"), Map.entry("OCEANBASE", "jdbc:mysql://"),
            Map.entry("IBM_DB2", "jdbc:db2://"),
            Map.entry("OSCAR", "jdbc:oscar://"), Map.entry("GBASE_8A", "jdbc:gbase://"), Map.entry("GBASE_8C", "jdbc:gbase8c://"),
            Map.entry("GBASE_8S", "jdbc:gbasedbt-sqli://"), Map.entry("HIVE", "jdbc:hive2://"),
            Map.entry("RABBITMQ", "amqps?://"), Map.entry("NATS_JETSTREAM", "nats://|tls://"),
            Map.entry("RABBITMQ_QUEUE", "amqps?://"),
            Map.entry("RABBITMQ_STREAM", "rabbitmq-stream(?:\\+tls)?://"),
            Map.entry("KAFKA", "kafka://"), Map.entry("REDIS_STREAMS", "rediss?://"),
            Map.entry("PULSAR", "pulsar(?:\\+ssl)?://"), Map.entry("ROCKETMQ", "rocketmq://"),
            Map.entry("ACTIVEMQ_ARTEMIS", "artemiss?://"), Map.entry("ACTIVEMQ_CLASSIC", "activemqs?://"),
            Map.entry("EMQX", "mqtts?://"), Map.entry("IBM_MQ", "ibmmqs?://"),
            Map.entry("CLICKHOUSE", "https?://"), Map.entry("DORIS", "jdbc:mysql://"),
            Map.entry("SAP_HANA", "jdbc:sap://"), Map.entry("STARROCKS", "jdbc:mysql://"),
            Map.entry("GREENPLUM", "jdbc:postgresql://"), Map.entry("CLOUDBERRY", "jdbc:postgresql://"),
            Map.entry("REDIS", "rediss?://"), Map.entry("MONGODB", "mongodb(?:\\+srv)?://"),
            Map.entry("HBASE", "https?://"), Map.entry("PARQUET", "parquet://local/"));
    private static final Pattern REPORTED_VERSION = Pattern.compile("(?im)(?:^|\\bVersion +)([0-9]{1,3}(?:[.][0-9]{1,8}){1,4})(?![.0-9])");
    private static final Set<String> JDBC_PROBES = Set.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "POSTGRESQL", "ORACLE", "SQLSERVER",
            "OPENGAUSS", "GAUSSDB", "KINGBASE", "DM", "OCEANBASE", "GBASE_8C", "GBASE_8S", "GBASE_8A", "HIVE", "OSCAR", "IBM_DB2", "DORIS", "SAP_HANA", "STARROCKS", "GREENPLUM", "CLOUDBERRY");
    private static final Map<String, List<Map<String, String>>> PRODUCT_ROLES = new LinkedHashMap<>();

    static {
        for (var row : AdapterCatalog.entries()) {
            String product = row.get("id");
            if (!NativeSnapshots.supports(product) && !SnapshotFiles.legacy(product)
                    && (!ENDPOINTS.containsKey(product) || "PLANNED".equals(row.get("status")))) continue;
            var role = new LinkedHashMap<>(row);
            role.remove("id");
            var profile = Map.copyOf(role);
            PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>()).add(profile);
            if (rabbitAmqp(product)) {
                String otherAmqpId = "RABBITMQ".equals(product) ? "RABBITMQ_QUEUE" : "RABBITMQ";
                PRODUCT_ROLES.computeIfAbsent(otherAmqpId, ignored -> new ArrayList<>()).add(profile);
            }
        }
        for (String product : List.of("IBM_DB2", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "CLICKHOUSE", "OCEANBASE", "GBASE_8C", "GBASE_8S", "GBASE_8A", "HIVE"))
            PRODUCT_ROLES.get(product).addFirst(Map.of("role", "SQL", "status", "AVAILABLE"));
        for (String product : List.of("OSCAR", "SAP_HANA", "STARROCKS", "GREENPLUM", "CLOUDBERRY", "REDIS", "MONGODB", "HBASE"))
            PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>())
                    .addFirst(Map.of("role", "SQL", "status", "SAP_HANA".equals(product) || "OSCAR".equals(product) ? "AVAILABLE" : "VERIFIED"));
        for (var product : PRODUCT_ROLES.entrySet()) {
            if (!NativeSnapshots.supports(product.getKey())) continue;
            String status = product.getValue().stream().anyMatch(role -> "VERIFIED".equals(role.get("status"))) ? "VERIFIED"
                    : NativeSnapshotWorkspace.available(product.getKey()) ? "AVAILABLE" : "PLANNED";
            product.getValue().addFirst(Map.of("role", "SQL", "status", status));
        }
        for (var connector : MessageConnectors.entries()) {
            String id = connector.profile().product();
            if (MessageConnectors.externalProduct(id))
                PRODUCT_ROLES.put(id,List.of(Map.of("role","SINK","status",connector.problem()==null?"AVAILABLE":"PLANNED")));
        }
        for (var connector : JdbcTargets.entries()) {
            String id = connector.profile().product();
            if (JdbcTargets.external(id))
                PRODUCT_ROLES.put(id, List.of(Map.of("role", "SINK",
                        "status", connector.problem() == null ? "AVAILABLE" : "PLANNED")));
        }
        for (var connector : AnalyticalTargets.entries()) {
            if (connector.external()) PRODUCT_ROLES.put(connector.profile().product(), List.of(Map.of("role","SINK",
                    "status",connector.problem() == null ? "AVAILABLE" : "PLANNED")));
        }
        if (SnapshotFiles.find("PARQUET") == null)
            PRODUCT_ROLES.get("PARQUET").addFirst(Map.of("role", "SQL", "status", "PLANNED"));
        for (var connector : SnapshotFiles.entries()) {
            String source = MountedFileWorkspace.status(connector, SnapshotFileProvider.Role.SOURCE);
            String sink = MountedFileWorkspace.status(connector, SnapshotFileProvider.Role.SINK);
            PRODUCT_ROLES.put(connector.profile().product(),
                    List.of(Map.of("role", "SOURCE", "status", source), Map.of("role", "SINK", "status", sink),
                            Map.of("role", "SQL", "status", source)));
        }
    }

    enum Role { SOURCE, SINK, SQL }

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
                            Role role, String serverVersion,
                            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                            String serverTopology) {}

    record Definition(String id, String revision, String name, String product, String endpoint, String username,
                      String credential, String createdAt, String updatedAt, ProbeObservation lastTest,
                      Map<Role, RoleSettings> roles,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      String archivedAt) {
        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, null);
        }

        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest, Map<Role, RoleSettings> roles) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, roles, null);
        }

        Definition {
            product = TargetProduct.canonicalName(product);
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
                    createdAt, updatedAt, lastTest, roles, archivedAt);
        }

        Map<String, Object> view() {
            Map<String, Object> view = new LinkedHashMap<>(Map.of("id", id, "revision", revision, "name", name,
                    "product", product, "endpoint", endpoint, "username", username, "credentialConfigured", credential != null,
                    "createdAt", createdAt, "updatedAt", updatedAt, "status", lastTest == null ? "UNTESTED" : lastTest.status));
            if (lastTest != null) view.put("lastTest", lastTest);
            if (archivedAt != null) view.put("archivedAt", archivedAt);
            Map<Role, Map<String, Object>> enabled = new EnumMap<>(Role.class);
            enabledRoles().forEach((role, settings) -> enabled.put(role, settings.view(credential)));
            view.put("roles", enabled);
            return view;
        }
    }

    record Page(List<Map<String, Object>> connections, String next) {}
    record Filters(String query, String product, Role role, String status, String archive) {
        static Filters read(Map<String, String> fields) {
            String query = fields.getOrDefault("q", "").trim().toLowerCase(Locale.ROOT);
            String product = fields.get("product");
            String role = fields.get("role");
            String status = fields.get("status");
            String archive = fields.getOrDefault("archive", "ACTIVE");
            if (query.length() > 128 || query.chars().anyMatch(Character::isISOControl)
                    || product != null && !product.matches("[A-Z][A-Z0-9_]{0,31}")
                    || role != null && !Set.of("SOURCE", "SINK", "SQL").contains(role)
                    || status != null && !Set.of("UNTESTED", "REACHABLE", "FAILED").contains(status)
                    || !Set.of("ACTIVE", "ARCHIVED", "ALL").contains(archive))
                throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
            return new Filters(query, product, role == null ? null : Role.valueOf(role), status, archive);
        }

        boolean matches(Definition entry, ProbeObservation observation, boolean includeEndpoint) {
            if ("ACTIVE".equals(archive) && entry.archivedAt != null || "ARCHIVED".equals(archive) && entry.archivedAt == null
                    || product != null && !product.equals(entry.product)
                    || role != null && !entry.enabledRoles().containsKey(role)
                    || status != null && !status.equals(observation == null ? "UNTESTED" : observation.status()))
                return false;
            if (query.isEmpty()) return true;
            String text = entry.id + " " + entry.name + " " + entry.product + (includeEndpoint ? " " + entry.endpoint : "");
            String searchable = text.toLowerCase(Locale.ROOT).replace('_', ' ');
            return java.util.Arrays.stream(query.split("\\s+")).allMatch(term -> searchable.contains(term.replace('_', ' ')));
        }
    }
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
        return page(after, limit, Filters.read(Map.of()));
    }

    synchronized Page page(String after, int limit, Filters filters) throws IOException {
        if (!after.isEmpty()) requireId(after);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
        authorizeStore.run();
        List<Definition> matches = new ArrayList<>();
        if (ratis != null) {
            String cursor = after.isEmpty() ? "" : PREFIX + after;
            int batchSize = limit + 1;
            while (matches.size() <= limit) {
                var batch = ratis.scan(PREFIX, cursor, batchSize);
                for (var item : batch) {
                    Definition entry = decode(item.key().substring(PREFIX.length()), item.value().value());
                    if (filters.matches(entry, entry.lastTest, true)) matches.add(entry);
                    if (matches.size() > limit) break;
                }
                if (batch.size() < batchSize) break;
                cursor = batch.getLast().key();
            }
        } else if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            try (var paths = Files.list(directory)) {
                List<String> ids = paths.map(Path::getFileName).map(Path::toString)
                        .filter(name -> name.endsWith(".connection"))
                        .map(name -> name.substring(0, name.length() - ".connection".length()))
                        .filter(id -> ID.matcher(id).matches() && id.compareTo(after) > 0)
                        .sorted().toList();
                for (String id : ids) {
                    Definition entry = readLocal(id);
                    if (filters.matches(entry, entry.lastTest, true)) matches.add(entry);
                    if (matches.size() > limit) break;
                }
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
        return statusPage(accountKey, after, limit, allowedNodes, Filters.read(Map.of()));
    }

    Page statusPage(String accountKey, String after, int limit, Set<String> allowedNodes, Filters filters) throws IOException {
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
            var observation = definition.lastTest();
            boolean visibleObservation = observation != null && (allowedNodes == null || allowedNodes.contains(observation.nodeId()));
            if (!filters.matches(definition, visibleObservation ? observation : null, false)) continue;
            if (rows.size() == limit) {
                more = true;
                break;
            }
            var row = new LinkedHashMap<String, Object>(Map.of("id", id, "product", definition.product(), "name", definition.name(),
                    "roles", definition.enabledRoles().keySet().stream().sorted().toList(),
                    "status", visibleObservation ? observation.status() : "UNTESTED"));
            if (visibleObservation) row.put("lastTest", observation);
            if (definition.archivedAt != null) row.put("archivedAt", definition.archivedAt);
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

    synchronized Map<String, Object> setArchived(String id, JsonNode request, boolean archived) throws IOException {
        requireId(id);
        if (!request.isObject() || request.size() != 1)
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        authorizeStore.run();
        Current current = read(id);
        Definition prior = require(current);
        if (!prior.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (archived == (prior.archivedAt != null)) return prior.view();
        // Catalog visibility does not invalidate the revision pinned by existing tasks.
        var updated = new Definition(id, prior.revision, prior.name, prior.product, prior.endpoint, prior.username,
                prior.credential, prior.createdAt, prior.updatedAt, prior.lastTest, prior.roles,
                archived ? Instant.now().toString() : null);
        store(updated, current.revision, "CONNECTION_REVISION_CHANGED");
        return updated.view();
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
        if (prior != null && prior.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");

        String name = text(request, "name", 120, false);
        String product = create ? TargetProduct.canonicalName(text(request, "product", 32, false)) : prior.product;
        String endpoint = text(request, "endpoint", 4096, false);
        if ("ORACLE".equals(product)) endpoint = OracleTcpsAddress.withRequiredIdentity(endpoint);
        String username = text(request, "username", 256, true);
        validateEndpoint(product, endpoint);
        String credential = request.has("credential") ? credential(request.get("credential")) : prior == null ? null : prior.credential;
        if (prior != null && !request.has("credential") && prior.credential != null
                && (!endpoint.equals(prior.endpoint) || !username.equals(prior.username)))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        Map<Role, RoleSettings> roles = readRoles(product, request.get("roles"), prior);
        if (SnapshotFiles.find(product) != null && !SnapshotFiles.legacy(product) && (!username.isEmpty() || credential != null))
            throw new IllegalArgumentException("SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED");
        if (prior != null) protectRoleCredentials(prior, endpoint, username, credential, roles, request);
        String now = Instant.now().toString();
        var changed = new Definition(id, UUID.randomUUID().toString(), name, product, endpoint, username,
                credential, prior == null ? now : prior.createdAt, now, null, roles);
        if (AnalyticalTargets.external(product)) {
            var login = changed.forRole(Role.SINK);
            AnalyticalTargets.require(product).provider().validateLogin(
                    new AnalyticalTargetProvider.Login(login.endpoint,login.username,login.credential));
        }
        if (MessageConnectors.externalProduct(product)) {
            var login = changed.forRole(Role.SINK);
            MessageConnectors.require(product).provider().validateConnection(login.endpoint(),login.username(),login.credential());
        }
        if ("KAFKA".equals(product)) {
            if (roles.containsKey(Role.SOURCE)) validateKafkaRole(changed, prior, request, Role.SOURCE);
            if (roles.containsKey(Role.SINK) && roles.get(Role.SINK).kafka() != null)
                validateKafkaRole(changed, prior, request, Role.SINK);
        }
        if ("REDIS_STREAMS".equals(product) && roles.containsKey(Role.SOURCE))
            RedisStreamsCdcSource.validateEndpoint(endpoint);
        if ("PULSAR".equals(product) && roles.containsKey(Role.SOURCE)) validatePulsarSource(changed, prior, request);
        if ("NATS_JETSTREAM".equals(product) && roles.containsKey(Role.SOURCE)) validateNatsSource(changed, prior, request);
        if (rabbitAmqp(product) && roles.containsKey(Role.SOURCE)) validateRabbitQueueSource(changed, prior, request);
        if ("RABBITMQ_STREAM".equals(product) && roles.containsKey(Role.SOURCE)) rabbitStreamSource(changed.forRole(Role.SOURCE));
        if ("RABBITMQ_STREAM".equals(product) && roles.containsKey(Role.SINK)) rabbitStreamSource(changed.forRole(Role.SINK));
        if ("IBM_MQ".equals(product)) {
            for (Role role : roles.keySet()) {
                var login = changed.forRole(role);
                IbmMqAddress.validateLogin(login.endpoint(), login.username(), login.credential());
            }
        }
        if ("EMQX".equals(product)) {
            for (Role role : roles.keySet()) {
                var login = changed.forRole(role);
                io.github.rivomesh.cdc.EmqxMessagePublisher.validateConnection(login.endpoint(), login.username(), login.credential());
            }
        }
        if ("ROCKETMQ".equals(product) && roles.containsKey(Role.SOURCE))
            validateRocketSource(changed, prior, request);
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
        boolean rabbitQueue = rabbitAmqp(defined.product) && role == Role.SOURCE;
        boolean rabbitStream = "RABBITMQ_STREAM".equals(defined.product) && role == Role.SOURCE;
        boolean rocketSource = "ROCKETMQ".equals(defined.product) && role == Role.SOURCE;
        boolean artemisSource = "ACTIVEMQ_ARTEMIS".equals(defined.product) && role == Role.SOURCE;
        boolean classicSource = "ACTIVEMQ_CLASSIC".equals(defined.product) && role == Role.SOURCE;
        boolean mqttOrMqiSource = Set.of("EMQX", "IBM_MQ").contains(defined.product) && role == Role.SOURCE;
        boolean messageDestination = role == Role.SINK && MessageDestinationConnection.supports(defined.product);
        boolean jdbcDestination = role == Role.SINK && JdbcTargets.external(defined.product);
        boolean analyticalDestination = role == Role.SINK && AnalyticalTargets.external(defined.product);
        boolean nativeSnapshot = NativeSnapshots.supports(defined.product);
        if (!nativeSnapshot && !kafkaSource && !redisSource && !pulsarSource && !natsSource && !rabbitQueue && !rabbitStream && !rocketSource
                && !artemisSource && !classicSource && !mqttOrMqiSource && !messageDestination && !jdbcDestination && !analyticalDestination && !JDBC_PROBES.contains(defined.product) && !"CLICKHOUSE".equals(defined.product) && !NativeDataWorkspace.supports(defined.product))
            throw new TaskService.Conflict("CONNECTION_PROBE_UNAVAILABLE");
        Definition login = role == null ? defined : defined.forRole(role);

        long started = System.nanoTime();
        ProbeResult result = observe(() -> {
            if (nativeSnapshot) {
                try {
                    var provider = NativeSnapshots.require(login.product);
                    return new ProbeResult("CONNECTION_REACHABLE", provider.probe(NativeSnapshotWorkspace.login(login)));
                } catch (Exception failure) {
                    return new ProbeResult(NativeSnapshotWorkspace.error(failure, "CONNECTION_PROBE_FAILED"));
                }
            }
            if (MountedFileWorkspace.supports(login.product)) {
                try {
                    return new ProbeResult("CONNECTION_REACHABLE", MountedFileWorkspace.probe(login, role));
                } catch (Exception failure) {
                    return new ProbeResult(MountedFileWorkspace.code(failure, login.product, "CONNECTION_PROBE_FAILED"));
                }
            }
            if (NativeDataWorkspace.supports(login.product)) return new ProbeResult(NativeDataWorkspace.probe(login));
            if ("CLICKHOUSE".equals(login.product)) return clickHouseObservation(login);
            if (jdbcDestination) return jdbcTargetObservation(login);
            if (analyticalDestination) return analyticalTargetObservation(login);
            if (messageDestination || mqttOrMqiSource) return new ProbeResult(MessageDestinationConnection.observe(login));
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
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), role, result.serverVersion(), result.serverTopology());
        synchronized (this) {
            guard.check();
            authorizeStore.run();
            Current current = read(id);
            Definition latest = require(current);
            if (!latest.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
            var tested = new Definition(id, expected, latest.name, latest.product, latest.endpoint, latest.username,
                    latest.credential, latest.createdAt, latest.updatedAt, observation, latest.roles, latest.archivedAt);
            store(tested, current.revision, "CONNECTION_TEST_SUPERSEDED");
            return tested;
        }
    }

    Map<String, Object> preflight(String id, JsonNode request, String executor) throws IOException {
        boolean journal = request.has("journalNamespace");
        if (!request.isObject() || request.size() != (journal ? 3 : 2))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        Role role = role(text(request, "role", 6, false));
        String namespace = journal ? text(request, "journalNamespace", 63, false) : null;
        Definition defined = binding(id, expected);
        if (journal && (role != Role.SINK || !Set.of("POSTGRESQL", "POLARDB", "OCEANBASE", "GBASE_8C", "GREENPLUM", "CLOUDBERRY").contains(defined.product)
                || !namespace.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        RoleSettings settings = defined.roleSettings(role);
        if (!ConnectionRoleChecks.supports(defined.product))
            throw new TaskService.Conflict("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        var login = defined.forRole(role);
        var checks = observe(() -> roleChecks(login, role, settings, namespace), () -> failedLogin("CONNECTION_TIMEOUT"));
        binding(id, expected);
        Map<String, Object> result = new LinkedHashMap<>(Map.of("role", role, "nodeId", executor, "revision", expected,
                "observedAt", Instant.now().toString(), "checks", checks));
        if (journal) result.put("journalNamespace", namespace);
        return result;
    }

    Map<String, Object> gaussSourceOptions(String id, JsonNode request) throws IOException {
        if (!request.isObject() || request.size() != 1) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String revision = text(request, "expectedRevision", 36, false);
        var definition = binding(id, revision);
        if (!"GAUSSDB".equals(definition.product)) throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
        var options = observe(() -> readGaussSourceOptions(definition.forRole(Role.SOURCE)),
                () -> { throw new TaskService.Conflict("CONNECTION_TIMEOUT"); });
        binding(id, revision);
        return options;
    }

    Map<String,Object> provisionGaussSlot(String id, JsonNode request, ProbeGuard guard) throws IOException {
        if (!request.isObject() || request.size() != 5) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String revision = text(request, "expectedRevision", 36, false);
        String database = text(request, "database", 128, false);
        String topology = text(request, "topology", 32, false);
        String mode = text(request, "mode", 32, false);
        String slot = GaussDbSlotProvision.slotName(text(request, "requestId", 35, false));
        if (!Set.of("CENTRALIZED", "DISTRIBUTED", "DISTRIBUTED_DN").contains(topology)
                || !Set.of("INCREMENTAL", "FULL_AND_INCREMENTAL").contains(mode))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        var definition = binding(id, revision);
        if (!"GAUSSDB".equals(definition.product)) throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
        var login = definition.forRole(Role.SOURCE);
        return observe(() -> {
            String pinned = GaussDbCnSlots.coordinatorUrl(login.endpoint);
            try (var connection = JdbcConnections.open(PipelineConfig.driver(TargetProduct.GAUSSDB), pinned,
                    login.username.isEmpty() ? null : login.username, login.credential,
                    Map.of("loginTimeout", "5", "connectTimeout", "5", "socketTimeout", "15"))) {
                return GaussDbSlotProvision.provision(connection, database, topology, mode, slot,
                        () -> inspectGaussSource(connection, login, !pinned.equals(login.endpoint), true, false),
                        () -> { guard.check(); binding(id, revision); });
            } catch (SQLException failure) {
                return Map.of("slot", slot, "issue", jdbcError(TargetProduct.GAUSSDB, failure));
            }
        }, () -> Map.of("slot", slot, "issue", "GAUSSDB_SLOT_CREATE_UNCONFIRMED"), 20);
    }

    private static Map<String, Object> readGaussSourceOptions(Definition login) {
        String pinnedUrl = GaussDbCnSlots.coordinatorUrl(login.endpoint);
        boolean multipleAddresses = !pinnedUrl.equals(login.endpoint);
        try {
            return readGaussSourceOptions(login, pinnedUrl, multipleAddresses, true);
        } catch (TaskService.Conflict firstFailure) {
            if (!multipleAddresses || !Set.of("CONNECTION_NETWORK_UNAVAILABLE", "CONNECTION_TIMEOUT").contains(firstFailure.getMessage()))
                throw firstFailure;
            // Other configured endpoints can still serve catalog reads and full snapshots.
            return readGaussSourceOptions(login, login.endpoint, true, false);
        }
    }

    private static Map<String, Object> readGaussSourceOptions(Definition login, String sqlUrl,
                                                            boolean multipleAddresses, boolean pinnedReachable) {
        try (var connection = JdbcConnections.open(PipelineConfig.driver(TargetProduct.GAUSSDB), sqlUrl,
                login.username.isEmpty() ? null : login.username, login.credential, ConnectionExplorer.timeoutProperties("GAUSSDB"))) {
            return inspectGaussSource(connection, login, multipleAddresses, pinnedReachable, true);
        } catch (SQLException failure) {
            throw new TaskService.Conflict(jdbcError(TargetProduct.GAUSSDB, failure));
        } catch (TaskService.Conflict conflict) {
            throw conflict;
        } catch (IllegalArgumentException | IllegalStateException mismatch) {
            throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static Map<String,Object> inspectGaussSource(Connection connection, Definition login,
                                                          boolean multipleAddresses, boolean pinnedReachable,
                                                          boolean inventory) throws SQLException {
        var profile = GaussTargetProfile.observe(connection, TargetProduct.GAUSSDB);
        String topology = profile.get("topology");
        var result = new LinkedHashMap<String, Object>();
        result.put("revision", login.revision);
        result.put("topology", topology);
        if (profile.containsKey("dataNode")) result.put("nodeName", profile.get("dataNode"));
        boolean directDn = "DISTRIBUTED_DN".equals(topology);
        boolean coordinator = "DISTRIBUTED".equals(topology);
        boolean centralized = "CENTRALIZED".equals(topology);
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            boolean decoding;
            try (var row = query.executeQuery("""
                    SELECT pg_catalog.current_database(), pg_catalog.current_setting('sql_compatibility'),
                           pg_catalog.current_setting('server_encoding'), pg_catalog.pg_is_in_recovery(),
                           pg_catalog.current_setting('wal_level'), pg_catalog.current_setting('client_encoding')
                    """)) {
                if (!row.next()) throw new TaskService.Conflict("GAUSSDB_CDC_ENGINE_UNAVAILABLE");
                result.put("database", row.getString(1));
                String mode = row.getString(2);
                String encoding = row.getString(3);
                result.put("databaseEncoding", encoding);
                boolean writable = !row.getBoolean(4) && !row.wasNull();
                String wal = row.getString(5);
                boolean supported = GaussTargetProfile.supportsDistributedSnapshot(profile)
                        || GaussTargetProfile.supportsCentralizedSnapshot(profile, mode, encoding, !writable)
                        || directDn && profile.get("version").contains("Kernel " + GaussTargetProfile.DISTRIBUTED_SNAPSHOT_KERNEL + " ");
                result.put("snapshot", "STANDALONE".equals(topology) || supported && !directDn);
                String issue = gaussCaptureIssue(centralized, directDn || coordinator, supported, writable, mode, encoding, wal);
                if (issue == null && "SQL_ASCII".equals(encoding) && !"UTF8".equals(row.getString(6)))
                    issue = "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED";
                decoding = issue == null;
                if (issue != null) result.put("cnIssue", issue);
            }
            if (multipleAddresses) {
                if (coordinator && pinnedReachable) result.put("cnPinnedFirstAddress", true);
                else {
                    decoding = false;
                    result.put("cnIssue", pinnedReachable ? "GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED"
                            : "GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE");
                }
            }
            if (decoding && coordinator) {
                try (var row = query.executeQuery("""
                        SELECT pg_catalog.current_setting('enable_gtm_free'),
                               pg_catalog.current_setting('gtm_option'),
                               (SELECT setting FROM pg_catalog.pg_settings WHERE name='logical_decode_options_default'),
                               pg_catalog.current_setting('port')::integer
                        """)) {
                    decoding = row.next() && "off".equals(row.getString(1)) && "1".equals(row.getString(2));
                    if (!decoding) result.put("cnIssue", "GAUSSDB_CDC_CN_GTM_LITE_REQUIRED");
                    else if (row.getString(3) != null && GaussTargetProfile.coordinatorDecodingDisabled(row.getString(3))) {
                        decoding = false;
                        result.put("cnIssue", "GAUSSDB_CDC_CN_DECODING_DISABLED");
                    }
                    if (decoding) result.put("sqlPort", row.getInt(4));
                } catch (SQLException failure) {
                    decoding = false;
                    result.put("cnIssue", "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE");
                }
            }
            result.put("incremental", decoding);
            result.put("fullAndIncremental", decoding && (centralized || coordinator));
            if (!decoding) return result;
            result.put("positionKind", coordinator ? "CSN" : "LSN");
            if (inventory) readGaussSlotOptions(query, coordinator, result);
            var role = GaussDbSlotProvision.creationPrivilege(query);
            if (role != null) {
                result.put("slotCreatePermission", role);
                if (!role) result.put("captureRoleIssue", "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING");
            }
        }
        return result;
    }

    private static final int GAUSS_SLOT_SCAN_LIMIT = 500;
    private static final int GAUSS_SLOT_CANDIDATE_LIMIT = 50;

    static String gaussCaptureIssue(boolean centralized, boolean distributed, boolean supported, boolean writable,
                                    String mode, String encoding, String wal) {
        if (!centralized && !distributed) return "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED";
        if (!writable) return "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED";
        if (!GaussTargetProfile.supportsCaptureEncoding(distributed, encoding)) return "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED";
        if (mode == null || !(centralized ? "B".equals(mode) : Set.of("B", "MYSQL", "PG").contains(mode)))
            return centralized ? "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED" : "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED";
        if (!supported) return "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED";
        if (!"logical".equals(wal)) return "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED";
        return null;
    }

    static String gaussSlotProblem(boolean coordinator, String confirmedCsn, String lsn, String restartLsn, boolean active) {
        boolean csn = confirmedCsn != null && !"0".equals(confirmedCsn);
        if (coordinator ? "0".equals(confirmedCsn) : csn)
            return coordinator ? "GAUSSDB_SLOT_PROBE_FOUND_LSN" : "GAUSSDB_SLOT_PROBE_FOUND_CSN";
        if (active) return "GAUSSDB_SLOT_PROBE_ACTIVE";
        if (coordinator ? csn && !confirmedCsn.matches("[1-9][0-9]{0,19}")
                : GaussDbSlotProvision.normalizedLsn(restartLsn) == null || GaussDbSlotProvision.normalizedLsn(lsn) == null)
            return "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
        return null;
    }

    private static void readGaussSlotOptions(Statement query, boolean coordinator, Map<String, Object> result) {
        readGaussSlotOptions(query, coordinator, result, null);
    }

    static void readGaussSlotOptions(Statement query, boolean coordinator, Map<String, Object> result, String exactSlot) {
        if (exactSlot != null && !exactSlot.matches("[a-z_][a-z0-9_]{0,62}"))
            throw new IllegalArgumentException("GAUSSDB_CDC_CN_SLOT_INVALID");
        var slots = new LinkedHashMap<String, String>();
        var problems = new LinkedHashMap<String, String>();
        boolean truncated = false;
        try (var rows = query.executeQuery("""
                SELECT slot_name::text, confirmed_csn::text, confirmed_flush::text, restart_lsn::text, active
                FROM pg_catalog.pg_get_replication_slots()
                WHERE plugin='mppdb_decoding' AND slot_type='logical' AND NOT coalesce(dummy_standby,false)
                  AND datoid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                %s ORDER BY slot_name LIMIT %d
                """.formatted(exactSlot == null ? "" : "AND slot_name='" + exactSlot + "'", GAUSS_SLOT_SCAN_LIMIT + 1))) {
            int count = 0;
            while (rows.next()) {
                if (++count > GAUSS_SLOT_SCAN_LIMIT) { truncated = true; break; }
                String name = rows.getString(1), csn = rows.getString(2), lsn = rows.getString(3);
                if (name == null || !name.matches("[a-z_][a-z0-9_]{0,62}")) continue;
                String issue = gaussSlotProblem(coordinator, csn, lsn, rows.getString(4), rows.getBoolean(5));
                if (rows.wasNull() && issue == null) issue = "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
                if (issue == null) slots.put(name, coordinator ? csn : lsn);
                else problems.put(name, issue);
            }
        } catch (SQLException failure) {
            result.put("slotError", gaussSlotSqlIssue(failure, false));
            return;
        }
        var names = slots.keySet().stream().limit(GAUSS_SLOT_CANDIDATE_LIMIT).toList();
        Map<String, GaussDbCnSlots.SlotObservation> observed = Map.of();
        if (coordinator) {
            try {
                observed = GaussDbCnSlots.observeInitialCsns(query, names);
            } catch (SQLException failure) {
                result.put("cnIssue", gaussSlotSqlIssue(failure, true));
            } catch (IllegalStateException invalid) {
                result.put("cnIssue", "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
            }
        }
        var options = new ArrayList<Map<String, String>>();
        for (String name : names) {
            String position = slots.get(name);
            var option = new LinkedHashMap<String, String>();
            option.put("name", name);
            if (!coordinator) option.put("lsn", position);
            else {
                var slot = observed.get(name);
                String verified = slot == null ? null : slot.csn();
                if (verified != null && (position == null || position.equals(verified))) option.put("csn", verified);
                else {
                    if (position != null) option.put("observedCsn", position);
                    if (verified != null) problems.put(name, "GAUSSDB_SLOT_PROBE_CSN_MISMATCH");
                    else if (slot != null && slot.issue() != null) problems.put(name, slot.issue());
                }
            }
            options.add(option);
        }
        if (names.isEmpty() && !truncated) {
            for (String issue : List.of("GAUSSDB_SLOT_PROBE_ACTIVE", "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE",
                    "GAUSSDB_SLOT_PROBE_FOUND_CSN", "GAUSSDB_SLOT_PROBE_FOUND_LSN")) {
                if (problems.containsValue(issue)) { result.put("slotIssue", issue); break; }
            }
        }
        result.put("slots", options);
        result.put("slotProblems", problems);
        result.put("moreSlots", truncated || slots.size() > GAUSS_SLOT_CANDIDATE_LIMIT);
    }

    static String gaussSlotSqlIssue(SQLException failure, boolean dataNodes) {
        String state = Objects.toString(failure.getSQLState(), "");
        if ("42501".equals(state))
            return dataNodes ? "GAUSSDB_CDC_CN_DN_CHECK_DENIED" : "GAUSSDB_SLOT_PROBE_CATALOG_DENIED";
        if (Set.of("0A000", "42883", "42703", "42P01").contains(state))
            return dataNodes ? "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED" : "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED";
        if ("57014".equals(state) || "CONNECTION_TIMEOUT".equals(jdbcError(TargetProduct.GAUSSDB, failure)))
            return "GAUSSDB_SLOT_PROBE_TIMEOUT";
        return dataNodes ? "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE" : "GAUSSDB_SLOT_CATALOG_UNAVAILABLE";
    }

    private <T> T observe(Callable<T> inspect, Supplier<T> timeout) {
        return observe(inspect, timeout, 8);
    }

    private <T> T observe(Callable<T> inspect, Supplier<T> timeout, int seconds) {
        try {
            var attempt = probes.submit(inspect);
            try {
                return attempt.get(seconds, TimeUnit.SECONDS);
            } catch (TimeoutException expired) {
                attempt.cancel(true);
                return timeout.get();
            } catch (InterruptedException interrupted) {
                attempt.cancel(true);
                Thread.currentThread().interrupt();
                throw new ControlStore.Unavailable(interrupted);
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof TaskService.Conflict conflict) throw conflict;
                if (failed.getCause() instanceof SecurityException denied) throw denied;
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

    private record ProbeResult(String code, String serverVersion, String serverTopology) {
        ProbeResult(String code) { this(code, null, null); }
        ProbeResult(String code, String serverVersion) { this(code, serverVersion, null); }
    }

    private static ProbeResult clickHouseObservation(Definition definition) {
        try (var client = ClickHouseCatalog.connect(ConnectionExplorer.analyticalLogin(definition))) {
            var rows = client.query("SELECT version()").path("data");
            return rows.size() == 1 ? new ProbeResult("CONNECTION_REACHABLE", rows.get(0).path(0).asText())
                    : new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (io.github.rivomesh.SyncFailure rejected) {
            return new ProbeResult(Set.of("CLICKHOUSE_HTTP_401", "CLICKHOUSE_HTTP_403", "CLICKHOUSE_SERVER_516").contains(rejected.code)
                    ? "CONNECTION_AUTHENTICATION_REJECTED" : "CONNECTION_PROBE_FAILED");
        } catch (Exception rejected) {
            return new ProbeResult("CONNECTION_PROBE_FAILED");
        }
    }

    static Connection openJdbcTarget(Definition definition) throws SQLException {
        var entry = JdbcTargets.require(definition.product);
        return JdbcConnections.open(PipelineConfig.driver(entry.engine()), definition.endpoint,
                definition.username, definition.credential, ConnectionExplorer.timeoutProperties(entry.engine().name()));
    }

    private static ProbeResult analyticalTargetObservation(Definition definition) {
        try {
            var entry = AnalyticalTargets.require(definition.product);
            var options = MessageConnectors.options(entry.profile().options(), Map.of(), "ANALYTICAL_TARGET");
            var settings = new AnalyticalTargetProvider.Settings(
                    new AnalyticalTargetProvider.Login(definition.endpoint,definition.username,definition.credential),
                    null,null,null,null,"sync_meta",Map.of(),null,null,options);
            var report = AnalyticalTargets.probe(definition.product,settings);
            Object version = report.get("version");
            return new ProbeResult("CONNECTION_REACHABLE",version == null ? null : version.toString());
        } catch (io.github.rivomesh.SyncFailure failure) {
            return new ProbeResult(failure.code);
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (Exception unavailable) {
            return new ProbeResult("CONNECTION_PROBE_FAILED");
        }
    }

    private static ProbeResult jdbcTargetObservation(Definition definition) {
        try (var connection = openJdbcTarget(definition)) {
            connection.setReadOnly(true);
            var database = JdbcTargets.require(definition.product).provider().inspect(connection);
            return new ProbeResult("CONNECTION_REACHABLE", database.version());
        } catch (SQLException failure) {
            return new ProbeResult(jdbcError(JdbcTargets.require(definition.product).engine(), failure));
        } catch (IllegalStateException invalid) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static ProbeResult jdbcObservation(Definition connection) {
        if ("OSCAR".equals(connection.product)) {
            try (var database = OscarCatalog.open(connection)) {
                return new ProbeResult("CONNECTION_REACHABLE", serverVersion(database));
            } catch (SQLException failure) {
                return new ProbeResult(jdbcError(null, failure));
            } catch (TaskService.Conflict mismatch) {
                return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
            }
        }
        if ("HIVE".equals(connection.product)) {
            try (var client = new io.github.rivomesh.cdc.HiveSqlClient(connection.endpoint, connection.username,
                    connection.credential, 5, 1024, 16384)) {
                String version = client.runStatement("SELECT version()", (rows, count) ->
                        rows != null && rows.next() ? rows.getString(1) : null);
                return version == null ? new ProbeResult("CONNECTION_PROFILE_MISMATCH")
                        : new ProbeResult("CONNECTION_REACHABLE", version.split("\\s", 2)[0]);
            } catch (Exception failure) {
                return new ProbeResult("CONNECTION_PROBE_FAILED");
            }
        }
        if ("IBM_DB2".equals(connection.product)) {
            try (var database = Db2Catalog.open(connection)) {
                Db2Catalog.verify(database);
                return new ProbeResult("CONNECTION_REACHABLE", serverVersion(database));
            } catch (SQLException rejected) {
                return new ProbeResult(jdbcError(null, rejected));
            } catch (TaskService.Conflict mismatch) {
                return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
            }
        }
        TargetProduct product = TargetProduct.valueOf(connection.product);
        try (var database = open(connection, product)) {
            if (product.explicitGaussProduct()) {
                var identity=GaussTargetProfile.observe(database, product);
                if (product==TargetProduct.OPENGAUSS) {
                    var release=Pattern.compile("openGauss ([^ )]+)").matcher(identity.get("version"));
                    return new ProbeResult("CONNECTION_REACHABLE",release.find()?release.group(1):null);
                }
                if (product==TargetProduct.GAUSSDB) {
                    var release=Pattern.compile("GaussDB Kernel ([^ )]+)").matcher(identity.get("version"));
                    return new ProbeResult("CONNECTION_REACHABLE",release.find()?release.group(1):null,
                            identity.get("topology"));
                }
            }
            String version = switch (product) {
                case GBASE_8C -> io.github.rivomesh.cdc.Gbase8cProfile.observe(database).get("version");
                case GBASE_8S -> {
                    Gbase8sCatalog.verify(database);
                    yield database.getMetaData().getDatabaseProductVersion();
                }
                case GBASE_8A -> {
                    Gbase8aCatalog.verify(database);
                    yield database.getMetaData().getDatabaseProductVersion();
                }
                case OCEANBASE -> io.github.rivomesh.cdc.OceanBaseProfile.observe(database).get("version");
                case POLARDB, MARIADB, PERCONA_SERVER, TIDB, DORIS -> io.github.rivomesh.cdc.MysqlVariantProfile.verify(database, product);
                case SAP_HANA, GREENPLUM, CLOUDBERRY, STARROCKS -> io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(database, product);
                default -> serverVersion(database);
            };
            return new ProbeResult("CONNECTION_REACHABLE", version);
        } catch (SQLException rejected) {
            return new ProbeResult(jdbcError(product, rejected));
        } catch (TaskService.Conflict mismatch) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (IllegalArgumentException | IllegalStateException profile) {
            return new ProbeResult(product.explicitGaussProduct() || product.mysqlVariant() || product == TargetProduct.DORIS
                    || product == TargetProduct.OCEANBASE || product == TargetProduct.GBASE_8C
                    || io.github.rivomesh.cdc.AnalyticalJdbcProfile.supports(product) ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED");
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
        return kafkaConnection(login, Role.SOURCE);
    }

    static void checkKafkaConnection(Definition login, Role role) throws Exception {
        if (role == Role.SINK && login.roleSettings(role).kafka() == null
                && (!login.username.isEmpty() || login.credential != null))
            throw new io.github.rivomesh.SyncFailure("CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED", "CONNECTION_PROBE",
                    false, "A saved Kafka destination with credentials requires an explicit security protocol.");
        KafkaCdcSource.probeConnection(kafkaConnection(login, role));
    }

    private static Config.Source kafkaConnection(Definition login, Role role) {
        var source = new Config.Source();
        var configured = login.roleSettings(role).kafka();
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
            NatsSourceBinding.probeConnection(natsSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.nats.client.JetStreamApiException rejected) {
            return rejected.getErrorCode() == 401 || rejected.getErrorCode() == 403
                    ? "CONNECTION_AUTHORIZATION_FAILED" : "CONNECTION_PROBE_FAILED";
        } catch (javax.net.ssl.SSLException rejected) {
            return "CONNECTION_TLS_REJECTED";
        } catch (io.nats.client.AuthenticationException rejected) {
            return "CONNECTION_AUTHENTICATION_FAILED";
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
        NatsSourceBinding.validateConnection(configured);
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
        List<io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Endpoint> endpoints;
        try {
            endpoints = io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Endpoint.parseAll(login.endpoint);
            if (login.username.isBlank() || login.credential == null) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("CONNECTION_RABBIT_STREAM_PROFILE_INVALID");
        }
        var source = new Config.Source();
        source.username = login.username;
        source.password = login.credential;
        source.rabbitStream = new Config.RabbitStreamSource();
        var endpoint = endpoints.getFirst();
        source.rabbitStream.host = endpoint.host();
        source.rabbitStream.port = endpoint.port();
        source.rabbitStream.vhost = endpoint.vhost();
        source.rabbitStream.tls = endpoint.tls();
        source.rabbitStream.additionalEndpoints = endpoints.stream().skip(1)
                .map(io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Endpoint::uri).toList();
        return source;
    }

    static String rabbitStreamObservation(Definition login) {
        var source = rabbitStreamSource(login);
        var profile = source.rabbitStream;
        var settings = new io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Settings(profile.host, profile.port,
                profile.vhost, source.username, source.password, "rivomesh_connection_probe", profile.maxMessageBytes, profile.tls,
                profile.additionalEndpoints);
        try (var transport = new io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress(settings)) {
            transport.extent();
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.Failure rejected) {
            return switch (rejected.code) {
                case "RABBIT_STREAM_SOURCE_STREAM_NOT_FOUND" -> "CONNECTION_REACHABLE";
                case "RABBIT_STREAM_SOURCE_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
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

    private static void validateRocketSource(Definition changed, Definition prior, JsonNode request) {
        var login = changed.forRole(Role.SOURCE);
        var configured = rocketSource(login);
        RocketMqCdcSource.validateConnection(configured);
        if (prior == null || !prior.enabledRoles().containsKey(Role.SOURCE) || login.credential == null) return;
        boolean explicitlyEntered = changed.roleSettings(Role.SOURCE).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path("SOURCE").hasNonNull("credential");
        var original = rocketSource(prior.forRole(Role.SOURCE)).rocketmq;
        if (!explicitlyEntered && (!original.endpoints.equals(configured.rocketmq.endpoints)
                || !original.cluster.equals(configured.rocketmq.cluster) || !original.broker.equals(configured.rocketmq.broker)))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static String rocketSourceObservation(Definition login) {
        try {
            RocketMqCdcSource.probeConnection(rocketSource(login));
            return "CONNECTION_REACHABLE";
        } catch (io.github.rivomesh.SyncFailure rejected) {
            if ("ROCKETMQ_SOURCE_ACCESS_REJECTED".equals(rejected.code)) return "ROCKETMQ_SOURCE_ACCESS_REJECTED";
            return rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validateKafkaRole(Definition changed, Definition prior, JsonNode request, Role role) {
        var login = changed.forRole(role);
        var updated = kafkaConnection(login, role).kafka;
        KafkaCdcSource.validateConnection(kafkaConnection(login, role));
        if (role == Role.SINK && !updated.securityProtocol.startsWith("SASL_")
                && (!login.username.isEmpty() || login.credential != null))
            throw new IllegalArgumentException("CONNECTION_KAFKA_PROFILE_INVALID");
        if (prior == null || !prior.enabledRoles().containsKey(role)) return;
        var old = prior.forRole(role);
        boolean explicitlyEntered = changed.roleSettings(role).credential() == null
                ? request.hasNonNull("credential") : request.path("roles").path(role.name()).hasNonNull("credential");
        if (login.credential == null || explicitlyEntered) return;
        var previous = kafkaConnection(old, role).kafka;
        if (!previous.bootstrapServers.equals(updated.bootstrapServers)
                || !previous.securityProtocol.equals(updated.securityProtocol)
                || !previous.saslMechanism.equals(updated.saslMechanism)
                || !Objects.equals(previous.tlsTrustCertsFilePath, updated.tlsTrustCertsFilePath))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static List<ConnectionRoleChecks.Check> roleChecks(Definition login, Role role, RoleSettings settings,
                                                                String journalNamespace) {
        TargetProduct product = TargetProduct.valueOf(login.product);
        try (var connection = product == TargetProduct.IBM_DB2 ? Db2Catalog.open(login) : open(login, product)) {
            Map<String, String> gaussProfile = Map.of();
            if (product.explicitGaussProduct()) {
                try {
                    gaussProfile = GaussTargetProfile.observe(connection, product);
                } catch (SQLException failure) {
                    return ConnectionRoleChecks.profileUnavailable(connection, jdbcError(null, failure));
                } catch (IllegalStateException mismatch) {
                    return ConnectionRoleChecks.profileMismatch(connection, login.product);
                }
            }
            String vendorVersion = null;
            try {
                switch (product) {
                    case POLARDB -> vendorVersion = io.github.rivomesh.cdc.MysqlVariantProfile.verify(connection, product);
                    case GBASE_8C -> vendorVersion = io.github.rivomesh.cdc.Gbase8cProfile.observe(connection).get("version");
                    case OCEANBASE -> vendorVersion = io.github.rivomesh.cdc.OceanBaseProfile.observe(connection).get("version");
                    case GREENPLUM, CLOUDBERRY -> vendorVersion = role == Role.SOURCE
                            ? io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, product)
                            : io.github.rivomesh.cdc.AnalyticalJdbcProfile.requireWritableCoordinator(connection, product);
                    case STARROCKS -> vendorVersion = role == Role.SOURCE
                            ? io.github.rivomesh.cdc.AnalyticalJdbcProfile.verify(connection, product)
                            : io.github.rivomesh.cdc.StarRocksSnapshotSink.verifyVersion(connection);
                    case MARIADB, PERCONA_SERVER, TIDB, DORIS -> io.github.rivomesh.cdc.MysqlVariantProfile.verify(connection, product);
                    case KINGBASE -> PgVendorCatalog.verify(connection, true);
                    case DM -> DmCatalog.verify(connection);
                    case IBM_DB2 -> Db2Catalog.verify(connection);
                    default -> { }
                }
            } catch (IllegalStateException | IllegalArgumentException mismatch) {
                return ConnectionRoleChecks.profileMismatch(connection, login.product);
            } catch (SQLException failure) {
                return ConnectionRoleChecks.profileUnavailable(connection, jdbcError(product, failure));
            }
            // Huawei sessions can reject JDBC session setup even when fixed read-only probes work.
            if (product != TargetProduct.DORIS && product != TargetProduct.STARROCKS && product != TargetProduct.TIDB && product != TargetProduct.OCEANBASE
                    && product != TargetProduct.GBASE_8C
                    && (product != TargetProduct.GAUSSDB || "STANDALONE".equals(gaussProfile.get("topology")))) {
                try { connection.setNetworkTimeout(Runnable::run, 5000); }
                catch (SQLFeatureNotSupportedException unsupported) { /* Read operations also have statement deadlines. */ }
                try { connection.setReadOnly(true); }
                catch (SQLFeatureNotSupportedException unsupported) { /* The observed statements are fixed SELECTs. */ }
            }
            if (journalNamespace != null) return ConnectionRoleChecks.inspectJournal(login.product, connection, journalNamespace, vendorVersion);
            ConnectionRoleChecks.Role checked = role == Role.SOURCE ? ConnectionRoleChecks.Role.SOURCE
                    : ConnectionRoleChecks.Role.DESTINATION;
            var checks = ConnectionRoleChecks.inspect(login.product, checked, connection, settings.database,
                    settings.businessSchema, settings.managementSchema, gaussProfile);
            if (vendorVersion == null) return checks;
            var vendorChecks = new ArrayList<>(checks);
            vendorChecks.add(1, ConnectionRoleChecks.vendorIdentity(login.product, vendorVersion));
            return List.copyOf(vendorChecks);
        } catch (SQLException failure) {
            return failedLogin(jdbcError(product, failure));
        } catch (IllegalArgumentException | IllegalStateException profile) {
            return failedLogin("CONNECTION_PROFILE_MISMATCH");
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
        if (product != null && product.explicitGaussProduct() && "0A000".equals(state)) return "CONNECTION_PROFILE_MISMATCH";
        return "CONNECTION_PROBE_FAILED";
    }

    static List<Map<String, Object>> products() {
        return PRODUCT_ROLES.entrySet().stream().map(product -> {
            String id = product.getKey();
            Map<String,Object> view = new LinkedHashMap<>(Map.of(
                    "id",id,"roles",List.copyOf(product.getValue()),"connectionProbe",probeCapability(id),
                    "connectionProbeRoles",probeRoles(id,product.getValue()),
                    "connectionPreflight",ConnectionRoleChecks.supports(id)?"LOCAL_JDBC":"UNAVAILABLE",
                    "connectionExplorer",ConnectionExplorer.capability(id)));
            var connector = MessageConnectors.find(id);
            if (connector != null) view.put("messageConnector",MessageConnectors.describe(connector));
            var jdbc = JdbcTargets.find(id);
            if (jdbc != null && JdbcTargets.external(id)) view.put("jdbcConnector", JdbcTargets.describe(jdbc));
            var analytical = AnalyticalTargets.find(id);
            if (analytical != null && analytical.external()) view.put("analyticalConnector", AnalyticalTargets.describe(analytical));
            var file = SnapshotFiles.find(id);
            if (file != null) view.put("fileConnector", SnapshotFiles.describe(file));
            String problem = NativeSnapshotWorkspace.providerProblem(id);
            if (SnapshotFiles.legacy(id) && file == null) problem = "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED";
            if (problem != null) view.put("providerProblem", problem);
            return view;
        }).toList();
    }

    private static List<String> probeRoles(String product, List<Map<String, String>> roles) {
        String source = probeCapability(product);
        return roles.stream().map(profile -> profile.get("role")).filter(role ->
                "LOCAL_JDBC".equals(source) || "LOCAL_CLICKHOUSE".equals(source) || "LOCAL_DATA".equals(source) || ("SOURCE".equals(role) && source.endsWith("_SOURCE"))
                        || ("SINK".equals(role) && (MessageDestinationConnection.supports(product)
                                || "LOCAL_ANALYTICAL_PROVIDER".equals(source)))).toList();
    }

    private static String probeCapability(String product) {
        if (NativeSnapshots.supports(product))
            return !NativeSnapshotWorkspace.available(product) ? "UNAVAILABLE"
                    : NativeSnapshotWorkspace.usesDataWorkspace(product) ? "LOCAL_DATA" : "LOCAL_JDBC";
        if (AnalyticalTargets.external(product))
            return AnalyticalTargets.find(product).problem() == null ? "LOCAL_ANALYTICAL_PROVIDER" : "UNAVAILABLE";
        if (JdbcTargets.external(product))
            return JdbcTargets.find(product).problem() == null ? "LOCAL_JDBC" : "UNAVAILABLE";
        if (MessageConnectors.externalProduct(product))
            return MessageDestinationConnection.supports(product) ? "LOCAL_MESSAGE_PROVIDER" : "UNAVAILABLE";
        if (SnapshotFiles.supports(product))
            return MountedFileWorkspace.supports(product) ? "LOCAL_DATA" : "UNAVAILABLE";
        if (NativeDataWorkspace.supports(product)) return "LOCAL_DATA";
        if (rabbitAmqp(product)) return "LOCAL_RABBIT_QUEUE_SOURCE";
        if ("KAFKA".equals(product)) return "LOCAL_KAFKA_SOURCE";
        if ("REDIS_STREAMS".equals(product)) return "LOCAL_REDIS_SOURCE";
        if ("PULSAR".equals(product)) return "LOCAL_PULSAR_SOURCE";
        if ("NATS_JETSTREAM".equals(product)) return "LOCAL_NATS_SOURCE";
        if ("EMQX".equals(product)) return "LOCAL_EMQX_SOURCE";
        if ("IBM_MQ".equals(product)) return "LOCAL_IBM_MQ_SOURCE";
        if ("RABBITMQ_STREAM".equals(product)) return "LOCAL_RABBIT_STREAM_SOURCE";
        if ("ROCKETMQ".equals(product)) return "LOCAL_ROCKET_SOURCE";
        if ("ACTIVEMQ_ARTEMIS".equals(product) || "ACTIVEMQ_CLASSIC".equals(product)) return "LOCAL_ACTIVEMQ_SOURCE";
        if ("CLICKHOUSE".equals(product)) return "LOCAL_CLICKHOUSE";
        return JDBC_PROBES.contains(product) ? "LOCAL_JDBC" : "UNAVAILABLE";
    }

    static boolean rabbitAmqp(String product) {
        return "RABBITMQ".equals(product) || "RABBITMQ_QUEUE".equals(product);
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
        if ("IBM_DB2".equals(product)) return Map.of(Role.SQL, RoleSettings.SHARED);
        if ("RABBITMQ".equals(product)) return Map.of(Role.SINK, RoleSettings.SHARED);
        if ("RABBITMQ_QUEUE".equals(product) || "RABBITMQ_STREAM".equals(product))
            return Map.of(Role.SOURCE, RoleSettings.SHARED);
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
        if (SnapshotFiles.find(product) != null && !SnapshotFiles.legacy(product)) return Set.of();
        if (role == Role.SQL) return Set.of("username", "credential");
        if (role == Role.SOURCE) return switch (product) {
            case "KAFKA" -> Set.of("username", "credential", "kafka");
            case "MYSQL" -> Set.of("username", "credential", "database", "mysqlGroup", "expectedVersion");
            case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "ORACLE", "SQLSERVER" -> Set.of("username", "credential", "database", "expectedVersion");
            case "REDIS_STREAMS" -> Set.of("username", "credential");
            case "PULSAR" -> Set.of("credential", "pulsar");
            case "NATS_JETSTREAM" -> Set.of("username", "credential", "natsJetStream");
            case "RABBITMQ", "RABBITMQ_QUEUE" -> Set.of("username", "credential", "rabbitQueue");
            case "RABBITMQ_STREAM", "EMQX", "IBM_MQ" -> Set.of("username", "credential");
            case "ROCKETMQ" -> Set.of("username", "credential", "rocketmq");
            case "ACTIVEMQ_ARTEMIS" -> Set.of("username", "credential", "artemis");
            case "ACTIVEMQ_CLASSIC" -> Set.of("username", "credential", "classic");
            default -> Set.of("username", "credential", "database");
        };
        return switch (product) {
            case "RABBITMQ_STREAM", "EMQX", "IBM_MQ" -> Set.of("username", "credential");
            case "PULSAR" -> Set.of("username", "credential", "businessSchema", "managementSchema", "listenerName");
            case "KAFKA" -> Set.of("username", "credential", "kafka");
            default -> Set.of("username", "credential", "businessSchema", "managementSchema");
        };
    }

    private static String sourceVersion(String product, JsonNode options, String previous) {
        String value = scope(options, "expectedVersion", previous, 40);
        if (value == null) return null;
        String pattern = switch (product) {
            case "MYSQL" -> "[1-9][0-9]{0,2}[.](?:0|[1-9][0-9]{0,2})(?:[.](?:0|[1-9][0-9]{0,3}))?";
            case "OPENGAUSS" -> "7[.]0[.]0-RC3";
            case "GAUSSDB" -> "507[.]0[.]T1|" + java.util.regex.Pattern.quote(GaussTargetProfile.DISTRIBUTED_SNAPSHOT_KERNEL);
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
        if (NativeSnapshots.supports(product)) {
            var provider = NativeSnapshots.require(product);
            try {
                if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                    throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
                provider.validateEndpoint(endpoint);
                return;
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            }
        }
        if (SnapshotFiles.find(product) != null) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            SnapshotFiles.require(product).provider().validateConnection(endpoint);
            return;
        }
        if (AnalyticalTargets.external(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if (JdbcTargets.external(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            JdbcTargets.require(product).provider().validateEndpoint(endpoint);
            return;
        }
        if (MessageConnectors.externalProduct(product)) {
            var address = java.net.URI.create(endpoint);
            if (address.getScheme()==null || address.getHost()==null || address.getRawUserInfo()!=null
                    || address.getRawQuery()!=null || address.getRawFragment()!=null
                    || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if ("OSCAR".equals(product)) OscarCatalog.database(endpoint);
        if (NativeDataWorkspace.supports(product)) NativeDataWorkspace.validateEndpoint(product, endpoint);
        String prefix = ENDPOINTS.get(product);
        if (prefix == null || !endpoint.matches("(?:" + prefix + ")[^\\s]+")
                || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        if (product.equals("ORACLE") && !OracleJdbcAddress.isValid(endpoint)) {
            throw new IllegalArgumentException(OracleTcpsAddress.isTcps(endpoint)
                    ? "CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED" : "CONNECTION_ORACLE_SERVICE_REQUIRED");
        }
        if ("IBM_DB2".equals(product)) Db2Catalog.validateEndpoint(endpoint);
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
