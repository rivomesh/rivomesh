package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TargetProduct;

import java.io.IOException;
import java.net.URI;
import java.util.Locale;
import java.util.HashSet;
import java.util.Set;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;

/** Pins and materializes connection revisions for the task configuration protocol. */
final class ConnectionTaskBindings {
    static final String METADATA = "connectionBindings";
    private static final Set<String> SECTIONS = Set.of("source", "oracleRoot", "targets", "journal");
    private static final Set<String> ENDPOINT_FIELDS = Set.of("username", "password", "url");
    private static final Set<String> SOURCE_FIELDS = Set.of("username", "password", "host", "port", "jdbcOptions", "sslMode", "nodes");
    private static final Set<String> KAFKA_CONNECTION_FIELDS = Set.of("bootstrapServers", "securityProtocol", "saslMechanism", "tlsTrustCertsFilePath");
    private static final Set<String> PULSAR_CONNECTION_FIELDS = Set.of("url", "adminUrl", "cluster", "listenerName", "tlsTrustCertsFilePath");
    private static final Set<String> NATS_CONNECTION_FIELDS = Set.of("url", "endpoints");
    private static final Set<String> RABBIT_QUEUE_CONNECTION_FIELDS = Set.of("url", "adminUrl");
    private static final Set<String> RABBIT_STREAM_CONNECTION_FIELDS = Set.of("host", "port", "vhost", "tls", "additionalEndpoints");
    private static final Set<String> ROCKET_CONNECTION_FIELDS = Set.of("url", "endpoints", "cluster", "broker");
    private static final Set<String> ARTEMIS_CONNECTION_FIELDS = Set.of("url", "brokerName");
    private static final Set<String> CLASSIC_CONNECTION_FIELDS = Set.of("url", "adminUrl", "brokerName");

    private ConnectionTaskBindings() {}

    static ObjectNode materialize(JsonNode config, JsonNode bindings, ConnectionRegistry registry) throws IOException {
        return apply(config, bindings, registry, false, false);
    }

    static ObjectNode materializeReferences(JsonNode document, JsonNode suppliedBindings,
                                            ConnectionRegistry registry) throws IOException {
        return materializeReferences(document, suppliedBindings, registry, false);
    }

    static ObjectNode materializeReferences(JsonNode document, JsonNode suppliedBindings,
                                            ConnectionRegistry registry, boolean allowArchived) throws IOException {
        PipelineConfig.requireCurrentFormat(document);
        ObjectNode config = document.deepCopy();
        JsonNode embedded = config.remove(METADATA);
        if (embedded != null && suppliedBindings != null) throw invalid();
        JsonNode bindings = embedded == null ? suppliedBindings : embedded;
        requireComplete(config, bindings);
        requireReferenceFields(config);
        ConfigurationDocuments.rejectInlineCredentials(config);
        return apply(config, bindings, registry, false, allowArchived);
    }

    static ObjectNode referenceTemplate(JsonNode document) {
        PipelineConfig.requireCurrentFormat(document);
        ObjectNode template = document.deepCopy();
        requireComplete(template, template.get(METADATA));
        ObjectNode source = object(template.get("source"));
        source.remove(SOURCE_FIELDS);
        for (String product : Set.of("postgresql", "sqlserver", "redisStreams", "emqx", "ibmMq", "db2", "jdbc"))
            if (source.get(product) instanceof ObjectNode settings) settings.remove("url");
        if (source.get("kafka") instanceof ObjectNode settings) settings.remove(KAFKA_CONNECTION_FIELDS);
        if (source.get("pulsar") instanceof ObjectNode settings) settings.remove(PULSAR_CONNECTION_FIELDS);
        if (source.get("natsJetStream") instanceof ObjectNode settings) settings.remove(NATS_CONNECTION_FIELDS);
        if (source.get("rabbitQueue") instanceof ObjectNode settings) settings.remove(RABBIT_QUEUE_CONNECTION_FIELDS);
        if (source.get("rabbitStream") instanceof ObjectNode settings) settings.remove(RABBIT_STREAM_CONNECTION_FIELDS);
        if (source.get("rocketmq") instanceof ObjectNode settings) settings.remove(ROCKET_CONNECTION_FIELDS);
        if (source.get("artemis") instanceof ObjectNode settings) settings.remove(ARTEMIS_CONNECTION_FIELDS);
        if (source.get("classic") instanceof ObjectNode settings) settings.remove(CLASSIC_CONNECTION_FIELDS);
        if (source.get("oracle") instanceof ObjectNode oracle) {
            for (String role : Set.of("root", "pdb"))
                if (oracle.get(role) instanceof ObjectNode settings) settings.remove(ENDPOINT_FIELDS);
        }
        for (JsonNode node : template.path("targets")) {
            ObjectNode target = object(node);
            target.remove(ENDPOINT_FIELDS);
            if (target.get("messaging") instanceof ObjectNode messaging) messaging.remove("token");
        }
        if (template.get("journal") instanceof ObjectNode journal) {
            journal.remove(ENDPOINT_FIELDS);
            journal.remove("path");
        }
        ConfigurationDocuments.rejectInlineCredentials(template);
        return template;
    }

    private static void requireComplete(ObjectNode config, JsonNode bindings) {
        if (bindings == null || !bindings.isObject() || !bindings.hasNonNull("source")
                || !bindings.path("targets").isObject() || !config.path("targets").isArray()
                || config.path("targets").isEmpty())
            throw new TaskService.Conflict("CONNECTION_TASK_REFERENCES_REQUIRED");
        for (var fields = bindings.fieldNames(); fields.hasNext();)
            if (!SECTIONS.contains(fields.next())) throw invalid();
        JsonNode source = object(config.get("source"));
        boolean oracle = "ORACLE".equals(source.path("type").asText("MYSQL"));
        boolean external = "EXTERNAL".equals(config.path("journal").path("mode").asText());
        if (oracle != bindings.hasNonNull("oracleRoot") || external != bindings.hasNonNull("journal"))
            throw new TaskService.Conflict("CONNECTION_TASK_REFERENCES_REQUIRED");
        requireReference(bindings.get("source"), SOURCE);
        if (oracle) requireReference(bindings.get("oracleRoot"), SOURCE);
        if (external) requireReference(bindings.get("journal"), SINK);
        JsonNode targets = bindings.path("targets");
        var ids = new HashSet<String>();
        for (JsonNode target : config.path("targets")) {
            String id = object(target).path("id").textValue();
            if (id == null || !ids.add(id)) throw invalid();
            if (!targets.hasNonNull(id)) throw new TaskService.Conflict("CONNECTION_TASK_REFERENCES_REQUIRED");
            requireReference(targets.get(id), SINK);
        }
        if (ids.size() != targets.size()) throw invalid();
    }

    private static void requireReferenceFields(ObjectNode config) {
        ObjectNode source = object(config.get("source"));
        rejectEndpointFields(source, SOURCE_FIELDS);
        for (String product : Set.of("postgresql", "sqlserver", "redisStreams", "emqx", "ibmMq", "db2", "jdbc"))
            rejectEndpointFields(source.path(product), Set.of("url"));
        rejectEndpointFields(source.path("kafka"), KAFKA_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("pulsar"), PULSAR_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("natsJetStream"), NATS_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("rabbitQueue"), RABBIT_QUEUE_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("rabbitStream"), RABBIT_STREAM_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("rocketmq"), ROCKET_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("artemis"), ARTEMIS_CONNECTION_FIELDS);
        rejectEndpointFields(source.path("classic"), CLASSIC_CONNECTION_FIELDS);
        for (String role : Set.of("root", "pdb"))
            rejectEndpointFields(source.path("oracle").path(role), ENDPOINT_FIELDS);
        for (JsonNode target : config.path("targets")) {
            rejectEndpointFields(target, ENDPOINT_FIELDS);
            rejectEndpointFields(target.path("messaging"), Set.of("token"));
        }
        rejectEndpointFields(config.path("journal"), ENDPOINT_FIELDS);
    }

    private static void rejectEndpointFields(JsonNode node, Set<String> fields) {
        if (fields.stream().anyMatch(node::has))
            throw new IllegalArgumentException("CONNECTION_TASK_INLINE_ENDPOINT");
    }

    static void requireSameEndpoints(JsonNode saved, JsonNode resolved) {
        var savedSource = saved.path("source");
        var resolvedSource = resolved.path("source");
        String product = savedSource.path("type").asText("MYSQL");
        if ("MYSQL".equals(product)) {
            var defaults = new Config.Source();
            if (!savedSource.path("nodes").isEmpty() || !resolvedSource.path("nodes").isEmpty())
                same(savedSource, resolvedSource, "nodes", "topology");
            if (!savedSource.path("host").asText(defaults.host).equalsIgnoreCase(resolvedSource.path("host").asText(defaults.host))
                    || savedSource.path("port").asInt(defaults.port) != resolvedSource.path("port").asInt(defaults.port)
                    || !savedSource.path("jdbcOptions").asText(defaults.jdbcOptions)
                        .equals(resolvedSource.path("jdbcOptions").asText(defaults.jdbcOptions))
                    || !savedSource.path("sslMode").asText(defaults.sslMode)
                        .equals(resolvedSource.path("sslMode").asText(defaults.sslMode)))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        } else if ("ORACLE".equals(product)) {
            for (String role : Set.of("root", "pdb"))
                same(savedSource.path("oracle").path(role), resolvedSource.path("oracle").path(role), "url", "username");
        } else if ("KAFKA".equals(product)) {
            same(savedSource.path("kafka"), resolvedSource.path("kafka"), KAFKA_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("IBM_MQ".equals(product)) {
            same(savedSource.path("ibmMq"), resolvedSource.path("ibmMq"), "url");
        } else if ("EMQX".equals(product)) {
            same(savedSource.path("emqx"), resolvedSource.path("emqx"), "url");
        } else if ("REDIS_STREAMS".equals(product)) {
            same(savedSource.path("redisStreams"), resolvedSource.path("redisStreams"), "url");
        } else if ("PULSAR".equals(product)) {
            same(savedSource.path("pulsar"), resolvedSource.path("pulsar"), PULSAR_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("NATS_JETSTREAM".equals(product)) {
            same(savedSource.path("natsJetStream"), resolvedSource.path("natsJetStream"), NATS_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("RABBITMQ_QUEUE".equals(product)) {
            same(savedSource.path("rabbitQueue"), resolvedSource.path("rabbitQueue"), RABBIT_QUEUE_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("RABBITMQ_STREAM".equals(product)) {
            var savedStream = savedSource.path("rabbitStream");
            var resolvedStream = resolvedSource.path("rabbitStream");
            same(savedStream, resolvedStream, "host", "port", "vhost");
            var priorBrokers = savedStream.path("additionalEndpoints");
            var nextBrokers = resolvedStream.path("additionalEndpoints");
            if ((!priorBrokers.isEmpty() || !nextBrokers.isEmpty()) && !priorBrokers.equals(nextBrokers))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
            if (savedStream.path("tls").asBoolean() != resolvedStream.path("tls").asBoolean())
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        } else if ("ROCKETMQ".equals(product)) {
            same(savedSource.path("rocketmq"), resolvedSource.path("rocketmq"), ROCKET_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("ACTIVEMQ_ARTEMIS".equals(product)) {
            same(savedSource.path("artemis"), resolvedSource.path("artemis"), ARTEMIS_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("ACTIVEMQ_CLASSIC".equals(product)) {
            same(savedSource.path("classic"), resolvedSource.path("classic"), CLASSIC_CONNECTION_FIELDS.toArray(String[]::new));
        } else if ("IBM_DB2".equals(product)) {
            same(savedSource.path("db2"), resolvedSource.path("db2"), "url");
        } else if (SnapshotFileProvider.KIND.equals(savedSource.path("connectorKind").asText())
                || NativeSnapshots.supports(product) || Set.of("KINGBASE", "DM", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "CLICKHOUSE", "OCEANBASE",
                        "GBASE_8A", "GBASE_8C", "GBASE_8S", "HIVE", "GREENPLUM", "CLOUDBERRY", "STARROCKS", "MONGODB", "REDIS", "HBASE", "SAP_HANA", "PARQUET").contains(product)) {
            same(savedSource.path("jdbc"), resolvedSource.path("jdbc"), "url");
        } else {
            String profile = product.toLowerCase(java.util.Locale.ROOT);
            same(savedSource.path(profile), resolvedSource.path(profile), "url");
        }
        if (!"ORACLE".equals(product)) same(savedSource, resolvedSource, "username");
        var targets = saved.path("targets");
        for (int index = 0; index < targets.size(); index++) {
            var target = targets.get(index);
            var resolvedTarget = resolved.path("targets").get(index);
            same(target, resolvedTarget, "url", "username", "metadataSchema", "mappings");
            same(target.path("messaging"), resolvedTarget.path("messaging"), "listenerName");
            if ("KAFKA".equals(target.path("product").asText()))
                same(target.path("messaging"), resolvedTarget.path("messaging"),
                        "endpoints", "securityProtocol", "saslMechanism", "tlsTrustCertsFilePath");
        }
        if ("EXTERNAL".equals(saved.path("journal").path("mode").asText()))
            same(saved.path("journal"), resolved.path("journal"), "url", "username", "product");
    }

    private static void same(JsonNode saved, JsonNode resolved, String... fields) {
        for (String field : fields) {
            var left = saved.path(field);
            var right = resolved.path(field);
            if (!left.equals(right) && (left.isContainerNode() || right.isContainerNode()
                    || !left.asText("").equals(right.asText(""))))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        }
    }

    /** Replaces only the requested connection slots in a trusted, current task document. */
    static ObjectNode rebind(JsonNode currentConfig, JsonNode requestedBindings, ConnectionRegistry registry) throws IOException {
        return apply(currentConfig, requestedBindings, registry, true, false);
    }

    private static ObjectNode apply(JsonNode config, JsonNode bindings, ConnectionRegistry registry, boolean existing, boolean allowArchived)
            throws IOException {
        PipelineConfig.requireCurrentFormat(config);
        if (bindings == null || !bindings.isObject() || bindings.isEmpty()) throw invalid();
        for (var fields = bindings.fieldNames(); fields.hasNext();)
            if (!SECTIONS.contains(fields.next())) throw invalid();
        if (!existing && config.has(METADATA)) throw invalid();
        ObjectNode task = config.deepCopy();
        ObjectNode provenance = nested(task, METADATA);
        bindSource(task, bindings, registry, provenance, existing, allowArchived);
        if (bindings.has("targets")) bindTargets(task, object(bindings.get("targets")), registry, provenance, existing, allowArchived);
        if (bindings.has("journal")) bindJournal(task, bindings.get("journal"), registry, provenance, allowArchived);
        return task;
    }

    private static void bindJournal(ObjectNode task, JsonNode reference, ConnectionRegistry registry,
                                    ObjectNode provenance, boolean allowArchived) throws IOException {
        ObjectNode journal = object(task.get("journal"));
        if (!"EXTERNAL".equals(journal.path("mode").asText())) throw invalid();
        var connection = resolve(reference, registry, SINK, allowArchived);
        String product = connection.product();
        if (java.util.Arrays.stream(TargetProduct.values()).noneMatch(candidate ->
                candidate.name().equals(product) && PipelineConfig.externalJournalProduct(candidate)))
            throw new TaskService.Conflict("CONNECTION_JOURNAL_UNSUPPORTED");
        if (!product.equals(TargetProduct.canonicalName(journal.path("product").asText(product))))
            throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
        journal.put("product", product);
        journal.put("url", connection.endpoint());
        passwordCredentials(journal, connection);
        provenance.set("journal", reference(connection, SINK));
    }

    private static void bindSource(ObjectNode task, JsonNode bindings, ConnectionRegistry registry, ObjectNode provenance,
                                   boolean existing, boolean allowArchived) throws IOException {
        boolean changeSource = bindings.has("source");
        boolean changeRoot = bindings.has("oracleRoot");
        if (!changeSource && !changeRoot) return;
        if (!existing && !changeSource) throw invalid();
        ObjectNode source = object(task.get("source"));
        String sourceType = source.path("type").asText("MYSQL");
        if (changeRoot && !"ORACLE".equals(sourceType)) throw invalid();
        var definition = changeSource ? resolve(bindings.get("source"), registry, SOURCE, allowArchived) : null;
        if (definition != null && !sourceType.equals(definition.product())
                && !("RABBITMQ_QUEUE".equals(sourceType) && ConnectionRegistry.rabbitAmqp(definition.product())))
            throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
        if (SnapshotFileProvider.KIND.equals(source.path("connectorKind").asText()) || SnapshotFiles.supports(sourceType)) {
            SnapshotFiles.require(sourceType);
            if (!SnapshotFiles.legacy(sourceType)) source.put("connectorKind", SnapshotFileProvider.KIND);
            urlSource(source, "jdbc", definition);
        } else if (NativeSnapshots.supports(sourceType)) {
            NativeSnapshots.require(sourceType);
            urlSource(source, "jdbc", definition);
        } else if ("ORACLE".equals(sourceType)) {
            bindOracle(source, definition, bindings.get("oracleRoot"), registry, provenance, existing, allowArchived);
        } else {
            switch (sourceType) {
                case "MYSQL" -> mysql(source, definition, existing);
                case "POSTGRESQL", "OPENGAUSS", "GAUSSDB" -> urlSource(source, "postgresql", definition);
                case "IBM_DB2" -> urlSource(source, "db2", definition);
                case "KINGBASE", "DM", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "DORIS", "CLICKHOUSE", "OCEANBASE",
                        "GBASE_8A", "GBASE_8C", "GBASE_8S", "HIVE", "GREENPLUM", "CLOUDBERRY", "STARROCKS", "MONGODB", "REDIS", "HBASE", "SAP_HANA" -> urlSource(source, "jdbc", definition);
                case "SQLSERVER" -> urlSource(source, "sqlserver", definition);
                case "REDIS_STREAMS" -> urlSource(source, "redisStreams", definition);
                case "EMQX" -> urlSource(source, "emqx", definition);
                case "IBM_MQ" -> urlSource(source, "ibmMq", definition);
                case "KAFKA" -> kafkaSource(source, definition);
                case "PULSAR" -> pulsarSource(source, definition);
                case "NATS_JETSTREAM" -> natsSource(source, definition);
                case "RABBITMQ_QUEUE" -> rabbitQueueSource(source, definition);
                case "RABBITMQ_STREAM" -> rabbitStreamSource(source, definition);
                case "ROCKETMQ" -> rocketSource(source, definition);
                case "ACTIVEMQ_ARTEMIS" -> artemisSource(source, definition);
                case "ACTIVEMQ_CLASSIC" -> classicSource(source, definition);
                default -> throw new TaskService.Conflict("CONNECTION_SOURCE_UNSUPPORTED");
            }
        }
        if (definition != null) {
            if (!existing) applySourceVersion(task, source, definition);
            provenance.set("source", reference(definition, SOURCE));
        }
    }

    private static void applySourceVersion(ObjectNode task, ObjectNode source, ConnectionRegistry.Definition definition) {
        String policy = definition.roleSettings(SOURCE).expectedVersion();
        if (policy != null) {
            if (source.hasNonNull("expectedVersion") && !policy.equals(source.path("expectedVersion").asText()))
                throw new TaskService.Conflict("CONNECTION_SOURCE_VERSION_MISMATCH");
            source.put("expectedVersion", policy);
            return;
        }
        if (source.hasNonNull("expectedVersion")) return;
        var observation = definition.lastTest();
        if (observation == null || !definition.revision().equals(observation.revision())) return;
        String version = observation.serverVersion();
        if (version == null) return;
        if ("MYSQL".equals(definition.product()) && task.hasNonNull("mysqlStartGtidSet")
                && version.matches("8[.]4(?:[.][0-9]{1,3})?"))
            source.put("expectedVersion", "8.4");
        if ("ORACLE".equals(definition.product()) && version.matches("(?:19|21)(?:[.][0-9]+){1,4}"))
            source.put("expectedVersion", version.substring(0, 2));
    }

    private static void bindTargets(ObjectNode task, ObjectNode requested, ConnectionRegistry registry,
                                    ObjectNode provenance, boolean existing, boolean allowArchived) throws IOException {
        if (requested.isEmpty() || !task.path("targets").isArray()) throw invalid();
        ObjectNode pins = nested(provenance, "targets");
        Set<String> found = new HashSet<>();
        for (JsonNode node : task.path("targets")) {
            ObjectNode target = object(node);
            String id = target.path("id").textValue();
            if (id == null || !requested.has(id)) continue;
            if (!found.add(id)) throw invalid();
            var definition = resolve(requested.get(id), registry, SINK, allowArchived);
            String product = ConnectionRegistry.rabbitAmqp(definition.product()) ? "RABBITMQ" : definition.product();
            String priorProduct = io.github.rivomesh.cdc.TargetProduct.canonicalName(target.path("product").asText(existing ? null : product));
            boolean explicitOpenGauss = existing && "GAUSS".equals(priorProduct) && "OPENGAUSS".equals(product);
            if (explicitOpenGauss) {
                requireSameGaussDatabase(target, definition);
                registry.verifyOpenGauss(definition);
            } else if (!product.equals(priorProduct)) {
                throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
            }
            if (!existing || explicitOpenGauss) target.put("product", product);
            if (SnapshotFileProvider.KIND.equals(target.path("connectorKind").asText()) || SnapshotFiles.supports(product)) {
                SnapshotFiles.require(product);
                if (!SnapshotFiles.legacy(product)) target.put("connectorKind", SnapshotFileProvider.KIND);
            }
            target.put("url", definition.endpoint());
            var settings = definition.roleSettings(SINK);
            if (!existing) targetDefaults(task, target, settings);
            targetCredentials(target, product, definition, existing);
            if ("KAFKA".equals(product) && settings.kafka() != null)
                bindKafkaDestination(nested(target, "messaging"), settings.kafka());
            if ("PULSAR".equals(product) && settings.listenerName() != null) {
                if (settings.listenerName().isEmpty()) {
                    if (target.get("messaging") instanceof ObjectNode messaging) messaging.remove("listenerName");
                } else {
                    nested(target, "messaging").put("listenerName", settings.listenerName());
                }
            }
            pins.set(id, reference(definition, SINK));
        }
        if (found.size() != requested.size()) throw invalid();
    }

    private static void bindKafkaDestination(ObjectNode messaging, ConnectionRegistry.KafkaSourceSettings settings) {
        var addresses = messaging.putArray("endpoints");
        settings.additionalBootstrapServers().forEach(address -> addresses.add("kafka://" + address));
        messaging.put("securityProtocol", settings.securityProtocol());
        messaging.put("saslMechanism", settings.saslMechanism());
        if (settings.tlsTrustCertsFilePath() == null) messaging.remove("tlsTrustCertsFilePath");
        else messaging.put("tlsTrustCertsFilePath", settings.tlsTrustCertsFilePath());
    }

    private static void requireSameGaussDatabase(ObjectNode target, ConnectionRegistry.Definition connection) {
        String url = target.path("url").textValue();
        if (!connection.endpoint().equals(url)) throw new TaskService.Conflict("CONNECTION_GAUSS_ENDPOINT_CHANGED");
        var properties = org.postgresql.Driver.parseURL(url, null);
        String database = properties == null ? null : org.postgresql.PGProperty.PG_DBNAME.getOrDefault(properties);
        if (database == null || database.isBlank()) throw new TaskService.Conflict("CONNECTION_GAUSS_DATABASE_REQUIRED");
    }

    private static void mysql(ObjectNode source, ConnectionRegistry.Definition definition, boolean existing) {
        URI address;
        try {
            address = URI.create(definition.endpoint().substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw invalid();
        }
        if (address.getHost() == null || address.getUserInfo() != null || address.getFragment() != null) throw invalid();
        int port = address.getPort() == -1 ? 3306 : address.getPort();
        String mode;
        try {
            mode = io.github.rivomesh.MysqlCaptureTls.mode(address.getRawQuery());
        } catch (IllegalArgumentException invalidTls) {
            if ("CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED".equals(invalidTls.getMessage()))
                throw new TaskService.Conflict(invalidTls.getMessage());
            throw invalidTls;
        }
        JsonNode nodes = source.path("nodes");
        var group = definition.roleSettings(SOURCE).mysqlGroup();
        boolean requestedGroup = "GROUP_REPLICATION".equals(source.path("topology").asText());
        if (group == null && requestedGroup)
            throw new TaskService.Conflict("CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED");
        if (existing) {
            if (group == null) requireSameMysqlEndpoint(source, nodes, address, port);
            else requireSameMysqlGroup(source, nodes, address, port, group);
            if (mode != null && !mode.equals(source.path("sslMode").asText(new Config.Source().sslMode)))
                throw new TaskService.Conflict("CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH");
        } else {
            if (!nodes.isEmpty()) throw new TaskService.Conflict("CONNECTION_TASK_INLINE_ENDPOINT");
            source.put("host", address.getHost());
            source.put("port", port);
            if (address.getRawQuery() != null) source.put("jdbcOptions", address.getRawQuery());
            if (mode != null) source.put("sslMode", mode);
            if (group != null) {
                source.put("topology", "GROUP_REPLICATION");
                var destinations = source.putArray("nodes");
                destinations.addObject().put("host", address.getHost()).put("port", port);
                for (String member : group.additionalMembers()) {
                    URI endpoint = URI.create("mysql://" + member);
                    destinations.addObject().put("host", endpoint.getHost()).put("port", endpoint.getPort());
                }
            }
        }
        passwordCredentials(source, definition);
    }

    private static void requireSameMysqlGroup(ObjectNode source, JsonNode nodes, URI address, int port,
                                              ConnectionRegistry.MysqlGroupSettings group) {
        if (!source.path("topology").asText().equals("GROUP_REPLICATION") || !nodes.isArray()
                || nodes.size() != group.additionalMembers().size() + 1)
            throw new TaskService.Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
        var recorded = new java.util.ArrayList<String>();
        for (JsonNode node : nodes)
            recorded.add(ConnectionRegistry.mysqlGroupMember(node.path("host").asText() + ":" + node.path("port").asInt(3306)));
        if (!recorded.getFirst().equals(ConnectionRegistry.mysqlGroupMember(address.getHost() + ":" + port))
                || !recorded.subList(1, recorded.size()).equals(group.additionalMembers())
                || address.getRawQuery() != null && !address.getRawQuery().equals(source.path("jdbcOptions").asText()))
            throw new TaskService.Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
    }

    private static void requireSameMysqlEndpoint(ObjectNode source, JsonNode nodes, URI address, int port) {
        var defaults = new Config.Source();
        JsonNode active = source;
        if (!nodes.isEmpty()) {
            if (!nodes.isArray() || nodes.size() != 1)
                throw new TaskService.Conflict("CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED");
            active = object(nodes.get(0));
        }
        String host = active == source && !active.has("host") ? defaults.host : active.path("host").textValue();
        int activePort = active.has("port") ? active.path("port").asInt() : defaults.port;
        String options = source.has("jdbcOptions") ? source.path("jdbcOptions").textValue() : defaults.jdbcOptions;
        if (!address.getHost().equalsIgnoreCase(host) || port != activePort
                || address.getRawQuery() != null && !address.getRawQuery().equals(options)) {
            throw new TaskService.Conflict("CONNECTION_MYSQL_SOURCE_IDENTITY_CHANGED");
        }
    }

    private static void urlSource(ObjectNode source, String family, ConnectionRegistry.Definition definition) {
        var profile = nested(source, family);
        profile.put("url", definition.endpoint());
        passwordCredentials(source, definition);
    }

    private static void kafkaSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.kafkaSource(definition).kafka;
        var profile = nested(source, "kafka");
        var addresses = profile.putArray("bootstrapServers");
        configured.bootstrapServers.forEach(addresses::add);
        profile.put("securityProtocol", configured.securityProtocol);
        profile.put("saslMechanism", configured.saslMechanism);
        if (configured.tlsTrustCertsFilePath == null) profile.remove("tlsTrustCertsFilePath");
        else profile.put("tlsTrustCertsFilePath", configured.tlsTrustCertsFilePath);
        passwordCredentials(source, definition);
    }

    private static void pulsarSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.pulsarSource(definition).pulsar;
        var profile = nested(source, "pulsar");
        profile.put("url", configured.url);
        profile.put("adminUrl", configured.adminUrl);
        profile.put("cluster", configured.cluster);
        setOptional(profile, "listenerName", configured.listenerName);
        setOptional(profile, "tlsTrustCertsFilePath", configured.tlsTrustCertsFilePath);
        passwordCredentials(source, definition);
    }

    private static void setOptional(ObjectNode node, String key, String value) {
        if (value == null) node.remove(key);
        else node.put(key, value);
    }

    private static void natsSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.natsSource(definition).natsJetStream;
        var profile = nested(source, "natsJetStream");
        profile.put("url", configured.url);
        var addresses = profile.putArray("endpoints");
        configured.endpoints.forEach(addresses::add);
        passwordCredentials(source, definition);
    }

    private static void rabbitQueueSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.rabbitQueueSource(definition).rabbitQueue;
        var profile = nested(source, "rabbitQueue");
        profile.put("url", configured.url);
        profile.put("adminUrl", configured.adminUrl);
        passwordCredentials(source, definition);
    }

    private static void rabbitStreamSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.rabbitStreamSource(definition).rabbitStream;
        var profile = nested(source, "rabbitStream");
        profile.put("host", configured.host);
        profile.put("port", configured.port);
        profile.put("vhost", configured.vhost);
        if (configured.tls) profile.put("tls", true);
        else profile.remove("tls");
        if (configured.additionalEndpoints.isEmpty()) profile.remove("additionalEndpoints");
        else profile.set("additionalEndpoints", Model.JSON.valueToTree(configured.additionalEndpoints));
        passwordCredentials(source, definition);
    }

    private static void rocketSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.rocketSource(definition).rocketmq;
        var profile = nested(source, "rocketmq");
        profile.put("url", configured.url);
        profile.put("cluster", configured.cluster);
        profile.put("broker", configured.broker);
        var endpoints = profile.putArray("endpoints");
        configured.endpoints.forEach(endpoints::add);
        passwordCredentials(source, definition);
    }

    private static void artemisSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.artemisSource(definition).artemis;
        var profile = nested(source, "artemis");
        profile.put("url", configured.url);
        profile.put("brokerName", configured.brokerName);
        passwordCredentials(source, definition);
    }

    private static void classicSource(ObjectNode source, ConnectionRegistry.Definition definition) {
        var configured = ConnectionRegistry.classicSource(definition).classic;
        var profile = nested(source, "classic");
        profile.put("url", configured.url);
        profile.put("adminUrl", configured.adminUrl);
        profile.put("brokerName", configured.brokerName);
        passwordCredentials(source, definition);
    }

    private static void bindOracle(ObjectNode source, ConnectionRegistry.Definition pdb, JsonNode rootReference,
                                   ConnectionRegistry registry, ObjectNode provenance, boolean existing,
                                   boolean allowArchived) throws IOException {
        var root = rootReference != null || !existing ? resolve(rootReference, registry, SOURCE, allowArchived) : null;
        String pdbId = pdb == null ? provenance.path("source").path("id").textValue() : pdb.id();
        String rootId = root == null ? provenance.path("oracleRoot").path("id").textValue() : root.id();
        if (root != null && !"ORACLE".equals(root.product()) || rootId != null && rootId.equals(pdbId))
            throw new TaskService.Conflict("CONNECTION_ORACLE_ROOT_REQUIRED");
        ObjectNode oracle = nested(source, "oracle");
        if (root != null) {
            oracleEndpoint(nested(oracle, "root"), root);
            provenance.set("oracleRoot", reference(root, SOURCE));
        }
        if (pdb != null) oracleEndpoint(nested(oracle, "pdb"), pdb);
        if (!existing) source.remove(Set.of("username", "password"));
    }

    private static void oracleEndpoint(ObjectNode address, ConnectionRegistry.Definition definition) {
        address.put("url", definition.endpoint());
        passwordCredentials(address, definition);
    }

    private static void targetDefaults(ObjectNode task, ObjectNode target, ConnectionRegistry.RoleSettings role) {
        JsonNode metadata = target.path("metadataSchema");
        if (role.managementSchema() != null && (metadata.isMissingNode() || metadata.isNull()
                || metadata.isTextual() && metadata.textValue().isBlank())) target.put("metadataSchema", role.managementSchema());
        JsonNode mappings = target.path("mappings");
        if (role.businessSchema() == null || !(mappings.isMissingNode() || mappings.isNull()
                || mappings.isObject() && mappings.isEmpty())) return;
        JsonNode databases = task.path("databases");
        if (!databases.isArray() || databases.size() != 1 || !databases.get(0).isTextual())
            throw new TaskService.Conflict("CONNECTION_BINDING_MAPPING_REQUIRED");
        target.putObject("mappings").put(databases.get(0).textValue(), role.businessSchema());
    }

    private static void targetCredentials(ObjectNode target, String product, ConnectionRegistry.Definition connection,
                                          boolean existing) {
        boolean nats = "NATS_JETSTREAM".equals(product);
        boolean token = "PULSAR".equals(product) || nats && connection.username().isEmpty();
        if (token) {
            username(target, connection);
            target.remove("password");
            if (connection.credential() != null) {
                nested(target, "messaging").put("token", connection.credential());
            } else if (!existing) {
                nested(target, "messaging").remove("token");
            } else if (target.get("messaging") instanceof ObjectNode messaging) {
                messaging.remove("token");
            }
        } else {
            passwordCredentials(target, connection);
            if ((!existing || nats) && target.get("messaging") instanceof ObjectNode messaging) messaging.remove("token");
        }
    }

    private static void passwordCredentials(ObjectNode node, ConnectionRegistry.Definition connection) {
        username(node, connection);
        if (connection.credential() == null) node.remove("password");
        else node.put("password", connection.credential());
    }

    private static void username(ObjectNode node, ConnectionRegistry.Definition connection) {
        if (connection.username().isEmpty()) node.remove("username");
        else node.put("username", connection.username());
    }

    private static ObjectNode nested(ObjectNode node, String key) {
        JsonNode existing = node.get(key);
        return existing == null || existing.isNull() ? node.putObject(key) : object(existing);
    }

    private static ConnectionRegistry.Definition resolve(JsonNode node, ConnectionRegistry registry, ConnectionRegistry.Role role,
                                                         boolean allowArchived)
            throws IOException {
        requireReference(node, role);
        var connection = registry.binding(node.get("id").textValue(), node.get("revision").textValue()).forRole(role);
        if (!allowArchived && connection.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        if (NativeSnapshots.supports(connection.product())) NativeSnapshots.require(connection.product());
        if (!ConnectionRegistry.bindingAvailable(connection.product(), role))
            throw new TaskService.Conflict("CONNECTION_ROLE_UNAVAILABLE");
        return connection;
    }

    private static void requireReference(JsonNode node, ConnectionRegistry.Role role) {
        if (node == null || !node.isObject() || node.size() != (node.has("role") ? 3 : 2) || !node.path("id").isTextual()
                || !node.path("revision").isTextual()) throw invalid();
        if (node.has("role") && !node.path("role").isTextual()) throw invalid();
        if (node.has("role") && ConnectionRegistry.role(node.get("role").textValue()) != role)
            throw new TaskService.Conflict("CONNECTION_BINDING_ROLE_MISMATCH");
    }

    private static ObjectNode reference(ConnectionRegistry.Definition connection, ConnectionRegistry.Role role) {
        return Model.JSON.createObjectNode().put("id", connection.id()).put("revision", connection.revision()).put("role", role.name());
    }

    private static ObjectNode object(JsonNode node) {
        if (node instanceof ObjectNode object) return object;
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_BINDING_INVALID");
    }
}
