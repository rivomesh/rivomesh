package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.cdc.JdbcUrlProtocols;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.DatabaseSourceV1;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.HistoricalStarts;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.cdc.MessageConnectorV1;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TargetProduct;

import java.io.IOException;
import java.util.Locale;
import java.util.HashSet;
import java.util.Set;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;

/** Pins and materializes connection revisions for the task configuration protocol. */
final class ConnectionTaskBindings {
    static final String METADATA = "connectionBindings";
    private static final Set<String> SECTIONS = Set.of("source", "targets", "journal");
    private static final Set<String> ENDPOINT_FIELDS = Set.of("username", "password", "url");
    private static final Set<String> SOURCE_FIELDS = Set.of("username", "password", "host", "port", "jdbcOptions", "sslMode", "nodes");
    private ConnectionTaskBindings() {}

    static boolean datasetPin(String section) {
        return section.startsWith("datasetSource_") && section.substring(14).matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    }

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
        template.remove("datasetReaders");
        source.remove(SOURCE_FIELDS);
        source.remove("brokerCa");
        for (String group : sourceUrlGroups())
            if (source.get(group) instanceof ObjectNode settings) settings.remove("url");
        for (var profile : BrokerMessageBindings.sourceConnectionsForReferences())
            if (source.get(profile.group()) instanceof ObjectNode settings) settings.remove(profile.fields());
        String product = DatabaseSources.v1Product(source);
        var endpoints = DatabaseSourceV1.savedEndpoints(product);
        if (endpoints != null && source.get(DatabaseSourceV1.optionsGroupFor(product)) instanceof ObjectNode options) {
            for (String endpoint : endpoints.options())
                if (options.get(endpoint) instanceof ObjectNode settings) settings.remove(ENDPOINT_FIELDS);
        }
        for (JsonNode node : template.path("targets")) {
            ObjectNode target = object(node);
            target.remove(ENDPOINT_FIELDS);
            if (target.get("messaging") instanceof ObjectNode messaging) {
                messaging.remove("token");
                if (ManagedJdbcTrust.broker(messaging.path("tlsTrustCertsFilePath").textValue()) != null)
                    messaging.remove("tlsTrustCertsFilePath");
            }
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
        for (var fields = bindings.fieldNames(); fields.hasNext();) {
            String field = fields.next();
            if (!SECTIONS.contains(field) && !datasetPin(field) && !DatabaseSourceV1.auxiliaryReferenceFields().contains(field)) throw invalid();
        }
        JsonNode source = object(config.get("source"));
        var endpoints = DatabaseSourceV1.savedEndpoints(DatabaseSources.v1Product(source));
        String auxiliary = endpoints == null ? null : endpoints.auxiliaryReference();
        boolean external = "EXTERNAL".equals(config.path("journal").path("mode").asText());
        for (String reference : DatabaseSourceV1.auxiliaryReferenceFields())
            if (reference.equals(auxiliary) != bindings.hasNonNull(reference))
                throw new TaskService.Conflict("CONNECTION_TASK_REFERENCES_REQUIRED");
        if (external != bindings.hasNonNull("journal")) throw new TaskService.Conflict("CONNECTION_TASK_REFERENCES_REQUIRED");
        requireReference(bindings.get("source"), SOURCE);
        if (auxiliary != null) requireReference(bindings.get(auxiliary), SOURCE);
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

    private static Set<String> sourceUrlGroups() {
        var groups = new HashSet<>(Set.of("jdbc", "message"));
        groups.addAll(DatabaseSourceV1.urlOptionGroups());
        return groups;
    }

    private static void requireReferenceFields(ObjectNode config) {
        ObjectNode source = object(config.get("source"));
        rejectEndpointFields(source, SOURCE_FIELDS);
        for (String group : sourceUrlGroups())
            rejectEndpointFields(source.path(group), Set.of("url"));
        for (var profile : BrokerMessageBindings.sourceConnectionsForReferences())
            rejectEndpointFields(source.path(profile.group()), profile.fields());
        String product = DatabaseSources.v1Product(source);
        var endpoints = DatabaseSourceV1.savedEndpoints(product);
        if (endpoints != null) {
            var options = source.path(DatabaseSourceV1.optionsGroupFor(product));
            for (String endpoint : endpoints.options()) rejectEndpointFields(options.path(endpoint), ENDPOINT_FIELDS);
        }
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
        String product = DatabaseSources.v1Product(savedSource);
        String kind = savedSource.path("connectorKind").asText();
        var message = BrokerMessageBindings.sourceConnection(product);
        var endpoints = DatabaseSourceV1.savedEndpoints(product);
        var flat = DatabaseSources.savedSourceBinding(product);
        var readers = saved.path("datasetReaders");
        var refreshed = resolved.path("datasetReaders");
        if (readers.size() != refreshed.size()) throw invalid();
        for (int i=0;i<readers.size();i++) {
            same(readers.get(i),refreshed.get(i),"clusterId","type","username");
            if (flat == null || !flat.sameEndpoint(readers.get(i),refreshed.get(i),Model.JSON.valueToTree(new Config.Source())))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        }
        String legacyUrlGroup = legacyUrlGroup(product);
        if (MessageSourceProvider.KIND.equals(kind)) {
            same(savedSource.path("message"), resolvedSource.path("message"), "url");
        } else if (DatabaseSourceProvider.KIND.equals(kind)) {
            same(savedSource.path("jdbc"), resolvedSource.path("jdbc"), "url");
        } else if (flat != null) {
            if (!flat.sameEndpoint(savedSource, resolvedSource, Model.JSON.valueToTree(new Config.Source())))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        } else if (endpoints != null) {
            String group = DatabaseSourceV1.optionsGroupFor(product);
            for (String endpoint : endpoints.options())
                same(savedSource.path(group).path(endpoint), resolvedSource.path(group).path(endpoint), "url", "username");
        } else if (message != null) {
            var savedOptions = savedSource.path(message.group());
            var resolvedOptions = resolvedSource.path(message.group());
            if (message.structured()) sameMessageSource(savedOptions, resolvedOptions, message);
            else same(savedOptions, resolvedOptions, "url");
        } else if (MessageSources.external(product)) {
            same(savedSource.path("message"), resolvedSource.path("message"), "url");
        } else if (DatabaseSourceV1.optionsGroupFor(product) != null) {
            String group = DatabaseSourceV1.optionsGroupFor(product);
            same(savedSource.path(group), resolvedSource.path(group), "url");
        } else if (DatabaseSources.externalNative(product) || DatabaseSources.externalConfigured(product) || DatabaseSourceV1.sharesJdbcOptions(product)
                || SnapshotFileProvider.KIND.equals(savedSource.path("connectorKind").asText())
                || NativeSnapshotProvider.KIND.equals(savedSource.path("connectorKind").asText())
                || NativeSnapshots.supports(product) || CatalogSnapshots.hasCatalogProfile(product)
                || io.github.rivomesh.cdc.AnalyticalConnectionV1.known(product)
                || SnapshotFiles.legacy(product) || StatefulTargets.supports(product)) {
            same(savedSource.path("jdbc"), resolvedSource.path("jdbc"), "url");
        } else if (legacyUrlGroup != null) {
            same(savedSource.path(legacyUrlGroup), resolvedSource.path(legacyUrlGroup), "url");
        } else {
            String profile = product.toLowerCase(java.util.Locale.ROOT);
            same(savedSource.path(profile), resolvedSource.path(profile), "url");
        }
        same(savedSource, resolvedSource, "brokerCa");
        if (endpoints == null) same(savedSource, resolvedSource, "username");
        var targets = saved.path("targets");
        for (int index = 0; index < targets.size(); index++) {
            var target = targets.get(index);
            var resolvedTarget = resolved.path("targets").get(index);
            same(target, resolvedTarget, "url", "username", "metadataSchema", "mappings");
            same(target.path("messaging"), resolvedTarget.path("messaging"), "listenerName", "tlsTrustCertsFilePath");
            var profile = BrokerMessageBindings.targetConnection(target.path("product").asText());
            if (profile != null)
                same(target.path("messaging"), resolvedTarget.path("messaging"),
                        profile.endpointFields().toArray(String[]::new));
        }
        if ("EXTERNAL".equals(saved.path("journal").path("mode").asText()))
            same(saved.path("journal"), resolved.path("journal"), "url", "username", "product");
    }

    private static void sameMessageSource(JsonNode saved, JsonNode resolved,
                                          BrokerMessageBindings.SourceConnection profile) {
        for (String field : profile.fields()) {
            var fallback = profile.defaults().get(field);
            if (fallback == null) {
                same(saved, resolved, field);
                continue;
            }
            var left = saved.path(field);
            var right = resolved.path(field);
            if (!fallback.equivalent(left, right))
                throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
        }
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
        for (var fields = bindings.fieldNames(); fields.hasNext();) {
            String field = fields.next();
            if (!SECTIONS.contains(field) && !datasetPin(field) && !DatabaseSourceV1.auxiliaryReferenceFields().contains(field)) throw invalid();
        }
        if (!existing && (config.has(METADATA) || config.has("datasetReaders"))) throw invalid();
        ObjectNode task = config.deepCopy();
        ObjectNode provenance = nested(task, METADATA);
        bindSource(task, bindings, registry, provenance, existing, allowArchived);
        bindDatasetReaders(task, bindings, registry, provenance, existing, allowArchived);
        if (bindings.has("targets")) bindTargets(task, object(bindings.get("targets")), registry, provenance, existing, allowArchived);
        if (bindings.has("journal")) bindJournal(task, bindings.get("journal"), registry, provenance, allowArchived);
        WorkerJdbcTrust.validateTask(task);
        return task;
    }

    private static void bindJournal(ObjectNode task, JsonNode reference, ConnectionRegistry registry,
                                    ObjectNode provenance, boolean allowArchived) throws IOException {
        ObjectNode journal = object(task.get("journal"));
        if (!"EXTERNAL".equals(journal.path("mode").asText())) throw invalid();
        var connection = resolve(reference, registry, SINK, allowArchived);
        String product = connection.product();
        if (!PipelineConfig.externalJournalProduct(product))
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
        boolean changeSupplementary = DatabaseSourceV1.auxiliaryReferenceFields().stream().anyMatch(bindings::has);
        if (!changeSource && !changeSupplementary) return;
        if (!existing && !changeSource) throw invalid();
        ObjectNode source = object(task.get("source"));
        String sourceType = DatabaseSources.v1Product(source);
        var endpoints = DatabaseSourceV1.savedEndpoints(sourceType);
        String auxiliary = endpoints == null ? null : endpoints.auxiliaryReference();
        for (String reference : DatabaseSourceV1.auxiliaryReferenceFields())
            if (bindings.has(reference) && !reference.equals(auxiliary)) throw invalid();
        String kind = source.path("connectorKind").asText();
        if (CatalogSnapshotProvider.KIND.equals(kind)
                && CatalogSnapshots.find(sourceType) == null)
            throw new TaskService.Conflict("CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED");
        if (NativeSnapshotProvider.KIND.equals(kind))
            NativeSnapshots.require(sourceType);
        if (MessageSourceProvider.KIND.equals(kind))
            MessageSources.require(sourceType);
        if (DatabaseSourceProvider.KIND.equals(kind))
            DatabaseSources.requireExternalSource(sourceType);
        var definition = changeSource ? resolve(bindings.get("source"), registry, SOURCE, allowArchived) : null;
        if (definition != null && !sourceType.equals(BrokerMessageBindings.connectionSourceProduct(definition.product())))
            throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
        String sourceOptionsGroup = io.github.rivomesh.DatabaseSourceV1.optionsGroupFor(sourceType);
        var message = BrokerMessageBindings.sourceConnection(sourceType);
        var savedSource = DatabaseSources.savedSourceBinding(sourceType);
        String legacyUrlGroup = legacyUrlGroup(sourceType);
        if (MessageSourceProvider.KIND.equals(kind)) {
            urlSource(source, "message", definition);
        } else if (DatabaseSourceProvider.KIND.equals(kind)) {
            urlSource(source, "jdbc", definition);
        } else if (SnapshotFileProvider.KIND.equals(kind) || SnapshotFiles.supports(sourceType)) {
            SnapshotFiles.require(sourceType);
            if (!SnapshotFiles.legacy(sourceType)) source.put("connectorKind", SnapshotFileProvider.KIND);
            urlSource(source, "jdbc", definition);
        } else if (NativeSnapshots.supports(sourceType)) {
            NativeSnapshots.require(sourceType);
            if (!NativeSnapshots.legacy(sourceType) && !source.hasNonNull("connectorKind"))
                source.put("connectorKind", NativeSnapshotProvider.KIND);
            urlSource(source, "jdbc", definition);
        } else if (CatalogSnapshots.hasCatalogProfile(sourceType)) {
            CatalogSnapshots.require(sourceType);
            if (CatalogSnapshots.external(sourceType) && !source.hasNonNull("connectorKind"))
                source.put("connectorKind", CatalogSnapshotProvider.KIND);
            urlSource(source, "jdbc", definition);
        } else if (MessageSources.external(sourceType)) {
            MessageSources.require(sourceType);
            if (!source.hasNonNull("connectorKind")) source.put("connectorKind", MessageSourceProvider.KIND);
            urlSource(source, "message", definition);
        } else if (message != null) {
            bindMessageSource(source, definition, message);
        } else if (DatabaseSources.externalNative(sourceType) || DatabaseSources.externalConfigured(sourceType)) {
            DatabaseSources.requireExternalSource(sourceType);
            if (!source.hasNonNull("connectorKind")) source.put("connectorKind", DatabaseSourceProvider.KIND);
            urlSource(source, "jdbc", definition);
        } else if (StatefulTargets.supports(sourceType) || io.github.rivomesh.cdc.AnalyticalConnectionV1.known(sourceType)) {
            urlSource(source, "jdbc", definition);
        } else if (endpoints != null) {
            bindNestedSource(source, sourceType, sourceOptionsGroup, endpoints, definition, bindings.get(auxiliary),
                    registry, provenance, existing, allowArchived);
        } else if (sourceOptionsGroup != null) {
            urlSource(source, sourceOptionsGroup, definition);
        } else if (savedSource != null) {
            bindSavedSource(source, definition, existing, savedSource);
        } else if (legacyUrlGroup != null) {
            urlSource(source, legacyUrlGroup, definition);
        } else {
            throw new TaskService.Conflict("CONNECTION_SOURCE_UNSUPPORTED");
        }
        if (definition != null) {
            if (!existing) applySourceVersion(task, source, definition);
            source.remove("brokerCa");
            if (io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(definition.product()) && definition.brokerTrust(SOURCE) != null)
                source.put("brokerCa", definition.brokerTrust(SOURCE));
            provenance.set("source", reference(definition, SOURCE));
        }
    }

    private static void bindDatasetReaders(ObjectNode task, JsonNode bindings, ConnectionRegistry registry,
                                           ObjectNode provenance, boolean existing, boolean allowArchived) throws IOException {
        var pins = new java.util.TreeSet<String>();
        bindings.fieldNames().forEachRemaining(k -> { if (datasetPin(k)) pins.add(k); });
        if (existing) {
            if (!pins.isEmpty() || task.hasNonNull("datasetReaders") && bindings.has("source")) throw invalid();
            return;
        }
        if (pins.isEmpty() && !task.hasNonNull("datasetRouting")) return;
        var source = object(task.get("source"));
        var ids = new HashSet<String>();
        for (var input : task.path("datasetRouting").path("dataset").path("inputs")) {
            String id = input.path("sourceId").asText();
            if (!id.equals(source.path("clusterId").asText("default"))) ids.add("datasetSource_" + id);
        }
        if (!ids.equals(pins)) throw invalid();
        if (pins.isEmpty()) return;
        String product = DatabaseSources.v1Product(source);
        var binding = DatabaseSources.savedSourceBinding(product);
        if (binding == null || !DatabaseSources.legacyFlat(product) || !provenance.hasNonNull("source")) throw invalid();
        var endpoints = new HashSet<String>();
        endpoints.add(provenance.path("source").path("id").textValue());
        var members = task.putArray("datasetReaders");
        for (String key : pins) {
            var entry = resolve(bindings.get(key), registry, SOURCE, allowArchived);
            if (!key.equals("datasetSource_" + entry.id()) || !endpoints.add(entry.id())
                    || !product.equals(entry.product())) throw invalid();
            var member = source.deepCopy();
            member.remove(SOURCE_FIELDS);
            member.remove("expectedVersion");
            member.put("clusterId",entry.id()).put("type",product);
            bindSavedSource(member,entry,false,binding);
            applySourceVersion(task,member,entry);
            members.add(member);
            provenance.set(key,reference(entry,SOURCE));
        }
    }

    private static String legacyUrlGroup(String product) {
        var review = JdbcConnectionReviews.find(product);
        return review == null ? null : review.legacySourceUrlGroup(product);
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
        String flatVersion = HistoricalStarts.observedVersion(definition.product(), version, task::hasNonNull);
        if (flatVersion != null) source.put("expectedVersion", flatVersion);
        var endpoints = DatabaseSourceV1.savedEndpoints(definition.product());
        String match = endpoints == null ? null : endpoints.versionFromObservation(version);
        if (match != null) source.put("expectedVersion", match);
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
            if (CatalogSnapshotProvider.KIND.equals(target.path("connectorKind").asText())
                    && target.hasNonNull("product") && CatalogSnapshots.find(target.path("product").asText()) == null)
                throw new TaskService.Conflict("CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED");
            boolean nativeSnapshot = NativeSnapshotProvider.KIND.equals(target.path("connectorKind").asText());
            if (nativeSnapshot && target.hasNonNull("product")) NativeSnapshots.require(target.path("product").asText());
            var definition = resolve(requested.get(id), registry, SINK, allowArchived, nativeSnapshot);
            if (ConnectionRegistry.journalOnlySink(definition.product()))
                throw new TaskService.Conflict("CONNECTION_ROLE_UNAVAILABLE");
            String product = BrokerMessageBindings.connectionTargetProduct(definition.product());
            String priorProduct = io.github.rivomesh.cdc.TargetProduct.canonicalName(target.path("product").asText(existing ? null : product));
            var clusterCatalog = RelationalConnections.catalog(product);
            boolean explicitProfile = existing && clusterCatalog != null && clusterCatalog.bindingUpgradeFrom() != null
                    && clusterCatalog.bindingUpgradeFrom().equals(priorProduct);
            if (explicitProfile) {
                requireSameClusterDatabase(target, definition);
                registry.verifyTargetProfileUpgrade(definition);
            } else if (!product.equals(priorProduct)) {
                throw new TaskService.Conflict("CONNECTION_PRODUCT_MISMATCH");
            }
            if (!existing || explicitProfile) target.put("product", product);
            if (SnapshotFileProvider.KIND.equals(target.path("connectorKind").asText()) || SnapshotFiles.supports(product)) {
                SnapshotFiles.require(product);
                if (!SnapshotFiles.legacy(product)) target.put("connectorKind", SnapshotFileProvider.KIND);
            }
            if (StatefulTargets.external(product) && !target.hasNonNull("connectorKind"))
                target.put("connectorKind", StatefulTargetProvider.KIND);
            if (NativeSnapshots.find(product) != null && !NativeSnapshots.legacy(product) && !target.hasNonNull("connectorKind"))
                target.put("connectorKind", NativeSnapshotProvider.KIND);
            if (CatalogSnapshots.hasCatalogTargetProfile(product) && CatalogSnapshots.external(product)
                    && !target.hasNonNull("connectorKind"))
                target.put("connectorKind", CatalogSnapshotProvider.KIND);
            if (!existing && JdbcTargets.external(product) && !target.hasNonNull("connectorKind"))
                target.put("connectorKind", "JDBC");
            target.put("url", definition.endpoint());
            var settings = definition.roleSettings(SINK);
            if (!existing) targetDefaults(task, target, settings);
            targetCredentials(target, product, definition, existing);
            if (ManagedJdbcTrust.broker(target.path("messaging").path("tlsTrustCertsFilePath").textValue()) != null)
                ((ObjectNode) target.get("messaging")).remove("tlsTrustCertsFilePath");
            if (io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(definition.product()) && definition.brokerTrust(SINK) != null)
                nested(target, "messaging").put("tlsTrustCertsFilePath", definition.brokerTrust(SINK));
            bindMessageTarget(target, product, settings);
            pins.set(id, reference(definition, SINK));
        }
        if (found.size() != requested.size()) throw invalid();
    }

    private static void bindMessageTarget(ObjectNode target, String product, ConnectionRegistry.RoleSettings settings) {
        var profile = BrokerMessageBindings.targetConnection(product);
        if (profile == null) return;
        JsonNode role = Model.JSON.valueToTree(settings.view(null));
        if (profile.roleGroup() != null) role = role.path(profile.roleGroup());
        if (role.isMissingNode()) return;
        for (var entry : profile.fields().entrySet()) {
            String name = entry.getKey();
            var rule = entry.getValue();
            JsonNode value = role.path(rule.field());
            if (value.isMissingNode() && !rule.clearMissing()) continue;
            if (value.isMissingNode() || rule.omitEmpty() && value.asText().isEmpty()) {
                if (target.get("messaging") instanceof ObjectNode options) options.remove(name);
            } else if (rule.listPrefix() != null) {
                var addresses = nested(target, "messaging").putArray(name);
                value.forEach(address -> addresses.add(rule.listPrefix() + address.asText()));
            } else {
                nested(target, "messaging").set(name, value);
            }
        }
    }

    private static void requireSameClusterDatabase(ObjectNode target, ConnectionRegistry.Definition connection) {
        String url = target.path("url").textValue();
        if (!connection.endpoint().equals(url)) throw new TaskService.Conflict(LegacyJdbcOperations.name("pinnedEndpointChanged", "CONNECTION_ENDPOINT_CHANGED"));
        var protocol = JdbcUrlProtocols.find(url);
        String database = protocol == null ? null : protocol.database(url);
        if (database == null || database.isBlank()) throw new TaskService.Conflict(LegacyJdbcOperations.name("pinnedDatabaseRequired", "CONNECTION_DATABASE_REQUIRED"));
    }

    private static void bindSavedSource(ObjectNode source, ConnectionRegistry.Definition definition, boolean existing,
                                        DatabaseSourceProvider.SavedSourceBinding binding) {
        try {
            var defaults = Model.JSON.valueToTree(new Config.Source());
            String current = source.path("jdbcOptions").textValue();
            String selected = definition.endpoint();
            if (existing && "MYSQL".equals(definition.product()) && current != null
                    && io.github.rivomesh.JdbcConnections.hasManagedCaReference(current)
                    && io.github.rivomesh.JdbcConnections.hasManagedCaReference(selected)) {
                int query = selected.indexOf('?');
                String options = selected.substring(query + 1);
                if (!WorkerJdbcTrust.connectionIdentity(current).equals(WorkerJdbcTrust.connectionIdentity(options)))
                    throw new TaskService.Conflict("CONNECTION_TASK_ENDPOINT_CHANGED");
                binding.bind(source, defaults, selected.substring(0, query + 1) + current,
                        definition.roleSettings(SOURCE).sourceMembers(), true);
                source.put("jdbcOptions", options);
            } else {
                binding.bind(source, defaults, selected, definition.roleSettings(SOURCE).sourceMembers(), existing);
                if (!existing && "MYSQL".equals(definition.product())
                        && io.github.rivomesh.JdbcConnections.hasManagedCaReference(selected))
                    source.put("sslMode", "VERIFY_IDENTITY");
            }
        } catch (DatabaseSourceProvider.SavedSourceBinding.Conflict rejected) {
            throw new TaskService.Conflict(rejected.getMessage());
        }
        passwordCredentials(source, definition);
    }

    private static void urlSource(ObjectNode source, String family, ConnectionRegistry.Definition definition) {
        var profile = nested(source, family);
        profile.put("url", definition.endpoint());
        passwordCredentials(source, definition);
    }

    private static void bindMessageSource(ObjectNode source, ConnectionRegistry.Definition definition,
                                          BrokerMessageBindings.SourceConnection profile) {
        if (profile.structured()) {
            var configured = ConnectionRegistry.structuredMessageSource(definition, profile.group());
            BrokerMessageBindings.bindStructuredSource(nested(source, profile.group()), profile, configured);
            passwordCredentials(source, definition);
        } else {
            urlSource(source, profile.group(), definition);
        }
    }

    private static void bindNestedSource(ObjectNode source, String product, String group,
            DatabaseSourceV1.SavedEndpoints endpoints, ConnectionRegistry.Definition primary, JsonNode auxiliaryReference,
            ConnectionRegistry registry, ObjectNode provenance, boolean existing, boolean allowArchived) throws IOException {
        var auxiliary = auxiliaryReference != null || !existing
                ? resolve(auxiliaryReference, registry, SOURCE, allowArchived) : null;
        String primaryId = primary == null ? provenance.path("source").path("id").textValue() : primary.id();
        String auxiliaryId = auxiliary == null ? provenance.path(endpoints.auxiliaryReference()).path("id").textValue()
                : auxiliary.id();
        if (auxiliary != null && !product.equals(auxiliary.product()) || auxiliaryId != null && auxiliaryId.equals(primaryId))
            throw new TaskService.Conflict(endpoints.referenceMismatchCode());
        ObjectNode options = nested(source, group);
        if (auxiliary != null) {
            bindEndpoint(nested(options, endpoints.auxiliaryOption()), auxiliary);
            provenance.set(endpoints.auxiliaryReference(), reference(auxiliary, SOURCE));
        }
        if (primary != null) bindEndpoint(nested(options, endpoints.primaryOption()), primary);
        if (!existing) source.remove(Set.of("username", "password"));
    }

    private static void bindEndpoint(ObjectNode address, ConnectionRegistry.Definition definition) {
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
        boolean tokenWithoutUsername = MessageConnectorV1.tokenWithoutUsername(product);
        boolean token = BrokerMessageBindings.targetTokenCredential(product, connection.username());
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
            if ((!existing || tokenWithoutUsername) && target.get("messaging") instanceof ObjectNode messaging) messaging.remove("token");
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
        return resolve(node, registry, role, allowArchived, false);
    }

    private static ConnectionRegistry.Definition resolve(JsonNode node, ConnectionRegistry registry, ConnectionRegistry.Role role,
                                                         boolean allowArchived, boolean nativeSnapshot)
            throws IOException {
        requireReference(node, role);
        var connection = registry.jdbcBinding(node.get("id").textValue(), node.get("revision").textValue());
        connection.roleSettings(role);
        if (!allowArchived && connection.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        if (nativeSnapshot || NativeSnapshots.supports(connection.product())) NativeSnapshots.require(connection.product());
        if (CatalogSnapshots.hasCatalogProfile(connection.product())) {
            String problem = InstalledProductRoles.problem(connection.product(), role.name());
            if (problem != null) throw new TaskService.Conflict(problem);
        }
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
