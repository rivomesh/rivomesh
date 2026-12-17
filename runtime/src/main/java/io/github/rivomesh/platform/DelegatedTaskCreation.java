package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineConfig.SyncMode;
import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.DatabaseSourceProvider.ObjectLevel;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcTargets;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static io.github.rivomesh.platform.ConnectionRegistry.Role.SINK;
import static io.github.rivomesh.platform.ConnectionRegistry.Role.SOURCE;

record DelegatedTaskCreation(String id, Reference source, Reference target, String sourceScope,
                             @JsonInclude(JsonInclude.Include.NON_NULL) String table, String targetScope,
                             @JsonInclude(JsonInclude.Include.NON_NULL) String sourcePublication,
                             @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> tables,
                             @JsonInclude(JsonInclude.Include.NON_NULL) SyncMode syncMode) {
    private static final int MAX_TABLES = 100;
    private static final Pattern OBJECT_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    record Reference(String id, String revision) {}

    DelegatedTaskCreation {
        tables = tables == null ? List.of() : new ArrayList<>(tables);
        if (table == null && tables.isEmpty() || table != null && !tables.isEmpty()
                || table != null && !OBJECT_NAME.matcher(table).matches()
                || tables.size() > MAX_TABLES || new HashSet<>(tables).size() != tables.size()
                || tables.stream().anyMatch(name -> name == null || !OBJECT_NAME.matcher(name).matches()))
            throw invalid();
        tables = List.copyOf(tables);
        if (syncMode == SyncMode.SNAPSHOT_ONLY) syncMode = null;
    }

    static DelegatedTaskCreation read(JsonNode input) {
        if (!input.isObject() || input.has("table") == input.has("tables")) throw invalid();
        boolean hasPublication = input.has("sourcePublication");
        boolean hasMode = input.has("syncMode");
        if (input.size() != 6 + (hasPublication ? 1 : 0) + (hasMode ? 1 : 0)) throw invalid();
        String publication = hasPublication ? identifier(input, "sourcePublication", "[a-z_][a-z0-9_]{0,30}", 31) : null;
        return new DelegatedTaskCreation(identifier(input, "id", "[A-Za-z0-9][A-Za-z0-9._-]{0,127}", 128),
                reference(input.path("source")), reference(input.path("target")),
                objectName(input, "sourceScope"), input.has("table") ? objectName(input, "table") : null,
                objectName(input, "targetScope"), publication, input.has("tables") ? readTables(input.get("tables")) : List.of(),
                hasMode ? readMode(input) : null);
    }

    record Destination(Reference target, String targetScope) {}

    static List<Destination> additionalTargets(JsonNode rows) {
        if (rows == null) return List.of();
        if (!rows.isArray() || rows.isEmpty()) throw invalid();
        var additional = new ArrayList<Destination>();
        for (var row : rows) {
            if (!row.isObject() || row.size()!=2) throw invalid();
            additional.add(new Destination(reference(row.path("target")), objectName(row,"targetScope")));
        }
        return List.copyOf(additional);
    }

    private static List<String> readTables(JsonNode array) {
        if (!array.isArray() || array.isEmpty() || array.size() > MAX_TABLES) throw invalid();
        var selected = new ArrayList<String>(array.size());
        for (JsonNode item : array) {
            if (!item.isTextual()) throw invalid();
            selected.add(item.textValue());
        }
        return selected;
    }

    private static SyncMode readMode(JsonNode input) {
        String requested = ConnectionRegistry.text(input, "syncMode", 24, false);
        try {
            return SyncMode.valueOf(requested);
        } catch (IllegalArgumentException unknown) {
            throw invalid();
        }
    }

    private SyncMode effectiveMode() {
        return syncMode == null ? SyncMode.SNAPSHOT_ONLY : syncMode;
    }

    private static Reference reference(JsonNode input) {
        if (!input.isObject() || input.size() != 2) throw invalid();
        return new Reference(identifier(input, "id", "[a-z0-9][a-z0-9._-]{0,63}", 64),
                identifier(input, "revision", "[0-9a-f-]{36}", 36));
    }

    private static String objectName(JsonNode input, String field) {
        return identifier(input, field, OBJECT_NAME.pattern(), 63);
    }

    private static String identifier(JsonNode input, String field, String pattern, int max) {
        String value = ConnectionRegistry.text(input, field, max, false);
        if (!value.matches(pattern)) throw invalid();
        return value;
    }

    static ObjectLevel sourceLevel(String product) {
        var objects = DatabaseSources.objectScope(product);
        if (objects != null)
            return objects.explicitTables() && objects.level() != ObjectLevel.TABLE ? objects.level() : null;
        return DatabaseSources.supportsLegacyTask(product, LegacyTaskFeature.EXPLICIT_TABLES) ? ObjectLevel.CATALOG : null;
    }

    static boolean requiresPublication(String product) {
        var capture = DatabaseSources.captureWizard(product);
        return capture != null && capture.publication();
    }

    /**
     * Only offer streaming when the source can be configured from a saved binding without
     * arbitrary capture settings. Provider declarations narrow the eligible destination pairs.
     */
    private static List<SyncMode> streamingModes(String sourceProduct, JdbcTargets.Entry target) {
        boolean legacySource = DatabaseSources.supportsLegacyTask(sourceProduct, LegacyTaskFeature.DEFAULT_TARGET_PAIRING);
        if (target == null || target.problem() != null || !legacySource && !requiresPublication(sourceProduct)) return List.of();
        var provider = target.provider();
        var pairing = provider.taskPairing();
        var profile = provider.taskProfile();
        var legacyTargets = DatabaseSources.legacyWizardTargets(sourceProduct);
        String targetProduct = target.profile().product();
        if (pairing == null && (profile == null || !profile.sourceProducts().contains(sourceProduct))
                && !legacySource && (legacyTargets == null || !legacyTargets.contains(targetProduct))) return List.of();
        var allowed = new ArrayList<SyncMode>();
        for (SyncMode mode : List.of(SyncMode.SNAPSHOT_AND_INCREMENTAL, SyncMode.INCREMENTAL_ONLY)) {
            var scopeMode = TaskScope.Mode.valueOf(mode.name());
            if (pairing != null && (!pairing.sourceProducts().contains(sourceProduct) || !pairing.modes().contains(scopeMode))
                    || profile != null && (!profile.sourceProducts().contains(sourceProduct) || !profile.modes().contains(scopeMode)))
                continue;
            if (mode == SyncMode.INCREMENTAL_ONLY
                    && !JdbcTargets.supportsVerifiedBaselineFrom(targetProduct, sourceProduct)) continue;
            allowed.add(mode);
        }
        return allowed;
    }

    static Map<String, List<SyncMode>> streamingTargets(String sourceProduct) {
        var modes = new TreeMap<String, List<SyncMode>>();
        for (var target : JdbcTargets.entries()) {
            var available = streamingModes(sourceProduct, target);
            if (!available.isEmpty()) modes.put(target.profile().product(), available);
        }
        return modes;
    }

    String materialize(ConnectionRegistry connections, AccountGrants.ResourceScope allowed) throws IOException {
        return materialize(connections,allowed,List.of());
    }

    String materialize(ConnectionRegistry connections, AccountGrants.ResourceScope allowed,
                       List<Destination> additional) throws IOException {
        if (!allowed.contains(source.id)) throw new SecurityException("FORBIDDEN");
        var from = connections.jdbcBinding(source.id, source.revision);
        if (from.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        var level = sourceLevel(from.product());
        if (!ConnectionRegistry.delegatedProduct(from.product()) || level == null)
            throw new TaskService.Conflict("DELEGATED_TASK_PAIRING_UNAVAILABLE");
        var mode = effectiveMode();
        String database = from.roleSettings(SOURCE).database();
        if (database == null) {
            String path = URI.create(from.endpoint().substring("jdbc:".length())).getPath();
            if (path == null || !path.matches("/[A-Za-z_][A-Za-z0-9_]{0,62}")) throw invalid();
            database = path.substring(1);
        }
        if (level == ObjectLevel.CATALOG && !database.equals(sourceScope)) throw invalid();
        var config = Model.JSON.createObjectNode().put("formatVersion", PipelineConfig.FORMAT_VERSION).put("pipelineId", id);
        long serverId = 1_000_000_000L + Long.parseLong(AuditStore.hash(id).substring(0, 8), 16) % 1_000_000_000L;
        var sourceConfig = config.putObject("source").put("type", from.product()).put("database", database)
                .put("serverId", serverId);
        var capture = DatabaseSources.captureWizard(from.product());
        if (capture != null && capture.publication()) {
            if (sourcePublication == null) throw new TaskService.Conflict("DELEGATED_TASK_PUBLICATION_REQUIRED");
            String slotPrefix = (mode == SyncMode.SNAPSHOT_ONLY ? "rm_snapshot_" : "rm_capture_")
                    + AuditStore.hash(id).substring(0, 16);
            sourceConfig.put("clusterId", source.id).put("topology", "SINGLE");
            sourceConfig.putObject(capture.optionGroup()).put("publication", sourcePublication).put("slotPrefix", slotPrefix);
        } else if (sourcePublication != null) {
            throw invalid();
        }
        config.putArray("databases").add(sourceScope);
        var selected = config.putObject("sourceTables").putArray(sourceScope);
        (table == null ? tables : List.of(table)).forEach(selected::add);
        config.putObject("journal").put("mode", "LOCAL");
        var bindings = Model.JSON.createObjectNode();
        bindings.set("source", Model.JSON.valueToTree(source));
        var targets = config.putArray("targets");
        var pins = bindings.putObject("targets");
        var destinations = new ArrayList<Destination>();
        destinations.add(new Destination(target,targetScope));
        destinations.addAll(additional);
        var seen = new HashSet<String>();
        for (var destination : destinations) {
            var ref = destination.target();
            if (!allowed.contains(ref.id)) throw new SecurityException("FORBIDDEN");
            if (!seen.add(ref.id)) throw invalid();
            var to = connections.jdbcBinding(ref.id, ref.revision);
            if (to.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
            var product = JdbcTargets.find(to.product());
            if (!ConnectionRegistry.delegatedProduct(to.product()) || product == null)
                throw new TaskService.Conflict("DELEGATED_TASK_PAIRING_UNAVAILABLE");
            if (mode != SyncMode.SNAPSHOT_ONLY && !streamingModes(from.product(), product).contains(mode))
                throw new TaskService.Conflict("DELEGATED_TASK_MODE_UNAVAILABLE");
            String businessSchema = to.roleSettings(SINK).businessSchema();
            if (businessSchema != null && !businessSchema.equals(destination.targetScope())) throw invalid();
            String targetId = "target-" + (targets.size()+1);
            var sink = targets.addObject().put("id", targetId).put("product", to.product()).put("syncMode", mode.name());
            sink.putObject("mappings").put(sourceScope, destination.targetScope());
            pins.set(targetId, Model.JSON.valueToTree(ref));
        }
        return Model.JSON.writeValueAsString(ConnectionTaskBindings.materializeReferences(config, bindings, connections));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DELEGATED_TASK_REQUEST_INVALID");
    }
}
