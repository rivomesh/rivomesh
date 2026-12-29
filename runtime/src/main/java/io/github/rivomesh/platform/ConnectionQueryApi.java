package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Parses the bounded HTTP inputs for a locally provisioned restricted query profile. */
final class ConnectionQueryApi implements AutoCloseable {
    private final ConnectionQueryProfiles profiles;
    private final ConnectionQuery query;
    private final String nodeId;

    ConnectionQueryApi(ConnectionQueryProfiles profiles, String nodeId, ConnectionQuery.Audit audit) {
        this.profiles = profiles;
        this.nodeId = nodeId;
        this.query = new ConnectionQuery((scope, action) -> nodeId.equals(scope.executor()), profiles::resolve, audit);
    }

    boolean supports(String product) { return profiles.supports(product); }

    void requireDistinctWriter(String id, String login, String credential) throws IOException {
        profiles.requireDistinctWriter(id, login, credential);
    }

    Map<String, Object> view(String id, String revision) throws IOException {
        var result = new LinkedHashMap<String, Object>();
        result.put("profile", profiles.view(id, revision));
        return result;
    }

    ConnectionQueryProfiles.View adminView(String id, String revision) throws IOException {
        return profiles.view(id, revision);
    }

    Object catalog(AccessControl.Principal actor, String id, String revision, String profileRevision,
                   String schema, String table, String database) {
        if (schema == null && table != null) throw invalid();
        var scope = new ConnectionQuery.Scope(actor.id, actor.role, id, revision, nodeId, profileRevision, database);
        return table == null ? profiles.catalog(scope, schema) : profiles.relation(scope, schema, table);
    }

    ConnectionQueryProfiles.View readerView(String id, String revision, ConnectionQueryProfiles.ReaderAccess access) throws IOException {
        return profiles.readerView(id, revision, access);
    }

    ConnectionQueryProfiles.Page readerPage(String after, int limit, ConnectionQueryProfiles.ReaderAccess access,
                                            boolean jdbc, boolean files) throws IOException {
        return profiles.readerPage(after, limit, access, jdbc, files);
    }

    static List<String> readerIds(JsonNode input) {
        fields(input, "expectedRevision", "expectedProfileRevision", "readers");
        JsonNode readers = input.get("readers");
        if (!readers.isArray() || readers.size() > AccountDirectory.MAX_USERS) throw invalid();
        var ids = new ArrayList<String>();
        for (JsonNode id : readers) {
            if (!id.isTextual() || !id.textValue().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) throw invalid();
            ids.add(id.textValue());
        }
        return ids;
    }

    ConnectionQueryProfiles.View grant(String id, JsonNode input, Map<String, String> readers) throws IOException {
        return profiles.grant(id, revision(input, "expectedRevision"), revision(input, "expectedProfileRevision"), readers);
    }

    ConnectionQueryProfiles.View provision(String id, JsonNode input, WorkspaceWrites writers) throws IOException {
        fields(input, "expectedRevision", "expectedProfileRevision", "login", "credential", "tables");
        String revision = revision(input, "expectedRevision");
        String previous = input.get("expectedProfileRevision").isNull() ? null : revision(input, "expectedProfileRevision");
        String login = required(input, "login", 64);
        String credential = required(input, "credential", 4096);
        var tables = tableRules(input.get("tables"));
        if (writers == null) return profiles.provision(id, revision, previous, login, credential, tables);
        synchronized (writers) {
            writers.requireDistinctReader(id, login, credential);
            return profiles.provision(id, revision, previous, login, credential, tables);
        }
    }

    void revoke(String id, JsonNode input) throws IOException {
        fields(input, "expectedRevision", "expectedProfileRevision");
        profiles.revoke(id, revision(input, "expectedRevision"), revision(input, "expectedProfileRevision"));
    }

    ConnectionQuery.Result execute(AccessControl.Principal actor, String id, JsonNode input, String profileRevision,
                                Runnable authorizeResult, String historyScope, TenantInFlight.Permit permit,
                                io.github.rivomesh.api.WorkspaceExtension.Lineage lineage) {
        if (input.has("database")) fields(input, "expectedRevision", "queryId", "sql", "parameters", "limit", "database");
        else fields(input, "expectedRevision", "queryId", "sql", "parameters", "limit");
        ConnectionQuery.Scope scope = scope(actor, id, input, profileRevision);
        if (!input.path("limit").isIntegralNumber() || !input.path("limit").canConvertToInt()) throw invalid();
        return query.execute(scope, queryId(input), required(input, "sql", 4096),
                parameters(input.get("parameters")), input.get("limit").intValue(), authorizeResult, historyScope, actor.auditDisplayName, permit, lineage);
    }

    static JsonNode projection(JsonNode input,ConnectionQueryProfiles.Relation relation) {
        if (input.has("database")) fields(input,"expectedRevision","database","schema","table","queryId");
        else fields(input,"expectedRevision","schema","table","queryId");
        var table=new BoundedSelect.Table(required(input,"schema",63),required(input,"table",63));
        var names=relation.columns().stream().filter(ConnectionQueryProfiles.ColumnDetail::queryable)
                .map(ConnectionQueryProfiles.ColumnDetail::name).filter(BoundedSelect::identifier)
                .limit(BoundedSelect.MAX_COLUMNS).toList();
        if (names.isEmpty()) throw invalid();
        var request=((com.fasterxml.jackson.databind.node.ObjectNode)input).deepCopy();
        request.remove(List.of("schema","table"));
        request.put("sql","SELECT "+String.join(", ",names)+" FROM "+table.schema()+"."+table.name());
        request.put("limit",Math.min(500,BoundedSelect.MAX_ROWS));
        request.putArray("parameters");
        return request;
    }

    static Map<String,Object> response(ConnectionQuery.Result result) {
        return Map.of("queryId", result.queryId(), "revision", result.revision(), "executor", result.executor(),
                "observedAt", result.observedAt().toString(), "columns", result.columns(), "rows", result.rows(),
                "truncated", result.truncated());
    }

    static String connectionRevision(JsonNode input) {
        return revision(input, "expectedRevision");
    }

    boolean cancel(AccessControl.Principal actor, String id, JsonNode input, String profileRevision) {
        if (input.has("database")) fields(input, "expectedRevision", "queryId", "database");
        else fields(input, "expectedRevision", "queryId");
        return query.cancel(scope(actor, id, input, profileRevision), queryId(input), actor.auditDisplayName);
    }

    private ConnectionQuery.Scope scope(AccessControl.Principal actor, String id, JsonNode input, String profileRevision) {
        return new ConnectionQuery.Scope(actor.id, actor.role, id, revision(input, "expectedRevision"), nodeId, profileRevision,
                input.has("database") ? required(input, "database", 63) : null);
    }

    private static UUID queryId(JsonNode input) {
        return uuid(required(input, "queryId", 36));
    }

    private static String revision(JsonNode input, String name) {
        String value = required(input, name, 36);
        uuid(value);
        return value;
    }

    private static UUID uuid(String value) {
        try {
            UUID uuid = UUID.fromString(value);
            if (uuid.toString().equals(value)) return uuid;
        } catch (IllegalArgumentException invalid) {
            // Use a stable response code.
        }
        throw invalid();
    }

    private static List<?> parameters(JsonNode input) {
        if (!input.isArray() || input.size() > 16) throw invalid();
        var values = new ArrayList<>();
        for (JsonNode value : input) {
            if (value.isTextual()) values.add(value.textValue());
            else if (value.isBoolean()) values.add(value.booleanValue());
            else if (value.isIntegralNumber() && value.canConvertToInt()) values.add(value.intValue());
            else if (value.isIntegralNumber() && value.canConvertToLong()) values.add(value.longValue());
            else throw invalid();
        }
        return values;
    }

    private static Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tableRules(JsonNode input) {
        if (!input.isArray() || input.isEmpty() || input.size() > 32) throw invalid();
        var rules = new LinkedHashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
        try {
            for (JsonNode rule : input) {
                fields(rule, "schema", "table", "columns");
                var table = new BoundedSelect.Table(required(rule, "schema", 64), required(rule, "table", 64));
                var columns = new LinkedHashMap<String, BoundedSelect.Column>();
                JsonNode supplied = rule.get("columns");
                if (!supplied.isArray() || supplied.isEmpty() || supplied.size() > 32) throw invalid();
                for (JsonNode column : supplied) {
                    fields(column, "name", "type", "redacted");
                    if (!column.get("redacted").isBoolean()) throw invalid();
                    var type = BoundedSelect.Type.valueOf(required(column, "type", 16));
                    if (columns.putIfAbsent(required(column, "name", 64),
                            new BoundedSelect.Column(type, column.get("redacted").booleanValue())) != null) throw invalid();
                }
                if (rules.putIfAbsent(table, columns) != null) throw invalid();
            }
        } catch (IllegalArgumentException invalid) {
            throw invalid();
        }
        return rules;
    }

    private static void fields(JsonNode input, String... allowed) {
        if (input == null || !input.isObject() || input.size() != allowed.length) throw invalid();
        for (String field : allowed) if (!input.has(field)) throw invalid();
    }

    private static String required(JsonNode input, String field, int bound) {
        String value = input.path(field).textValue();
        if (value == null || value.isBlank() || value.length() > bound) throw invalid();
        return value;
    }

    private static ConnectionQuery.Failure invalid() {
        return new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
    }

    @Override public void close() { query.close(); }
}
