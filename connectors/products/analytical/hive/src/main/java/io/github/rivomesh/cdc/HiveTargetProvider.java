package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalBaseline;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.AnalyticalOperations;
import io.github.rivomesh.api.AnalyticalSqlSession;
import io.github.rivomesh.api.TaskScope;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

public final class HiveTargetProvider implements AnalyticalOperations, AnalyticalSqlSession.Provider, AnalyticalCatalog.Provider, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final String PREFIX = "HIVE_HDFS_BASELINE_";

    @Override public Profile profile() {
        return new Profile("HIVE", "Hive", "HIVE_ACID_HISTORY_V1", Engine.HIVE, null, List.of());
    }

    private static final class Options {
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public HiveMaterializer.HdfsBaseline hdfsBaseline;
        public boolean autoCreate = true, acknowledgeIndexOmission = false;
        public int queryTimeoutSeconds = 300, maximumSqlBytes = 4 * 1024 * 1024,
                maximumResponseBytes = 16 * 1024 * 1024, maxMessageBytes = 1024 * 1024;
    }

    @Override public V1Configuration legacyConfiguration(JsonNode document) {
        if (document == null || !document.isObject()) throw new IllegalArgumentException("HIVE_CONFIG_INVALID");
        var parsed = Codec.decode(Codec.encode(document), Options.class);
        var options = new TreeMap<String,String>();
        JsonNode normalized = Codec.JSON.valueToTree(parsed);
        normalized.properties().forEach(field -> {
            if (!field.getValue().isNull())
                options.put(field.getKey(), field.getValue().isValueNode() ? field.getValue().asText() : field.getValue().toString());
        });
        return new V1Configuration(normalized, options, parsed.maxMessageBytes,
                Map.of("materializationProfile", "HIVE_ACID_HISTORY_V1"));
    }

    @Override public void validateLogin(Login login) { validateTransport(login, Map.of()); }
    @Override public void validateOptions(Map<String,String> options) {}
    @Override public String columnType(TableSchema.Column column) { return HiveRows.type(column); }
    @Override public String legacyProbeLabel() { return "Hive"; }
    @Override public String legacyIndexPlansKey() { return "hiveIndexPlans"; }

    @Override public void validateV1Options(TaskScope.Target scope, Login login, Map<String,String> options, int max) {
        if (!scope.downgradeBusinessUnique() || max < 1024 || max > 16 * 1024 * 1024)
            throw new IllegalArgumentException("HIVE_CONFIG_INVALID");
        validateTransport(login, options);
    }

    @Override public void validateBaseline(TaskScope.Target scope, Map<String,String> options) {
        if (options.containsKey("hdfsBaseline") && (!allowsIncrementalOnly(scope, options)
                || scope.mode() != TaskScope.Mode.INCREMENTAL_ONLY || scope.managedJournal()
                || !scope.explicitTablesOnly() || !Integer.valueOf(1).equals(scope.routeCount()) || scope.shardedRoute()
                || !Boolean.parseBoolean(options.getOrDefault("autoCreate", "true"))))
            throw new IllegalArgumentException(PREFIX + "PROFILE_UNSUPPORTED");
    }

    @Override public void validateBaseline(TaskScope.Target scope, Map<String,String> options, BaselineStart start) {
        validateBaseline(scope, options);
        if (options.containsKey("hdfsBaseline") && (!start.localJournal() || start.historicalStart()))
            throw new IllegalArgumentException(PREFIX + "PROFILE_UNSUPPORTED");
    }

    @Override public boolean allowsIncrementalOnly(TaskScope.Target scope, Map<String,String> options) {
        return options.containsKey("hdfsBaseline") && "MYSQL".equals(scope.sourceProduct());
    }

    @Override public Baseline baseline(Map<String,String> options, boolean incrementalOnly) {
        return new Baseline(options.containsKey("hdfsBaseline"), false, BaselineDelivery.COPY_SNAPSHOT, PREFIX);
    }

    @Override public void validateTransport(Login login, Map<String,String> options) {
        try (var ignored = client(login, options, integer(options, "queryTimeoutSeconds", 300))) {
            // Constructing the transport validates settings before opening a socket.
        }
    }

    @Override public void validateResolvedRoutes(List<TableSchema> tables, io.github.rivomesh.api.AnalyticalRouting routing) {
        var names = new java.util.HashSet<String>();
        for (var table : tables) {
            var route = routing.resolve(table);
            if (route != null && !names.add((route.namespace() + "." + route.table()).toLowerCase(java.util.Locale.ROOT)))
                throw new IllegalArgumentException("HIVE_IDENTIFIER_COLLISION");
        }
    }

    @Override public void validateLegacyRoute(String namespace, String name) {
        validateNamespace(namespace);
        validateTableName(name);
    }

    @Override public void validateNamespace(String namespace) { HiveRows.name(namespace); }
    @Override public void validateTableName(String name) { HiveRows.name(name); }

    @Override public Map<String,Object> legacyTablePreview(TableSchema table, Settings settings) {
        return Map.of("plan", HiveIndexPlan.plan(table, Boolean.parseBoolean(settings.options().get("acknowledgeIndexOmission"))),
                "columnStorage", HiveRows.storage(table));
    }

    @Override public Map<String,Object> probe(Settings settings) throws Exception { return HiveMaterializer.check(settings(settings)); }
    @Override public ConfirmedPublisher open(Settings settings) { return new HiveMaterializer(settings(settings)); }
    @Override public AnalyticalReceiptTable openReceiptTable(Settings settings, boolean legacy) {
        return new HiveMaterializer(settings(settings), legacy);
    }

    @Override public long legacyReceiptRenameMillis(Settings settings) {
        int seconds = integer(settings.options(), "queryTimeoutSeconds", 300);
        return seconds == 0 ? 0 : Duration.ofSeconds(seconds + Math.max(5, Math.min(120, seconds))).toMillis();
    }

    @Override public void verifyPrecedingCommit(Settings settings, PrecedingCommit commit) throws Exception {
        var nativeSettings = settings(settings);
        nativeSettings.queryTimeoutSeconds = Math.min(nativeSettings.queryTimeoutSeconds, 4);
        try (var materializer = new HiveMaterializer(nativeSettings)) {
            materializer.verifyPrecedingCommit(commit.progress(), commit.nativeIdentitySha256(), commit.eventId());
        }
    }

    @Override public void retainBaseline(Settings settings, Journal journal, PublicationStore store, long epoch,
            AnalyticalBaseline.PriorReceipt receipt, TableSchema table, Journal.SnapshotState snapshot,
            AnalyticalBaseline.Health health) throws Exception {
        try (var materializer = new HiveMaterializer(settings(settings))) {
            materializer.verifyAndRetainHdfsBaseline(journal, store, epoch, receipt, table, snapshot, health);
        }
    }

    @Override public List<String> tables(Login login, Map<String,String> options, String namespace, String after, int limit) throws Exception {
        try (var client = client(login, options, Math.min(10, integer(options, "queryTimeoutSeconds", 300)))) {
            var page = new TreeSet<String>();
            for (var row : client.query("SHOW TABLES IN " + HiveRows.q(namespace))) {
                String name = row.get("tab_name");
                if (name == null && row.size() == 1) name = row.values().iterator().next();
                if (name == null) throw new IllegalStateException("STRUCTURE_CATALOG_INVALID");
                if (after == null || name.compareTo(after) > 0) page.add(name);
                if (page.size() > limit) page.pollLast();
            }
            return List.copyOf(page);
        }
    }

    @Override public Map<String,Object> describe(Login login, Map<String,String> options, String namespace, String table) throws Exception {
        try (var client = client(login, options, Math.min(10, integer(options, "queryTimeoutSeconds", 300)))) {
            List<Map<String,Object>> columns = new ArrayList<>();
            for (var row : client.query("DESCRIBE " + HiveRows.q(namespace) + "." + HiveRows.q(table))) {
                String name = row.get("col_name"), type = row.get("data_type");
                if (name != null && !name.isBlank() && !name.startsWith("#") && type != null && !type.isBlank()
                        && columns.stream().noneMatch(column -> column.get("name").equals(name)))
                    add(columns, properties("name", name, "type", type, "position", columns.size() + 1));
            }
            if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
            return result(table, "TABLE OR VIEW", columns, List.of(), List.of(),
                    List.of("primaryKeys", "foreignKeys", "constraints", "indexes"));
        }
    }

    @Override public String catalogCapability() { return "LOCAL_HIVE"; }

    @Override public AnalyticalCatalog.Page browseCatalog(NativeSnapshotProvider.Login login, NativeSnapshotProvider.CatalogSelection selection)
            throws Exception {
        var kind = HiveCatalog.kind(selection.catalog(), selection.schema(), selection.table(), selection.after());
        if (kind == AnalyticalCatalog.Kind.TABLE) {
            var page = HiveCatalog.tablePage(login, selection.catalog(), selection.after(), selection.limit());
            return new AnalyticalCatalog.Page(page.items(), page.next());
        }
        var items = HiveCatalog.browse(login, kind, selection.catalog(), selection.table(), selection.after(), selection.limit() + 1);
        return AnalyticalCatalog.page(items, selection.limit());
    }

    @Override public AnalyticalCatalog.Relation describeCatalog(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, boolean postgresProjection) throws Exception {
        HiveCatalog.kind(selection.catalog(), selection.schema(), selection.table(), selection.after());
        return HiveCatalog.describe(login, selection.catalog(), selection.table(), postgresProjection);
    }

    @Override public void validateWorkspaceScope(NativeSnapshotProvider.Login login, String catalog) {
        HiveCatalog.database(login, catalog);
    }

    @Override public String serverVersion(Login login) throws Exception {
        try (var session = openSql(login, 5, 1024, 16384)) {
            String version = session.runStatement("SELECT version()", (rows, count) ->
                    rows != null && rows.next() ? rows.getString(1) : null);
            return version == null ? null : version.split("\\s", 2)[0];
        }
    }

    @Override public java.sql.SQLException statementFailure(Exception failure) {
        Throwable cause = failure instanceof io.github.rivomesh.SyncFailure ? failure.getCause() : failure;
        if (cause instanceof java.sql.SQLException jdbcFailure) {
            for (Throwable nested = jdbcFailure; nested != null; nested = nested.getCause()) {
                if (nested instanceof java.net.SocketTimeoutException)
                    return new java.sql.SQLTimeoutException("HIVE_TIMEOUT", failure);
            }
            return jdbcFailure;
        }
        return new java.sql.SQLException(failure instanceof io.github.rivomesh.SyncFailure nativeFailure
                ? nativeFailure.code : "HIVE_SQL_REJECTED", failure instanceof java.io.IOException ? "08006" : "42000", failure);
    }

    @Override public AnalyticalSqlSession openSql(Login login, int timeout, int maximumSqlBytes, int maximumResponseBytes) {
        return new HiveSqlClient(login.endpoint(), login.username(), login.credential(), timeout,
                maximumSqlBytes, maximumResponseBytes);
    }

    private static HiveSqlClient client(Login login, Map<String,String> options, int timeout) {
        return new HiveSqlClient(login.endpoint(), login.username(), login.credential(), timeout,
                integer(options, "maximumSqlBytes", 4 * 1024 * 1024),
                integer(options, "maximumResponseBytes", 16 * 1024 * 1024));
    }

    private static int integer(Map<String,String> options, String field, int fallback) {
        return Integer.parseInt(options.getOrDefault(field, Integer.toString(fallback)));
    }

    public static HiveMaterializer.Settings settings(Settings settings) {
        var options = settings.options();
        var login = settings.login();
        var result = new HiveMaterializer.Settings();
        result.jdbcUrl = login.endpoint();
        result.username = login.username();
        result.password = login.credential();
        result.metadataDatabase = settings.metadataNamespace();
        result.pipelineId = settings.pipelineId();
        result.subscriptionId = settings.subscriptionId();
        result.generation = settings.generation();
        result.fingerprint = settings.fingerprint();
        result.mappings = settings.mappings();
        result.routing = settings.routing();
        result.rowEncoder = settings.rowEncoder();
        result.autoCreate = Boolean.parseBoolean(options.getOrDefault("autoCreate", "true"));
        result.acknowledgeIndexOmission = Boolean.parseBoolean(options.getOrDefault("acknowledgeIndexOmission", "false"));
        result.queryTimeoutSeconds = integer(options, "queryTimeoutSeconds", 300);
        result.maximumSqlBytes = integer(options, "maximumSqlBytes", 4 * 1024 * 1024);
        result.maximumResponseBytes = integer(options, "maximumResponseBytes", 16 * 1024 * 1024);
        if (options.containsKey("hdfsBaseline"))
            result.hdfsBaseline = Codec.decode(options.get("hdfsBaseline"), HiveMaterializer.HdfsBaseline.class);
        return result;
    }
}
