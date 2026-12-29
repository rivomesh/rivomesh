package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalBaseline;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.JdbcAnalyticalProfile;
import io.github.rivomesh.api.AnalyticalOperations;
import io.github.rivomesh.api.TaskScope;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.github.rivomesh.cdc.AnalyticalTableStructure.*;

public final class Gbase8aTargetProvider implements AnalyticalOperations, AnalyticalCatalog.Provider, JdbcAnalyticalProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final String PREFIX = "GBASE8A_SEALED_EXPORT_";

    @Override public Profile profile() {
        return new Profile("GBASE_8A", "GBase 8a", "GBASE8A_HISTORY_V1", Engine.GBASE_8A, null, List.of());
    }

    private static final class Options {
        public String expectedVersion = "9.5.3";
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Gbase8aMaterializer.ExportBaseline exportBaseline;
    }

    @Override public V1Configuration legacyConfiguration(JsonNode document) {
        var parsed = document == null ? new Options() : Codec.decode(Codec.encode(document), Options.class);
        JsonNode normalized = Codec.JSON.valueToTree(parsed);
        var options = new TreeMap<String,String>();
        if (parsed.expectedVersion != null) options.put("expectedVersion", parsed.expectedVersion);
        if (parsed.exportBaseline != null) options.put("exportBaseline", Codec.encode(parsed.exportBaseline));
        return new V1Configuration(normalized, options, Gbase8aMaterializer.MAX_MESSAGE_BYTES,
                Map.of("materializationProfile", "GBASE8A_HISTORY_V1"));
    }

    @Override public void validateLogin(Login login) { validateTransport(login, Map.of()); }
    @Override public void validateOptions(Map<String,String> options) {}
    @Override public String columnType(TableSchema.Column column) { return Gbase8aMaterializer.type(column); }
    @Override public String legacyProbeLabel() { return "GBase 8a"; }
    @Override public String businessIdentifier(String name) { return Gbase8aMaterializer.identifier(name); }

    @Override public void validateV1Options(TaskScope.Target scope, Login login, Map<String,String> options, int max) {
        validateTransport(login, options);
        String version = options.get("expectedVersion");
        if (version == null || !version.matches("9[.]5[.]3(?:[.][0-9]+){0,3}") || !scope.downgradeBusinessUnique())
            throw new IllegalArgumentException("GBASE8A_TARGET_CONFIGURATION_INVALID");
    }

    @Override public void validateBaseline(TaskScope.Target scope, Map<String,String> options) {
        if (options.containsKey("exportBaseline") && (!allowsIncrementalOnly(scope, options)
                || scope.mode() != TaskScope.Mode.INCREMENTAL_ONLY || scope.managedJournal()
                || !scope.explicitTablesOnly() || !Integer.valueOf(1).equals(scope.routeCount()) || scope.shardedRoute()))
            throw new IllegalArgumentException(PREFIX + "PROFILE_UNSUPPORTED");
    }

    @Override public void validateBaseline(TaskScope.Target scope, Map<String,String> options, BaselineStart start) {
        validateBaseline(scope, options);
        if (options.containsKey("exportBaseline") && (!start.localJournal()))
            throw new IllegalArgumentException(PREFIX + "PROFILE_UNSUPPORTED");
    }

    @Override public boolean allowsIncrementalOnly(TaskScope.Target scope, Map<String,String> options) {
        return options.containsKey("exportBaseline") && "MYSQL".equals(scope.sourceProduct());
    }

    @Override public Baseline baseline(Map<String,String> options, boolean incrementalOnly) {
        return new Baseline(options.containsKey("exportBaseline"), false, BaselineDelivery.COPY_SNAPSHOT, PREFIX);
    }

    @Override public void validateTransport(Login login, Map<String,String> options) {
        if (login.endpoint() == null || !login.endpoint().startsWith("jdbc:gbase://"))
            throw new IllegalArgumentException("GBASE8A_TARGET_CONFIGURATION_INVALID");
    }

    @Override public void validateNamespace(String namespace) { Gbase8aMaterializer.identifier(namespace); }
    @Override public void validateTableName(String name) { Gbase8aMaterializer.identifier(name); }
    @Override public void validateMappings(String receiptNamespace, Map<String,String> mappings) {
        validateNamespace(receiptNamespace);
        if (mappings == null) return;
        var names = new java.util.HashSet<String>();
        for (var schema : mappings.values())
            if (!names.add(businessIdentifier(schema)) || schema.equalsIgnoreCase(receiptNamespace))
                throw new IllegalArgumentException("GBASE8A_TARGET_MAPPING_COLLISION");
    }

    @Override public void validateLegacyRoute(String namespace, String name) {
        validateNamespace(namespace);
        if (businessIdentifier(name).startsWith("rm8a_"))
            throw new IllegalArgumentException("GBASE8A_RESERVED_TABLE");
    }

    @Override public Map<String,Object> legacyTablePreview(TableSchema table, Settings settings) {
        Gbase8aMaterializer.validate(table);
        return Map.of();
    }

    @Override public Object legacyProbeResult(Settings settings) throws Exception {
        return Gbase8aMaterializer.check(settings(settings));
    }
    @Override public Map<String,Object> probe(Settings settings) throws Exception {
        return Map.of("version", legacyProbeResult(settings));
    }
    @Override public ConfirmedPublisher open(Settings settings) throws Exception {
        return new Gbase8aMaterializer(settings(settings));
    }
    @Override public boolean supportsPrecedingCommit() { return false; }
    @Override public boolean supportsReceiptMigration() { return false; }
    @Override public AnalyticalReceiptTable openReceiptTable(Settings settings, boolean legacy) {
        throw new UnsupportedOperationException("ANALYTICAL_RECEIPT_MIGRATION_UNSUPPORTED");
    }
    @Override public void verifyPrecedingCommit(Settings settings, PrecedingCommit commit) {
        throw new UnsupportedOperationException("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
    }

    @Override public void retainBaseline(Settings settings, Journal journal, PublicationStore store, long epoch,
            AnalyticalBaseline.PriorReceipt receipt, TableSchema table, Journal.SnapshotState snapshot,
            AnalyticalBaseline.Health health) throws Exception {
        try (var materializer = new Gbase8aMaterializer(settings(settings))) {
            materializer.verifyAndRetainExport(journal, store, epoch, receipt, table, snapshot, health);
        }
    }

    @Override public List<String> tables(Login login, Map<String,String> options, String namespace, String after, int limit) throws Exception {
        try (var connection = Gbase8aJdbc.open(login.endpoint(), login.username(), login.credential());
             var query = connection.prepareStatement(tableQuery(after, limit))) {
            bind(query, parameters(namespace, after));
            var tables = new ArrayList<String>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) tables.add(rows.getString(1));
            }
            return tables;
        }
    }

    @Override public Map<String,Object> describe(Login login, Map<String,String> options, String namespace, String table) throws Exception {
        try (var connection = Gbase8aJdbc.open(login.endpoint(), login.username(), login.credential());
             var query = connection.prepareStatement(columnQuery())) {
            bind(query, namespace, table);
            List<Map<String,Object>> columns = new ArrayList<>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) add(columns, properties("name", rows.getString(1), "type", rows.getString(2),
                        "nullable", rows.getString(3), "position", rows.getString(4)));
            }
            if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
            return result(table, "TABLE OR VIEW", columns, List.of(), List.of(),
                    List.of("primaryKeys", "foreignKeys", "constraints", "indexes"));
        }
    }

    @Override public String product() { return profile().product(); }
    @Override public String databaseListSql() {
        return """
                SELECT SCHEMA_NAME FROM information_schema.SCHEMATA
                WHERE SCHEMA_NAME NOT IN ('gbase','mysql','information_schema','performance_schema','sys')
                ORDER BY SCHEMA_NAME
                """;
    }

    @Override public String verify(java.sql.Connection db) throws java.sql.SQLException {
        Gbase8aCatalog.verify(db);
        return null;
    }

    @Override public String catalogCapability() { return "LOCAL_GBASE8A"; }

    @Override public AnalyticalCatalog.Page browseCatalog(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection) {
        var kind = Gbase8aCatalog.kind(selection);
        var items = Gbase8aCatalog.open(login, db -> Gbase8aCatalog.browse(db, kind, selection.catalog(),
                selection.table(), selection.after(), selection.limit() + 1));
        return AnalyticalCatalog.page(items, selection.limit());
    }

    @Override public AnalyticalCatalog.Relation describeCatalog(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, boolean postgresProjection) {
        Gbase8aCatalog.kind(selection);
        return Gbase8aCatalog.open(login, db -> Gbase8aCatalog.read(db, selection.catalog(), selection.table(), postgresProjection));
    }

    private static Gbase8aMaterializer.Settings settings(Settings settings) {
        var login = settings.login();
        var options = settings.options();
        String seed = options.get("exportBaseline");
        return new Gbase8aMaterializer.Settings(login.endpoint(), login.username(), login.credential(),
                options.get("expectedVersion"), settings.metadataNamespace(), settings.pipelineId(),
                settings.subscriptionId(), settings.generation(), settings.fingerprint(), settings.mappings(),
                settings.routing(), seed == null ? null : Codec.decode(seed, Gbase8aMaterializer.ExportBaseline.class),
                settings.rowEncoder());
    }
}
