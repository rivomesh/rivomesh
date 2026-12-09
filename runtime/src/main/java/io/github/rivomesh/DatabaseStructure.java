package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.JdbcTableCatalog;
import io.github.rivomesh.cdc.AnalyticalJdbcProfile;
import io.github.rivomesh.cdc.AnalyticalStructure;
import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.JdbcEndpointProfiles;
import io.github.rivomesh.api.JdbcEndpointProfile.Purpose;
import io.github.rivomesh.cdc.JdbcVendorProfiles;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.cdc.TargetProduct;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;

/** Read catalog metadata using the task's existing connection identities. */
public final class DatabaseStructure {
    private static final int PAGE_SIZE = 20;
    private static final int DETAIL_LIMIT = 256;
    private static final String[] BUSINESS_OBJECTS =
            {"TABLE", "BASE TABLE", "PARTITIONED TABLE", "VIEW", "MATERIALIZED VIEW", "FOREIGN TABLE"};

    private DatabaseStructure() {}

    public record Selection(String target, String namespace, String table, String after) {
        public void validate() {
            if (target != null && !target.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
                throw new IllegalArgumentException("STRUCTURE_SELECTION_INVALID");
            for (String part : new String[]{namespace, table, after}) {
                if (part != null && (part.isEmpty() || part.length() > 256 || part.codePoints().anyMatch(Character::isISOControl)))
                    throw new IllegalArgumentException("STRUCTURE_SELECTION_INVALID");
            }
            if (table != null && after != null || namespace == null && (target != null || table != null || after != null))
                throw new IllegalArgumentException("STRUCTURE_SELECTION_INVALID");
        }
    }

    private record Endpoint(TargetProduct product, List<String> namespaces, PipelineConfig.Target target,
                            List<String> selectedTables, String productId) {
        boolean nativeCollections() { return StatefulTargets.catalogCapability(productId) != null; }
        boolean projectedNativeSource() {
            return target == null && product == TargetProduct.PROVIDED_STATEFUL
                    && (StatefulTargets.projectedSource(productId)
                    || DatabaseSources.externalNative(productId)
                    && DatabaseSources.find(productId).supportsProjectedStructure());
        }
        boolean available() {
            return target == null && (product == TargetProduct.PROVIDED_FILE
                    || NativeSnapshots.find(productId) != null) || nativeCollections() || projectedNativeSource()
                    || product.jdbcSink() || product.materialized();
        }

        Map<String,Object> summary() {
            Map<String,Object> values = new LinkedHashMap<>();
            values.put("product", productId);
            values.put("namespaces", namespaces);
            values.put("available", available());
            if (target != null) values.put("id", target.id);
            return values;
        }
    }

    public static Map<String,Object> read(PipelineConfig config, Selection selection) throws Exception {
        selection.validate();
        Endpoint source = source(config);
        List<Endpoint> destinations = config.targets.stream().map(DatabaseStructure::target).toList();
        Map<String,Object> result = new LinkedHashMap<>();
        if (selection.namespace() == null) {
            result.put("configuration", Map.of("source", source.summary(),
                    "targets", destinations.stream().map(Endpoint::summary).toList()));
            return result;
        }

        Endpoint endpoint = selection.target() == null ? source : destinations.stream()
                .filter(item -> item.target().id.equals(selection.target())).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("STRUCTURE_TARGET_UNKNOWN"));
        if (!endpoint.available()) throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
        if (!endpoint.namespaces().contains(selection.namespace()))
            throw new IllegalArgumentException("STRUCTURE_NAMESPACE_NOT_CONFIGURED");
        if (selection.table() != null) {
            if (!selected(endpoint, selection.namespace(), selection.table()))
                throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_CONFIGURED");
            if (internal(endpoint, selection.table()))
                throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
        }

        if (endpoint.nativeCollections()) return collectionStructure(config, selection, endpoint, result);
        if (endpoint.projectedNativeSource()) {
            try (var sourceAdapter = PipelineSources.open(config, null)) {
                var structure = sourceAdapter.projectedSnapshotStructure();
                return projectedStructure(selection, result, sourceAdapter.discover(), structure.objectKind(), structure.catalog());
            }
        }
        if (endpoint.target() == null && PipelineFileSnapshots.selected(config)) {
            var provider = io.github.rivomesh.cdc.SnapshotFiles.require(config.effectiveSourceType()).provider();
            try (var sourceAdapter = PipelineFileSnapshots.openSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), provider.sourceObjectKind(), selection.namespace());
            }
        }
        if (endpoint.target() == null && PipelineNativeSnapshots.selected(config)) {
            var profile = NativeSnapshots.require(config.effectiveSourceType()).profile();
            try (var sourceAdapter = PipelineNativeSnapshots.openSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), profile.objectKind(), selection.namespace());
            }
        }
        if (endpoint.product().materialized()) {
            result.put("catalog", selection.namespace());
            result.put("namespace", selection.namespace());
            var analytical = analyticalEndpoint(config, endpoint);
            if (selection.table() == null) {
                List<String> tables;
                if (endpoint.selectedTables().isEmpty())
                    tables = AnalyticalStructure.tables(analytical, selection.namespace(), selection.after(), PAGE_SIZE + 1);
                else tables = config.sourceTables.getOrDefault(selection.namespace(), List.of()).stream()
                        .filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                        .sorted().limit(PAGE_SIZE + 1).toList();
                putPage(result, tables);
            } else {
                result.put("table", AnalyticalStructure.describe(analytical, selection.namespace(), selection.table()));
            }
            result.put("observedAt", Instant.now().toString());
            return result;
        }
        try (Connection connection = connect(config, endpoint)) {
            TargetProduct product = endpoint.product();
            var sqlTarget = JdbcVendorProfiles.sqlTarget(endpoint.productId());
            limitNetworkWait(connection, sqlTarget);
            boolean connectedDatabase = sqlTarget != null && sqlTarget.usesConnectedDatabase();
            String scopeName = connectedDatabase && endpoint.target() == null
                    ? config.source.database : selection.namespace();
            var provider = endpoint.target() == null ? DatabaseSources.find(endpoint.productId()) : null;
            boolean omitCatalog = provider instanceof DatabaseSourceProvider.Configured<?> configured
                    && configured.metadataMayOmitCatalog()
                    || io.github.rivomesh.cdc.JdbcVendorProfiles.pgTarget(endpoint.productId()) != null;
            var scope = Names.at(connection, product, endpoint.productId(), scopeName, omitCatalog);
            result.put("catalog", connectedDatabase ? scopeName : scope.catalog());
            result.put("schema", connectedDatabase ? null : scope.schema());
            result.put("namespace", selection.namespace());
            var catalog = tableCatalog(endpoint);
            if (selection.table() == null) {
                var page = catalog == null ? list(connection, scope, endpoint, selection)
                        : providerTables(config, connection, endpoint, selection, catalog);
                putPage(result, page);
            } else {
                result.put("table", details(connection, scope, endpoint.product(), endpoint.productId(), selection.table(),
                        catalog != null || io.github.rivomesh.cdc.JdbcVendorProfiles.pgTarget(endpoint.productId()) != null));
            }
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static void limitNetworkWait(Connection connection, io.github.rivomesh.api.JdbcSqlTarget sqlTarget) throws SQLException {
        try {
            connection.setNetworkTimeout(Runnable::run, 5000);
        } catch (SQLFeatureNotSupportedException unsupported) {
            // Use the driver's connection URL timeouts.
        } catch (SQLException failure) {
            if (sqlTarget == null || !sqlTarget.networkTimeoutUnsupported(failure)) throw failure;
        }
    }

    private static void putPage(Map<String,Object> result, List<String> page) {
        result.put("tables", page.stream().limit(PAGE_SIZE).toList());
        if (page.size() > PAGE_SIZE) result.put("next", page.get(PAGE_SIZE - 1));
    }

    private static Map<String,Object> projectedStructure(Selection selection, Map<String,Object> result,
                                                          List<io.github.rivomesh.cdc.TableSchema> schemas,
                                                          String type, String catalog) {
        result.put("catalog", catalog);
        result.put("namespace", selection.namespace());
        var tables = schemas.stream().filter(table -> table.database.equals(selection.namespace())).toList();
        if (selection.table() == null) {
            putPage(result, tables.stream().map(table -> table.name)
                    .filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                    .sorted().limit(PAGE_SIZE + 1L).toList());
        } else {
            var table = tables.stream().filter(item -> item.name.equals(selection.table())).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("STRUCTURE_TABLE_NOT_CONFIGURED"));
            var columns = new ArrayList<Map<String,Object>>();
            for (var column : table.columns)
                columns.add(Map.of("name", column.name, "type", column.type.name(),
                        "nullable", column.nullable ? "YES" : "NO", "position", columns.size() + 1));
            var primaryKeys = new ArrayList<Map<String,Object>>();
            for (String key : table.primaryKey)
                primaryKeys.add(Map.of("name", "PRIMARY", "column", key, "position", primaryKeys.size() + 1));
            result.put("table", Map.of("name", table.name, "type", type,
                    "columns", columns, "primaryKeys", primaryKeys,
                    "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of()));
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static Map<String,Object> collectionStructure(PipelineConfig config, Selection selection,
                                                           Endpoint endpoint, Map<String,Object> result) {
        var target = endpoint.target();
        var login = NativeSnapshots.login(target == null ? config.source.jdbc.url : target.url,
                target == null ? config.source.username : target.username,
                target == null ? config.source.password : target.password);
        var selected = config.sourceTables.getOrDefault(selection.namespace(), List.of());
        String excluded = target == null ? null : target.metadataSchema;
        var workspace = DataWorkspaces.require(endpoint.productId());
        result.put("catalog", selection.namespace());
        result.put("namespace", selection.namespace());
        if (selection.table() == null) {
            putPage(result, workspace.tables(login, selection.namespace(), selected, excluded,
                    selection.after(), PAGE_SIZE + 1));
        } else {
            result.put("table", workspace.describe(login, selection.namespace(), selection.table(), excluded));
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static Endpoint source(PipelineConfig config) {
        String productId = config.effectiveSourceType();
        if (DatabaseSourceProvider.KIND.equals(config.source.connectorKind) && DatabaseSources.externalConfigured(productId))
            return new Endpoint(TargetProduct.PROVIDED_JDBC, config.databases, null, List.of(), productId);
        if (StatefulTargets.supports(productId) || DatabaseSourceProvider.KIND.equals(config.source.connectorKind))
            return projectedEndpoint(config, productId);
        if (PipelineFileSnapshots.selected(config)) {
            var selected = config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
            return new Endpoint(TargetProduct.PROVIDED_FILE, config.databases, null, selected, config.effectiveSourceType());
        }
        if (PipelineNativeSnapshots.selected(config)) {
            var selected = config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
            return new Endpoint(TargetProduct.PROVIDED_NATIVE, config.databases, null, selected, config.effectiveSourceType());
        }
        if (config.source.connectorKind == null && DatabaseSources.externalNative(productId))
            return projectedEndpoint(config, productId);
        if (io.github.rivomesh.cdc.MessageConnectorV1.source(config.effectiveSourceType()) != null)
            return new Endpoint(TargetProduct.PROVIDED_LEGACY_MESSAGE, config.databases, null, List.of(), config.effectiveSourceType());
        TargetProduct product = DatabaseSourceV1.sharesJdbcOptions(productId) ? sourceJdbcEngine(productId)
                : CatalogSnapshots.hasCatalogProfile(productId)
                ? TargetProduct.PROVIDED_CATALOG
                : AnalyticalTargets.legacy(productId) ? TargetProduct.PROVIDED_ANALYTICAL : TargetProduct.fromName(productId);
        var sourceProfile = DatabaseSourceV1.find(productId);
        List<String> selected = sourceProfile != null ? sourceProfile.selectedTables(config.source) : List.of();
        List<String> namespaces = selected.isEmpty() ? config.databases.stream().sorted().toList()
                : selected.stream().map(name -> name.substring(0, name.indexOf('.'))).distinct().sorted().toList();
        if (!config.sourceTables.isEmpty())
            selected = config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
        return new Endpoint(product, namespaces, null, selected, productId);
    }

    private static TargetProduct sourceJdbcEngine(String productId) {
        try {
            return TargetProduct.fromName(productId);
        } catch (IllegalArgumentException unbound) {
            return TargetProduct.PROVIDED_JDBC;
        }
    }

    private static Endpoint projectedEndpoint(PipelineConfig config, String productId) {
        var tables = config.sourceTables.entrySet().stream()
                .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
        return new Endpoint(TargetProduct.PROVIDED_STATEFUL, config.databases, null, tables, productId);
    }

    private static Endpoint target(PipelineConfig.Target target) {
        return new Endpoint(target.product, target.routing().namespaces().stream().sorted().toList(), target,
                List.of(), target.productId());
    }

    private static PipelineConfig.Target analyticalEndpoint(PipelineConfig config, Endpoint endpoint) {
        if (endpoint.target() != null) return endpoint.target();
        var source = new PipelineConfig.Target();
        source.setProductId(endpoint.productId());
        source.url = config.source.jdbc.url;
        source.username = config.source.username;
        source.password = config.source.password == null ? "" : config.source.password;
        var analytical = io.github.rivomesh.cdc.AnalyticalTargetV1.product(source.productId());
        if (analytical != null && !analytical.defaultsWhenAbsent())
            source.setLegacyAnalyticalGroup(analytical.group(), io.github.rivomesh.cdc.Codec.JSON.createObjectNode());
        return source;
    }

    private static Connection connect(PipelineConfig config, Endpoint endpoint) throws Exception {
        if (endpoint.target() != null) {
            var target = endpoint.target();
            var connection = JdbcConnections.open(PipelineConfig.targetDriver(target), target.url, target.username, target.password);
            try {
                var profile = JdbcEndpointProfiles.target(target.product, target.productId());
                if (profile != null) profile.inspect(connection, Purpose.CATALOG);
                if (target.product.mppCatalog()) AnalyticalJdbcProfile.verify(connection, target.productId());
                return connection;
            } catch (SQLException | RuntimeException error) {
                try { connection.close(); } catch (SQLException close) { error.addSuppressed(close); }
                throw error;
            }
        }
        if (DatabaseSourceProvider.KIND.equals(config.source.connectorKind)
                && DatabaseSources.find(endpoint.productId()) instanceof DatabaseSourceProvider.Configured<?> provider)
            return openInspection(provider, PipelineSources.externalDatabaseSettings(config),
                    PipelineSources.context(config, "structure"));
        var sourceProfile = DatabaseSourceV1.find(endpoint.productId());
        if (sourceProfile != null && DatabaseSourceV1.ownsOptions(endpoint.productId())) {
            if (DatabaseSources.require(endpoint.productId()) instanceof DatabaseSourceProvider.Configured<?> provider)
                return openInspection(provider, PipelineSources.configuredSettings(config, sourceProfile), PipelineSources.context(config, "structure"));
            throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
        }
        var source = config.source;
        if (endpoint.product().mppCatalog())
            return JdbcConnections.open(PipelineConfig.driver(endpoint.product()),
                    source.jdbc.url, source.username, source.password);
        if (CatalogSnapshotSource.supportsLegacyJdbc(endpoint.productId())) return CatalogSnapshotSource.open(config);
        if (DatabaseSources.legacyFlat(endpoint.productId()))
            return DatabaseSources.flatInspection(endpoint.productId(), PipelineSources.flatSettings(endpoint.productId(), config.source));
        throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
    }

    private static <S> Connection openInspection(DatabaseSourceProvider.Configured<S> provider, Object settings,
                                                  DatabaseSourceProvider.Context context) throws Exception {
        return provider.openInspection(provider.settingsType().cast(settings), context);
    }

    private static JdbcTableCatalog tableCatalog(Endpoint endpoint) {
        if (endpoint.target() == null) {
            var provider = DatabaseSources.find(endpoint.productId());
            return provider instanceof DatabaseSourceProvider.Configured<?> configured ? configured.tableCatalog() : null;
        }
        return JdbcTargets.tableCatalog(endpoint.productId());
    }

    private static List<String> providerTables(PipelineConfig config, Connection connection, Endpoint endpoint,
                                              Selection selection, JdbcTableCatalog catalog) throws SQLException {
        var included = endpoint.target() == null
                ? config.sourceTables.getOrDefault(selection.namespace(), List.of()) : List.<String>of();
        if (endpoint.target() == null && !config.sourceTables.isEmpty() && included.isEmpty()) return List.of();
        var excluded = endpoint.target() == null ? List.<String>of()
                : List.of(TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
        return catalog.tables(connection,
                new JdbcTableCatalog.Page(selection.namespace(), selection.after(), PAGE_SIZE + 1, included, excluded));
    }

    private record Names(String catalog, String schema, boolean allowMissingCatalog) {
        static Names at(Connection connection, TargetProduct product, String productId, String namespace, boolean omitCatalog) throws SQLException {
            if (product.catalogWriter()) return new Names(namespace, null, false);
            var vendor = JdbcVendorProfiles.find(productId);
            var sqlTarget = vendor == null ? null : vendor.sqlTarget();
            if (sqlTarget != null && sqlTarget.usesConnectedDatabase()) {
                if (!namespace.equals(vendor.currentDatabase(connection)))
                    throw new IllegalArgumentException("STRUCTURE_NAMESPACE_NOT_VISIBLE");
                return new Names(null, namespace, false);
            }
            // These drivers can omit the catalog on rows confined to the connected database.
            return new Names(connection.getCatalog(), namespace,
                    omitCatalog || product.nativeCompatibilityCatalog() || io.github.rivomesh.cdc.JdbcVendorProfiles.pgTarget(product.wireId()) != null);
        }

        boolean matches(ResultSet row, String catalogField, String schemaField) throws SQLException {
            String actualCatalog = row.getString(catalogField);
            return (catalog == null || catalog.equals(actualCatalog) || allowMissingCatalog && actualCatalog == null)
                    && (schema == null || schema.equals(row.getString(schemaField)));
        }
    }

    private static boolean selected(Endpoint endpoint, String namespace, String table) {
        return endpoint.selectedTables().isEmpty() || endpoint.selectedTables().contains(namespace + "." + table);
    }

    private static String literalPattern(DatabaseMetaData metadata, String name) throws SQLException {
        if (name == null) return null;
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) return name;
        return name.replace(escape, escape + escape).replace("%", escape + "%").replace("_", escape + "_");
    }

    private static boolean internal(Endpoint endpoint, String table) {
        if (endpoint.target() == null) return false;
        if (TargetOwnership.reserved(table)) return true;
        if (CatalogSnapshots.hasCatalogTargetProfile(endpoint.productId()))
            return CatalogSnapshots.target(endpoint.productId()).internalObject(table);
        var profile = JdbcVendorProfiles.sqlTarget(endpoint.productId());
        return profile != null && profile.reservedTableName(table);
    }

    private static List<String> list(Connection connection, Names scope, Endpoint endpoint, Selection selection) throws SQLException {
        var writer = JdbcTargets.legacyWriter(endpoint.product());
        var tables = writer == null ? null : writer.catalogTables();
        if (tables != null) {
            var excluded = endpoint.target() == null ? List.<String>of() : List.of(TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
            return tables.tables(connection, new JdbcTableCatalog.Page(selection.namespace(), selection.after(),
                    PAGE_SIZE + 1, List.of(), excluded));
        }
        TreeSet<String> page = new TreeSet<>();
        var metadata = connection.getMetaData();
        try (ResultSet rows = metadata.getTables(scope.catalog(), literalPattern(metadata, scope.schema()), "%", BUSINESS_OBJECTS)) {
            while (rows.next()) {
                String name = rows.getString("TABLE_NAME");
                if (name == null || internal(endpoint, name) || selection.after() != null && name.compareTo(selection.after()) <= 0
                        || !scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM")
                        || !selected(endpoint, selection.namespace(), name)) continue;
                page.add(name);
                if (page.size() > PAGE_SIZE + 1) page.pollLast();
            }
        }
        return List.copyOf(page);
    }

    private static Map<String,Object> details(Connection connection, Names scope, TargetProduct product, String productId,
                                               String table, boolean providerCatalog) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String type = null;
        String schemaPattern = literalPattern(metadata, scope.schema());
        String tablePattern = literalPattern(metadata, table);
        try (ResultSet rows = metadata.getTables(scope.catalog(), schemaPattern, tablePattern, BUSINESS_OBJECTS)) {
            while (rows.next()) {
                if (table.equals(rows.getString("TABLE_NAME"))
                        && scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM")) {
                    type = rows.getString("TABLE_TYPE");
                    break;
                }
            }
        }
        if (type == null) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");

        List<Map<String,Object>> columns = new ArrayList<>(), keys = new ArrayList<>(), foreign = new ArrayList<>(), indexes = new ArrayList<>();
        try (ResultSet rows = metadata.getColumns(scope.catalog(), schemaPattern, tablePattern, "%")) {
            var attributes = rows.getMetaData();
            int generated = 0;
            for (int i = 1; i <= attributes.getColumnCount(); i++) {
                if ("IS_GENERATEDCOLUMN".equalsIgnoreCase(attributes.getColumnLabel(i))) generated = i;
            }
            while (rows.next()) {
                if (!table.equals(rows.getString("TABLE_NAME")) || !scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM"))
                    continue;
                var column = fields(rows, "name", "COLUMN_NAME", "type", "TYPE_NAME", "nullable", "IS_NULLABLE",
                        "position", "ORDINAL_POSITION", "size", "COLUMN_SIZE", "scale", "DECIMAL_DIGITS");
                if (generated != 0) {
                    String flag = rows.getString(generated);
                    if (flag != null) column.put("generated", flag);
                }
                add(columns, column);
            }
        }
        List<String> unavailable = new ArrayList<>();
        try (ResultSet rows = metadata.getPrimaryKeys(scope.catalog(), scope.schema(), table)) {
            while (rows.next()) if (table.equals(rows.getString("TABLE_NAME")) && scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM"))
                add(keys, fields(rows, "name", "PK_NAME", "column", "COLUMN_NAME", "position", "KEY_SEQ"));
        } catch (SQLFeatureNotSupportedException unsupported) { unavailable.add("primaryKeys"); }
        var dialect = JdbcVendorProfiles.sqlTarget(productId);
        var foreignKeys = dialect == null ? null : dialect.structureForeignKeys();
        if (foreignKeys != null) {
            foreign = catalogFields(connection, foreignKeys.sql(), scope.schema(), table, foreignKeys.fields().toArray(String[]::new));
        } else {
            try (ResultSet rows = metadata.getImportedKeys(scope.catalog(), scope.schema(), table)) {
                while (rows.next()) if (table.equals(rows.getString("FKTABLE_NAME")) && scope.matches(rows, "FKTABLE_CAT", "FKTABLE_SCHEM"))
                    add(foreign, fields(rows, "name", "FK_NAME", "column", "FKCOLUMN_NAME", "position", "KEY_SEQ",
                            "referencedCatalog", "PKTABLE_CAT", "referencedSchema", "PKTABLE_SCHEM",
                            "referencedTable", "PKTABLE_NAME", "referencedColumn", "PKCOLUMN_NAME"));
            } catch (SQLFeatureNotSupportedException unsupported) { unavailable.add("foreignKeys"); }
        }
        var indexCatalog = dialect == null ? null : dialect.structureIndexes();
        if (indexCatalog != null) {
            indexes = catalogFields(connection, indexCatalog.sql(), scope.schema(), table, indexCatalog.fields().toArray(String[]::new));
            for (var index : indexes) index.put("unique", "1".equals(index.get("unique")));
        } else try (ResultSet rows = metadata.getIndexInfo(scope.catalog(), scope.schema(), table, false, true)) {
            while (rows.next()) if (rows.getShort("TYPE") != DatabaseMetaData.tableIndexStatistic
                    && table.equals(rows.getString("TABLE_NAME")) && scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM")) {
                var index = fields(rows, "name", "INDEX_NAME", "column", "COLUMN_NAME", "position", "ORDINAL_POSITION",
                        "direction", "ASC_OR_DESC");
                index.put("unique", !rows.getBoolean("NON_UNIQUE"));
                add(indexes, index);
            }
        } catch (SQLFeatureNotSupportedException unsupported) { unavailable.add("indexes"); }
        List<Map<String,Object>> constraints = constraints(connection, scope, product, productId, table, unavailable, providerCatalog);
        return Map.of("name", table, "type", type, "columns", columns, "primaryKeys", keys, "foreignKeys", foreign,
                "constraints", constraints, "indexes", indexes, "unavailable", unavailable);
    }

    /** Use the same exact-object metadata reader for task and saved-connection views. */
    public static Map<String,Object> describeConnection(Connection connection, TargetProduct product, String productId,
                                                        String catalog, String schema, String table) throws SQLException {
        return details(connection, new Names(product.catalogWriter() ? catalog : connection.getCatalog(), schema, false),
                product, productId, table, JdbcTargets.legacy(productId));
    }

    private static List<Map<String,Object>> constraints(Connection connection, Names scope, TargetProduct product, String productId,
                                                         String table, List<String> unavailable, boolean providerCatalog)
            throws SQLException {
        var sqlTarget = JdbcVendorProfiles.sqlTarget(productId);
        String sql = sqlTarget != null && sqlTarget.structureConstraintsSql() != null ? sqlTarget.structureConstraintsSql()
                : providerCatalog || product.mppCatalog() || product.catalogWriter() || product.nativeCompatibilityCatalog()
                || io.github.rivomesh.cdc.JdbcVendorProfiles.pgTarget(product.wireId()) != null
                ? io.github.rivomesh.api.JdbcCatalogQuery.INFORMATION_SCHEMA_CONSTRAINTS : null;
        if (sql == null) {
            unavailable.add("constraints");
            return List.of();
        }
        return catalogFields(connection, sql, product.catalogWriter() ? scope.catalog() : scope.schema(), table,
                "name", "constraint_name", "type", "constraint_type");
    }

    private static List<Map<String,Object>> catalogFields(Connection connection, String sql, String namespace,
                                                           String table, String... labels) throws SQLException {
        List<Map<String,Object>> members = new ArrayList<>();
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setMaxRows(DETAIL_LIMIT + 1);
            query.setString(1, namespace);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) add(members, fields(rows, labels));
            }
        }
        return members;
    }

    private static Map<String,Object> fields(ResultSet rows, String... columns) throws SQLException {
        Map<String,Object> result = new LinkedHashMap<>();
        for (int i = 0; i < columns.length; i += 2) {
            String value = rows.getString(columns[i+1]);
            if (value != null) result.put(columns[i], value.substring(0, Math.min(value.length(), 256)));
        }
        return result;
    }

    private static void add(List<Map<String,Object>> values, Map<String,Object> member) {
        if (values.size() == DETAIL_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        values.add(member);
    }
}
