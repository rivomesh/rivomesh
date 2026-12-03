package io.github.rivomesh;

import io.github.rivomesh.cdc.AnalyticalJdbcProfile;
import io.github.rivomesh.cdc.AnalyticalStructure;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.Gbase8sProfile;
import io.github.rivomesh.cdc.RedisKeyValueSource;
import io.github.rivomesh.cdc.SqlServerSinkProfile;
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
        Endpoint(TargetProduct product, List<String> namespaces, PipelineConfig.Target target, List<String> selectedTables) {
            this(product, namespaces, target, selectedTables, product.name());
        }
        boolean mongo() { return product == TargetProduct.MONGODB; }
        boolean redisSource() { return product == TargetProduct.REDIS && target == null; }
        boolean hbaseSource() { return product == TargetProduct.HBASE && target == null; }
        boolean available() { return product == TargetProduct.PROVIDED_FILE && target == null || mongo() || redisSource() || hbaseSource() || (product == TargetProduct.OPENSEARCH || product == TargetProduct.QDRANT || product == TargetProduct.APACHE_AGE || product == TargetProduct.PARQUET) && target == null || product.jdbcSink() || product.materialized(); }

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

        if (endpoint.mongo()) return mongoStructure(config, selection, endpoint.target(), result);
        if (endpoint.redisSource()) {
            try (var sourceAdapter = new RedisKeyValueSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "REDIS STRING SNAPSHOT",
                        sourceAdapter.position().getPayload().get("database"));
            }
        }
        if (endpoint.product() == TargetProduct.PROVIDED_FILE && endpoint.target() == null) {
            try (var sourceAdapter = PipelineFileSnapshots.openSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "FILE SNAPSHOT", selection.namespace());
            }
        }
        if (endpoint.product() == TargetProduct.PARQUET && endpoint.target() == null) {
            try (var sourceAdapter = new ParquetSnapshotSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "PARQUET FILE", selection.namespace());
            }
        }
        if (endpoint.product() == TargetProduct.APACHE_AGE && endpoint.target() == null) {
            try (var sourceAdapter = new ApacheAgeSnapshotSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "AGE GRAPH", selection.namespace());
            }
        }
        if (endpoint.product() == TargetProduct.QDRANT && endpoint.target() == null) {
            try (var sourceAdapter = new QdrantSnapshotSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "QDRANT COLLECTION", selection.namespace());
            }
        }
        if (endpoint.product() == TargetProduct.OPENSEARCH && endpoint.target() == null) {
            try (var sourceAdapter = new OpenSearchSnapshotSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "OPENSEARCH INDEX", selection.namespace());
            }
        }
        if (endpoint.hbaseSource()) {
            try (var sourceAdapter = new HBaseSnapshotSource(config)) {
                return projectedStructure(selection, result, sourceAdapter.discover(), "HBASE CELL SNAPSHOT", selection.namespace());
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
            limitNetworkWait(connection, product);
            String scopeName = product == TargetProduct.GBASE_8S && endpoint.target() == null
                    ? config.source.database : selection.namespace();
            var scope = Names.at(connection, product, scopeName);
            result.put("catalog", product == TargetProduct.GBASE_8S ? scopeName : scope.catalog());
            result.put("schema", product == TargetProduct.GBASE_8S ? null : scope.schema());
            result.put("namespace", selection.namespace());
            if (selection.table() == null) {
                var page = list(connection, scope, endpoint, selection);
                putPage(result, page);
            } else {
                result.put("table", details(connection, scope, endpoint.product(), selection.table()));
            }
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static void limitNetworkWait(Connection connection, TargetProduct product) throws SQLException {
        try {
            connection.setNetworkTimeout(Runnable::run, 5000);
        } catch (SQLFeatureNotSupportedException unsupported) {
            // Use the driver's connection URL timeouts.
        } catch (SQLException failure) {
            // GBase 8s reports unsupported JDBC methods with its own SQLSTATE and error code.
            if (product != TargetProduct.GBASE_8S || failure.getErrorCode() != -79700
                    || !"IX000".equals(failure.getSQLState())) throw failure;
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
            result.put("table", Map.of("name", table.name, "type", type,
                    "columns", columns, "primaryKeys", List.of(Map.of("name", "PRIMARY", "column", table.primaryKey.getFirst(), "position", 1)),
                    "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of()));
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static Map<String,Object> mongoStructure(PipelineConfig config, Selection selection, PipelineConfig.Target endpoint, Map<String,Object> result) {
        var selected = config.sourceTables.getOrDefault(selection.namespace(), List.of());
        result.put("catalog", selection.namespace());
        result.put("namespace", selection.namespace());
        if (endpoint != null && endpoint.metadataSchema.equals(selection.table()))
            throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
        try (var client = io.github.rivomesh.cdc.MongoConnections.open(endpoint == null ? config.source.jdbc.url : endpoint.url,
                endpoint == null ? config.source.username : endpoint.username,
                endpoint == null ? config.source.password : endpoint.password, 10_000)) {
            var database = client.getDatabase(selection.namespace());
            if (selection.table() == null) {
                var names = new TreeSet<String>();
                var filter = endpoint == null ? com.mongodb.client.model.Filters.in("name", selected)
                        : com.mongodb.client.model.Filters.ne("name", endpoint.metadataSchema);
                try (var cursor = database.listCollections(org.bson.BsonDocument.class).filter(filter)
                        .maxTime(5, java.util.concurrent.TimeUnit.SECONDS).iterator()) {
                    while (cursor.hasNext()) {
                        var entry = cursor.next();
                        String name = entry.getString("name").getValue();
                        if ("collection".equals(entry.getString("type").getValue())
                                && io.github.rivomesh.cdc.MongoConnections.applicationCollection(name)
                                && (selection.after() == null || name.compareTo(selection.after()) > 0)) names.add(name);
                        if (names.size() > PAGE_SIZE + 1) names.pollLast();
                    }
                }
                putPage(result, List.copyOf(names));
            } else {
                var item = database.listCollections(org.bson.BsonDocument.class)
                        .filter(com.mongodb.client.model.Filters.eq("name", selection.table()))
                        .maxTime(5, java.util.concurrent.TimeUnit.SECONDS).first();
                if (item == null || !"collection".equals(item.getString("type").getValue()))
                    throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
                result.put("table", Map.of("name", selection.table(), "type", "COLLECTION",
                        "columns", endpoint == null ? List.of(Map.of("name", "_id", "type", "BSON", "nullable", "NO"))
                                : List.of(Map.of("name", "_id", "type", "BSON String", "nullable", "NO"),
                                        Map.of("name", "row", "type", "BSON Document", "nullable", "NO")),
                        "primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", List.of(),
                        "unavailable", List.of("columns", "primaryKeys", "foreignKeys", "constraints", "indexes")));
            }
        }
        result.put("observedAt", Instant.now().toString());
        return result;
    }

    private static Endpoint source(PipelineConfig config) {
        if (MongoSnapshotSource.TYPE.equals(config.effectiveSourceType()))
            return new Endpoint(TargetProduct.MONGODB, config.databases, null, config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList());
        if (PipelineFileSnapshots.selected(config)) {
            var selected = config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
            return new Endpoint(TargetProduct.PROVIDED_FILE, config.databases, null, selected, config.effectiveSourceType());
        }
        TargetProduct product = TargetProduct.valueOf(config.effectiveSourceType());
        List<String> selected = switch (product) {
            case ORACLE -> config.source.oracle.tables;
            case SQLSERVER -> config.source.sqlserver.tables;
            default -> List.of();
        };
        List<String> namespaces = selected.isEmpty() ? config.databases.stream().sorted().toList()
                : selected.stream().map(name -> name.substring(0, name.indexOf('.'))).distinct().sorted().toList();
        if (!config.sourceTables.isEmpty())
            selected = config.sourceTables.entrySet().stream()
                    .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name)).toList();
        return new Endpoint(product, namespaces, null, selected);
    }

    private static Endpoint target(PipelineConfig.Target target) {
        return new Endpoint(target.product, target.routing().namespaces().stream().sorted().toList(), target,
                List.of(), target.providedFile() ? target.productId() : target.product.name());
    }

    private static PipelineConfig.Target analyticalEndpoint(PipelineConfig config, Endpoint endpoint) {
        if (endpoint.target() != null) return endpoint.target();
        var source = new PipelineConfig.Target();
        source.product = endpoint.product();
        source.url = config.source.jdbc.url;
        source.username = config.source.username;
        source.password = config.source.password == null ? "" : config.source.password;
        if (source.product == TargetProduct.HIVE) source.hive = new PipelineConfig.Hive();
        return source;
    }

    private static Connection connect(PipelineConfig config, Endpoint endpoint) throws Exception {
        if (endpoint.target() != null) {
            var target = endpoint.target();
            var connection = JdbcConnections.open(PipelineConfig.driver(target.product), target.url, target.username, target.password);
            try {
                if (target.product.explicitGaussProduct()) GaussTargetProfile.check(connection, target.product);
                if (target.product.mppPostgres()) AnalyticalJdbcProfile.verify(connection, target.product);
                return connection;
            } catch (SQLException | RuntimeException error) {
                try { connection.close(); } catch (SQLException close) { error.addSuppressed(close); }
                throw error;
            }
        }
        var source = config.source;
        return switch (endpoint.product()) {
            case MYSQL -> new SourceSelector(config.source).select(null, "").connect();
            case POLARDB, MARIADB, PERCONA_SERVER, TIDB, OCEANBASE -> CatalogSnapshotSource.open(config);
            case GBASE_8C, GBASE_8S, GREENPLUM, CLOUDBERRY, SAP_HANA -> JdbcConnections.open(PipelineConfig.driver(endpoint.product()),
                    source.jdbc.url, source.username, source.password);
            case POSTGRESQL -> JdbcConnections.open("org.postgresql.Driver", source.postgresql.url, source.username, source.password);
            case ORACLE -> source.oracle.pdb.connect();
            case SQLSERVER -> JdbcConnections.open(SqlServerSinkProfile.DRIVER, source.sqlserver.url, source.username, source.password);
            default -> throw new IllegalArgumentException("STRUCTURE_PROFILE_UNSUPPORTED");
        };
    }

    private record Names(String catalog, String schema, boolean allowMissingCatalog) {
        static Names at(Connection connection, TargetProduct product, String namespace) throws SQLException {
            if (product.mysqlDialect()) return new Names(namespace, null, false);
            if (product == TargetProduct.GBASE_8S) {
                // The SQLI driver publishes the connected database in JDBC's schema field.
                try (var query = connection.createStatement()) {
                    query.setQueryTimeout(5);
                    try (var rows = query.executeQuery("SELECT DBINFO('dbname') FROM systables WHERE tabid=1")) {
                        if (!rows.next() || !namespace.equals(rows.getString(1).strip()))
                            throw new IllegalArgumentException("STRUCTURE_NAMESPACE_NOT_VISIBLE");
                    }
                }
                return new Names(null, namespace, false);
            }
            // These drivers can omit the catalog on rows confined to the connected database.
            return new Names(connection.getCatalog(), namespace,
                    product.gaussFamily() || product == TargetProduct.KINGBASE || product == TargetProduct.GBASE_8C || product == TargetProduct.SAP_HANA);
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
        if (endpoint.product() == TargetProduct.STARROCKS && table.startsWith("_rm_")) return true;
        return endpoint.product() == TargetProduct.GBASE_8S && Gbase8sProfile.reservedReceiptName(table);
    }

    private static List<String> list(Connection connection, Names scope, Endpoint endpoint, Selection selection) throws SQLException {
        if (endpoint.product().mysqlDialect() || endpoint.product() == TargetProduct.POSTGRESQL)
            return orderedTables(connection, endpoint, selection);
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

    private static List<String> orderedTables(Connection connection, Endpoint endpoint, Selection selection) throws SQLException {
        boolean mysql = endpoint.product().mysqlDialect();
        String name = mysql ? "BINARY TABLE_NAME" : "table_name COLLATE \"C\"";
        String namespace = mysql ? "BINARY TABLE_SCHEMA" : "table_schema";
        String sql = "SELECT table_name FROM information_schema.tables WHERE " + namespace + " = ?"
                + (selection.after() == null ? "" : " AND " + name + " > ?")
                + (endpoint.target() == null ? "" : " AND LOWER(table_name) NOT IN (?,?)")
                + " ORDER BY " + name + " LIMIT " + (PAGE_SIZE + 1);
        List<String> page = new ArrayList<>();
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, selection.namespace());
            int index = 2;
            if (selection.after() != null) query.setString(index++, selection.after());
            if (endpoint.target() != null) {
                query.setString(index++, TargetOwnership.TABLE);
                query.setString(index, TargetOwnership.CURRENT_TABLE);
            }
            try (var rows = query.executeQuery()) {
                while (page.size() <= PAGE_SIZE && rows.next()) page.add(rows.getString(1));
            }
        }
        return page;
    }

    private static Map<String,Object> details(Connection connection, Names scope, TargetProduct product, String table) throws SQLException {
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
        if (product == TargetProduct.ORACLE) {
            foreign = oracleForeignKeys(connection, scope.schema(), table);
        } else {
            try (ResultSet rows = metadata.getImportedKeys(scope.catalog(), scope.schema(), table)) {
                while (rows.next()) if (table.equals(rows.getString("FKTABLE_NAME")) && scope.matches(rows, "FKTABLE_CAT", "FKTABLE_SCHEM"))
                    add(foreign, fields(rows, "name", "FK_NAME", "column", "FKCOLUMN_NAME", "position", "KEY_SEQ",
                            "referencedCatalog", "PKTABLE_CAT", "referencedSchema", "PKTABLE_SCHEM",
                            "referencedTable", "PKTABLE_NAME", "referencedColumn", "PKCOLUMN_NAME"));
            } catch (SQLFeatureNotSupportedException unsupported) { unavailable.add("foreignKeys"); }
        }
        if (product == TargetProduct.ORACLE) {
            indexes = oracleIndexes(connection, scope.schema(), table);
        } else try (ResultSet rows = metadata.getIndexInfo(scope.catalog(), scope.schema(), table, false, true)) {
            while (rows.next()) if (rows.getShort("TYPE") != DatabaseMetaData.tableIndexStatistic
                    && table.equals(rows.getString("TABLE_NAME")) && scope.matches(rows, "TABLE_CAT", "TABLE_SCHEM")) {
                var index = fields(rows, "name", "INDEX_NAME", "column", "COLUMN_NAME", "position", "ORDINAL_POSITION",
                        "direction", "ASC_OR_DESC");
                index.put("unique", !rows.getBoolean("NON_UNIQUE"));
                add(indexes, index);
            }
        } catch (SQLFeatureNotSupportedException unsupported) { unavailable.add("indexes"); }
        List<Map<String,Object>> constraints = constraints(connection, scope, product, table, unavailable);
        return Map.of("name", table, "type", type, "columns", columns, "primaryKeys", keys, "foreignKeys", foreign,
                "constraints", constraints, "indexes", indexes, "unavailable", unavailable);
    }

    /** Use the same exact-object metadata reader for task and saved-connection views. */
    public static Map<String,Object> describeConnection(Connection connection, TargetProduct product,
                                                        String catalog, String schema, String table) throws SQLException {
        return details(connection, new Names(product.mysqlDialect() ? catalog : connection.getCatalog(), schema, false),
                product, table);
    }

    private static List<Map<String,Object>> oracleIndexes(Connection connection, String owner, String table)
            throws SQLException {
        String sql = """
                SELECT i.index_name, c.column_name, c.column_position, c.descend,
                       CASE WHEN i.uniqueness='UNIQUE' THEN 1 ELSE 0 END AS is_unique,
                       i.index_type, i.status
                  FROM all_indexes i JOIN all_ind_columns c ON c.index_owner=i.owner
                   AND c.index_name=i.index_name AND c.table_owner=i.table_owner AND c.table_name=i.table_name
                 WHERE i.table_owner=? AND i.table_name=?
                 ORDER BY i.owner, i.index_name, c.column_position
                """;
        var indexes = catalogFields(connection, sql, owner, table, "name", "index_name", "column", "column_name",
                "position", "column_position", "direction", "descend", "unique", "is_unique",
                "nativeType", "index_type", "status", "status");
        for (var index : indexes) index.put("unique", "1".equals(index.get("unique")));
        return indexes;
    }

    private static List<Map<String,Object>> oracleForeignKeys(Connection connection, String owner, String table) throws SQLException {
        // Restrict the dictionary read to the selected table, including the referenced key by position.
        String sql = """
                SELECT f.constraint_name, fc.column_name, fc.position, f.r_owner,
                       p.table_name AS referenced_table, pc.column_name AS referenced_column
                  FROM all_constraints f
                  JOIN all_cons_columns fc ON fc.owner=f.owner AND fc.constraint_name=f.constraint_name
                  LEFT JOIN all_constraints p ON p.owner=f.r_owner AND p.constraint_name=f.r_constraint_name
                  LEFT JOIN all_cons_columns pc ON pc.owner=p.owner AND pc.constraint_name=p.constraint_name
                       AND pc.position=fc.position
                 WHERE f.owner=? AND f.table_name=? AND f.constraint_type='R'
                 ORDER BY f.constraint_name, fc.position
                """;
        return catalogFields(connection, sql, owner, table, "name", "constraint_name", "column", "column_name",
                "position", "position", "referencedSchema", "r_owner",
                "referencedTable", "referenced_table", "referencedColumn", "referenced_column");
    }

    private static List<Map<String,Object>> constraints(Connection connection, Names scope, TargetProduct product, String table,
                                                         List<String> unavailable) throws SQLException {
        String sql = switch (product) {
            case MYSQL, POLARDB, MARIADB, PERCONA_SERVER, TIDB, OCEANBASE, POSTGRESQL, SQLSERVER, GAUSS, OPENGAUSS, GAUSSDB, KINGBASE, GBASE_8C, GREENPLUM, CLOUDBERRY -> """
                    SELECT constraint_name,constraint_type FROM information_schema.table_constraints
                    WHERE table_schema=? AND table_name=? AND constraint_type IN ('CHECK','UNIQUE')
                    ORDER BY constraint_name
                    """;
            case ORACLE, DM -> """
                    SELECT constraint_name,CASE constraint_type WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END AS constraint_type
                    FROM all_constraints WHERE owner=? AND table_name=? AND constraint_type IN ('C','U') ORDER BY constraint_name
                    """;
            case GBASE_8S -> """
                    SELECT c.constrname AS constraint_name,
                        TRIM(CASE c.constrtype WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END) AS constraint_type
                    FROM sysconstraints c JOIN systables t ON t.tabid=c.tabid
                    WHERE DBINFO('dbname')=? AND t.tabname=? AND t.tabid>=100 AND c.constrtype IN ('C','U')
                    ORDER BY c.constrname
                    """;
            default -> null;
        };
        if (sql == null) {
            unavailable.add("constraints");
            return List.of();
        }
        return catalogFields(connection, sql, product.mysqlDialect() ? scope.catalog() : scope.schema(), table,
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
