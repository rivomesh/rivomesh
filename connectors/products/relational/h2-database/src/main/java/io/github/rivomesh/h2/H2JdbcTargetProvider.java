package io.github.rivomesh.h2;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcTableCatalog;
import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** H2 delivery through the shared transactional JDBC engine. */
public final class H2JdbcTargetProvider implements JdbcTargetProvider {
    private static final String ENGINE = "H2_MVSTORE_V1";
    private static final H2Dialect DIALECT = new H2Dialect();

    @Override public Profile profile() {
        return new Profile(H2Connection.PRODUCT, "H2 Database", "H2_TRANSACTIONAL_V1",
                Engine.PROVIDER, "META-INF/rivomesh/h2/logo.png", List.of());
    }

    @Override public String engineId() { return ENGINE; }
    @Override public String jdbcDriver() { return H2Connection.DRIVER; }
    @Override public Map<String, String> observationProperties(int timeoutMillis) {
        return Map.of("QUERY_TIMEOUT", Integer.toString(timeoutMillis));
    }
    @Override public String endpointExample() { return H2Connection.EXAMPLE; }
    @Override public JdbcTargetDialect dialect() { return DIALECT; }
    @Override public TaskProfile taskProfile() {
        return new TaskProfile(Set.of("MYSQL", "POSTGRESQL", H2Connection.PRODUCT),
                Set.of(TaskScope.Mode.SNAPSHOT_ONLY, TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL));
    }

    @Override public Set<String> externalJournalProducts() { return Set.of(H2Connection.PRODUCT); }

    @Override public void validateEndpoint(String endpoint) {
        H2Connection.validate(endpoint);
    }

    @Override public String destinationKey(String endpoint) {
        return H2Connection.destinationKey(endpoint);
    }

    @Override public void validateOptions(Map<String, String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }

    @Override public boolean provesSeparateSource(Connection connection, String sourceProduct) throws SQLException {
        return H2Connection.provesSeparateSource(connection, sourceProduct);
    }

    @Override public Database inspect(Connection connection) throws SQLException {
        H2Connection.requireEngine(connection);
        try (var query = connection.createStatement(); var rows = query.executeQuery("SELECT CURRENT_CATALOG")) {
            if (!rows.next()) throw new SQLException("JDBC_TARGET_IDENTITY_UNAVAILABLE");
            return new Database(rows.getString(1), connection.getMetaData().getDatabaseProductVersion(), H2Connection.identity(connection));
        }
    }

    @Override public List<String> schemas(Connection connection, String after, int limit) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA
                WHERE SCHEMA_NAME > ? AND SCHEMA_NAME <> 'INFORMATION_SCHEMA' ORDER BY SCHEMA_NAME LIMIT ?
                """)) {
            query.setString(1, after == null ? "" : after);
            query.setInt(2, limit);
            return names(query);
        }
    }

    @Override public JdbcTableCatalog tableCatalog() {
        return (connection, page) -> {
            String sql = """
                    SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_SCHEMA = ? AND TABLE_NAME > ? AND TABLE_TYPE = 'BASE TABLE'
                    """ + tableFilter(" IN ", page.included()) + tableFilter(" NOT IN ", page.excluded())
                    + " ORDER BY TABLE_NAME LIMIT ?";
            try (var query = connection.prepareStatement(sql)) {
                query.setString(1, page.namespace());
                query.setString(2, page.after() == null ? "" : page.after());
                int parameter = 3;
                for (String table : page.included()) query.setString(parameter++, table);
                for (String table : page.excluded()) query.setString(parameter++, table);
                query.setInt(parameter, page.limit());
                return names(query);
            }
        };
    }

    private static String tableFilter(String operator, List<String> names) {
        return names.isEmpty() ? "" : " AND TABLE_NAME" + operator
                + "(" + String.join(",", Collections.nCopies(names.size(), "?")) + ")";
    }

    @Override public JdbcPermissionReview.Target permissionReview() {
        return (connection, destination, review) -> review.query(connection, destination.target(), destination.metadataSchema(),
                "TARGET_DDL", "SELECT IS_ADMIN FROM INFORMATION_SCHEMA.USERS WHERE USER_NAME = CURRENT_USER",
                rows -> rows.next() && rows.getBoolean(1)
                        ? new JdbcPermissionReview.Check(destination.target(), destination.metadataSchema(), "TARGET_DDL",
                            JdbcPermissionReview.State.OBSERVED, "H2_ADMIN", null)
                        : JdbcPermissionReview.catalogUnavailable(destination.target(), destination.metadataSchema(), "TARGET_DDL"));
    }

    @Override public void checkReceiptLayout(Connection connection, String schema) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN (?, ?)
                """)) {
            query.setString(1, schema);
            query.setString(2, DIALECT.receiptTableName("job"));
            query.setString(3, DIALECT.receiptTableName("table"));
            try (var rows = query.executeQuery()) {
                rows.next();
                if (rows.getInt(1) == 1) throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
            }
        }
    }

    @Override public String columnType(TableSchema.Column column, String engineType, Map<String, String> options) {
        return engineType;
    }

    private static List<String> names(PreparedStatement query) throws SQLException {
        try (var rows = query.executeQuery()) {
            var result = new ArrayList<String>();
            while (rows.next()) result.add(rows.getString(1));
            return result;
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) { statement.execute(sql); }
    }

    private static String quote(String name) { return "\"" + name.replace("\"", "\"\"") + "\""; }
    private static String name(Relation relation) { return quote(relation.schema()) + "." + quote(relation.name()); }

    private static final class H2Dialect implements JdbcTargetDialect, JdbcTargetDialect.Bootstrap {
        @Override public Bootstrap bootstrap() { return this; }
        @Override public boolean matchesDatabase(Connection connection) throws SQLException {
            return H2Connection.matches(connection);
        }
        @Override public boolean matchesSharedDdlServer(Connection connection) { return false; }
        @Override public String receiptTableName(String role) { return "rm_sink_" + role; }
        @Override public String ownershipTable() { return JdbcOwnershipLayout.CURRENT_TABLE; }
        @Override public void checkOwnershipLayout(Connection connection, String schema) {}
        @Override public void createUnclaimedOwnership(Connection connection, String schema) throws SQLException {
            ensureOwnership(connection, schema);
        }
        @Override public void ensureOwnership(Connection connection, String schema) throws SQLException {
            execute(connection, "CREATE TABLE IF NOT EXISTS " + name(new Relation(schema, ownershipTable()))
                    + JdbcOwnershipLayout.COLUMNS);
        }
        @Override public void createNamespace(Connection connection, String schema) throws SQLException {
            execute(connection, "CREATE SCHEMA IF NOT EXISTS " + quote(schema));
        }
        @Override public void createCheckpointTables(Connection connection, String schema) throws SQLException {
            execute(connection, "CREATE TABLE IF NOT EXISTS " + name(new Relation(schema, receiptTableName("job"))) + """
                    (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,
                     fingerprint VARCHAR(64) NOT NULL, generation VARCHAR(128) NOT NULL, epoch BIGINT NOT NULL,
                     stream_seq BIGINT NOT NULL, transaction_id VARCHAR(512), transaction_hash VARCHAR(64),
                     PRIMARY KEY(pipeline_id,subscription_id))
                    """);
            execute(connection, "CREATE TABLE IF NOT EXISTS " + name(new Relation(schema, receiptTableName("table"))) + """
                    (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL, table_id VARCHAR(64) NOT NULL,
                     schema_version INTEGER NOT NULL, schema_hash VARCHAR(64) NOT NULL, snapshot_id VARCHAR(36),
                     snapshot_state VARCHAR(16), next_part INTEGER NOT NULL, row_count BIGINT NOT NULL, last_part_hash VARCHAR(64),
                     PRIMARY KEY(pipeline_id,subscription_id,table_id))
                    """);
        }
        @Override public void createTable(Connection connection, Relation relation, String definition) throws SQLException {
            execute(connection, "CREATE TABLE IF NOT EXISTS " + name(relation) + " (" + definition + ")");
        }
        @Override public void createIndex(Connection connection, Relation relation, String index, List<String> columns, boolean unique)
                throws SQLException {
            var keys = columns.stream().map(H2JdbcTargetProvider::quote).toList();
            execute(connection, "CREATE " + (unique ? "UNIQUE " : "") + "INDEX " + quote(relation.schema()) + "." + quote(index)
                    + " ON " + name(relation) + " (" + String.join(",", keys) + ")");
        }
        @Override public boolean supportsExistingBusinessStructure() { return false; }
        @Override public boolean supportsRecoveryReceipts() { return false; }
        @Override public boolean supportsFailureReview() { return false; }
        @Override public boolean supportsExistingBaseline() { return false; }
        @Override public String nativeColumnType(TableSchema.Column column) {
            return switch (column.type) {
                case BYTES, GEOMETRY -> "BINARY VARYING";
                case JSON, TIME -> "CHARACTER VARYING";
                case STRING -> column.length <= 0 || column.length > 4000 ? "CLOB" : null;
                default -> null;
            };
        }
        @Override public Boolean nativeColumnMatches(TableSchema.Column column, int jdbcType, String typeName, int scale) {
            return switch (column.type) {
                case JSON, TIME -> jdbcType == Types.VARCHAR;
                case STRING -> jdbcType == Types.CLOB ? Boolean.TRUE : null;
                default -> null;
            };
        }
        @Override public boolean bindNative(PreparedStatement statement, int parameter, TableSchema.Column column, String value)
                throws SQLException {
            if (column.type != TableSchema.Type.JSON && column.type != TableSchema.Type.TIME) return false;
            statement.setString(parameter, value);
            return true;
        }
        @Override public Cell readNative(ResultSet result, int column, TableSchema.Column definition) throws SQLException {
            return definition.type == TableSchema.Type.TIME ? Cell.value(result.getString(column)) : null;
        }
        @Override public boolean allowsKeyOnlyBeforeImage(TableSchema table) { return false; }
        @Override public Map<String, String> checkpointConnectionProperties() { return Map.of(); }
        @Override public String databaseTime(Connection connection) { throw unsupported(); }
        @Override public void boundRecoveryLocks(Connection connection) {}
        @Override public void prepareUniqueReview(Connection connection, long maximumMillis, boolean modifying) { throw unsupported(); }
        @Override public void verifyUniqueReviewRelation(Connection connection, String schema, String table) { throw unsupported(); }
        @Override public JdbcTargetSchemaChanges schemaChanges() { throw unsupported(); }
        @Override public void prepareBaseline(Connection connection) { throw unsupported(); }
        @Override public void checkBaselineTable(Connection connection, String schema, String table) { throw unsupported(); }
        private static UnsupportedOperationException unsupported() {
            return new UnsupportedOperationException("JDBC_TARGET_MAINTENANCE_UNSUPPORTED");
        }
    }
}
