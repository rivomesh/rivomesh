package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresClock;
import io.github.rivomesh.api.JdbcLegacyWriter;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.JdbcTableCatalog;
import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogDialect;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationSql;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/** InnoDB and catalog metadata used by the legacy MySQL-wire target layout. */
public final class MysqlTargetCatalog implements JdbcLegacyWriter, ReplicationProfile.RowChangeTarget {
    private static final ExistingTables EXISTING_TABLES = new ExistingTables() {
        @Override public boolean verifiedBaseline(String product, String sourceProduct) {
            return "MYSQL".equals(product) && "MYSQL".equals(sourceProduct);
        }

        @Override public boolean supportsRecoveryReceipts(String product) { return "MYSQL".equals(product); }
        @Override public boolean supportsExistingStructure(String product) { return "MYSQL".equals(product); }
        @Override public boolean readsCivilDateLocally(String product) { return "MYSQL".equals(product); }
        @Override public boolean lockBaselineRows(String product) { return "MYSQL".equals(product); }
        @Override public String baselineRowLock() { return " FOR UPDATE"; }

        @Override public void boundRecoveryLocks(Connection connection, String product) throws SQLException {
            if (!"MYSQL".equals(product)) return;
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET SESSION innodb_lock_wait_timeout = 20");
                statement.execute("SET SESSION lock_wait_timeout = 20");
            }
        }

        @Override public void requireBaselineServer(Connection connection) throws SQLException {
            MysqlExistingBaseline.requireServer(connection);
        }

        @Override public void requireBaselineTable(Connection connection, String namespace, String table) throws SQLException {
            MysqlExistingBaseline.requirePlainTable(connection, namespace, table);
        }

        @Override public long lockAndCount(Connection connection, String table, String key, RepairConnectionGuard guard) throws Exception {
            return MysqlExistingBaseline.lockAndCount(connection, table, key, guard);
        }
    };

    @Override public ExistingTables existingTables() { return EXISTING_TABLES; }

    @Override public String family() { return "MYSQL_WIRE_V1"; }

    @Override public String driver() { return "com.mysql.cj.jdbc.Driver"; }

    @Override public boolean qualifiedPlacement(String product) { return "MYSQL".equals(product); }

    @Override public String endpointPrefix() { return "jdbc:mysql://"; }

    @Override public Integer defaultPort() { return 3306; }

    @Override public io.github.rivomesh.api.AnalyticalCatalog.Projection postgresProjection(String nativeType) {
        return io.github.rivomesh.api.AnalyticalCatalog.mysqlProjection(nativeType);
    }

    @Override public int routedIdentifierBytes(String product) { return "MYSQL".equals(product) ? 64 : 0; }

    @Override public boolean matchesDatabaseProduct(String metadataName) { return metadataName.contains("mysql"); }

    @Override public boolean qualifiesWithSessionInspection(String product) {
        return MysqlVariantProfile.known(product);
    }

    @Override public void inspectWriterSession(Connection connection, String product) throws SQLException {
        if (!qualifiesWithSessionInspection(product)) return;
        MysqlVariantProfile.verify(connection, product);
        MysqlVariantProfile.configureWriter(connection, product);
    }

    @Override public String observeWritableEndpoint(Connection connection, String product) throws SQLException {
        String version = MysqlVariantProfile.verify(connection, product);
        MysqlVariantProfile.requireWritableEndpoint(connection, product);
        return version;
    }

    @Override public boolean requiresRepairVisibility(String product) { return "MYSQL".equals(product); }

    @Override public void requireRepairVisibility(Connection connection) throws SQLException {
        MysqlMetadataVisibility.requireRepairVisibility(connection);
    }

    @Override public CatalogDialect catalogDialect() {
        return MysqlBrowseDialect.INSTANCE;
    }

    @Override public String catalogReadOnlyTransaction(Connection connection, String product) throws SQLException {
        var profile = MysqlVariantProfile.rules(product);
        if (profile != null) {
            MysqlVariantProfile.verify(connection, product);
            if (!profile.readOnlySnapshotTransaction()) return null;
        }
        return "START TRANSACTION READ ONLY";
    }

    @Override public List<String> previewColumnFilters() { return List.of("FIND_IN_SET('select', privileges) > 0"); }

    @Override public boolean catalogNamespace() { return true; }

    @Override public boolean sameServer(String first, String second) {
        return JdbcOlapSnapshotSource.sameEndpoint(first, second);
    }

    @Override public JdbcTableCatalog catalogTables() { return MysqlTargetCatalog::tables; }

    private static List<String> tables(Connection connection, JdbcTableCatalog.Page request) throws SQLException {
        var filters = new ArrayList<>(List.of("BINARY TABLE_SCHEMA = ?"));
        if (request.after() != null) filters.add("BINARY TABLE_NAME > ?");
        if (!request.excluded().isEmpty()) filters.add("LOWER(table_name) NOT IN ("
                + String.join(",", Collections.nCopies(request.excluded().size(), "?")) + ")");
        String sql = "SELECT table_name FROM information_schema.tables WHERE " + String.join(" AND ", filters)
                + " ORDER BY BINARY TABLE_NAME LIMIT " + request.limit();
        List<String> page = new ArrayList<>();
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setString(1, request.namespace());
            int index = 2;
            if (request.after() != null) query.setString(index++, request.after());
            for (String excluded : request.excluded()) query.setString(index++, excluded);
            try (var rows = query.executeQuery()) {
                while (page.size() < request.limit() && rows.next()) page.add(rows.getString(1));
            }
        }
        return page;
    }

    @Override public String projectedSchema(String schema) { return "public"; }

    @Override public RelationSql relationSql() {
        return new RelationSql("""
                SELECT t.TABLE_COMMENT,v.VIEW_DEFINITION
                FROM information_schema.TABLES t
                LEFT JOIN information_schema.VIEWS v ON BINARY t.TABLE_SCHEMA=BINARY v.TABLE_SCHEMA
                    AND BINARY t.TABLE_NAME=BINARY v.TABLE_NAME
                WHERE BINARY t.TABLE_SCHEMA=BINARY ? AND BINARY t.TABLE_NAME=BINARY ?
                """, """
                SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION,IS_NULLABLE,COLUMN_COMMENT,COLUMN_DEFAULT,
                       NULLIF(GENERATION_EXPRESSION,''),EXTRA
                FROM information_schema.COLUMNS
                WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?
                ORDER BY ORDINAL_POSITION
                """);
    }

    @Override public int fetchSize() { return Integer.MIN_VALUE; }

    @Override public Cell read(ResultSet result, int position, TableSchema.Column column) throws SQLException {
        return switch (column.type) {
            case TIME -> Cell.value(result.getString(position));
            case BOOLEAN -> {
                String value = result.getString(position);
                yield Cell.value(value == null ? null : value.toLowerCase(Locale.ROOT));
            }
            default -> null;
        };
    }

    @Override public String quote(String identifier) {
        if (identifier == null || identifier.isEmpty() || identifier.indexOf(0) >= 0
                || identifier.getBytes(StandardCharsets.UTF_8).length > 64)
            throw new IllegalArgumentException("TARGET_IDENTIFIER_INVALID");
        return quoteOwnedIdentifier(identifier);
    }

    @Override public String quoteOwnedIdentifier(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    @Override public boolean baseTableExists(Connection connection, String namespace, String table) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE' LIMIT 1")) {
            query.setString(1, namespace);
            query.setString(2, table);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    @Override public boolean duplicateKey(SQLException failure) { return failure.getErrorCode() == 1062; }

    @Override public String createNamespace(String identifier) {
        return "CREATE DATABASE IF NOT EXISTS " + identifier;
    }

    @Override public String payloadType() { return "LONGTEXT"; }

    @Override public String columnType(TableSchema.Column column) {
        return switch (column.type) {
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case BYTES, GEOMETRY -> "RAW".equals(column.sourceType) ? "VARBINARY(" + column.length + ")" : "LONGBLOB";
            case STRING -> column.length > 0 && column.length <= 4000 ? null : payloadType();
            case DATETIME, TIMESTAMP -> "DATETIME(6)";
            case TIME -> "TIME(6)";
            case JSON -> "JSON";
            default -> null;
        };
    }

    @Override public String clockProjection(String identifier) {
        return "CAST(" + identifier + " AS CHAR)";
    }

    @Override public String tableStorage(String collation) {
        return " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=" + (collation == null ? "utf8mb4_bin" : collation);
    }

    @Override public void requireTransactionalReceipts(Connection connection, String catalog, List<String> tables,
                                                       String failure) throws SQLException {
        String parameters = String.join(",", Collections.nCopies(tables.size(), "?"));
        try (var query = connection.prepareStatement(
                "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (" + parameters + ")")) {
            query.setString(1, catalog);
            for (int i = 0; i < tables.size(); i++) query.setString(i + 2, tables.get(i));
            try (var rows = query.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    count++;
                    if (!"InnoDB".equalsIgnoreCase(rows.getString(1))) throw new IllegalStateException(failure);
                }
                if (count != tables.size()) throw new IllegalStateException("SINK_METADATA_TABLES_MISSING");
            }
        }
    }

    @Override public void requireTransactionalTable(Connection connection, String catalog, String table, String failure) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
            query.setString(1, catalog);
            query.setString(2, table);
            try (var row = query.executeQuery()) {
                if (!row.next() || !"InnoDB".equalsIgnoreCase(row.getString(1)))
                    throw new IllegalStateException(failure);
            }
        }
    }

    @Override public Boolean matchesColumn(Connection connection, String catalog, String table, TableSchema.Column column,
                                           int type, String typeName) throws SQLException {
        return switch (column.type) {
            case BOOLEAN -> type == Types.BOOLEAN || type == Types.BIT || type == Types.TINYINT;
            case JSON -> "json".equals(typeName);
            case DATETIME, TIMESTAMP -> type == Types.TIMESTAMP
                    && temporalPrecision(connection, catalog, table, column.name) >= 6
                    && (!CivilDateTime.isLegacySecondPrecision(column) || "datetime".equals(typeName));
            case TIME -> type == Types.TIME && (!PostgresClock.isColumn(column)
                    || "time".equals(typeName) && temporalPrecision(connection, catalog, table, column.name) == 6);
            default -> null;
        };
    }

    @Override public boolean bind(PreparedStatement statement, int position, TableSchema.Column column, String value)
            throws SQLException {
        if (column.type != TableSchema.Type.JSON && column.type != TableSchema.Type.TIME) return false;
        statement.setString(position, value);
        return true;
    }

    private int temporalPrecision(Connection connection, String catalog, String table, String column) throws SQLException {
        // Connector/J reports numeric scale rather than DATETIME fractional precision in result metadata.
        try (var query = connection.prepareStatement("SELECT DATETIME_PRECISION FROM information_schema.COLUMNS "
                + "WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?")) {
            query.setString(1, catalog);
            query.setString(2, table);
            query.setString(3, column);
            try (var row = query.executeQuery()) {
                return row.next() ? row.getInt(1) : -1;
            }
        }
    }
}
