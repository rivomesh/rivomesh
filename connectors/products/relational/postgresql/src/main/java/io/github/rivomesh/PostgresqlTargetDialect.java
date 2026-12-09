package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.PostgresTargetMaintenance;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.SQLTransactionRollbackException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

final class PostgresqlTargetDialect implements JdbcTargetDialect {
    static final PostgresqlTargetDialect INSTANCE = new PostgresqlTargetDialect();

    private static final int MAX_VARCHAR_LENGTH = 10_485_760;

    private PostgresqlTargetDialect() {}

    @Override public Bootstrap bootstrap() { return PostgresqlTargetBootstrap.INSTANCE; }

    @Override public boolean checkBusinessDependencies(Connection connection, Relation relation,
                                                       boolean approvedForeignKeys, String verifiedWriterTrigger)
            throws SQLException {
        if (!approvedForeignKeys) {
            try (ResultSet keys = connection.getMetaData().getImportedKeys(
                    connection.getCatalog(), relation.schema(), relation.name())) {
                if (keys.next()) throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
            }
        }
        String query = "SELECT 1 FROM information_schema.triggers WHERE event_object_schema=? AND event_object_table=?"
                + (verifiedWriterTrigger == null ? "" : " AND trigger_name<>?") + " LIMIT 1";
        try (PreparedStatement check = connection.prepareStatement(query)) {
            check.setString(1, relation.schema());
            check.setString(2, relation.name());
            if (verifiedWriterTrigger != null) check.setString(3, verifiedWriterTrigger);
            try (ResultSet triggers = check.executeQuery()) {
                if (triggers.next()) throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
            }
        }
        return true;
    }

    @Override public boolean matchesDatabase(Connection connection) throws SQLException {
        return connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT).contains("postgresql");
    }

    @Override public boolean matchesSharedDdlServer(Connection connection) throws SQLException {
        return "PostgreSQL".equals(connection.getMetaData().getDatabaseProductName());
    }

    @Override public String receiptTableName(String role) {
        return PostgresqlTargetProtocol.receiptName(role);
    }

    @Override public String ownershipTable() {
        return JdbcOwnershipLayout.CURRENT_TABLE;
    }

    @Override public void checkOwnershipLayout(Connection connection, String schema) throws SQLException {
        PostgresRelationCatalog.requireOwnershipLayout(connection, schema, PostgresRelationCatalog.rowSecurity(false),
                JdbcOwnershipLayout.LEGACY_TABLE, JdbcOwnershipLayout.CURRENT_TABLE);
    }

    @Override public void createUnclaimedOwnership(Connection connection, String schema) throws SQLException {
        if (connection.getAutoCommit() || !matchesSharedDdlServer(connection))
            throw new IllegalStateException("ADOPTION_TARGET_PROFILE_UNSUPPORTED");
        checkOwnershipLayout(connection, schema);
        createOwnership(connection, schema, false);
    }

    @Override public void ensureOwnership(Connection connection, String schema) throws SQLException {
        checkOwnershipLayout(connection, schema);
        try {
            createOwnership(connection, schema, true);
        } catch (SQLException failure) {
            String state = failure.getSQLState();
            if ("42P07".equals(state) || "42710".equals(state) || "23505".equals(state))
                throw new SQLTransactionRollbackException("TARGET_OWNERSHIP_CATALOG_RETRY", "40001", failure);
            throw failure;
        }
    }

    private void createOwnership(Connection connection, String schema, boolean ifMissing) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE " + (ifMissing ? "IF NOT EXISTS " : "") + PostgresqlTargetProtocol.quote(schema)
                    + "." + PostgresqlTargetProtocol.quote(ownershipTable()) + JdbcOwnershipLayout.COLUMNS);
        }
    }

    @Override public boolean supportsExistingBusinessStructure() { return true; }

    @Override public boolean supportsRecoveryReceipts() { return true; }

    @Override public boolean supportsFailureReview() { return true; }

    @Override public boolean supportsExistingBaseline() { return true; }

    private static boolean textArray(TableSchema.Column column) {
        return "GAUSSDB_TEXT_ARRAY".equals(column.sourceType);
    }

    @Override public String nativeColumnType(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "BOOLEAN";
            case INT64 -> "BIGINT";
            case UINT64 -> "DECIMAL(20,0)";
            case DECIMAL -> decimalType(column);
            case FLOAT32 -> "REAL";
            case FLOAT64 -> "DOUBLE PRECISION";
            case BYTES, GEOMETRY -> "BYTEA";
            case STRING -> stringType(column);
            case DATE -> "DATE";
            case DATETIME, TIMESTAMP -> "TIMESTAMP(6)";
            case TIME -> PostgresClock.isColumn(column) ? "TIME(6)" : "INTERVAL";
            case JSON -> "JSONB";
        };
    }

    private static String decimalType(TableSchema.Column column) {
        if (column.precision < 1 || column.precision > 1000 || column.scale < 0 || column.scale > column.precision)
            throw new IllegalArgumentException("DECIMAL_RANGE_INVALID");
        return "DECIMAL(" + column.precision + "," + column.scale + ")";
    }

    private static String stringType(TableSchema.Column column) {
        if (textArray(column)) return "TEXT[]";
        if (column.sourceType != null && Set.of("GAUSSDB_VARCHAR_BYTE_LENGTH", "GAUSSDB_VARCHAR_CHARACTER_LENGTH",
                "GAUSSDB_CLOB").contains(column.sourceType)) {
            if (column.length < 0 || column.length > MAX_VARCHAR_LENGTH)
                throw new IllegalArgumentException("GAUSSDB_CHARACTER_LENGTH_UNSUPPORTED");
            return column.length == 0 ? "TEXT" : "VARCHAR(" + column.length + ")";
        }
        return column.length > 0 && column.length <= 4000 ? "VARCHAR(" + column.length + ")" : "TEXT";
    }

    @Override public Boolean nativeColumnMatches(TableSchema.Column column, int jdbcType, String typeName, int scale) {
        if (column.type == TableSchema.Type.STRING && textArray(column))
            return jdbcType == Types.ARRAY
                    && Set.of("_text", "text[]", "pg_catalog._text", "\"pg_catalog\".\"_text\"").contains(typeName);
        if (PostgresClock.isColumn(column)) return jdbcType == Types.TIME && typeName.equals("time") && scale == 6;
        return null;
    }

    @Override public boolean bindNative(PreparedStatement statement, int parameter, TableSchema.Column column,
                                        String value) throws SQLException {
        if (textArray(column) || column.type == TableSchema.Type.TIME) {
            statement.setObject(parameter, value, Types.OTHER);
            return true;
        }
        switch (column.type) {
            case DATE -> {
                if (PostgresDate.isColumn(column)) statement.setObject(parameter, LocalDate.parse(value));
                else statement.setDate(parameter, java.sql.Date.valueOf(value));
            }
            case TIMESTAMP, DATETIME -> {
                if (PostgresTimestamp.isColumn(column)) statement.setObject(parameter, PostgresTimestamp.nativeLocalTime(value));
                else if (column.type == TableSchema.Type.DATETIME && "DATE".equals(column.sourceType))
                    statement.setObject(parameter, LocalDateTime.parse(value.replace(' ', 'T')));
                else statement.setTimestamp(parameter, Timestamp.valueOf(value));
            }
            default -> { return false; }
        }
        return true;
    }

    @Override public String comparisonProjection(TableSchema.Column column, String identifier) {
        return PostgresTargetMaintenance.comparisonProjection(column, identifier);
    }

    @Override public Cell readNative(ResultSet result, int column, TableSchema.Column definition) throws SQLException {
        if (PostgresClock.isColumn(definition)) {
            var micros = result.getBigDecimal(column);
            return Cell.value(micros == null ? null : clockText(micros.longValueExact()));
        }
        if (PostgresDate.isColumn(definition)) {
            var value = result.getObject(column, LocalDate.class);
            return Cell.value(value == null ? null : value.toString());
        }
        if (PostgresTimestamp.isColumn(definition)
                || definition.type == TableSchema.Type.DATETIME && "DATE".equals(definition.sourceType)) {
            var value = result.getObject(column, LocalDateTime.class);
            if (value == null) return Cell.value(null);
            return Cell.value(PostgresTimestamp.isColumn(definition)
                    ? PostgresTimestamp.formatNative(value) : value.toString().replace('T', ' '));
        }
        return null;
    }

    private static String clockText(long micros) {
        if (micros < 0 || micros > 86_400_000_000L)
            throw new IllegalArgumentException("POSTGRESQL_TIME_OUT_OF_RANGE");
        long seconds = micros / 1_000_000;
        return String.format(Locale.ROOT, "%02d:%02d:%02d.%06d",
                seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000);
    }

    @Override public boolean allowsKeyOnlyBeforeImage(TableSchema table) {
        return "GAUSSDB".equals(table.sourceEngine) && !table.primaryKey.isEmpty()
                && "true".equals(table.properties.get(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY));
    }

    @Override public Map<String, String> checkpointConnectionProperties() {
        return Map.of("connectTimeout", "4", "socketTimeout", "5");
    }

    @Override public String databaseTime(Connection connection) throws SQLException {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT clock_timestamp()")) {
            return rows.next() ? rows.getTimestamp(1).toInstant().toString() : null;
        }
    }

    @Override public void boundRecoveryLocks(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("SET LOCAL lock_timeout = '20s'");
        }
    }

    @Override public void prepareUniqueReview(Connection connection, long maximumMillis, boolean modifying)
            throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("SET LOCAL search_path TO pg_catalog");
            statement.execute("SET LOCAL row_security TO off");
            if (!modifying) statement.execute("SET LOCAL lock_timeout TO '2s'");
            statement.execute("SET LOCAL statement_timeout TO " + maximumMillis);
            if (modifying) {
                statement.execute("SET LOCAL idle_in_transaction_session_timeout TO " + maximumMillis);
                statement.execute("SET LOCAL lock_timeout TO '2s'");
            }
        }
    }

    @Override public void verifyUniqueReviewRelation(Connection connection, String schema, String table)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity
                       AND NOT r.relispartition AND NOT r.relhassubclass
                       AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=r.oid)
                  FROM pg_catalog.pg_class r
                  JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """)) {
            query.setString(1, schema);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1))
                    throw new IllegalStateException("UNIQUE_REVIEW_RELATION_REQUIRES_PLAN");
            }
        }
    }

    @Override public io.github.rivomesh.api.JdbcTargetSchemaChanges schemaChanges() {
        return PostgresqlTargetSchemaChanges.INSTANCE;
    }

    @Override public void prepareBaseline(Connection connection) throws SQLException {
        try (var session = connection.createStatement()) {
            session.execute("SET LOCAL statement_timeout = '10min'");
            session.execute("SET LOCAL lock_timeout = '20s'");
            session.execute("SET LOCAL row_security = off");
        }
    }

    @Override public void checkBaselineTable(Connection connection, String schema, String table) throws SQLException {
        PostgresRelationCatalog.requirePlainBaselineTable(connection, schema, table, false);
    }
}
