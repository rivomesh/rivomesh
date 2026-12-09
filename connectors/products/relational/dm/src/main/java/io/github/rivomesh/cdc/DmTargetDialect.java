package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcSqlTarget;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

import java.util.Map;

/** Native DM8 row, catalog and conversion rules. */
public final class DmTargetDialect implements JdbcSqlTarget {
    public static final DmTargetDialect INSTANCE = new DmTargetDialect();

    private DmTargetDialect() {}

    @Override public FreshReceiptLayout freshReceiptLayout() { return FRESH; }

    private static final FreshReceiptLayout FRESH = new FreshReceiptLayout() {
        @Override public boolean select(Connection connection, String metadata, ReceiptIdentity identity,
                                        java.util.Set<String> destinations) throws SQLException {
            return DmTargetFreshLayout.select(connection, metadata, identity, destinations);
        }

        @Override public void checkLegacyLayout(Connection connection, String metadata, Iterable<String> destinations) {
            DmTargetLayoutAdmission.requireWriterLayout(connection, metadata, destinations);
        }

        @Override public void checkOwnership(Connection connection, String schema, boolean fresh) throws SQLException {
            if (fresh) DmTargetFreshLayout.requireOwnership(connection, schema);
            else DmTargetLayoutAdmission.requireOwnershipLayout(connection, schema);
        }

        @Override public boolean markerVisible(Connection connection, String schema, String marker) throws SQLException {
            return DmTargetLayoutAdmission.markerVisible(connection, schema, marker);
        }

        @Override public String originColumn() { return DmTargetFreshLayout.ORIGIN_COLUMN; }

        @Override public List<String> receiptNames() { return DmTargetLayoutAdmission.RECEIPT_NAMES; }
    };

    @Override public String timeComparisonSeconds(String identifier) {
        return "(EXTRACT(DAY FROM " + identifier + ")*86400+EXTRACT(HOUR FROM " + identifier
                + ")*3600+EXTRACT(MINUTE FROM " + identifier + ")*60+EXTRACT(SECOND FROM " + identifier + "))";
    }

    @Override public boolean supportsTableRouting() { return true; }

    @Override public String structureConstraintsSql() {
        return """
                SELECT constraint_name,CASE constraint_type WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END AS constraint_type
                FROM all_constraints WHERE owner=? AND table_name=? AND constraint_type IN ('C','U') ORDER BY constraint_name
                """;
    }

    @Override public boolean precreatesBaselineOwnership() { return true; }
    @Override public void requireBaselineEngine(Connection connection) throws SQLException, SyncFailure {
        DmExistingBaseline.requireServer(connection);
    }
    @Override public void lockBaselineTable(Connection connection, String table, String qualified) throws SQLException, SyncFailure {
        DmExistingBaseline.lockTable(connection, qualified);
    }
    @Override public void verifyBaselineRelation(Connection connection, String schema, String table) throws SQLException, SyncFailure {
        DmExistingBaseline.requirePlainTable(connection, schema, table, true);
    }
    @Override public void verifyBaselineControlTable(Connection connection, String schema, String table, String qualified)
            throws SQLException, SyncFailure {
        DmExistingBaseline.lockTable(connection, qualified);
        DmExistingBaseline.requirePlainTable(connection, schema, table, false);
    }

    @Override public boolean matches(Connection connection) throws SQLException { return DmProfile.product(connection); }
    @Override public boolean schemaExists(Connection connection, String schema) throws SQLException {
        return DmProfile.schemaExists(connection, schema);
    }
    @Override public boolean tableExists(Connection connection, String schema, String table) throws SQLException {
        return DmProfile.tableExists(connection, schema, table);
    }
    @Override public boolean checkBusinessTriggers(Connection connection, String schema, String table, String writerTrigger)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM ALL_TRIGGERS WHERE TABLE_OWNER=? AND TABLE_NAME=?")) {
            query.setString(1, schema);
            query.setString(2, table);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
            }
        }
        return true;
    }

    @Override public String columnType(TableSchema.Column column) { return DmStorage.type(column); }
    @Override public String receiptTableName(String logicalName) { return "rm3_sink_" + logicalName; }
    @Override public String ownershipTable() { return JdbcOwnershipLayout.LEGACY_TABLE; }
    @Override public String createSql(String sql) { return sql.replaceFirst("^CREATE TABLE IF NOT EXISTS ", "CREATE TABLE "); }
    @Override public String updateLock() { return " FOR UPDATE"; }
    @Override public String firstRowQuery(String qualifiedTable) { return "SELECT 1 FROM " + qualifiedTable + " LIMIT 1"; }
    @Override public boolean qualifyIndexName() { return true; }
    @Override public boolean duplicateKey(SQLException failure) { return DmProfile.unique(failure); }
    @Override public boolean retryCreate(SQLException failure, String query) {
        return failure.getErrorCode() == -2124 && !query.startsWith("CREATE INDEX ") && !query.startsWith("CREATE UNIQUE INDEX ");
    }

    @Override public String projectionPreviewKey() { return "dmStoragePlans"; }
    @Override public Map<String, String> projectionPreview(TableSchema table, boolean acknowledgeTextConversions) {
        return DmStorage.plan(table, acknowledgeTextConversions);
    }

    @Override public Boolean nativeColumnMatches(Connection connection, String schema, String table, TableSchema.Column column,
                                                 ResultSetMetaData metadata, int index, String typeName) throws SQLException {
        int jdbcType = metadata.getColumnType(index);
        return switch (column.type) {
            case DECIMAL -> DmStorage.textDecimal(column)
                    ? jdbcType == Types.VARCHAR && metadata.getPrecision(index) >= column.precision + 3 : null;
            case STRING -> jdbcType == Types.CLOB || jdbcType == Types.VARCHAR && column.length > 0
                    && DmProfile.characterCapacity(connection, schema, table, column.name) >= column.length;
            case BYTES, GEOMETRY -> jdbcType == Types.BLOB || column.length > 0 && metadata.getPrecision(index) >= column.length
                    && (jdbcType == Types.BINARY || jdbcType == Types.VARBINARY || jdbcType == Types.LONGVARBINARY);
            case JSON -> typeName.equals("jsonb") || jdbcType == Types.CLOB;
            case DATE -> jdbcType == Types.DATE || jdbcType == Types.TIMESTAMP;
            case TIME -> typeName.equals("interval day to second")
                    && metadata.getPrecision(index) >= 2 && metadata.getScale(index) >= 6;
            default -> null;
        };
    }

    @Override public boolean readAsLongText(TableSchema.Column column) { return DmStorage.textDecimal(column); }

    @Override public boolean bindNative(PreparedStatement statement, int index, TableSchema.Column column, String value)
            throws SQLException {
        if (DmStorage.textDecimal(column)) {
            statement.setString(index, new BigDecimal(value).setScale(column.scale, RoundingMode.UNNECESSARY).toPlainString());
            return true;
        }
        if (column.type == TableSchema.Type.TIME) {
            statement.setString(index, DmStorage.interval(value));
            return true;
        }
        return false;
    }
    @Override public boolean bindAsText(TableSchema.Type type) { return type == TableSchema.Type.JSON; }
}
