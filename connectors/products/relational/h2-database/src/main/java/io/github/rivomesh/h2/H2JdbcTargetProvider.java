package io.github.rivomesh.h2;

import io.github.rivomesh.api.CreateOnlyJdbcDialect;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.CatalogJdbcTargetProvider;
import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** H2 delivery through the shared transactional JDBC engine. */
public final class H2JdbcTargetProvider extends CatalogJdbcTargetProvider implements io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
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

    @Override protected String schemaCatalog() { return "INFORMATION_SCHEMA.SCHEMATA"; }
    @Override protected String tableCatalogSql() { return "INFORMATION_SCHEMA.TABLES"; }

    @Override public JdbcPermissionReview.Target permissionReview() {
        return (connection, destination, review) -> review.query(connection, destination.target(), destination.metadataSchema(),
                "TARGET_DDL", "SELECT IS_ADMIN FROM INFORMATION_SCHEMA.USERS WHERE USER_NAME = CURRENT_USER",
                rows -> rows.next() && rows.getBoolean(1)
                        ? new JdbcPermissionReview.Check(destination.target(), destination.metadataSchema(), "TARGET_DDL",
                            JdbcPermissionReview.State.OBSERVED, "H2_ADMIN", null)
                        : JdbcPermissionReview.catalogUnavailable(destination.target(), destination.metadataSchema(), "TARGET_DDL"));
    }

    private static final class H2Dialect extends CreateOnlyJdbcDialect {
        @Override public boolean matchesDatabase(Connection connection) throws SQLException {
            return H2Connection.matches(connection);
        }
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
    }
}
