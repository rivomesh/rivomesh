package io.github.rivomesh.hana;

import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.TableSchema;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.*;

/** Single tenant, fresh tables, transactional JDBC receipts. */
public final class HanaTargetProvider extends CatalogJdbcTargetProvider implements io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    private static final Dialect DIALECT = new Dialect();

    @Override public Profile profile() {
        return new Profile(HanaProvider.PRODUCT, "SAP HANA", "HANA_TRANSACTIONAL_V1", Engine.PROVIDER, null, List.of());
    }
    @Override public String engineId() { return "HANA_NATIVE_V1"; }
    @Override public String jdbcDriver() { return HanaProvider.DRIVER; }
    @Override public String endpointExample() { return "jdbc:sap://hana.example:30015"; }
    @Override public JdbcTargetDialect dialect() { return DIALECT; }
    @Override public TaskProfile taskProfile() {
        return new TaskProfile(Set.of("MYSQL", "POSTGRESQL", HanaProvider.PRODUCT),
                Set.of(TaskScope.Mode.SNAPSHOT_ONLY, TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL));
    }
    @Override public void validateOptions(Map<String,String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }
    @Override public void validateEndpoint(String endpoint) { destinationKey(endpoint); }
    @Override public String destinationKey(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("jdbc:sap://"))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
        URI uri;
        try { uri = URI.create(endpoint.substring(5)); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("TARGET_URL_INVALID"); }
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null
                || (uri.getRawQuery() != null && !"encrypt=true".equalsIgnoreCase(uri.getRawQuery()))
                || uri.getPort() < 1 || uri.getPort() > 65535 || !Set.of("","/").contains(uri.getRawPath()))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
        return "jdbc:sap://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + uri.getPort();
    }
    @Override public Database inspect(Connection db) throws SQLException {
        String version = HanaProvider.verify(db);
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT DATABASE_NAME,SYSTEM_ID FROM SYS.M_DATABASE")) {
            if (!rows.next()) throw new SQLException("JDBC_TARGET_IDENTITY_UNAVAILABLE");
            String name = rows.getString(1), id = rows.getString(2);
            if (name == null || id == null || rows.next()) throw new SQLException("JDBC_TARGET_IDENTITY_UNAVAILABLE");
            return new Database(name, version, id + "/" + name);
        }
    }
    @Override public boolean provesSeparateSource(Connection db, String product) throws SQLException {
        // A matching engine alone cannot prove that two HANA tenants differ.
        return !HanaProvider.PRODUCT.equals(product) && taskProfile().sourceProducts().contains(product)
                && DIALECT.matchesDatabase(db);
    }
    @Override protected String schemaCatalog() { return "SYS.SCHEMAS"; }
    @Override protected String tableCatalogSql() {
        return "(SELECT SCHEMA_NAME AS TABLE_SCHEMA,TABLE_NAME,'BASE TABLE' AS TABLE_TYPE FROM SYS.TABLES WHERE "
                + HanaProvider.BUSINESS_TABLE + ") objects";
    }

    private static final class Dialect extends CreateOnlyJdbcDialect {
        @Override public boolean matchesDatabase(Connection db) throws SQLException {
            HanaProvider.verify(db);
            return true;
        }
        @Override public boolean possibleReceiptConflict(SQLException failure) { return failure.getErrorCode() == 301; }
        @Override public void createNamespace(Connection db, String schema) throws SQLException {
            if (!exists(db,"SELECT 1 FROM SYS.SCHEMAS WHERE SCHEMA_NAME=?",schema))
                execute(db,"CREATE SCHEMA " + quote(schema));
        }
        @Override protected void ensureTable(Connection db, JdbcTargetMaintenance.Relation table, String columns) throws SQLException {
            if (!exists(db,"SELECT 1 FROM SYS.TABLES WHERE SCHEMA_NAME=? AND TABLE_NAME=?",table.schema(),table.name()))
                execute(db,"CREATE TABLE " + name(table) + columns);
        }
        private boolean exists(Connection db, String sql, String... args) throws SQLException {
            try (var query = db.prepareStatement(sql)) {
                for (int i=0; i<args.length; i++) query.setString(i+1,args[i]);
                try (var rows = query.executeQuery()) { return rows.next(); }
            }
        }
        @Override public boolean checkBusinessDependencies(Connection db, JdbcTargetMaintenance.Relation table,
                                                           boolean approvedForeignKeys, String writerTrigger) throws SQLException {
            if (exists(db,"SELECT 1 FROM SYS.TRIGGERS WHERE SUBJECT_TABLE_SCHEMA=? AND SUBJECT_TABLE_NAME=?",
                    table.schema(),table.name())) throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
            if (exists(db,"SELECT 1 FROM SYS.REFERENTIAL_CONSTRAINTS WHERE (SCHEMA_NAME=? AND TABLE_NAME=?)"
                    + " OR (REFERENCED_SCHEMA_NAME=? AND REFERENCED_TABLE_NAME=?)",
                    table.schema(),table.name(),table.schema(),table.name()))
                throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
            return true;
        }
        @Override public String nativeColumnType(TableSchema.Column column) {
            String standard = super.nativeColumnType(column);
            return column.type == TableSchema.Type.STRING ? "NVARCHAR(" + column.length + ")" : standard;
        }
        @Override public Boolean nativeColumnMatches(TableSchema.Column column, int type, String name, int scale) {
            return column.type == TableSchema.Type.STRING ? type == Types.NVARCHAR || type == Types.VARCHAR : null;
        }
    }
}
