package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native JDBC database browsing operations. The console owns credentials, audit and result limits. */
public interface JdbcWorkspaceProvider {
    /** Read-only SQL and result shape for checking the saved connection's catalog access. */
    record RoleSql(String currentDatabase, String catalog, String schema, boolean schemaReturnsUsage) {}

    /**
     * Both statements take the exact schema and relation name as parameters, in that order.
     * Definition returns comment and view definition. Columns return name, native type, position,
     * YES/NO nullability, comment, default expression, generated expression and attributes.
     * The host checks relation visibility before either statement runs. The provider limits column results
     * to columns visible to the connection login.
     */
    record RelationSql(String definition, String columns, String viewDefinition, String materializedViewDefinition,
                       boolean streamedExpressions) {
        public RelationSql(String definition, String columns) { this(definition, columns, null, null, false); }

        public String separateViewDefinition(String kind) {
            return "MATERIALIZED VIEW".equals(kind) ? materializedViewDefinition : viewDefinition;
        }
    }

    @FunctionalInterface
    interface SourcePredicate {
        Boolean test(ResultSet row) throws SQLException;
    }

    record SourceCondition(String id, String observed, String rejected, String remedy, SourcePredicate predicate) {}

    /** A single bounded read whose row can answer independent source prerequisites. */
    record SourceReadiness(String sql, List<SourceCondition> conditions) {
        public SourceReadiness { conditions = List.copyOf(conditions); }
    }

    /** BOUND enumerates one current database without allowing the workspace to change it. */
    enum CatalogProtocol { PG, BOUND, COMPATIBLE_PG }

    enum ObjectKind { SCHEMA, TABLE, COLUMN }

    /** SQL used by the host for bounded, read-only browsing. Inputs are trusted expressions or quoted identifiers. */
    interface CatalogDialect {
        String orderedName(String expression);
        boolean canPreview(String relationType);
        String previewValue(String quotedColumn, String nativeType, int characterLimit);
        Map<String, String> observationProperties(int timeoutMillis);
    }

    default String catalogCapability() { return null; }

    /** Statement and session rules for fixed-database catalog reads. */
    record CatalogExecution(boolean topLimit, boolean bracketIdentifiers, boolean nationalStringParameters,
                            String readOnlyTransaction, int networkTimeoutMillis) {}

    default CatalogExecution catalogExecution(int statementTimeoutSeconds) { return null; }

    default CatalogDialect catalogDialect() { return null; }

    /** Opt in to established relational pairings in the task wizard. */
    default Boolean legacyRelationalPeer() { return null; }

    /** Trusted SQL expressions for a bounded browse query. Scope values are passed as bind parameters. */
    record CatalogQuery(String source, String name, String type, String position,
                        List<String> predicates, List<String> parameters) {
        public CatalogQuery {
            predicates = List.copyOf(predicates);
            parameters = List.copyOf(parameters);
        }
    }

    default CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        return null;
    }

    /** Connection metadata exposed to callers and used to admit persisted connection revisions. */
    record ConnectionProfile(String name, String website, String endpointPrefix, String endpointExample,
                             String targetEndpointExample, String sourceVersionPattern, CatalogProtocol catalogProtocol, boolean reviewedTransactions) {}

    /** Localized operational guidance supplied by the installed product. */
    record ConsoleText(Map<String, List<String>> checks, Map<String, List<String>> repairs,
                       Map<String, List<String>> labels) {
        public static ConsoleText load(Class<?> provider) {
            try (var resource = provider.getResourceAsStream("connection-readiness.json")) {
                if (resource == null) throw new IllegalStateException("JDBC_CONSOLE_TEXT_MISSING");
                return io.github.rivomesh.cdc.Codec.JSON.readValue(resource, ConsoleText.class);
            } catch (java.io.IOException failure) {
                throw new IllegalStateException("JDBC_CONSOLE_TEXT_INVALID", failure);
            }
        }
    }

    default ConsoleText jdbcConsoleText() { return null; }

    default ConnectionProfile jdbcConnectionProfile() { return null; }
    default NativeSnapshotProvider.CatalogEvidence jdbcCatalogEvidence(ConnectorCapability.Role role) { return null; }
    record Operations(ConnectorCapability.Status workspace, ConnectorCapability.Status journal) {}

    default Operations operations(ConnectorCapability.Role role) { return null; }
    default ConnectorCapability.Status sqlRoleStatus() { return null; }
    default String inspect(Connection connection) throws SQLException { return connection.getMetaData().getDatabaseProductVersion(); }
    default boolean snapshotOnlySource() { return false; }
    default SourceReadiness sourceReadiness() { return null; }

    default List<SourceReadiness> sourceReadinessChecks() {
        var readiness = sourceReadiness();
        return readiness == null ? List.of() : List.of(readiness);
    }

    record SourceDatabaseCheck(String id, String database, String observed, String rejected, String remedy) {}

    default SourceDatabaseCheck sourceDatabaseCheck() { return null; }
    default String roleFailure(SQLException failure) { return null; }

    default RoleSql roleSql() { return null; }
    default RelationSql relationSql() { return null; }
    /** Projects a native type into the relational catalog's portable view. */
    default AnalyticalCatalog.Projection portableProjection(String type) { return postgresProjection(type); }

    default AnalyticalCatalog.Projection postgresProjection(String type) { return null; }

    /** Native metadata for catalogs that cannot use the default JDBC relation projection. */
    record RelationDetail(String nativeSchema, String schema, AnalyticalCatalog.Relation relation,
                          Map<String, Object> nativeAttributes) {
        public RelationDetail(String nativeSchema, String schema, AnalyticalCatalog.Relation relation) {
            this(nativeSchema, schema, relation, Map.of());
        }

        public RelationDetail { nativeAttributes = Map.copyOf(nativeAttributes); }
    }

    @FunctionalInterface
    interface RelationReader {
        RelationDetail read(Connection connection, String catalog, String schema, String table, String kind,
                            boolean postgresProjection) throws SQLException;
    }

    default RelationReader relationReader() { return null; }

    /** Catalogs with native pagination and visibility rules can also own list queries. */
    @FunctionalInterface
    interface CatalogBrowser {
        List<AnalyticalCatalog.Item> browse(Connection connection, NativeSnapshotProvider.CatalogSelection page)
                throws SQLException;
    }

    default CatalogBrowser catalogBrowser() { return null; }
    default Map<String, String> catalogConnectionProperties() { return Map.of(); }
    default String catalogFailure(SQLException failure) { return null; }
    default boolean validateSqlConnection() { return false; }
    default boolean nextResultWithoutCloseFlag() { return false; }
    default String prepareSql(String sql) { return sql; }

    /** Optional connection properties for interactive statement execution. */
    default Map<String, String> executionProperties(int timeoutSeconds) { return Map.of(); }

    /** Recognizes driver errors caused by a requested JDBC statement cancellation. */
    default boolean statementCancelled(SQLException failure) { return false; }

    /** Lexical profile for editor operations. JDBC continues to own execution. */
    /** Optional editor hints only. Never used as an SQL execution allowlist. */
    record CompletionProfile(int version, String identifierQuote, List<String> keywords, List<String> functions,
                             int catalogPageSize) {
        public CompletionProfile(int version, String identifierQuote, List<String> keywords, List<String> functions) {
            this(version, identifierQuote, keywords, functions, 50);
        }
        public CompletionProfile {
            if (catalogPageSize < 1 || catalogPageSize > 50) throw new IllegalArgumentException("INVALID_PAGE_SIZE");
            if (!List.of("\"", "`", "[").contains(identifierQuote)) throw new IllegalArgumentException("INVALID_QUOTE");
            keywords = List.copyOf(keywords);
            functions = List.copyOf(functions);
            if (keywords.size() + functions.size() > 512
                    || keywords.stream().anyMatch(k -> !k.matches("[A-Za-z][A-Za-z0-9_ ]{0,63}"))
                    || functions.stream().anyMatch(f -> !f.matches("[A-Za-z][A-Za-z0-9_]{0,63}")))
                throw new IllegalArgumentException("INVALID_COMPLETION");
        }
    }
    default CompletionProfile completionProfile() { return null; }

    enum EditorDialect { POSTGRESQL, MYSQL, SQL_SERVER, ORACLE }
    default EditorDialect editorDialect() { return null; }

    enum SelectLimit { FIRST, FETCH_FIRST, TOP }
    default SelectLimit selectLimit() { return null; }

    @FunctionalInterface
    interface DatabaseSelection { String endpoint(String jdbcUrl, String database); }

    default DatabaseSelection databaseSelection() { return null; }

    /** Existing JDBC catalog session and pagination rules for a fixed database endpoint. */
    record BoundRead(int identifierLength, boolean autoCommit, boolean advertisesPreview) {}

    default BoundRead boundRead() { return null; }
    default String normalizeCatalogName(String name) { return name; }

    default String readCurrentCatalog(Connection connection) throws SQLException {
        String sql = currentDatabaseSql();
        if (sql == null) return connection.getCatalog();
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            query.setMaxRows(1);
            try (var row = query.executeQuery()) {
                return row.next() ? normalizeCatalogName(row.getString(1)) : null;
            }
        }
    }

    /** Use the fixed observations without JDBC read-only or network setup when the server rejects them. */
    default boolean fixedRoleProbe() { return false; }
    default String roleIdentityEvidence() { return null; }

    default List<String> identityQueries() { return List.of(); }
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    String driver();
    String databaseListSql();
    default String currentDatabaseSql() { return null; }
    default boolean visibleCatalog(String name) { return true; }
    default boolean visibleSchema(String name) { return true; }
}
