package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/** Compiles and secures a bounded query after the host authorizes its projection and binds its values. */
public interface RestrictedJdbcQueryProvider {
    record Address(String host, int port, String database, String transport, boolean trustServerCertificate,
                   boolean allowPublicKeyRetrieval) {
        public Address(String host, int port, String database, String transport, boolean trustServerCertificate) {
            this(host, port, database, transport, trustServerCertificate, false);
        }

        public Address(String host, int port, String database, String transport) {
            this(host, port, database, transport, false);
        }
    }

    record Endpoint(String host, int port, String database, String login, String credential,
                    String rootCertificatePath, String sslMode, String application) {
        @Override public String toString() { return "Restricted JDBC endpoint"; }
    }

    enum Type { BOOLEAN, INTEGER, BIGINT, TEXT }

    record Column(String name, Type type, boolean redacted) {
        private static final Pattern IDENTIFIER = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

        public Column {
            requireIdentifier(name);
            Objects.requireNonNull(type, "Column type is required");
        }
    }

    /** Ordered projection and equality predicates. The host keeps the bound parameter values. */
    record Select(String schema, String table, List<Column> columns, List<Column> predicates, int textCodePoints) {
        public Select {
            requireIdentifier(schema);
            requireIdentifier(table);
            columns = List.copyOf(columns);
            predicates = List.copyOf(predicates);
            if (columns.isEmpty() || textCodePoints <= 0 || textCodePoints == Integer.MAX_VALUE
                    || predicates.stream().anyMatch(Column::redacted))
                throw new IllegalArgumentException("Invalid restricted JDBC select");
        }
    }

    /** All authorized relations, including unselected relations that the login can legitimately read. */
    record TableScope(String schema, String table) {
        public TableScope {
            requireIdentifier(schema);
            requireIdentifier(table);
        }
    }

    static boolean catalogIdentifier(String value) {
        return value != null && Column.IDENTIFIER.matcher(value).matches();
    }

    private static void requireIdentifier(String value) {
        if (!catalogIdentifier(value))
            throw new IllegalArgumentException("Invalid restricted JDBC identifier");
    }

    static int queryTimeoutSeconds() {
        return Math.clamp(Integer.getInteger("rivomesh.query.timeoutSeconds", 3), 1, 60);
    }

    interface Dialect {
        default boolean supportsPgSelect() { return false; }

        /** Check and lock another input in the same already secured read-only transaction. */
        default boolean secureAdditional(Connection connection, StatementUse statements, Select select,
                                         boolean savedCredential) throws SQLException {
            return false;
        }

        /** Use placeholders for the predicates in order and place the row limit as declared by the dialect. */
        String compile(Select select);

        /** Only encoded text lengths are shared with SQL dialects that require them. */
        default String compile(Select select, List<Integer> predicateUtf16Bytes) { return compile(select); }

        default boolean rowLimitFirst() { return false; }

        boolean secure(Connection connection, StatementUse statements, String database, String login, Select select)
                throws SQLException;

        default boolean secure(Connection connection, StatementUse statements, String database, String login,
                               Select select, java.util.Set<TableScope> allowedTables) throws SQLException {
            return secure(connection, statements, database, login, select);
        }

        default boolean secureSavedConnection(Connection connection, StatementUse statements, String database, String login,
                                              Select select, java.util.Set<TableScope> allowedTables) throws SQLException {
            return secure(connection, statements, database, login, select, allowedTables);
        }
    }

    record Transport(String trustStorePath, String trustStorePassword, boolean trustServerCertificate,
                     NativeSnapshotProvider.JdbcAccess jdbc, boolean allowPublicKeyRetrieval) {
        public Transport(String trustStorePath, String trustStorePassword, boolean trustServerCertificate,
                         NativeSnapshotProvider.JdbcAccess jdbc) {
            this(trustStorePath, trustStorePassword, trustServerCertificate, jdbc, false);
        }

        @Override public String toString() { return "Restricted JDBC transport"; }
    }

    record Relation(String type, String comment, List<ColumnDetail> columns, Map<String, List<String>> indexes) {}
    record ColumnDetail(String name, String nativeType, boolean nullable, String comment, boolean queryable) {}
    record QueryTable(String schema, String name, List<Column> columns) {}

    enum TrustFormat { ROOT_CERTIFICATE, KEYSTORE }

    default TrustFormat trustFormat() { return TrustFormat.ROOT_CERTIFICATE; }

    default boolean available() { return true; }

    /** Ignore legacy reader lists and use only connection-scoped roles. */
    default boolean connectionRolesOnly() { return false; }

    default boolean supportsSavedQueries() { return false; }

    default boolean supportsIndependentProfile() { return true; }

    default List<QueryTable> queryTables(Connection connection, String businessSchema) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("Saved credential query is unavailable");
    }

    /** Additional databases available to connection-scoped reads. Empty keeps the configured database only. */
    default List<String> queryDatabases(Connection connection) throws SQLException { return List.of(); }

    default List<String> querySchemas(Connection connection) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("Saved connection schema discovery is unavailable");
    }

    default List<QueryTable> queryTables(Connection connection, String schema, String table) throws SQLException {
        return queryTables(connection, schema).stream().filter(row -> row.name().equals(table)).toList();
    }

    default boolean queryTimedOut(SQLException failure) { return false; }

    default Connection open(Endpoint endpoint, Transport transport) throws SQLException { return open(endpoint); }

    default boolean allowedSchema(String schema) { return true; }
    default boolean requireConnectedDatabaseScope() { return false; }
    default boolean databaseIsJdbcCatalog() { return false; }

    /** Native metadata under the controller's selected schema and column scope. */
    default Relation relation(Connection connection, String schema, String table, java.util.Set<String> columns) throws SQLException {
        return null;
    }

    @FunctionalInterface
    interface StatementUse {
        void use(PreparedStatement statement) throws SQLException;
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    String product();
    default Address address(String jdbcUrl) {
        throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
    }
    /** Parse a saved connection for bounded reads only. Writes and independent profiles use address(). */
    default Address savedAddress(String jdbcUrl) { return address(jdbcUrl); }
    Connection open(Endpoint endpoint) throws SQLException;
    /** Older modules do not advertise the typed query dialect and cannot execute restricted queries. */
    default Dialect dialect() { return null; }
}
