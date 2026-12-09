package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryRole;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.cdc.PostgresTargetMaintenance;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/** PostgreSQL storage used by the shared relational journal protocol. */
public final class PostgresqlJournalProvider implements JournalStoreProvider {
    private static final ConnectionProfile CONNECTION = new ConnectionProfile("org.postgresql.Driver",
            "jdbc:postgresql://", "connectTimeout=3&loginTimeout=4&socketTimeout=4",
            3, List.of("SELECT pg_catalog.pg_is_in_recovery()"));
    private static final SchemaRecovery SCHEMA_RECOVERY = new SchemaRecovery() {
        @Override public void beginRecovery(Connection connection, RecoveryRole role) throws SQLException {
            PostgresqlTargetSchemaChanges.INSTANCE.beginRecovery(connection, role);
        }

        @Override public boolean recoveryReceiptExists(Connection connection, String schema, String receipt) throws SQLException {
            return PostgresqlTargetSchemaChanges.INSTANCE.recoveryReceiptExists(connection,
                    new JdbcTargetMaintenance.Relation(schema, receipt));
        }

        @Override public void requireSafeDdlSession(Connection connection, String operation) throws Exception {
            PostgresTargetMaintenance.INSTANCE.requireSafeDdlSession(connection, operation);
        }
    };

    private static final OfflineTargetAddition TARGET_ADDITION = new OfflineTargetAddition() {
        @Override
        public boolean supportsTarget(String targetProduct) { return "POSTGRESQL".equals(targetProduct); }

        @Override
        public String boundedUrl(String endpoint) {
            return endpoint + (endpoint.contains("?") ? "&" : "?")
                    + "loginTimeout=1&connectTimeout=1&socketTimeout=1&cancelSignalTimeout=1&sslResponseTimeout=1000&gssResponseTimeout=1000";
        }

        @Override
        public Connection connectReview(String endpoint, String username, String password) throws SQLException {
            return connect(boundedUrl(endpoint), username, password);
        }

        @Override
        public void prepareSubscriptionStart(Connection connection, String namespace, String table) throws SQLException {
            try (var sql = connection.createStatement()) {
                sql.execute("ALTER TABLE " + PostgresqlTargetProtocol.quote(namespace) + "." + PostgresqlTargetProtocol.quote(table)
                        + " ADD COLUMN IF NOT EXISTS previous_fingerprint VARCHAR(64), ADD COLUMN IF NOT EXISTS introduced_after BIGINT");
            }
        }

        @Override
        public void begin(Connection connection, boolean review, long statementMillis) throws SQLException {
            if (!"PostgreSQL".equals(connection.getMetaData().getDatabaseProductName()))
                throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
            connection.setAutoCommit(false);
            try (var sql = connection.createStatement()) {
                if (review) sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
                sql.execute("SET LOCAL lock_timeout='" + Math.min(5000, statementMillis) + "ms'");
                sql.execute("SET LOCAL statement_timeout='" + statementMillis + "ms'");
            }
        }
    };

    @Override
    public CutReceipt readCutReceipt(Connection connection, CutReceiptScope scope, long sequence, String transaction,
                                     int maximumBytes) throws SQLException {
        String schema = PostgresqlTargetProtocol.quote(scope.namespace());
        String receipts = schema + "." + PostgresqlTargetProtocol.quote(scope.receipts());
        String normalized = schema + "." + PostgresqlTargetProtocol.quote(scope.normalized());
        try (var query = connection.prepareStatement("SELECT r.payload_hash,n.raw_hash,n.payload_hash,"
                + " CASE WHEN octet_length(n.payload)<=? THEN n.payload END FROM " + receipts
                + " r LEFT JOIN " + normalized + " n ON n.pipeline_id=r.pipeline_id AND n.stream_seq=r.stream_seq"
                + " WHERE r.pipeline_id=? AND r.stream_seq=? AND r.transaction_id=?")) {
            query.setInt(1, maximumBytes);
            query.setString(2, scope.pipeline());
            query.setLong(3, sequence);
            query.setString(4, transaction);
            try (var rows = query.executeQuery()) {
                return rows.next() ? new CutReceipt(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4))
                        : null;
            }
        }
    }

    @Override public Profile profile() { return new Profile("POSTGRESQL", "POSTGRESQL_RELATIONAL_JOURNAL_V1"); }

    @Override public ObjectMigration objectMigration() { return PgCompatibleJournalObjects.INSTANCE; }

    @Override public TransactionDialect transactionDialect() { return PgCompatibleJournalDialect.INSTANCE; }

    @Override public ConnectionProfile connectionProfile() { return CONNECTION; }

    @Override public SchemaRecovery schemaRecovery() { return SCHEMA_RECOVERY; }

    @Override public OfflineTargetAddition offlineTargetAddition() { return TARGET_ADDITION; }

    @Override public TargetMaintenance targetMaintenance() {
        return new TargetMaintenance(Set.of("POSTGRESQL"), Set.of(Maintenance.COLOCATED, Maintenance.CROSS_DATABASE));
    }

    @Override public Set<Feature> features() {
        return Set.of(Feature.FILE_SNAPSHOT, Feature.PHYSICAL_PUBLICATION, Feature.COLOCATED_SCHEMA_CHANGE,
                Feature.QUALIFIED_PLACEMENT);
    }

    @Override public boolean supportsPhysicalPublication(Connection connection) throws SQLException {
        return "PostgreSQL".equals(connection.getMetaData().getDatabaseProductName());
    }

    @Override public boolean supportsWriterAssignment() { return true; }

    @Override public boolean supportsWriterTarget(String targetProduct) {
        return profile().product().equals(targetProduct) || "MYSQL".equals(targetProduct);
    }

    @Override public boolean supportsWriterConnection(Connection connection) throws SQLException {
        return "PostgreSQL".equals(connection.getMetaData().getDatabaseProductName());
    }

    @Override public String writerEpochMillisExpression() {
        return PgCompatibleJournalDialect.INSTANCE.epochMillisExpression();
    }

    @Override public void validateEngine(Connection connection) throws SQLException {
        if (!"PostgreSQL".equalsIgnoreCase(connection.getMetaData().getDatabaseProductName()))
            throw new IllegalArgumentException("JOURNAL_PRODUCT_UNSUPPORTED");
    }

    @Override public Connection connectProbe(String url, String username, String password) throws SQLException {
        return connect(CONNECTION.probeUrl(url), username, password);
    }

    private static Connection connect(String url, String username, String password) throws SQLException {
        var credentials = new Properties();
        if (username != null) credentials.setProperty("user", username);
        if (password != null) credentials.setProperty("password", password);
        return new org.postgresql.Driver().connect(url, credentials);
    }

    @Override public Observation inspect(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var result = statement.executeQuery("""
                    SELECT pg_catalog.current_setting('server_version'),
                           NOT pg_catalog.pg_is_in_recovery()
                    """)) {
                if (!result.next()) throw new SQLException("POSTGRESQL_JOURNAL_PROFILE_UNAVAILABLE");
                return new Observation(result.getString(1), result.getBoolean(2));
            }
        }
    }

    @Override public void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        PgCompatibleJournalDialect.INSTANCE.requireCurrentLayout(connection, namespace);
    }

}
