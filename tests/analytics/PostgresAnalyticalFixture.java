package fixture.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** An independently packaged append-only analytical warehouse used only by the native fixture. */
public class PostgresAnalyticalFixture implements AnalyticalTargetProvider {
    public static final String PRODUCT = "RIVOMESH_PG_ANALYTICS";
    public static final String ENGINE = "POSTGRESQL_WAREHOUSE";

    @Override public Profile profile() {
        return new Profile(PRODUCT, "PostgreSQL Event Warehouse", "PG_EVENT_WAREHOUSE_V1", Engine.PROVIDER,
                null, List.of());
    }

    @Override public String engineId() { return ENGINE; }

    @Override public String endpointExample() { return "jdbc:postgresql://warehouse:5432/reporting"; }

    @Override public void validateLogin(Login login) {
        if (login.endpoint() == null
                || !login.endpoint().matches("jdbc:postgresql://[a-zA-Z0-9.-]+:[0-9]+/[a-zA-Z0-9_]+")
                || login.username() == null || login.username().isBlank() || login.credential() == null)
            throw new IllegalArgumentException("PG_ANALYTICS_LOGIN_INVALID");
    }

    @Override public void validateOptions(Map<String, String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("PG_ANALYTICS_OPTIONS_INVALID");
    }

    @Override public String columnType(TableSchema.Column column) { return "jsonb"; }

    @Override public JsonNode indexPlan(TableSchema table, Settings settings) {
        return Codec.JSON.createObjectNode().put("layout", "APPEND_ONLY_EVENT_RECEIPTS");
    }

    @Override public Map<String, Object> probe(Settings settings) throws SQLException {
        try (var connection = connect(settings.login());
             var statement = connection.createStatement();
             var row = statement.executeQuery("SELECT current_setting('server_version')")) {
            if (!row.next()) throw new SQLException("PG_ANALYTICS_VERSION_UNAVAILABLE");
            return Map.of("version", row.getString(1));
        }
    }

    @Override public ConfirmedPublisher open(Settings settings) {
        return new Publisher(settings);
    }

    private static Connection connect(Login login) throws SQLException {
        var credentials = new Properties();
        credentials.setProperty("user", login.username());
        credentials.setProperty("password", login.credential());
        return new org.postgresql.Driver().connect(login.endpoint(), credentials);
    }

    /** Uses a distinct ServiceLoader implementation to verify binary replacement on the same core. */
    public static final class Replacement extends PostgresAnalyticalFixture {}

    /** Same product and profile with a deliberately incompatible physical engine identity. */
    public static final class IncompatibleEngine extends PostgresAnalyticalFixture {
        @Override public String engineId() { return "OTHER_WAREHOUSE"; }
    }

    private static final class Publisher implements ConfirmedPublisher {
        private final Settings settings;
        private final String relation;

        private Publisher(Settings settings) {
            this.settings = settings;
            if (!settings.metadataNamespace().matches("[a-z][a-z0-9_]{0,62}"))
                throw new IllegalArgumentException("PG_ANALYTICS_METADATA_NAMESPACE_INVALID");
            relation = settings.metadataNamespace() + ".event_receipts";
        }

        @Override public void prepare(Set<String> destinations) throws SQLException {
            try (var connection = connect(settings.login()); var statement = connection.createStatement()) {
                statement.execute("CREATE SCHEMA IF NOT EXISTS " + settings.metadataNamespace());
                statement.execute("CREATE TABLE IF NOT EXISTS " + relation + """
                        (pipeline text NOT NULL, subscription text NOT NULL, event_id text NOT NULL,
                         channel text NOT NULL, generation text NOT NULL, fingerprint text NOT NULL,
                         payload_hash text NOT NULL, payload jsonb NOT NULL,
                         PRIMARY KEY (pipeline, subscription, event_id))
                        """);
            }
        }

        @Override public void require(Set<String> destinations) throws SQLException {
            if (identity() == null) throw new SQLException("PG_ANALYTICS_RECEIPTS_MISSING");
        }

        @Override public String identity() throws SQLException {
            try (var connection = connect(settings.login());
                 var statement = connection.prepareStatement(
                         "SELECT system_identifier::text, current_database(), to_regclass(?)::oid FROM pg_control_system()")) {
                statement.setString(1, relation);
                try (var row = statement.executeQuery()) {
                    if (!row.next() || row.getString(3) == null) return null;
                    return row.getString(1) + ":" + row.getString(2) + ":" + row.getString(3);
                }
            }
        }

        @Override public void publish(List<Message> messages) throws SQLException {
            try (var connection = connect(settings.login())) {
                connection.setAutoCommit(false);
                try (var write = connection.prepareStatement(
                        "INSERT INTO " + relation + " AS receipt " + """
                         (pipeline, subscription, event_id, channel, generation, fingerprint, payload_hash, payload)
                         VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb))
                         ON CONFLICT (pipeline, subscription, event_id) DO UPDATE SET payload_hash = receipt.payload_hash
                         WHERE receipt.generation = EXCLUDED.generation AND receipt.fingerprint = EXCLUDED.fingerprint
                           AND receipt.channel = EXCLUDED.channel AND receipt.payload_hash = EXCLUDED.payload_hash
                         """)) {
                    for (var message : messages) {
                        var payload = new String(message.body, StandardCharsets.UTF_8);
                        write.setString(1, settings.pipelineId());
                        write.setString(2, settings.subscriptionId());
                        write.setString(3, message.id);
                        write.setString(4, message.destination);
                        write.setString(5, settings.generation());
                        write.setString(6, settings.fingerprint());
                        write.setString(7, Codec.sha256(payload));
                        write.setString(8, payload);
                        write.addBatch();
                    }
                    for (int result : write.executeBatch())
                        if (result != 1 && result != Statement.SUCCESS_NO_INFO)
                            throw new SQLException("PG_ANALYTICS_RECEIPT_CONFLICT");
                    connection.commit();
                } catch (SQLException error) {
                    try { connection.rollback(); } catch (SQLException rollback) { error.addSuppressed(rollback); }
                    throw error;
                }
            }
        }

        @Override public void close() {}
    }
}
