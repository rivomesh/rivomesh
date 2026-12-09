package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresRelationCatalog;
import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionIndex;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionSettings;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionView;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** PostgreSQL catalog checks run inside the host's bounded adoption view. */
final class PostgresNativeAdoptionView implements AdoptionView {
    private static final String SINK_JOB = PostgresqlTargetProtocol.receiptName("job");
    private final Connection connection;
    private final AdoptionSettings settings;
    private final Runnable deadline;
    private final Set<String> pinAttempts = new HashSet<>();
    private final Set<String> pinned = new HashSet<>();
    private boolean snapshot;

    PostgresNativeAdoptionView(Connection connection, AdoptionSettings settings, Runnable deadline) throws SQLException {
        this.connection = connection;
        this.settings = settings;
        this.deadline = deadline;
        if (!"PostgreSQL".equals(connection.getMetaData().getDatabaseProductName())) {
            throw new IllegalArgumentException("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");
        }
        PostgresqlTargetProtocol.requireCurrentLayout(connection, settings.metadata());
        for (String schema : settings.schemas()) {
            PostgresRelationCatalog.requireOwnershipLayout(connection, schema, PostgresRelationCatalog.rowSecurity(false),
                    settings.legacyOwnershipTable(), settings.ownershipTable());
        }
        connection.setAutoCommit(false);
        try (Statement sql = connection.createStatement()) {
            sql.execute(settings.exclusive() ? "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ WRITE"
                    : "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
            sql.execute("SET LOCAL search_path TO pg_catalog");
            sql.execute("SET LOCAL row_security TO off");
            sql.execute("SET LOCAL statement_timeout TO " + settings.maximumMillis());
            sql.execute("SET LOCAL lock_timeout TO '2s'");
            sql.execute("SET LOCAL idle_in_transaction_session_timeout TO " + settings.maximumMillis());
        }
    }

    /** Take the PostgreSQL snapshot before the caller releases the MySQL write gate. */
    @Override public boolean pin(List<Relation> relations) throws Exception {
        if (snapshot) throw new IllegalStateException("ADOPTION_VIEW_ALREADY_PINNED");
        try (Statement sql = connection.createStatement()) {
            pinRelation(sql, settings.metadata(), SINK_JOB);
            for (Relation relation : relations) pinRelation(sql, relation.schema(), relation.name());
            try (ResultSet row = sql.executeQuery("SELECT pg_catalog.pg_is_in_recovery(),"
                    + " pg_catalog.current_setting('transaction_read_only'),"
                    + " pg_catalog.current_setting('transaction_isolation')")) {
                if (!row.next() || row.getBoolean(1) || !(settings.exclusive() ? "off" : "on").equals(row.getString(2))
                        || !(settings.exclusive() ? "read committed" : "repeatable read").equals(row.getString(3))) {
                    throw new IllegalStateException("ADOPTION_TARGET_VIEW_UNAVAILABLE");
                }
            }
        }
        snapshot = true;
        deadline.run();
        return metadataTableExists(settings.metadata(), SINK_JOB)
                && exists("SELECT 1 FROM " + qualified(settings.metadata(), SINK_JOB)
                        + " WHERE pipeline_id=? AND subscription_id=?", settings.pipeline(), settings.subscription());
    }

    private void pinRelation(Statement sql, String schema, String table) throws Exception {
        deadline.run();
        String name = qualified(schema, table);
        if (!pinAttempts.add(name)) return;
        Savepoint savepoint = connection.setSavepoint();
        try {
            sql.execute("LOCK TABLE ONLY " + name + " IN ACCESS SHARE MODE");
            pinned.add(name);
        } catch (SQLException failure) {
            // Missing tables, or relation kinds that PostgreSQL cannot lock as tables, are reported below.
            if (!Set.of("42P01", "3F000", "42809").contains(failure.getSQLState())) throw failure;
            connection.rollback(savepoint);
        }
        connection.releaseSavepoint(savepoint);
    }

    @Override
    public String blocker(Relation relation, boolean adopted, String verifiedWriterTrigger,
                          String restoredConstraint) throws SQLException {
        if (!snapshot) throw new IllegalStateException("ADOPTION_VIEW_NOT_PINNED");
        deadline.run();
        String schema = relation.schema();
        String properties = """
                SELECT r.oid,r.relkind::text,r.relpersistence::text,r.relrowsecurity,r.relispartition,
                       EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=r.oid OR i.inhparent=r.oid)
                  FROM pg_catalog.pg_class r
                  JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """;
        long oid;
        try (PreparedStatement query = connection.prepareStatement(properties)) {
            query.setString(1, schema);
            query.setString(2, relation.name());
            try (ResultSet row = query.executeQuery()) {
                if (!row.next()) return "ADOPTION_TARGET_TABLE_MISSING";
                if (!pinned.contains(qualified(schema, relation.name()))
                        || !"r".equals(row.getString(2)) || !"p".equals(row.getString(3))
                        || row.getBoolean(4) || row.getBoolean(5) || row.getBoolean(6)) {
                    return "ADOPTION_TARGET_RELATION_REQUIRES_PLAN";
                }
                oid = row.getLong(1);
            }
        }
        if (!adopted && metadataTableExists(schema, settings.ownershipTable())
                && exists("SELECT 1 FROM " + qualified(schema, settings.ownershipTable()) + " WHERE table_name=?", relation.name())) {
            return "ADOPTION_TARGET_ALREADY_OWNED";
        }
        if (exists("SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=?::oid AND attnum>0 "
                + "AND NOT attisdropped AND (attgenerated<>'' OR attidentity<>'')", oid)) {
            return "ADOPTION_TARGET_GENERATION_REQUIRES_PLAN";
        }
        if ((verifiedWriterTrigger == null
                ? exists("SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid=?::oid AND NOT tgisinternal", oid)
                : exists("SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid=?::oid AND NOT tgisinternal AND tgname<>?", oid, verifiedWriterTrigger))
                || exists("SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class=?::oid", oid)) {
            return "ADOPTION_TARGET_TRIGGERS_OR_RULES_REQUIRE_PLAN";
        }
        if (exists("SELECT 1 FROM pg_catalog.pg_constraint WHERE (conrelid=?::oid AND contype<>'p' AND conname::text IS DISTINCT FROM ?)"
                + " OR confrelid=?::oid", oid, restoredConstraint, oid)
                || exists("SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class k ON k.oid=i.indexrelid"
                + " WHERE i.indrelid=?::oid AND i.indisunique AND NOT i.indisprimary AND k.relname::text IS DISTINCT FROM ?",
                oid, restoredConstraint)) {
            return "ADOPTION_TARGET_CONSTRAINTS_REQUIRE_PLAN";
        }
        return null;
    }

    @Override
    public String catalogEvidence(Relation relation, TableSchema table, String journalNamespace,
                                  boolean adopted, AdoptionIndex candidate, boolean restored) throws Exception {
        return PostgresAdoptionCatalog.inspect(connection, relation.schema(), table, settings.metadata(),
                journalNamespace, settings.ownershipTable(), adopted, candidate, restored);
    }

    private boolean metadataTableExists(String schema, String table) throws SQLException {
        String query = """
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity
                       AND NOT r.relispartition AND NOT r.relhassubclass
                  FROM pg_catalog.pg_class r
                  JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """;
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setString(1, schema);
            statement.setString(2, table);
            try (ResultSet row = statement.executeQuery()) {
                if (!row.next()) return false;
                if (!row.getBoolean(1) || !pinned.contains(qualified(schema, table))) {
                    throw new IllegalStateException("ADOPTION_TARGET_METADATA_REQUIRES_PLAN");
                }
                return true;
            }
        }
    }

    private boolean exists(String sql, Object... values) throws SQLException {
        try (PreparedStatement query = connection.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) query.setObject(i + 1, values[i]);
            try (ResultSet rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static String qualified(String schema, String table) {
        if (schema == null || table == null || table.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 63) {
            throw new IllegalArgumentException("ADOPTION_TARGET_IDENTIFIER_INVALID");
        }
        return PostgresqlTargetProtocol.quote(schema) + "." + PostgresqlTargetProtocol.quote(table);
    }

}
