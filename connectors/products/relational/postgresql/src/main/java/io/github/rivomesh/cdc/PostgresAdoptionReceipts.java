package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcAdoptionReceipts;
import io.github.rivomesh.api.JdbcTargetMaintenance;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/** PostgreSQL adoption ledger kept within the atomic target and journal bootstrap. */
final class PostgresAdoptionReceipts implements JdbcAdoptionReceipts {
    static final String RECEIPT_COLUMNS =
            " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
            + "receipt_sha256 VARCHAR(64) NOT NULL,receipt TEXT NOT NULL,PRIMARY KEY(pipeline_id,subscription_id))";
    static final PostgresAdoptionReceipts INSTANCE = new PostgresAdoptionReceipts();
    private static final String RECEIPT = "rm_sink_adoption";

    private PostgresAdoptionReceipts() {}

    @Override
    public void initialize(Connection connection, Scope scope, String journalNamespace) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + PostgresqlTargetProtocol.quote(journalNamespace));
            sql.execute("CREATE SCHEMA " + PostgresqlTargetProtocol.quote(scope.metadata()));
            sql.execute("CREATE TABLE " + qualify(scope.metadata(), RECEIPT)
                    + RECEIPT_COLUMNS);
        }
    }

    @Override
    public void save(Connection connection, Scope scope, String receipt) throws SQLException {
        if (PostgresTargetMaintenance.execute(connection, "INSERT INTO " + qualify(scope.metadata(), RECEIPT)
                        + " VALUES (?,?,?,?)", scope.pipeline(), scope.subscription(), Codec.sha256(receipt), receipt) != 1) {
            throw failure("ADOPTION_BOOTSTRAP_WRITE_FAILED");
        }
    }

    @Override
    public String find(Connection connection, Scope scope) throws Exception {
        if (!existsRelation(connection, scope.metadata(), RECEIPT)) return null;
        String relation = qualify(scope.metadata(), RECEIPT);
        try (Statement sql = connection.createStatement()) { sql.execute("LOCK TABLE ONLY " + relation + " IN ACCESS SHARE MODE"); }
        if (!existsRelation(connection, scope.metadata(), RECEIPT)) throw failure("ADOPTION_RECEIPT_CHANGED");
        try (PreparedStatement sql = connection.prepareStatement("SELECT receipt_sha256,receipt FROM " + relation
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            sql.setString(1, scope.pipeline());
            sql.setString(2, scope.subscription());
            try (ResultSet rows = sql.executeQuery()) {
                if (!rows.next()) throw failure("ADOPTION_RECEIPT_MISSING");
                String hash = rows.getString(1);
                String body = PostgresWriterAdministration.receipt(rows.getCharacterStream(2));
                if (!Codec.sha256(body).equals(hash) || rows.next()) throw failure("ADOPTION_RECEIPT_CHANGED");
                return body;
            }
        }
    }

    private static boolean existsRelation(Connection connection, String schema, String relation) throws SQLException {
        try (PreparedStatement sql = connection.prepareStatement("""
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity AND NOT r.relispartition
                       AND NOT r.relhassubclass AND NOT r.relhasrules
                       AND NOT EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=r.oid)
                       AND NOT EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=r.oid)
                  FROM pg_class r JOIN pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """)) {
            sql.setString(1, schema);
            sql.setString(2, relation);
            try (ResultSet rows = sql.executeQuery()) {
                if (!rows.next()) return false;
                if (!rows.getBoolean(1)) throw failure("ADOPTION_METADATA_INVALID");
                return true;
            }
        }
    }

    @Override
    public void lockMetadata(Connection connection, JdbcTargetMaintenance.Relation metadata) throws SQLException {
        var schema = metadata.schema();
        var relation = metadata.name();
        if (!existsRelation(connection, schema, relation)) throw failure("ADOPTION_METADATA_MISSING");
        try (Statement sql = connection.createStatement()) {
            sql.execute("LOCK TABLE ONLY " + qualify(schema, relation) + " IN SHARE ROW EXCLUSIVE MODE");
        }
        if (!existsRelation(connection, schema, relation)) throw failure("ADOPTION_METADATA_MISSING");
    }

    private static String qualify(String schema, String table) {
        return PostgresqlTargetProtocol.quote(schema) + "." + PostgresqlTargetProtocol.quote(table);
    }

    private static IllegalStateException failure(String code) { return new IllegalStateException(code); }
}
