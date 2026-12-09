package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcTargetMaintenance.CutReceipts;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashSet;

/** PostgreSQL receipt reads on the same connection as the offline journal cut. */
final class PostgresCutReceipts implements CutReceipts {
    static final PostgresCutReceipts INSTANCE = new PostgresCutReceipts();

    private PostgresCutReceipts() {}

    @Override
    public Checkpoint checkpoint(Connection db, Scope scope, boolean lock) throws SQLException {
        boolean includesSkipReceipt = includesSkipReceipt(db, scope.metadata());
        String columns = includesSkipReceipt ? ",skip_operation,skip_hash" : "";
        try (var query = db.prepareStatement("SELECT fingerprint,generation,epoch,stream_seq,transaction_id,transaction_hash"
                + columns + " FROM " + table(scope, "job") + " WHERE pipeline_id=? AND subscription_id=?"
                + (lock ? " FOR UPDATE" : ""))) {
            bindScope(query, scope);
            try (var rows = query.executeQuery()) {
                return rows.next() ? new Checkpoint(rows.getString(1), rows.getString(2), rows.getLong(3), rows.getLong(4),
                        rows.getString(5), rows.getString(6), includesSkipReceipt ? rows.getString(7) : null,
                        includesSkipReceipt ? rows.getString(8) : null) : null;
            }
        }
    }

    @Override
    public Snapshot snapshot(Connection db, Scope scope, String tableId, boolean lock) throws SQLException {
        try (var query = db.prepareStatement("SELECT schema_version,schema_hash,snapshot_state,snapshot_id,next_part,row_count"
                + " FROM " + table(scope, "table") + " WHERE pipeline_id=? AND subscription_id=? AND table_id=?"
                + (lock ? " FOR UPDATE" : ""))) {
            bindScope(query, scope);
            query.setString(3, tableId);
            try (var rows = query.executeQuery()) {
                return rows.next() ? new Snapshot(rows.getInt(1), rows.getString(2), rows.getString(3),
                        rows.getString(4), rows.getInt(5), rows.getLong(6)) : null;
            }
        }
    }

    private static boolean includesSkipReceipt(Connection db, String metadata) throws SQLException {
        var names = new HashSet<String>();
        String job = PostgresqlTargetProtocol.receiptName("job");
        try (var columns = db.getMetaData().getColumns(db.getCatalog(), metadata, job, null)) {
            while (columns.next()) {
                if (metadata.equals(columns.getString("TABLE_SCHEM")) && job.equals(columns.getString("TABLE_NAME")))
                    names.add(columns.getString("COLUMN_NAME"));
            }
        }
        boolean operation = names.contains("skip_operation");
        boolean hash = names.contains("skip_hash");
        if (operation != hash) throw new IllegalStateException("SINK_RECOVERY_METADATA_INCOMPLETE");
        return operation;
    }

    private static void bindScope(PreparedStatement query, Scope scope) throws SQLException {
        query.setString(1, scope.pipeline());
        query.setString(2, scope.subscription());
    }

    private static String table(Scope scope, String role) {
        return PostgresqlTargetProtocol.quote(scope.metadata()) + "."
                + PostgresqlTargetProtocol.quote(PostgresqlTargetProtocol.receiptName(role));
    }
}
