package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcReceiptFingerprints;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

final class PostgresReceiptFingerprints implements JdbcReceiptFingerprints {
    static final PostgresReceiptFingerprints INSTANCE = new PostgresReceiptFingerprints();

    private PostgresReceiptFingerprints() {}

    @Override
    public int replace(Connection connection, Relation job, Scope scope, String expected, String replacement)
            throws SQLException {
        try (var query = connection.prepareStatement("UPDATE " + qualified(job)
                + " SET fingerprint=?" + predicate(scope) + " AND fingerprint=?")) {
            query.setString(1, replacement);
            int next = bind(query, 2, scope);
            query.setString(next, expected);
            return query.executeUpdate();
        }
    }

    @Override
    public String read(Connection connection, Relation job, Scope scope, String ambiguityCode) throws SQLException {
        try (var query = connection.prepareStatement("SELECT fingerprint FROM " + qualified(job) + predicate(scope))) {
            bind(query, 1, scope);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                String fingerprint = rows.getString(1);
                if (rows.next()) throw new IllegalStateException(ambiguityCode);
                return fingerprint;
            }
        }
    }

    private static String predicate(Scope scope) {
        return " WHERE pipeline_id=? AND subscription_id=?"
                + (scope.generation() == null ? "" : " AND generation=?")
                + (scope.sequence() == null ? "" : " AND stream_seq=?")
                + (scope.epoch() == null ? "" : " AND epoch=?");
    }

    private static int bind(PreparedStatement query, int index, Scope scope) throws SQLException {
        query.setString(index++, scope.pipeline());
        query.setString(index++, scope.subscription());
        if (scope.generation() != null) query.setString(index++, scope.generation());
        if (scope.sequence() != null) query.setLong(index++, scope.sequence());
        if (scope.epoch() != null) query.setLong(index++, scope.epoch());
        return index;
    }

    private static String qualified(Relation job) {
        return PostgresqlTargetProtocol.quote(job.schema()) + "." + PostgresqlTargetProtocol.quote(job.name());
    }
}
