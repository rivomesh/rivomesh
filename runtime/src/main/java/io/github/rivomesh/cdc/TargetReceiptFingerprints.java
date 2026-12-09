package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcReceiptFingerprints;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;

/** Resolves a destination's native job receipt from its configured JDBC dialect. */
final class TargetReceiptFingerprints {
    private TargetReceiptFingerprints() {}

    static int replace(Connection connection, PipelineConfig.Target target, Scope scope, String expected,
                       String replacement) throws SQLException {
        return nativeReceipts(target).replace(connection, job(target), scope, expected, replacement);
    }

    static String read(Connection connection, PipelineConfig.Target target, Scope scope, String ambiguityCode)
            throws SQLException {
        return nativeReceipts(target).read(connection, job(target), scope, ambiguityCode);
    }

    private static JdbcReceiptFingerprints nativeReceipts(PipelineConfig.Target target) {
        return JdbcTargets.requireMaintenance(target.productId()).receiptFingerprints();
    }

    private static Relation job(PipelineConfig.Target target) {
        var dialect = JdbcTargets.dialect(target.product, target.jdbcPolicy());
        return new Relation(target.metadataSchema, dialect.receiptTableName("job"));
    }
}
