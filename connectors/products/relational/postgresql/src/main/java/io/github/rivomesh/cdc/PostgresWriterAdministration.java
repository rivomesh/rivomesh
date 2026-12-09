package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcWriterAdministration;

import java.io.Reader;
import java.sql.Connection;

final class PostgresWriterAdministration implements JdbcWriterAdministration {
    static final PostgresWriterAdministration INSTANCE = new PostgresWriterAdministration();

    private PostgresWriterAdministration() {}

    @Override
    public ReadinessOutcome record(Connection connection, Target target, Baseline baseline, ReadinessApproval approval,
                                   Fence verify) throws Exception {
        return PostgresWriterReadiness.record(connection, target, baseline, approval, verify);
    }

    @Override
    public <T> Transition<T> handoff(Connection connection, Target target, Host<T> host) {
        return new PostgresWriterHandoff<>(connection, target, host);
    }

    static String receipt(Reader value) throws Exception {
        return Codec.readBounded(value, 16 * 1024, "GAP_VERIFICATION_RECORD_CHANGED", "GAP_VERIFICATION_RECORD_TOO_LARGE");
    }
}
