package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/** Destination receipt fingerprint operations within the caller's maintenance transaction. */
public interface JdbcReceiptFingerprints {
    record Scope(String pipeline, String subscription, String generation, Long sequence, Long epoch) {
        public Scope {
            Objects.requireNonNull(pipeline, "pipeline");
            Objects.requireNonNull(subscription, "subscription");
        }

        public Scope(String pipeline, String subscription) {
            this(pipeline, subscription, null, null, null);
        }

        public Scope(String pipeline, String subscription, String generation) {
            this(pipeline, subscription, Objects.requireNonNull(generation, "generation"), null, null);
        }

        public static Scope atSequence(String pipeline, String subscription, String generation, long sequence) {
            return new Scope(pipeline, subscription, Objects.requireNonNull(generation, "generation"), sequence, null);
        }

        public static Scope atEpoch(String pipeline, String subscription, long epoch) {
            return new Scope(pipeline, subscription, null, null, epoch);
        }
    }

    /** Returns the number of rows matching both the scope and the expected fingerprint. */
    int replace(Connection connection, Relation job, Scope scope, String expected, String replacement) throws SQLException;

    /** Returns null for a missing receipt and rejects ambiguous results. */
    String read(Connection connection, Relation job, Scope scope, String ambiguityCode) throws SQLException;
}
