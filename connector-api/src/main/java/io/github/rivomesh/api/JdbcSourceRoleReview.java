package io.github.rivomesh.api;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Topology-aware observations for capture prerequisites, under the host's JDBC deadline. */
public interface JdbcSourceRoleReview {
    enum Status { VERIFIED, FAILED, UNKNOWN, NOT_CHECKED }

    record Check(String id, Status status, String evidence, String remedy,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> details,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> verificationSql) {
        public Check(String id, Status status, String evidence, String remedy) {
            this(id, status, evidence, remedy, Map.of(), List.of());
        }

        public Check withVerification(Map<String, String> values, String... queries) {
            return new Check(id, status, evidence, remedy, Map.copyOf(values), List.of(queries));
        }
    }

    record Observation<T>(T value, String failure) {}

    @FunctionalInterface interface Row<T> {
        T read(ResultSet row) throws SQLException;
    }

    interface Reader {
        <T> Observation<T> one(String sql, Row<T> mapper);
    }

    /** Product identity and topology evidence recorded before the database scope observations. */
    default List<Check> identity(Map<String, String> topology) { return List.of(); }

    /** Capture prerequisites and the capture summary for a qualified database scope. */
    List<Check> source(Reader reader, Map<String, String> topology);
}
