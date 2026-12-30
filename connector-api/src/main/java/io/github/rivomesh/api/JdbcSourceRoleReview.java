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

        public static Check observed(String id, Observation<?> observation, Boolean valid, String positive,
                                     String negative, String remedy) {
            if (observation.failure() != null) return unknown(id, observation.failure(), remedy);
            if (valid == null) return unknown(id, "METADATA_VALUE_UNAVAILABLE", remedy);
            return check(id, valid, positive, negative, remedy);
        }

        public static Check check(String id, boolean valid, String positive, String negative, String remedy) {
            return valid ? new Check(id, Status.VERIFIED, positive, null) : new Check(id, Status.FAILED, negative, remedy);
        }

        public static Check unknown(String id, String evidence, String remedy) {
            return new Check(id, Status.UNKNOWN, evidence, remedy);
        }

        public static Check notChecked(String id, String evidence, String remedy) {
            return new Check(id, Status.NOT_CHECKED, evidence, remedy);
        }

        public Check withVerification(Map<String, String> values, String... queries) {
            return new Check(id, status, evidence, remedy, Map.copyOf(values), List.of(queries));
        }
    }

    record Observation<T>(T value, String failure) {}

    @FunctionalInterface interface Row<T> {
        T read(ResultSet row) throws SQLException;

        static Boolean nullableBoolean(ResultSet row, int index) throws SQLException {
            boolean value = row.getBoolean(index);
            return row.wasNull() ? null : value;
        }
    }

    static Boolean equalIgnoringCase(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }

    interface Reader {
        <T> Observation<T> one(String sql, Row<T> mapper);
    }

    /** Product identity and topology evidence recorded before the database scope observations. */
    default List<Check> identity(Map<String, String> topology) { return List.of(); }

    /** Capture prerequisites and the capture summary for a qualified database scope. */
    List<Check> source(Reader reader, Map<String, String> topology);
}
