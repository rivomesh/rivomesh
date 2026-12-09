package io.github.rivomesh;

import io.github.rivomesh.api.AnalyticalCatalog;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.List;

final class GbaseCatalog {
    private GbaseCatalog() {}

    static String errorCode(SQLException failure) {
        String state = failure.getSQLState();
        if (failure instanceof SQLTimeoutException || List.of("HYT00", "HYT01", "57014").contains(state == null ? "" : state))
            return "CONNECTION_EXPLORER_TIMEOUT";
        if (failure.getErrorCode() == 1045 || failure.getErrorCode() == -951
                || state != null && state.startsWith("28"))
            return "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
        if (forbidden(failure)) return "CONNECTION_EXPLORER_FORBIDDEN";
        if (state != null && state.startsWith("08")) return "CONNECTION_EXPLORER_NETWORK_UNAVAILABLE";
        return "CONNECTION_EXPLORER_QUERY_FAILED";
    }

    static boolean forbidden(SQLException failure) {
        return "42501".equals(failure.getSQLState())
                || List.of(1044, 1142, 1143, -272, -551).contains(failure.getErrorCode());
    }

    static PreparedStatement details(Connection connection, String sql, Object... params) throws SQLException {
        return query(connection, AnalyticalCatalog.ROW_LIMIT + 1, sql, params);
    }

    static PreparedStatement query(Connection connection, int limit, String sql, Object... params) throws SQLException {
        var statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(5);
            statement.setMaxRows(limit);
            for (int index = 0; index < params.length; index++) statement.setObject(index + 1, params[index]);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static int position(String value) {
        if (value == null) return 0;
        try {
            int position = Integer.parseInt(value);
            if (position > 0 && value.equals(Integer.toString(position))) return position;
        } catch (NumberFormatException ignored) {
            // Return the same error for all invalid continuation tokens.
        }
        throw invalid();
    }

    static <T> void add(List<T> values, T item) {
        if (values.size() >= AnalyticalCatalog.ROW_LIMIT)
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
        values.add(item);
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    static IllegalArgumentException notVisible() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
    }
}
