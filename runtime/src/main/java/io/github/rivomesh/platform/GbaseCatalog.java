package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.cdc.Gbase8aMaterializer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.List;
import java.util.Map;

final class GbaseCatalog {
    private GbaseCatalog() {}

    @FunctionalInterface
    interface Read<T> {
        T run(Connection connection) throws SQLException;
    }

    static boolean supports(String product) {
        return "GBASE_8A".equals(product) || "GBASE_8S".equals(product);
    }

    static <T> T open(ConnectionRegistry.Definition definition, Read<T> read) {
        boolean analytical = "GBASE_8A".equals(definition.product());
        String driver = analytical ? Gbase8aMaterializer.DRIVER : "com.gbasedbt.jdbc.Driver";
        var timeouts = analytical ? Map.of("connectTimeout", "5000", "socketTimeout", "5000")
                : Map.of("LOGINTIMEOUT", "5000", "IFX_SOC_TIMEOUT", "5000");
        try (var connection = JdbcConnections.open(driver, definition.endpoint(),
                definition.username(), definition.credential(), timeouts)) {
            if (analytical) Gbase8aCatalog.verify(connection);
            else Gbase8sCatalog.verify(connection);
            return read.run(connection);
        } catch (SQLException failure) {
            throw new TaskService.Conflict(errorCode(failure));
        }
    }

    private static String errorCode(SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "CONNECTION_EXPLORER_DRIVER_UNAVAILABLE";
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
        return query(connection, ConnectionCatalog.ROW_LIMIT + 1, sql, params);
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
        if (values.size() >= ConnectionCatalog.ROW_LIMIT)
            throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
        values.add(item);
    }

    static String nonempty(String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    static IllegalArgumentException notVisible() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
    }
}
