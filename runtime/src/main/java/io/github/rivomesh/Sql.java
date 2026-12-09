package io.github.rivomesh;

import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcVendorProfiles;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public final class Sql {
    private Sql() {}
    public static String pg(String name) {
        return PgIdentifier.quote(name);
    }
    public static String quoteCatalogIdentifier(String product, String name) {
        return io.github.rivomesh.cdc.JdbcTargets.legacyWriter(io.github.rivomesh.cdc.TargetProduct.fromName(product))
                .quoteOwnedIdentifier(name);
    }

    public static int execute(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) p.setObject(i + 1, args[i]);
            return p.executeUpdate();
        }
    }
    public static String targetErrorCode(SQLException error){
        if(error instanceof JdbcConnections.DriverFailure)return error.getMessage();
        String nativeCode = JdbcVendorProfiles.targetErrorCode(error);
        if (nativeCode != null) return nativeCode;
        String state=error.getSQLState();return state!=null&&state.matches("[A-Z0-9]{5}")?"SQL_"+state:"TARGET_SQL_ERROR";
    }
    public static boolean retryable(Throwable error) {
        if (error instanceof SyncFailure) return ((SyncFailure) error).retryable;
        if (error instanceof java.util.concurrent.TimeoutException) return true;
        if (error instanceof IllegalStateException || error instanceof IllegalArgumentException) return false;
        for (Throwable e = error; e != null; e = e.getCause()) {
            if(e instanceof JdbcConnections.DriverFailure)return false;
            if(e instanceof SyncFailure)return ((SyncFailure)e).retryable;
            var protocolFailure = e instanceof IOException ? DatabaseSources.protocolFailure(e) : null;
            if (protocolFailure != null && protocolFailure.retryable()) return true;
            if (e instanceof SQLException) {
                String state = ((SQLException) e).getSQLState();
                if (state != null && (state.startsWith("08") || state.startsWith("40")
                        || state.startsWith("53") || state.equals("55P03") || state.equals("57014") || state.equals("57P01") || state.equals("57P02") || state.equals("57P03")||state.equals("HYT00")||state.equals("HYT01"))) return true;
                if (((SQLException) e).getErrorCode() == 1205 || ((SQLException) e).getErrorCode() == 1213) return true;
                var embedded = io.github.rivomesh.api.EmbeddedStorage.installed();
                if (embedded != null && embedded.retryableConnection((SQLException) e)) return true;
            }
            if (e instanceof IOException && protocolFailure == null) return true;
        }
        return false;
    }
    static SQLException sqlCause(Throwable error) {
        for (Throwable e = error; e != null; e = e.getCause()) {
            if (e instanceof SQLException) return (SQLException) e;
            var protocolFailure = e instanceof IOException ? DatabaseSources.protocolFailure(e) : null;
            if (protocolFailure != null) return protocolFailure.diagnostic();
        }
        return null;
    }
}
