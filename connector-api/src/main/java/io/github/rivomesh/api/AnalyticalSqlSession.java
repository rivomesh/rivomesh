package io.github.rivomesh.api;

import java.sql.ResultSet;
import java.util.List;
import java.util.Map;

/** A bounded non-JDBC analytical workspace session. The result callback stays inside the open statement. */
public interface AnalyticalSqlSession extends AutoCloseable {
    @FunctionalInterface
    interface ResultReader<T> {
        T read(ResultSet rows, int count) throws java.sql.SQLException, java.io.IOException;
    }

    interface Provider {
        String serverVersion(AnalyticalTargetProvider.Login login) throws Exception;

        java.sql.SQLException statementFailure(Exception failure);

        AnalyticalSqlSession openSql(AnalyticalTargetProvider.Login login, int timeoutSeconds,
                                     int maximumSqlBytes, int maximumResponseBytes);
    }

    List<Map<String,String>> query(String statement) throws Exception;
    <T> T runStatement(String statement, ResultReader<T> reader) throws Exception;
    @Override void close();
}
