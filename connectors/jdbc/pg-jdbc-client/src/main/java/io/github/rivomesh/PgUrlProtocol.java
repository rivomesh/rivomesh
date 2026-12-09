package io.github.rivomesh;

import io.github.rivomesh.api.JdbcUrlProtocol;

import java.util.Map;

public final class PgUrlProtocol implements JdbcUrlProtocol {
    @Override public String prefix() { return PgJdbcEndpoint.URL_PREFIX; }
    @Override public String driver() { return PgJdbcEndpoint.driverClassName(); }
    @Override public int defaultPort() { return PgJdbcEndpoint.DEFAULT_PORT; }
    @Override public String database(String url) { return PgJdbcEndpoint.database(url); }

    @Override public Map<String, String> observationProperties(int timeoutMillis) {
        String seconds = Long.toString(Math.max(1, (timeoutMillis + 999L) / 1000L));
        return Map.of("loginTimeout", seconds, "connectTimeout", seconds, "socketTimeout", seconds);
    }
}
