package io.github.rivomesh;

import org.postgresql.Driver;
import org.postgresql.PGProperty;

import java.util.Properties;

/** Endpoint parsing for products that share the PostgreSQL JDBC URL grammar. */
public final class PgJdbcEndpoint {
    public static final String URL_PREFIX = "jdbc:postgresql://";
    public static final String URL_SCHEME = "postgresql";
    public static final int DEFAULT_PORT = 5432;

    public static String driverClassName() { return Driver.class.getName(); }

    private PgJdbcEndpoint() {}

    public static Properties parse(String endpoint) {
        return Driver.parseURL(endpoint, new Properties());
    }

    public static String database(String endpoint) {
        var properties = parse(endpoint);
        return properties == null ? null : PGProperty.PG_DBNAME.getOrDefault(properties);
    }
}
