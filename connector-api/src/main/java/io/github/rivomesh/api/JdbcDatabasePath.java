package io.github.rivomesh.api;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** Selects a database on JDBC endpoints that carry it as a URL path. */
public final class JdbcDatabasePath {
    private static final Pattern PATH = Pattern.compile("(jdbc:[a-zA-Z0-9]+://[^/?#]+)(?:/[^?#]*)?(\\?[^#]*)?");

    private JdbcDatabasePath() {}

    public static String select(String endpoint, String database) {
        var path = PATH.matcher(endpoint);
        if (!path.matches()) throw new IllegalArgumentException("SQL_WORKSPACE_DATABASE_UNSUPPORTED");
        String encoded = URLEncoder.encode(database, StandardCharsets.UTF_8).replace("+", "%20");
        return path.group(1) + "/" + encoded + (path.group(2) == null ? "" : path.group(2));
    }
}
