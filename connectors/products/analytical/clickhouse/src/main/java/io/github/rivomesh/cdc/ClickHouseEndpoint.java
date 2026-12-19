package io.github.rivomesh.cdc;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** HTTP origins, optionally supplied in ClickHouse JDBC notation. Never forward raw JDBC options. */
record ClickHouseEndpoint(List<URI> origins, String database, boolean insecureTls) {
    private static final String PREFIX = "jdbc:clickhouse://";

    static ClickHouseEndpoint parse(String value) {
        if (!value.startsWith(PREFIX)) {
            URI uri = URI.create(value);
            if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                    || uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null
                    || uri.getFragment() != null || uri.getPort() == 0 || uri.getPort() > 65535
                    || !Set.of("", "/").contains(uri.getRawPath())) throw invalid();
            return new ClickHouseEndpoint(List.of(uri.resolve("/")), null, false);
        }
        String[] parts = value.substring(PREFIX.length()).split("[?]", 2);
        String[] location = parts[0].split("/", 2);
        String database = location.length == 2 && !location[1].isEmpty() ? location[1] : null;
        if (database != null && !database.matches("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}")) throw invalid();
        var options = new HashMap<String,String>();
        if (parts.length == 2) {
            for (String pair : parts[1].split("&", -1)) {
                String[] option = pair.toLowerCase(Locale.ROOT).split("=", 2);
                if (option.length != 2 || !Set.of("ssl", "sslmode").contains(option[0])
                        || options.putIfAbsent(option[0], option[1]) != null) throw invalid();
            }
        }
        String ssl = options.getOrDefault("ssl", "false");
        String mode = options.getOrDefault("sslmode", "strict");
        if (!Set.of("true", "false").contains(ssl) || !Set.of("strict", "none").contains(mode)
                || options.containsKey("sslmode") && !"true".equals(ssl)) throw invalid();
        String scheme = "true".equals(ssl) ? "https://" : "http://";
        var origins = new ArrayList<URI>();
        for (String peer : location[0].split(",", -1)) {
            if (origins.size() >= 16 || !peer.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}:[1-9][0-9]{0,4}")) throw invalid();
            URI origin = URI.create(scheme + peer + "/");
            if (origin.getHost() == null || origin.getPort() > 65535 || origins.contains(origin)) throw invalid();
            origins.add(origin);
        }
        return new ClickHouseEndpoint(List.copyOf(origins), database, mode.equals("none"));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
    }
}
