package io.github.rivomesh;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/** Connection metadata suitable for diagnostics. JDBC options and credentials never leave this class. */
public final class SourceConnectionDiagnostics {
    private static final Pattern AUTHORITY = Pattern.compile("^(?:jdbc:oracle:thin:@)?(?:[a-z0-9+:.-]+:)?//([^/?#;]{1,4096})",
            Pattern.CASE_INSENSITIVE);

    private SourceConnectionDiagnostics() {}

    public record Endpoint(String host, Integer port, String instance, String purpose) {}

    public static List<Endpoint> endpoints(PipelineConfig config) {
        var source = config.source;
        if ("MYSQL".equals(config.effectiveSourceType())) {
            return source.endpoints().stream().limit(32).filter(node -> validHost(node.host))
                    .map(node -> new Endpoint(node.host, node.port, null, "SQL")).toList();
        }
        if (source.oracle != null && source.oracle.pdb != null)
            return parse(source.oracle.pdb.url, "SQL");
        if (source.sqlserver != null) return parse(source.sqlserver.url, "SQL");
        if (source.db2 != null) return parse(source.db2.url, "SQL");
        if (source.postgresql != null) return parse(source.postgresql.url, "SQL");
        if (source.jdbc != null) return parse(source.jdbc.url,
                source.jdbc.url != null && source.jdbc.url.startsWith("jdbc:") ? "SQL" : null);
        if (source.kafka != null) {
            return source.kafka.bootstrapServers.stream().limit(32)
                    .flatMap(server -> parse("kafka://"+server, null).stream()).toList();
        }
        return List.of();
    }

    static List<Endpoint> parse(String url, String purpose) {
        if (url == null) return List.of();
        var match = AUTHORITY.matcher(url);
        if (!match.find()) return List.of();
        String authority = match.group(1);
        if (authority.contains("@") || match.end() < url.length() && url.charAt(match.end()) == '#') return List.of();
        boolean sqlServer = url.startsWith("jdbc:sqlserver://");
        Integer defaultPort = null;
        if (sqlServer) defaultPort = 1433;
        if (url.startsWith("jdbc:postgresql://")) defaultPort = 5432;
        if (url.startsWith("jdbc:mysql://")) defaultPort = 3306;
        // Named SQL Server instances can use dynamic ports. Only show a port when it is known.
        boolean instanceProperty = sqlServer && url.substring(match.end()).matches("(?is).*;\\s*instanceName\\s*=.*");
        Integer fallback = instanceProperty ? null : defaultPort;
        return Arrays.stream(authority.split(",")).limit(32).map(host -> endpoint(host, sqlServer, fallback, purpose))
                .filter(java.util.Objects::nonNull).toList();
    }

    private static Endpoint endpoint(String address, boolean sqlServer, Integer fallback, String purpose) {
        String instance = null;
        if (sqlServer && address.contains("\\")) {
            var named = address.split("\\\\", -1);
            if (named.length != 2 || !named[1].matches("[A-Za-z0-9_]{1,128}(:[0-9]{1,5})?")) return null;
            var parts = named[1].split(":", 2);
            instance = parts[0];
            address = named[0] + (parts.length == 2 ? ":" + parts[1] : "");
            fallback = null;
        }
        try {
            var uri = URI.create("tcp://"+address);
            if (!validHost(uri.getHost()) || uri.getPort() == 0 || uri.getPort() > 65535
                    || !address.equals(uri.getHost()+(uri.getPort() < 0 ? "" : ":"+uri.getPort()))) return null;
            Integer port = uri.getPort() < 0 ? fallback : Integer.valueOf(uri.getPort());
            return new Endpoint(uri.getHost(), port, instance, purpose);
        } catch (IllegalArgumentException unavailable) {
            return null;
        }
    }

    private static boolean validHost(String host) {
        return host != null && host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}|\\[[A-Fa-f0-9:.]+\\]");
    }
}
