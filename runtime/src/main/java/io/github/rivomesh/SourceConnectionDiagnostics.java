package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile.DiagnosticAddress;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.JdbcUrlProtocols;
import io.github.rivomesh.cdc.JdbcVendorProfiles;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/** Connection metadata suitable for diagnostics. JDBC options and credentials never leave this class. */
public final class SourceConnectionDiagnostics {
    private static final Pattern AUTHORITY = Pattern.compile("^(?:jdbc:[a-z0-9+:.-]+@)?(?:[a-z0-9+:.-]+:)?//([^/?#;]{1,4096})",
            Pattern.CASE_INSENSITIVE);

    private SourceConnectionDiagnostics() {}

    public record Endpoint(String host, Integer port, String instance, String purpose) {}

    public static List<Endpoint> endpoints(PipelineConfig config) {
        var source = config.source;
        if (DatabaseSources.legacyFlat(config.effectiveSourceType())) {
            return source.endpoints().stream().limit(32).filter(node -> validHost(node.host))
                    .map(node -> new Endpoint(node.host, node.port, null, "SQL")).toList();
        }
        var profile = DatabaseSourceV1.find(config.effectiveSourceType());
        if (profile != null && profile.optionsObject(source) != null) {
            String url = profile.diagnosticEndpoint(source);
            if (url != null && url.startsWith("jdbc:")) return parse(url, "SQL");
        }
        if (source.jdbc != null) return parse(source.jdbc.url,
                source.jdbc.url != null && source.jdbc.url.startsWith("jdbc:") ? "SQL" : null);
        return BrokerMessageBindings.diagnosticSourceAddresses(config)
                .flatMap(address -> parse(address, null).stream()).toList();
    }

    static List<Endpoint> parse(String url, String purpose) {
        if (url == null) return List.of();
        var match = AUTHORITY.matcher(url);
        if (!match.find()) return List.of();
        String authority = match.group(1);
        if (authority.contains("@") || match.end() < url.length() && url.charAt(match.end()) == '#') return List.of();
        var reader = JdbcVendorProfiles.diagnosticAddressReader(url);
        Integer port = JdbcUrlProtocols.defaultPort(url);
        Integer fallback = port == null ? JdbcTargets.legacyDefaultPort(url) : port;
        var parameters = url.substring(match.end());
        return Arrays.stream(authority.split(",")).limit(32)
                .map(host -> reader == null ? new DiagnosticAddress(host, fallback, null) : reader.read(host, parameters))
                .filter(java.util.Objects::nonNull).map(address -> endpoint(address, purpose))
                .filter(java.util.Objects::nonNull).toList();
    }

    private static Endpoint endpoint(DiagnosticAddress nativeAddress, String purpose) {
        String address = nativeAddress.authority();
        try {
            var uri = URI.create("tcp://"+address);
            if (!validHost(uri.getHost()) || uri.getPort() == 0 || uri.getPort() > 65535
                    || !address.equals(uri.getHost()+(uri.getPort() < 0 ? "" : ":"+uri.getPort()))) return null;
            Integer port = uri.getPort() < 0 ? nativeAddress.defaultPort() : Integer.valueOf(uri.getPort());
            return new Endpoint(uri.getHost(), port, nativeAddress.instance(), purpose);
        } catch (IllegalArgumentException unavailable) {
            return null;
        }
    }

    private static boolean validHost(String host) {
        return host != null && host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}|\\[[A-Fa-f0-9:.]+\\]");
    }
}
