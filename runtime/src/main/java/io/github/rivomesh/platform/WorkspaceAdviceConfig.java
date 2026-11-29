package io.github.rivomesh.platform;

import java.net.URI;

/** An optional operator-owned endpoint for JSON chat completions. */
public final class WorkspaceAdviceConfig {
    public String endpoint;
    public String model;
    public String apiKeyEnvironment;

    void validate() {
        if (model == null || !model.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}")
                || apiKeyEnvironment == null || !apiKeyEnvironment.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")) {
            throw invalid();
        }
        endpointUri();
        String credential = credential();
        if (credential == null || credential.isBlank() || credential.length() > 4096
                || credential.chars().anyMatch(character -> character < 33 || character > 126)) {
            throw invalid();
        }
    }

    URI endpointUri() {
        if (endpoint == null || endpoint.length() > 512) throw invalid();
        URI uri;
        try {
            uri = URI.create(endpoint);
        } catch (IllegalArgumentException rejected) {
            throw invalid();
        }
        if (uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || uri.getPort() == 0 || uri.getPort() > 65535 || uri.getRawPath() == null
                || !uri.getRawPath().matches("(?:/[A-Za-z0-9_-]+)*/chat/completions")
                || !("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()) && "127.0.0.1".equals(uri.getHost()))) {
            throw invalid();
        }
        return uri;
    }

    String credential() {
        return System.getenv(apiKeyEnvironment);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_ADVICE_CONFIGURATION_INVALID");
    }
}
