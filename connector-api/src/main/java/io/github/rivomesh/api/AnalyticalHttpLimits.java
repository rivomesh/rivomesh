package io.github.rivomesh.api;

import java.util.Map;

/** HTTP transport limits shared by analytical providers and their task options. */
public class AnalyticalHttpLimits {
    public int connectTimeoutMillis = 5000;
    public int requestTimeoutMillis = 30000;
    public int maximumRequestBytes = 16 * 1024 * 1024;
    public int maximumResponseBytes = 1024 * 1024;

    public final boolean validHttpLimits() {
        return connectTimeoutMillis >= 100 && connectTimeoutMillis <= 120000
                && requestTimeoutMillis >= 100 && requestTimeoutMillis <= 120000
                && maximumRequestBytes >= 1024 && maximumRequestBytes <= 64 * 1024 * 1024
                && maximumResponseBytes >= 1024 && maximumResponseBytes <= 16 * 1024 * 1024;
    }

    /** Apply persisted limits. Providers that require all keys reject absent values. */
    public final void readLimits(Map<String, String> options, boolean required) {
        connectTimeoutMillis = read(options, "connectTimeoutMillis", connectTimeoutMillis, required);
        requestTimeoutMillis = read(options, "requestTimeoutMillis", requestTimeoutMillis, required);
        maximumRequestBytes = read(options, "maximumRequestBytes", maximumRequestBytes, required);
        maximumResponseBytes = read(options, "maximumResponseBytes", maximumResponseBytes, required);
    }

    public final void writeLimits(Map<String, String> options) {
        options.put("connectTimeoutMillis", Integer.toString(connectTimeoutMillis));
        options.put("requestTimeoutMillis", Integer.toString(requestTimeoutMillis));
        options.put("maximumRequestBytes", Integer.toString(maximumRequestBytes));
        options.put("maximumResponseBytes", Integer.toString(maximumResponseBytes));
    }

    public final void capTimeouts(int connectMillis, int requestMillis) {
        connectTimeoutMillis = Math.min(connectTimeoutMillis, connectMillis);
        requestTimeoutMillis = Math.min(requestTimeoutMillis, requestMillis);
    }

    private static int read(Map<String, String> options, String name, int fallback, boolean required) {
        String value = options.get(name);
        return value == null && !required ? fallback : Integer.parseInt(value);
    }
}
