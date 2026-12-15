package io.github.rivomesh.api;

import java.nio.file.Path;
import java.util.Map;
import java.util.function.Function;

/** Resolve versioned CA references only from a worker launch grant or a scoped connection check. */
public final class BrokerCa {
    public static final String PREFIX = "rivomesh://files/";
    public static final Map<String, String> BROKER_TLS = Map.of(
            "ACTIVEMQ_CLASSIC", "activemqs://", "ACTIVEMQ_ARTEMIS", "artemiss://",
            "RABBITMQ_STREAM", "rabbitmq-stream+tls://", "REDIS_STREAMS", "rediss://", "IBM_MQ", "ibmmqs://",
            "EMQX", "mqtts://", "NATS_JETSTREAM", "tls://", "RABBITMQ", "amqps://", "RABBITMQ_QUEUE", "amqps://");

    private static volatile Map<String, String> worker = Map.of();
    private static final ThreadLocal<Function<String, String>> probe = new ThreadLocal<>();

    private BrokerCa() {}

    public static boolean valid(String value) {
        return value.startsWith(PREFIX)
                ? value.substring(PREFIX.length()).matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}@[1-9][0-9]?")
                : Path.of(value).isAbsolute();
    }

    public static void install(Map<String, String> paths) { worker = Map.copyOf(paths); }

    public static <T> T scoped(Function<String, String> resolver, java.util.concurrent.Callable<T> operation) throws Exception {
        var previous = probe.get();
        probe.set(resolver);
        try { return operation.call(); }
        finally { if (previous == null) probe.remove(); else probe.set(previous); }
    }

    /** Build a private trust store for this connection only. */
    public static java.security.KeyStore trustStore(String reference) {
        try {
            if (!reference.startsWith(PREFIX)) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
            var store = java.security.KeyStore.getInstance("PKCS12");
            store.load(null, null);
            try (var input = java.nio.file.Files.newInputStream(Path.of(resolve(reference)))) {
                var factory = java.security.cert.CertificateFactory.getInstance("X.509");
                for (var cert : factory.generateCertificates(input))
                    store.setCertificateEntry("ca-" + store.size(), cert);
            }
            if (store.size() == 0) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
            return store;
        } catch (java.io.IOException | java.security.GeneralSecurityException failure) {
            throw new IllegalArgumentException("CONNECTION_MANAGED_CA_UNAVAILABLE", failure);
        }
    }

    public static javax.net.ssl.TrustManager[] managers(String reference) throws java.security.GeneralSecurityException {
        var managers = javax.net.ssl.TrustManagerFactory.getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trustStore(reference));
        return managers.getTrustManagers();
    }

    public static javax.net.ssl.SSLContext context(String reference) {
        try {
            if (reference == null || reference.isEmpty()) return javax.net.ssl.SSLContext.getDefault();
            var context = javax.net.ssl.SSLContext.getInstance("TLS");
            context.init(null, managers(reference), null);
            return context;
        } catch (java.security.GeneralSecurityException failure) {
            throw new IllegalArgumentException("CONNECTION_MANAGED_CA_UNAVAILABLE", failure);
        }
    }

    public static boolean tlsRejected(Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause())
            if (cause instanceof javax.net.ssl.SSLException) return true;
        return false;
    }

    public static String resolve(String value) {
        if (value == null || !value.startsWith(PREFIX)) return value;
        var local = probe.get();
        var path = local == null ? worker.get(value) : local.apply(value);
        if (path == null) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_UNAVAILABLE");
        return path;
    }
}
