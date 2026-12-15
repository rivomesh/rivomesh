package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import static java.nio.charset.StandardCharsets.US_ASCII;

/** Run against the packaged app with its isolated broker SDKs. */
public final class BrokerTlsDiagnostics {
    private static void expect(String expected, String actual, String product) {
        if (!expected.equals(actual)) throw new AssertionError(product + ": expected " + expected + ", got " + actual);
        System.out.println("PASS " + product + " " + actual);
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        Path key = directory.resolve("broker.p12");
        String pass = "fixture-pass";
        var tool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "broker", "-keyalg", "RSA", "-validity", "1", "-storetype", "PKCS12",
                "-keystore", key.toString(), "-storepass", pass, "-dname", "CN=other.example",
                "-ext", "BC=ca:true", "-ext", "SAN=dns:other.example").start();
        if (!tool.waitFor(15, java.util.concurrent.TimeUnit.SECONDS) || tool.exitValue() != 0)
            throw new AssertionError("Could not generate the test certificate");
        var keys = java.security.KeyStore.getInstance(key.toFile(), pass.toCharArray());
        var managers = javax.net.ssl.KeyManagerFactory.getInstance(javax.net.ssl.KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, pass.toCharArray());
        var tls = javax.net.ssl.SSLContext.getInstance("TLS");
        tls.init(managers.getKeyManagers(), null, null);
        var files = new ManagedFiles(directory, null, null, () -> {});
        var file = files.upload(null, Model.JSON.createObjectNode().put("name", "broker.crt").put("kind", "CA")
                .put("base64", Base64.getEncoder().encodeToString(keys.getCertificate("broker").getEncoded())), null);
        try (var registry = new ConnectionRegistry(directory, null, null, () -> {}, files)) {
            for (String product : List.of("ACTIVEMQ_CLASSIC", "ACTIVEMQ_ARTEMIS", "NATS_JETSTREAM")) {
                String id = product.toLowerCase(java.util.Locale.ROOT);
                String revision;
                try (var server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
                    var saved = registry.save(null, Model.JSON.valueToTree(Map.of("id", id, "name", product,
                            "product", product, "endpoint", io.github.rivomesh.api.BrokerCa.BROKER_TLS.get(product)
                                    + "127.0.0.1:" + server.getLocalPort(), "roles", Map.of("SINK", Map.of(
                                    "username", "fixture", "credential", "fixture",
                                    "tlsTrustCertsFilePath", "rivomesh://files/" + file.id() + "@1")))));
                    revision = saved.get("revision").toString();
                    Thread.startVirtualThread(() -> {
                        while (!server.isClosed()) {
                            try (var peer = server.accept()) {
                                peer.setSoTimeout(3000);
                                if (product.equals("NATS_JETSTREAM"))
                                    peer.getOutputStream().write("INFO {\"tls_required\":true}\r\n".getBytes(US_ASCII));
                                try (var socket = (javax.net.ssl.SSLSocket) tls.getSocketFactory()
                                        .createSocket(peer, "localhost", peer.getPort(), false)) {
                                    socket.setUseClientMode(false);
                                    socket.startHandshake();
                                }
                            } catch (java.io.IOException expected) { /* Client rejects the hostname or listener closes. */ }
                        }
                    });
                    expect("CONNECTION_TLS_REJECTED", registry.observeSavedConnection(id, revision,
                            ConnectionRegistry.Role.SINK, "local", () -> {}, false, null).code(), product);
                }
                expect("CONNECTION_NETWORK_UNAVAILABLE", registry.observeSavedConnection(id, revision,
                        ConnectionRegistry.Role.SINK, "local", () -> {}, false, null).code(), product);
            }
        }
    }
}
