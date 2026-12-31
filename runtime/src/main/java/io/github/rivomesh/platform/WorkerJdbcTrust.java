package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.DatabaseSourceV1;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.DatabaseSources;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** MF-03. A launch grant binds CA contents to the bytes of a single Worker projection. */
public final class WorkerJdbcTrust {
    static final String PROPERTY = "rivomesh.worker.caManifest";
    private static final String UNSUPPORTED = "CONNECTION_MANAGED_CA_PATH_UNSUPPORTED";
    private static final int LIMIT = 32;
    private static final int MAX_MANIFEST = LIMIT * (ManagedFiles.MAX_ENCODED_BYTES + 512) + 1024;
    private static final ThreadLocal<ManagedFiles> CONTROLLER_FILES = new ThreadLocal<>();
    private static volatile Map<String, ManagedJdbcTrust.CertificateVersion> provisioned = Map.of();

    public record Manifest(String projection, Map<String, ManagedJdbcTrust.CertificateVersion> certificates) {
        public Manifest { certificates = Map.copyOf(certificates); }
        @Override public String toString() { return "Worker JDBC trust grant"; }
    }

    private WorkerJdbcTrust() {}

    static boolean publicError(String code) {
        return code != null && (code.equals(UNSUPPORTED) || code.equals("WORKER_CA_PROJECTION_CHANGED")
                || code.equals("CONNECTION_MANAGED_CA_UNAVAILABLE") || code.equals("CONNECTION_MANAGED_CA_EXPIRED"));
    }

    static Manifest prepare(JsonNode task, byte[] projection, ManagedFiles files) throws SQLException {
        var selections = selections(task);
        if (selections.isEmpty()) return null;
        var certificates = new LinkedHashMap<String, ManagedJdbcTrust.CertificateVersion>();
        for (var selection : selections.values()) {
            certificates.put(selection.reference(), ManagedJdbcTrust.certificateVersion(files, selection));
        }
        return new Manifest(Codec.sha256(projection), certificates);
    }

    public static void install(byte[] projection, JsonNode task) throws IOException {
        var expected = selections(task);
        if (expected.isEmpty()) return;
        String manifest = System.getProperty(PROPERTY);
        if (manifest == null || manifest.isBlank()) throw new IllegalArgumentException(UNSUPPORTED);
        var path = Path.of(manifest);
        var loaded = Model.JSON.readValue(PrivateFiles.read(path, MAX_MANIFEST), Manifest.class);
        if (!Codec.sha256(projection).equals(loaded.projection())
                || !loaded.certificates().keySet().equals(expected.keySet()))
            throw new IllegalArgumentException(UNSUPPORTED);
        var brokerPaths = new LinkedHashMap<String, String>();
        try {
            for (var entry : expected.entrySet()) {
                var selection = entry.getValue();
                if (!"tlsTrustCertsFilePath".equals(selection.option())) continue;
                var pem = brokerPath(path, entry.getKey());
                PrivateFiles.write(pem, ManagedJdbcTrust.brokerPem(loaded.certificates().get(entry.getKey()).validContent()));
                pem.toFile().deleteOnExit();
                brokerPaths.put(selection.endpoint(), pem.toString());
            }
        } catch (SQLException failure) { throw new IOException(failure.getMessage(), failure); }
        io.github.rivomesh.api.BrokerCa.install(brokerPaths);
        PrivateFiles.delete(path);
        provisioned = loaded.certificates();
    }

    static Path brokerPath(Path manifest, String reference) {
        return manifest.resolveSibling(manifest.getFileName() + "." + Codec.sha256(reference) + ".pem");
    }

    /** Vendor address validation runs against the same address passed to the driver. */
    public static String nativeEndpoint(String product, String address) {
        return ManagedJdbcTrust.parse(product, address).endpoint();
    }

    /** A CA rotation changes connection trust while preserving its storage and CDC identity. */
    public static String connectionIdentity(String address) {
        if (!JdbcConnections.hasManagedCaReference(address)) return address;
        var parts = java.util.regex.Pattern.compile("(^|[?&;])([^?&;=]+)=([^?&;]*)").matcher(address);
        while (parts.find()) {
            String key = java.net.URLDecoder.decode(parts.group(2), java.nio.charset.StandardCharsets.UTF_8);
            String value = java.net.URLDecoder.decode(parts.group(3), java.nio.charset.StandardCharsets.UTF_8);
            if (JdbcConnections.isManagedCaOption(key, value))
                return address.substring(0, parts.start(2)) + "rivomeshCa=pinned" + address.substring(parts.end(3));
        }
        return address;
    }

    public static void validateTask(JsonNode task) {
        selections(task);
    }

    static boolean required(JsonNode task) { return !selections(task).isEmpty(); }

    private static Map<String, ManagedJdbcTrust.Selection> selections(JsonNode task) {
        var pins = task.path(ConnectionTaskBindings.METADATA);
        var result = new LinkedHashMap<String, ManagedJdbcTrust.Selection>();
        var source = task.path("source");
        if (source.hasNonNull("brokerCa")) {
            if (!io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(source.path("type").asText())
                    || ManagedJdbcTrust.broker(source.path("brokerCa").textValue()) == null)
                throw new IllegalArgumentException(UNSUPPORTED);
            addBroker(result, pins.path("source"), "SOURCE", source.path("brokerCa").textValue());
        }
        var profile = io.github.rivomesh.cdc.BrokerMessageBindings.sourceConnection(source.path("type").asText());
        if (profile != null) addBroker(result, pins.path("source"), "SOURCE", source.path(profile.group()).path("tlsTrustCertsFilePath").textValue());
        for (var member : task.path("datasetReaders")) {
            int count = markers(member);
            if (count == 0) continue;
            String url = "jdbc:mysql://placeholder/?" + member.path("jdbcOptions").asText("");
            if (count != 1 || !"MYSQL".equals(member.path("type").asText()) || !JdbcConnections.hasManagedCaReference(url))
                throw new IllegalArgumentException(UNSUPPORTED);
            add(result,pins.path("datasetSource_" + member.path("clusterId").asText()),"SOURCE","MYSQL",url);
        }
        int sourceMarkers = markers(source);
        if (sourceMarkers != 0) {
            String product = DatabaseSources.v1Product(source);
            String url = switch (product) {
                case "MYSQL" -> "jdbc:mysql://placeholder/?" + source.path("jdbcOptions").asText("");
                case "POSTGRESQL", "OPENGAUSS", "GAUSSDB", "SQLSERVER" ->
                        source.path(DatabaseSourceV1.optionsGroupFor(product)).path("url").asText("");
                default -> throw new IllegalArgumentException(UNSUPPORTED);
            };
            if (sourceMarkers != 1 || !JdbcConnections.hasManagedCaReference(url))
                throw new IllegalArgumentException(UNSUPPORTED);
            add(result, pins.path("source"), "SOURCE", product, url);
        }
        for (var target : task.path("targets")) {
            addBroker(result, pins.path("targets").path(target.path("id").asText()), "SINK", target.path("messaging").path("tlsTrustCertsFilePath").textValue());
            int count = markers(target);
            if (count != 0) {
                String url = target.path("url").asText(null);
                if (count != 1 || !JdbcConnections.hasManagedCaReference(url))
                    throw new IllegalArgumentException(UNSUPPORTED);
                add(result, pins.path("targets").path(target.path("id").asText()), "SINK",
                        target.path("product").asText(), url);
            }
        }
        var journal = task.path("journal");
        int journalMarkers = markers(journal);
        if (journalMarkers != 0) {
            String product = journal.path("product").asText();
            String url = journal.path("url").asText(null);
            if (journalMarkers != 1 || !"EXTERNAL".equals(journal.path("mode").asText())
                    || !List.of("POSTGRESQL", "MYSQL").contains(product)
                    || !JdbcConnections.hasManagedCaReference(url))
                throw new IllegalArgumentException(UNSUPPORTED);
            add(result, pins.path("journal"), "SINK", product, url);
        }
        return result;
    }

    private static int markers(JsonNode section) {
        return List.of("url", "endpoint", "jdbcOptions").stream()
                .mapToInt(field -> (int) section.findValues(field).stream()
                        .filter(JsonNode::isTextual)
                        .filter(value -> JdbcConnections.hasManagedCaReference(value.textValue())).count())
                .sum();
    }

    private static void addBroker(Map<String, ManagedJdbcTrust.Selection> result, JsonNode pin, String role, String value) {
        var selected = ManagedJdbcTrust.broker(value);
        if (selected != null) {
            requirePin(pin, role);
            result.put(selected.reference(), selected);
            if (result.size() > LIMIT) throw new IllegalArgumentException(UNSUPPORTED);
        }
    }

    private static void add(Map<String, ManagedJdbcTrust.Selection> result, JsonNode pin, String role, String product, String url) {
        requirePin(pin, role);
        var selection = ManagedJdbcTrust.parse(product, url);
        result.putIfAbsent(selection.reference(), selection);
        if (result.size() > LIMIT) throw new IllegalArgumentException(UNSUPPORTED);
    }

    private static void requirePin(JsonNode pin, String role) {
        if (!pin.path("id").asText().matches("[a-z0-9][a-z0-9._-]{0,63}")
                || !pin.path("revision").asText().matches(ManagedFiles.ID)
                || !role.equals(pin.path("role").asText()))
            throw new IllegalArgumentException(UNSUPPORTED);
    }

    static <T> T withFiles(ManagedFiles files, java.util.concurrent.Callable<T> work) throws Exception {
        var old = CONTROLLER_FILES.get();
        if (files == null) return work.call();
        CONTROLLER_FILES.set(files);
        var materials = new LinkedHashMap<String, ManagedJdbcTrust.Material>();
        try {
            return io.github.rivomesh.api.BrokerCa.scoped(ref -> materials.computeIfAbsent(ref, key -> {
                try {
                    var content = ManagedJdbcTrust.certificates(files, ManagedJdbcTrust.broker(key));
                    return ManagedJdbcTrust.material(ManagedJdbcTrust.brokerPem(content), true);
                } catch (SQLException failure) {
                    throw new IllegalArgumentException("CONNECTION_MANAGED_CA_UNAVAILABLE", failure);
                }
            }).path().toString(), work);
        } finally {
            if (old == null) CONTROLLER_FILES.remove();
            else CONTROLLER_FILES.set(old);
            IOException error = null;
            for (var material : materials.values()) {
                try { material.close(); }
                catch (IOException failure) { error = failure; }
            }
            if (error != null) throw error;
        }
    }

    public static Connection open(String driver, String url, String user, String password, Map<String, String> options)
            throws SQLException {
        return open(driver, url, user, password, options, false);
    }

    public static Connection openBounded(String driver, String url, String user, String password,
                                         Map<String, String> timeouts) throws SQLException {
        return open(driver, url, user, password, timeouts, true);
    }

    private static Connection open(String driver, String url, String user, String password,
                                   Map<String, String> options, boolean bounded) throws SQLException {
        String product = switch (driver == null ? "" : driver) {
            case "org.postgresql.Driver" -> "POSTGRESQL";
            case "io.github.rivomesh.gaussdb.jdbc.Driver", "org.opengauss.Driver" -> "OPENGAUSS";
            case "com.mysql.cj.jdbc.Driver" -> "MYSQL";
            case "com.microsoft.sqlserver.jdbc.SQLServerDriver" -> "SQLSERVER";
            case "oracle.jdbc.OracleDriver" -> "ORACLE";
            default -> throw new SQLException(UNSUPPORTED, "08001");
        };
        var selection = ManagedJdbcTrust.parse(product, url);
        if (bounded) selection = selection.withoutTimeouts();
        return ManagedJdbcTrust.openPinned(certificates(selection), selection, product, driver, user, password, options);
    }

    public static SSLSocketFactory mysqlSocketFactory(String url) throws SQLException {
        if (!JdbcConnections.hasManagedCaReference(url)) return null;
        byte[] certificates = certificates(ManagedJdbcTrust.parse("MYSQL", url));
        try {
            var trust = KeyStore.getInstance("PKCS12");
            trust.load(null);
            int index = 0;
            for (var certificate : CertificateFactory.getInstance("X.509")
                    .generateCertificates(new ByteArrayInputStream(certificates)))
                trust.setCertificateEntry("ca-" + ++index, certificate);
            var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(trust);
            var context = SSLContext.getInstance("TLS");
            context.init(null, managers.getTrustManagers(), null);
            return context.getSocketFactory();
        } catch (IOException | GeneralSecurityException invalid) {
            throw new SQLException("CONNECTION_MANAGED_CA_UNAVAILABLE", "08001", invalid);
        }
    }

    private static byte[] certificates(ManagedJdbcTrust.Selection selection) throws SQLException {
        var local = CONTROLLER_FILES.get();
        if (local != null) return ManagedJdbcTrust.certificates(local, selection);
        var certificates = provisioned.get(selection.reference());
        if (certificates == null) throw new SQLException(UNSUPPORTED, "08001");
        return certificates.validContent();
    }
}
