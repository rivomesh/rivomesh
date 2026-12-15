package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** MF-02/03. Resolve pinned trust for a connection or an approved operation. */
final class ManagedJdbcTrust {
    private static final String PARAMETER = "rivomeshCa";
    private static final Set<String> NUMERIC = Set.of("connecttimeout", "sockettimeout", "logintimeout");
    private static final Set<String> MYSQL_PRODUCTS = Set.of(
            "MYSQL", "MARIADB", "OCEANBASE", "PERCONA_SERVER", "POLARDB", "TIDB");
    private static final Map<String, String> CA_PARAMETERS = parametersByProduct();

    private static Map<String, String> parametersByProduct() {
        var parameters = new LinkedHashMap<String, String>();
        for (String product : MYSQL_PRODUCTS) parameters.put(product, "trustCertificateKeyStoreUrl");
        for (String product : Set.of("POSTGRESQL", "OPENGAUSS", "GAUSSDB")) parameters.put(product, "sslrootcert");
        parameters.put("SQLSERVER", "trustStore");
        parameters.put("ORACLE", "javax.net.ssl.trustStore");
        return Map.copyOf(parameters);
    }

    private static final String REF = ManagedFiles.ID + "@[1-9][0-9]?";

    record Selection(String endpoint, String reference, String option) {
        Selection(String endpoint, String reference) { this(endpoint, reference, PARAMETER); }
        String id() { return reference.substring(0, reference.indexOf('@')); }
        int version() { return Integer.parseInt(reference.substring(reference.indexOf('@') + 1)); }
        boolean requiresChannelBinding() {
            for (var component : endpoint.split("[?&]")) {
                int split = component.indexOf('=');
                if (split > 0 && decode(component.substring(0, split)).equalsIgnoreCase("channelBinding")) return true;
            }
            return false;
        }
        Selection withoutTimeouts() {
            int query = endpoint.indexOf('?');
            if (query < 0) return this;
            var options = java.util.Arrays.stream(endpoint.substring(query + 1).split("&"))
                    .filter(part -> !NUMERIC.contains(decode(part.substring(0, part.indexOf('='))).toLowerCase(Locale.ROOT)))
                    .toList();
            return new Selection(endpoint.substring(0, query) + (options.isEmpty() ? "" : "?" + String.join("&", options)),
                    reference, option);
        }

        String url(String nativeAddress) {
            if (reference == null) return nativeAddress;
            String separator = nativeAddress.startsWith("jdbc:sqlserver:") ? ";"
                    : nativeAddress.contains("?") ? "&" : "?";
            String value = option.equals(PARAMETER) ? reference : JdbcConnections.MANAGED_CA_FILE_PREFIX + reference;
            return nativeAddress + separator + option + "=" + value;
        }
    }

    private ManagedJdbcTrust() {}

    static Map<String, String> parameters() { return CA_PARAMETERS; }

    static Selection parse(String product, String url) {
        if (!JdbcConnections.hasManagedCaReference(url)) return new Selection(url, null);
        String nativeCa = CA_PARAMETERS.get(product);
        if (nativeCa == null) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_UNSUPPORTED");
        if (MYSQL_PRODUCTS.contains(product)) product = "MYSQL";
        boolean sqlServer = product.equals("SQLSERVER");
        String prefix = switch (product) {
            case "SQLSERVER" -> "jdbc:sqlserver://";
            case "MYSQL" -> "jdbc:mysql://";
            case "ORACLE" -> "jdbc:oracle:thin:@tcps://";
            default -> "jdbc:postgresql://";
        };
        int split = url.indexOf(sqlServer ? ';' : '?');
        if (split < prefix.length() || !url.startsWith(prefix) || url.indexOf('#') >= 0)
            throw invalid();
        String base = url.substring(0, split);
        if (base.chars().anyMatch(Character::isWhitespace) || base.indexOf('%') >= 0
                || base.indexOf('=') >= 0 || base.indexOf(';') >= 0 || base.indexOf('\\') >= 0
                || base.substring(prefix.length()).contains("@")) throw invalid();
        var nativeOptions = new LinkedHashMap<String, String>();
        var seen = new java.util.HashSet<String>();
        String reference = null;
        String caOption = PARAMETER;
        String options = url.substring(split + 1);
        if (sqlServer && options.endsWith(";")) options = options.substring(0, options.length() - 1);
        for (String part : options.split(sqlServer ? ";" : "&", -1)) {
            int equals = part.indexOf('=');
            if (equals < 1) throw invalid();
            String key = decode(part.substring(0, equals)).toLowerCase(Locale.ROOT);
            String value = decode(part.substring(equals + 1));
            if (!seen.add(key)) throw invalid();
            if (JdbcConnections.isManagedCaOption(key, value)) {
                if (reference != null) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_CONFLICT");
                if (key.equalsIgnoreCase(PARAMETER)) {
                    reference = value;
                } else {
                    String prefixValue = JdbcConnections.MANAGED_CA_FILE_PREFIX;
                    if (!key.equalsIgnoreCase(nativeCa) || !value.regionMatches(true, 0, prefixValue, 0, prefixValue.length()))
                        throw invalid();
                    reference = value.substring(prefixValue.length());
                    caOption = nativeCa;
                }
                if (!reference.matches(REF)) throw invalid();
            } else if (safeNativeOption(product, key, value)) {
                nativeOptions.put(key, part);
            } else throw new IllegalArgumentException("CONNECTION_MANAGED_CA_CONFLICT");
        }
        if (reference == null) throw invalid();
        if (product.equals("ORACLE") && nativeOptions.size() == 1)
            throw new IllegalArgumentException("CONNECTION_MANAGED_CA_CONFLICT");
        String separator = sqlServer ? ";" : "&";
        String nativeAddress = base + (nativeOptions.isEmpty() ? ""
                : (sqlServer ? ";" : "?") + String.join(separator, nativeOptions.values()));
        return new Selection(nativeAddress, reference, caOption);
    }

    private static boolean safeNativeOption(String product, String key, String value) {
        if (product.equals("ORACLE")) return switch (key) {
            case "ssl_server_dn_match" -> value.equals("true");
            case "oracle.net.ssl_allow_weak_dn_match" -> value.equals("false");
            default -> false;
        };
        if (product.equals("SQLSERVER")) return switch (key) {
            case "databasename" -> value.matches("[a-zA-Z0-9_ .-]{1,128}");
            case "encrypt" -> value.equalsIgnoreCase("true") || value.equalsIgnoreCase("strict");
            case "trustservercertificate" -> value.equalsIgnoreCase("false");
            default -> NUMERIC.contains(key) && value.matches("[0-9]{1,9}");
        };
        if (key.equals("sslmode")) return value.equalsIgnoreCase(
                product.equals("MYSQL") ? "VERIFY_IDENTITY" : "verify-full");
        return NUMERIC.contains(key) && value.matches("[0-9]{1,9}")
                || key.equals("applicationname") && value.matches("[a-zA-Z0-9_. -]{1,64}")
                || key.equals("channelbinding") && !product.equals("MYSQL") && value.equals("require");
    }

    static Selection broker(String value) {
        if (value == null || !value.startsWith("rivomesh:")) return null;
        if (!value.startsWith(io.github.rivomesh.api.BrokerCa.PREFIX)
                || !io.github.rivomesh.api.BrokerCa.valid(value)) throw invalid();
        return new Selection(value, value.substring(io.github.rivomesh.api.BrokerCa.PREFIX.length()), "tlsTrustCertsFilePath");
    }

    static byte[] brokerPem(byte[] bytes) {
        if (bytes.length == 0 || bytes[0] != 0x30) return bytes;
        String encoded = Base64.getMimeEncoder(64, new byte[]{10}).encodeToString(bytes);
        return ("-----BEGIN CERTIFICATE-----\n" + encoded + "\n-----END CERTIFICATE-----\n")
                .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    }

    static void validateFile(ManagedFiles files, Selection selection, boolean existing) throws IOException {
        if (selection.reference() == null) return;
        if (files == null) throw new TaskService.Conflict("MANAGED_FILES_UNAVAILABLE");
        var entry = files.entry(selection.id());
        if (entry.kind() != ManagedFiles.Kind.CA || entry.archived() && !existing || selection.version() > entry.version())
            throw invalid();
    }

    static Connection open(ManagedFiles files, String product, String driver, String endpoint, String username,
                           String credential, Map<String, String> defaults) throws SQLException {
        var selection = parse(product, endpoint);
        if (selection.reference() == null) return JdbcConnections.open(driver, endpoint, username, credential, defaults);
        return openPinned(files, selection, product, driver, username, credential, defaults);
    }

    private static Connection openPinned(ManagedFiles files, Selection selection, String product, String driver,
                                         String username, String credential, Map<String, String> defaults)
            throws SQLException {
        return openPinned(certificates(files, selection), selection, product, driver, username, credential, defaults);
    }

    static Connection openPinned(byte[] certificates, Selection selection, String product, String driver,
                                 String username, String credential, Map<String, String> defaults) throws SQLException {
        boolean pem = "sslrootcert".equals(CA_PARAMETERS.get(product));
        return openScoped(material(certificates, pem), material -> {
            Path trust = material.path();
            var properties = new LinkedHashMap<>(defaults);
            if (pem) {
                properties.put("sslmode", "verify-full");
                properties.put("sslrootcert", trust.toString());
            } else {
                String password = material.password();
                switch (MYSQL_PRODUCTS.contains(product) ? "MYSQL" : product) {
                    case "MYSQL" -> {
                        properties.put("sslMode", "VERIFY_IDENTITY");
                        properties.put("trustCertificateKeyStoreUrl", trust.toUri().toASCIIString());
                        properties.put("trustCertificateKeyStorePassword", password);
                        properties.put("trustCertificateKeyStoreType", "PKCS12");
                        properties.put("fallbackToSystemTrustStore", "false");
                    }
                    case "SQLSERVER" -> {
                        if (!java.util.regex.Pattern.compile("(?i);encrypt=").matcher(selection.endpoint()).find())
                            properties.put("encrypt", "true");
                        properties.put("trustServerCertificate", "false");
                        properties.put("trustStore", trust.toString());
                        properties.put("trustStorePassword", password);
                        properties.put("trustStoreType", "PKCS12");
                    }
                    case "ORACLE" -> {
                        properties.put("javax.net.ssl.trustStore", trust.toString());
                        properties.put("javax.net.ssl.trustStorePassword", password);
                        properties.put("javax.net.ssl.trustStoreType", "PKCS12");
                    }
                    default -> throw invalid();
                }
            }
            return JdbcConnections.open(driver, selection.endpoint(), username, credential, properties);
        });
    }

    record Material(Path directory, Path path, String password) implements AutoCloseable {
        @Override public String toString() { return "Managed JDBC trust"; }
        @Override public void close() throws IOException { remove(directory, path); }
    }

    @FunctionalInterface
    interface Opener {
        Connection open(Material material) throws SQLException;
    }

    static Connection openScoped(ManagedFiles files, Selection selection, boolean pem, Opener opener)
            throws SQLException {
        return openScoped(material(files, selection, pem), opener);
    }

    private static Connection openScoped(Material material, Opener opener) throws SQLException {
        Connection connection = null;
        try {
            connection = opener.open(material);
            return scopedConnection(connection, material);
        } catch (SQLException | RuntimeException | Error failure) {
            if (connection != null) {
                try { connection.close(); }
                catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            }
            try { material.close(); }
            catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    static void requireAvailable(ManagedFiles files, Selection selection) throws SQLException {
        certificates(files, selection);
    }

    record CertificateVersion(byte[] content, String expiresAt) {
        byte[] validContent() throws SQLException {
            if (!java.time.Instant.parse(expiresAt).isAfter(java.time.Instant.now()))
                throw new SQLException("CONNECTION_MANAGED_CA_EXPIRED", "08001");
            return content;
        }
    }

    static byte[] certificates(ManagedFiles files, Selection selection) throws SQLException {
        return certificateVersion(files, selection).validContent();
    }

    static CertificateVersion certificateVersion(ManagedFiles files, Selection selection) throws SQLException {
        try {
            validateFile(files, selection, true);
            var content = files.download(selection.id(), selection.version());
            var bytes = Base64.getDecoder().decode(content.base64());
            if (!content.metadata().sha256().equals(ManagedFiles.digest(bytes)))
                throw new IOException("MANAGED_FILE_INTEGRITY");
            var certificate = new CertificateVersion(bytes, content.metadata().expiresAt());
            certificate.validContent();
            return certificate;
        } catch (IOException | java.util.NoSuchElementException | TaskService.Conflict | IllegalArgumentException failure) {
            throw new SQLException("CONNECTION_MANAGED_CA_UNAVAILABLE", "08001", failure);
        }
    }

    static Material material(ManagedFiles files, Selection selection, boolean pem) throws SQLException {
        return material(certificates(files, selection), pem);
    }

    static Material material(byte[] certificates, boolean pem) throws SQLException {
        try {
            Path directory = Files.createTempDirectory("rivomesh-jdbc-ca-");
            Path trust = directory.resolve(pem ? "ca.pem" : "trust.p12");
            String password = pem ? null : UUID.randomUUID().toString();
            try {
                if (pem) PrivateFiles.write(trust, certificates);
                else writeTrustStore(certificates, trust, password);
                return new Material(directory, trust, password);
            } catch (IOException | RuntimeException | Error failure) {
                try { remove(directory, trust); }
                catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        } catch (IOException failure) {
            throw new SQLException("CONNECTION_MANAGED_CA_UNAVAILABLE", "08001", failure);
        }
    }

    private static Connection scopedConnection(Connection connection, Material material) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) return switch (method.getName()) {
                        case "equals" -> proxy == arguments[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        default -> "Managed JDBC connection";
                    };
                    try {
                        Object result = method.invoke(connection, arguments);
                        if (method.getName().equals("close") || method.getName().equals("abort")) material.close();
                        return result;
                    } catch (InvocationTargetException wrapped) {
                        Throwable failure = wrapped.getCause();
                        if (method.getName().equals("close") || method.getName().equals("abort")) {
                            try { material.close(); }
                            catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                        }
                        throw failure;
                    } catch (IOException failure) {
                        throw new SQLException("CONNECTION_MANAGED_CA_CLEANUP_FAILED", "58030", failure);
                    }
                });
    }

    private static void remove(Path directory, Path trust) throws IOException {
        try { Files.deleteIfExists(trust); }
        finally { Files.deleteIfExists(directory); }
    }

    private static void writeTrustStore(byte[] pem, Path path, String password) throws IOException {
        try {
            var trust = KeyStore.getInstance("PKCS12");
            var secret = password.toCharArray();
            trust.load(null, secret);
            var certificates = CertificateFactory.getInstance("X.509")
                    .generateCertificates(new ByteArrayInputStream(pem));
            int i = 0;
            for (var cert : certificates) trust.setCertificateEntry("ca-" + ++i, cert);
            try (var output = new java.io.ByteArrayOutputStream()) {
                trust.store(output, secret);
                PrivateFiles.write(path, output.toByteArray());
            }
        } catch (GeneralSecurityException invalid) {
            throw new IOException("MANAGED_FILE_INTEGRITY", invalid);
        }
    }

    static boolean trustRejected(SQLException failure) {
        if ("CONNECTION_MANAGED_CA_UNAVAILABLE".equals(failure.getMessage())
                || "CONNECTION_MANAGED_CA_EXPIRED".equals(failure.getMessage())) return true;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < 12; depth++, cause = cause.getCause()) {
            if (cause instanceof javax.net.ssl.SSLHandshakeException
                    || cause instanceof javax.net.ssl.SSLPeerUnverifiedException
                    || cause instanceof java.security.cert.CertificateException) return true;
        }
        return false;
    }

    private static String decode(String value) {
        try { return URLDecoder.decode(value, StandardCharsets.UTF_8); }
        catch (IllegalArgumentException malformed) { throw invalid(); }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
    }
}
