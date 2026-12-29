package io.github.rivomesh;

import io.github.rivomesh.api.EmbeddedStorage;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcSessionProvider;

import java.lang.reflect.InvocationTargetException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;

/** Select the requested driver explicitly when several compatible drivers coexist. */
public final class JdbcConnections {
    private static final String MANAGED_FILE_SCHEME = "rivomesh://";
    public static final String MANAGED_CA_FILE_PREFIX = MANAGED_FILE_SCHEME + "files/";

    /** For bounded metadata probes with independent statement and request deadlines. */
    public static void tryNetworkTimeout(Connection connection, int millis) throws SQLException {
        try {
            connection.setNetworkTimeout(Runnable::run, millis);
        } catch (SQLFeatureNotSupportedException | AbstractMethodError unsupported) {
            // Pre-JDBC 4.1 drivers (including Oscar JDBC16) can lack the method entirely.
        }
    }

    public static boolean isManagedCaOption(String key, String value) {
        return key.equalsIgnoreCase("rivomeshCa") || value != null
                && value.regionMatches(true, 0, MANAGED_FILE_SCHEME, 0, MANAGED_FILE_SCHEME.length());
    }

    /** Managed references must be consumed before an address is passed to a native driver. */
    public static boolean hasManagedCaReference(String address) {
        if (address == null) return false;
        for (String part : address.split("[?&;]")) {
            int equals = part.indexOf('=');
            String key = equals < 0 ? part : part.substring(0, equals);
            String value = equals < 0 ? null : part.substring(equals + 1);
            if (isManagedCaOption(key, value)) return true;
            if (part.indexOf('%') < 0) continue;
            try {
                String decodedKey = URLDecoder.decode(key, StandardCharsets.UTF_8);
                if (isManagedCaOption(decodedKey, null) || value != null && isManagedCaOption(decodedKey,
                        URLDecoder.decode(value, StandardCharsets.UTF_8))) return true;
            } catch (IllegalArgumentException malformedOption) {
                // Drivers retain responsibility for non-managed URL options.
            }
        }
        return false;
    }

    private JdbcConnections(){}

    private static final class Sessions {
        private static final Map<String, JdbcSessionProvider> PROVIDERS = load();

        private static Map<String, JdbcSessionProvider> load() {
            var providers = new HashMap<String, JdbcSessionProvider>();
            var fallbacks = new HashMap<String, JdbcSessionProvider>();
            for (var provider : ServiceLoader.load(JdbcSessionProvider.class)) {
                ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
                String driver = provider.driver();
                if (driver == null || driver.isBlank())
                    throw new IllegalStateException("JDBC_SESSION_DRIVER_REQUIRED");
                var registrations = provider.fallback() ? fallbacks : providers;
                if (registrations.putIfAbsent(driver, provider) != null)
                    throw new IllegalStateException("JDBC_SESSION_DUPLICATE_DRIVER " + driver);
            }
            fallbacks.putAll(providers);
            return Map.copyOf(fallbacks);
        }
    }

    public static JdbcSessionProvider.EndpointPolicy endpointPolicy(String driver) {
        var provider = driver == null ? null : Sessions.PROVIDERS.get(driver);
        return provider == null ? null : provider.endpointPolicy();
    }

    public static JdbcSessionProvider.EndpointPolicy requireEndpointPolicy(String driver) {
        var policy = endpointPolicy(driver);
        if (policy == null) throw new IllegalArgumentException("JDBC_SESSION_PROVIDER_NOT_INSTALLED");
        return policy;
    }

    public static boolean tlsRejected(String driver, SQLException failure) {
        var policy = endpointPolicy(driver);
        return policy != null && policy.tlsRejected(failure);
    }

    public static final class DriverFailure extends SQLException {
        private DriverFailure(String code,Throwable cause){super(code,"0A000",cause);}
    }

    public static Connection open(String driver,String url,String username,String password)throws SQLException{
        return open(driver, url, username, password, Map.of());
    }

    public static Connection open(String driver, String url, String username, String password,
                                  Map<String, String> driverProperties) throws SQLException {
        if (hasManagedCaReference(url))
            return io.github.rivomesh.platform.WorkerJdbcTrust.open(driver, url, username, password, driverProperties);
        var session = driver == null ? null : Sessions.PROVIDERS.get(driver);
        try{
            Driver instance=Class.forName(driver).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
            Properties properties = new Properties();
            properties.putAll(driverProperties);
            if (username != null) properties.setProperty("user", username);
            if (password != null) properties.setProperty("password", password);
            if (session != null && session.endpointPolicy() != null) url = session.endpointPolicy().forDriver(url);
            if (session != null) session.configure(properties);
            Connection c;
            long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(8);
            while(true)try{c=instance.connect(url,properties);break;}
            catch(SQLException e){
                if (session != null) {
                    SQLException failure = session.loginFailure(instance,url,properties,e);
                    if (failure != e) throw failure;
                }
                if(!localAutomaticServer(driver,url)||!automaticServerTransition(e)||System.nanoTime()-deadline>=0)throw e;
                try{Thread.sleep(150);}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new SQLTransientConnectionException("JDBC_CONNECT_INTERRUPTED","08001",interrupted);}
            }
            if(c==null)throw new SQLException("DRIVER_URL_MISMATCH","08001");
            try {
                // Logical replication connections do not accept SQL session initialization.
                if (session != null && !"database".equals(properties.getProperty("replication"))) session.initialize(c);
            } catch (SQLException | RuntimeException | LinkageError failure) {
                try { c.close(); } catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
                throw failure;
            }
            return c;
        }catch(SQLException e){
            throw session == null ? e : session.connectionFailure(e);
        }catch(LinkageError error){
            throw incompatibleDriver(error);
        }catch(InvocationTargetException failure){
            if(failure.getCause() instanceof LinkageError error)throw incompatibleDriver(error);
            throw new DriverFailure("JDBC_DRIVER_UNAVAILABLE",failure);
        }catch(Exception e){
            throw new DriverFailure("JDBC_DRIVER_UNAVAILABLE",e);
        }
    }

    public static io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess sourceAccess() { return SourceAccess.INSTANCE; }

    private enum SourceAccess implements io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess {
        INSTANCE;

        @Override public Connection open(String driver, String url, String user, String password,
                                         Map<String, String> options) throws SQLException {
            return JdbcConnections.open(driver, url, user, password, options);
        }

        @Override public javax.net.ssl.SSLSocketFactory managedSslSocketFactory(String url) throws SQLException {
            return io.github.rivomesh.platform.WorkerJdbcTrust.mysqlSocketFactory(url);
        }
    }

    public static boolean maskedDatabaseLogin(String driver, Throwable failure) {
        var session = driver == null ? null : Sessions.PROVIDERS.get(driver);
        SQLException databaseError = Sql.sqlCause(failure);
        return session != null && databaseError != null && session.maskedDatabaseLogin(databaseError);
    }

    public static boolean retryDatabaseLogin(String driver, String url, String username, String password) {
        if (hasManagedCaReference(url)) return false;
        var session = driver == null ? null : Sessions.PROVIDERS.get(driver);
        if (session == null) return false;
        try {
            Driver instance = Class.forName(driver).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
            Properties credentials = new Properties();
            if (username != null) credentials.setProperty("user", username);
            if (password != null) credentials.setProperty("password", password);
            return session.retryDatabaseLogin(instance, url, credentials);
        } catch (ReflectiveOperationException unavailable) {
            return false;
        }
    }

    private static DriverFailure incompatibleDriver(LinkageError failure){
        return new DriverFailure(failure instanceof UnsupportedClassVersionError
                ?"JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED":"JDBC_DRIVER_LINKAGE_INVALID",failure);
    }
    public static boolean localAutomaticServer(String driver,String url){var storage=EmbeddedStorage.installed();return storage!=null&&storage.automaticServer(driver,url);}
    public static boolean automaticServerTransition(SQLException error){var storage=EmbeddedStorage.installed();return storage!=null&&storage.automaticServerTransition(error);}
}
