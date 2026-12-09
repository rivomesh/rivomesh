package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;

/** Bounded query backed by an installed native JDBC admission provider. */
final class NativeQueryProfile implements ConnectionQuery.Profile {
    @FunctionalInterface
    interface Connector {
        Connection open() throws SQLException;
    }

    private static final Map<String, RestrictedJdbcQueryProvider> PROVIDERS = ServiceLoader.load(RestrictedJdbcQueryProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(RestrictedJdbcQueryProvider::product, provider -> provider));

    static boolean supports(String product) {
        var provider = PROVIDERS.get(product);
        return provider != null && provider.available() && provider.dialect() != null;
    }

    static RestrictedJdbcQueryProvider provider(String product) {
        var provider = PROVIDERS.get(product);
        if (provider == null || !provider.available() || provider.dialect() == null)
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    private final RestrictedJdbcQueryProvider.Dialect dialect;
    private final RestrictedJdbcQueryProvider provider;
    private final String database;
    private final String login;
    private final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables;
    private final Set<RestrictedJdbcQueryProvider.TableScope> allowedTables;
    private final Connector connector;

    NativeQueryProfile(RestrictedJdbcQueryProvider provider, String database, String login, Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables,
                         Connector connector) {
        if (!BoundedSelect.identifier(database) || !BoundedSelect.identifier(login) || tables.isEmpty()) {
            throw new IllegalArgumentException("Invalid native query profile");
        }
        var copy = new HashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
        tables.forEach((table, columns) -> {
            if (table == null || columns.isEmpty() || columns.keySet().stream().anyMatch(name -> !BoundedSelect.identifier(name))) {
                throw new IllegalArgumentException("Invalid native query table profile");
            }
            copy.put(table, Map.copyOf(columns));
        });
        this.provider = provider;
        this.dialect = Objects.requireNonNull(provider.dialect());
        this.database = database;
        this.login = login;
        this.tables = Map.copyOf(copy);
        this.allowedTables = copy.keySet().stream()
                .map(table -> new RestrictedJdbcQueryProvider.TableScope(table.schema(), table.name()))
                .collect(Collectors.toUnmodifiableSet());
        this.connector = Objects.requireNonNull(connector);
    }

    static Connection open(RestrictedJdbcQueryProvider provider, String host, int port, String database, String login,
                           String password, java.nio.file.Path rootCertificate, String sslMode) throws SQLException {
        return provider.open(new RestrictedJdbcQueryProvider.Endpoint(host, port, database, login, password,
                rootCertificate == null ? null : rootCertificate.toString(),
                rootCertificate == null ? sslMode : "verify-full", "rivomesh-connection-query"));
    }

    @Override public boolean timedOut(SQLException failure) { return provider.queryTimedOut(failure); }

    @Override public BoundedSelect parse(String sql, List<?> parameters, int limit) {
        return BoundedSelect.parse(sql, parameters, limit, tables);
    }

    @Override public String sql(BoundedSelect query) {
        return dialect.compile(query.restrictedSelect(), query.predicateUtf16Bytes());
    }

    @Override public void bind(BoundedSelect query, java.sql.PreparedStatement statement) throws SQLException {
        if (dialect.rowLimitFirst()) query.bindLimitFirst(statement);
        else query.bind(statement);
    }

    @Override public Connection open() throws SQLException {
        return connector.open();
    }

    @Override public void secure(Connection connection, ConnectionQuery.Attempt attempt, BoundedSelect query) throws SQLException {
        if (!dialect.secure(connection, attempt::use, database, login, query.restrictedSelect(), allowedTables)) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
        }
    }
}
