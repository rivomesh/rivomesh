package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.StructuredQueryProvider;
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
final class NativeQueryProfile implements ConnectionQuery.JdbcProfile {
    @FunctionalInterface
    interface Connector {
        Connection open() throws SQLException;
    }

    private static final Map<String, RestrictedJdbcQueryProvider> PROVIDERS = ServiceLoader.load(RestrictedJdbcQueryProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(RestrictedJdbcQueryProvider::product, provider -> provider));

    static boolean unavailable(String product) {
        var provider = PROVIDERS.get(product);
        return provider != null && !provider.available();
    }

    static boolean connectionRolesOnly(String product) {
        var provider = PROVIDERS.get(product);
        return provider != null && provider.connectionRolesOnly();
    }

    static boolean supports(String product) {
        var provider = PROVIDERS.get(product);
        return provider != null && provider.available() && (provider.dialect() != null || provider instanceof StructuredQueryProvider);
    }

    static RestrictedJdbcQueryProvider provider(String product) {
        var provider = PROVIDERS.get(product);
        if (provider == null || !provider.available() || provider.dialect() == null && !(provider instanceof StructuredQueryProvider))
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    private final RestrictedJdbcQueryProvider.Dialect dialect;
    private final RestrictedJdbcQueryProvider provider;
    // Saved JDBC logins are driver properties, never interpolated into SQL.
    static boolean savedLogin(String login) {
        return login != null && login.matches("[A-Za-z0-9_][A-Za-z0-9_.@-]{0,255}");
    }

    private final String database;
    private final String login;
    private final java.util.function.Function<BoundedSelect.Table, Map<String, BoundedSelect.Column>> lookup;
    private final Set<RestrictedJdbcQueryProvider.TableScope> allowedTables;
    private final Connector connector;
    private final boolean savedCredential;

    NativeQueryProfile(RestrictedJdbcQueryProvider provider, String database, String login, Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables,
                         Connector connector) {
        this(provider, database, login, tables, connector, false);
    }

    NativeQueryProfile(RestrictedJdbcQueryProvider provider, String database, String login,
                       Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables,
                       Connector connector, boolean savedCredential) {
        this(provider, database, login, tables, connector, savedCredential, null);
    }

    NativeQueryProfile(RestrictedJdbcQueryProvider provider, String database, String login,
                       Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables,
                       Connector connector, boolean savedCredential,
                       java.util.function.Function<BoundedSelect.Table, Map<String, BoundedSelect.Column>> lookup) {
        boolean validIdentity = savedCredential
                ? database != null && database.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}") && savedLogin(login)
                : BoundedSelect.identifier(database) && BoundedSelect.identifier(login);
        if (!validIdentity
                || tables.isEmpty() && (!savedCredential || lookup == null)) {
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
        this.lookup = lookup == null ? Map.copyOf(copy)::get : lookup;
        this.allowedTables = copy.keySet().stream()
                .map(table -> new RestrictedJdbcQueryProvider.TableScope(table.schema(), table.name()))
                .collect(Collectors.toUnmodifiableSet());
        this.connector = Objects.requireNonNull(connector);
        this.savedCredential = savedCredential;
    }

    static Connection open(RestrictedJdbcQueryProvider provider, String host, int port, String database, String login,
                           String password, java.nio.file.Path rootCertificate, String sslMode) throws SQLException {
        return provider.open(new RestrictedJdbcQueryProvider.Endpoint(host, port, database, login, password,
                rootCertificate == null ? null : rootCertificate.toString(),
                rootCertificate == null || sslMode.startsWith("verify-") ? sslMode : "verify-full", "rivomesh-connection-query"));
    }

    @Override public boolean timedOut(SQLException failure) { return provider.queryTimedOut(failure); }

    @Override public String database() { return database; }

    @Override public BoundedSelect parse(String sql, List<?> parameters, int limit) {
        return BoundedSelect.parse(sql, parameters, limit, lookup, dialect.supportsPgSelect());
    }

    @Override public String sql(BoundedSelect query) {
        if (query.plan != null) return query.plan.sql();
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
        var scope = allowedTables.isEmpty()
                ? Set.of(new RestrictedJdbcQueryProvider.TableScope(query.table().schema(), query.table().name()))
                : allowedTables;
        boolean allowed = savedCredential
                ? dialect.secureSavedConnection(connection, attempt::use, database, login, query.restrictedSelect(), scope)
                : dialect.secure(connection, attempt::use, database, login, query.restrictedSelect(), allowedTables);
        if (allowed && query.plan != null) {
            for (var input : query.plan.inputs().subList(1, query.plan.inputs().size())) {
                if (!dialect.secureAdditional(connection, attempt::use, input.check(), savedCredential)) {
                    allowed = false;
                    break;
                }
            }
        }
        if (!allowed) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
        }
    }
}
