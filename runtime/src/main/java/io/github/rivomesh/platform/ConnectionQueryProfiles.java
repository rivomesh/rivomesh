package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** Local, administrator-provisioned SQL query profiles. The controller authenticates and authorizes its callers. */
final class ConnectionQueryProfiles {
    enum State { ACTIVE, STALE }

    record View(String connectionId, String connectionRevision, String profileRevision, String executor,
                State state, int tableCount, List<String> readers) {}
    record Entry(String id, String name, String revision, String product) {}
    record Page(List<Entry> connections, String next) {}
    record CatalogTable(String schema, String name, List<CatalogColumn> columns) {}
    record CatalogColumn(String name, String type, boolean redacted) {}
    record Catalog(String database, List<CatalogTable> relations) {}
    record Relation(String type, String comment, List<ColumnDetail> columns, Map<String, List<String>> indexes) {}
    record ColumnDetail(String name, String nativeType, boolean nullable, String comment, boolean queryable) {}

    record Address(String product, String host, int port, String database, String transport,
                   boolean allowPublicKeyRetrieval, boolean trustServerCertificate) {
        String fingerprint() {
            return ConfigurationDocuments.hash((product + "\n" + host + "\n" + port + "\n" + database)
                    .getBytes(StandardCharsets.UTF_8));
        }
    }

    private record TableRule(String schema, String table, Map<String, BoundedSelect.Column> columns) {}

    private record Stored(String connectionId, String connectionRevision, String profileRevision, String executor,
                          String fingerprint, String login, String credential, List<TableRule> tables,
                          Map<String, String> readers) {
        private Stored {
            readers = readers == null ? Map.of() : Map.copyOf(readers);
        }
        @Override public String toString() { return "Query profile " + profileRevision; }
    }

    private record Active(Stored stored, Address address) {}

    private static final Pattern CONNECTION_ID = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");
    private static final Pattern EXECUTOR_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Pattern REVISION = Pattern.compile("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    private static final Pattern SQLSERVER_ENDPOINT = Pattern.compile(
            "jdbc:sqlserver://([A-Za-z0-9][A-Za-z0-9.-]{0,252})(?::([0-9]{1,5}))?;databaseName=([A-Za-z_][A-Za-z0-9_]{0,62})(?:;(.+))?");
    private static final Set<String> POSTGRES_OPTIONS = Set.of("connectTimeout", "socketTimeout", "sslmode");
    private static final Set<String> MYSQL_OPTIONS = Set.of("connectTimeout", "socketTimeout", "sslMode", "useSSL", "allowPublicKeyRetrieval");
    private static final Set<String> SQLSERVER_OPTIONS = Set.of("loginTimeout", "socketTimeout", "encrypt", "trustServerCertificate");
    private static final int MAX_TABLES = 32;
    private static final int MAX_COLUMNS_PER_TABLE = 32;
    private static final int MAX_TOTAL_COLUMNS = 256;
    private static final int MAX_CREDENTIAL_LENGTH = 4096;
    private static final int MAX_RECORD_BYTES = 96 * 1024;

    private final Path directory;
    private final String executor;
    private final ConnectionRegistry registry;
    private final Path rootCertificate;
    private final Path mysqlTrustStore;
    private final String mysqlTrustStorePassword;
    private final Path sqlServerTrustStore;
    private final String sqlServerTrustStorePassword;
    private final java.util.concurrent.Semaphore catalogSlots = new java.util.concurrent.Semaphore(4);

    /**
     * Use one store per controller and executor. The certificate path is trusted controller configuration
     * and is independent of the saved JDBC endpoint and of any provisioning request.
     */
    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate) {
        this(privateDirectory, localExecutor, registry, trustedRootCertificate, null, null);
    }

    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate, Path mysqlTrustStore, String mysqlTrustStorePassword) {
        this(privateDirectory, localExecutor, registry, trustedRootCertificate, mysqlTrustStore, mysqlTrustStorePassword, null, null);
    }

    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate, Path mysqlTrustStore, String mysqlTrustStorePassword,
                            Path sqlServerTrustStore, String sqlServerTrustStorePassword) {
        if (localExecutor == null || !EXECUTOR_ID.matcher(localExecutor).matches()) throw invalid();
        this.directory = Objects.requireNonNull(privateDirectory).toAbsolutePath().normalize();
        this.executor = localExecutor;
        this.registry = Objects.requireNonNull(registry);
        this.rootCertificate = trustedRootCertificate == null ? null : trustedRootCertificate.toAbsolutePath().normalize();
        this.mysqlTrustStore = mysqlTrustStore == null ? null : mysqlTrustStore.toAbsolutePath().normalize();
        if (this.mysqlTrustStore != null && !credential(mysqlTrustStorePassword)) {
            throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CA_REQUIRED");
        }
        this.mysqlTrustStorePassword = mysqlTrustStorePassword;
        this.sqlServerTrustStore = sqlServerTrustStore == null ? null : sqlServerTrustStore.toAbsolutePath().normalize();
        if (this.sqlServerTrustStore != null && !credential(sqlServerTrustStorePassword)) {
            throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CA_REQUIRED");
        }
        this.sqlServerTrustStorePassword = sqlServerTrustStorePassword;
    }

    private static boolean trustAvailable(Path path) {
        return path == null || Files.isRegularFile(path);
    }

    boolean supports(String product) {
        return "POSTGRESQL".equals(product) && trustAvailable(rootCertificate)
                || "MYSQL".equals(product) && trustAvailable(mysqlTrustStore)
                || "SQLSERVER".equals(product) && trustAvailable(sqlServerTrustStore) && SqlServerQueryProfile.driverAvailable();
    }

    synchronized View view(String connectionId, String expectedConnectionRevision) throws IOException {
        var definition = connection(connectionId, expectedConnectionRevision);
        Stored stored = read(connectionId);
        if (stored == null) return null;
        State state = matches(stored, definition) ? State.ACTIVE : State.STALE;
        return view(stored, state);
    }

    synchronized View provision(String connectionId, String expectedConnectionRevision, String expectedProfileRevision,
                                String login, String credential,
                                Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables) throws IOException {
        var definition = connection(connectionId, expectedConnectionRevision);
        Address address = address(definition);
        validateCredentials(definition, login, credential);
        List<TableRule> allowed = tableRules(tables);
        if ("MYSQL".equals(address.product()) && allowed.stream().anyMatch(table -> !address.database().equals(table.schema()))) {
            throw invalid();
        }
        if ("SQLSERVER".equals(address.product()) && allowed.stream().anyMatch(table -> "sys".equals(table.schema()))) throw invalid();
        Stored previous = read(connectionId);
        compare(previous, expectedProfileRevision);
        var stored = new Stored(connectionId, definition.revision(), UUID.randomUUID().toString(), executor,
                address.fingerprint(), login, credential, allowed, Map.of());
        write(stored);
        return view(stored, State.ACTIVE);
    }

    synchronized View grant(String id, String connectionRevision, String profileRevision,
                            Map<String, String> readers) throws IOException {
        var definition = connection(id, connectionRevision);
        var prior = read(id);
        if (prior == null || !matches(prior, definition)) throw changed();
        compare(prior, profileRevision);
        validateReaders(readers);
        var stored = new Stored(id, connectionRevision, UUID.randomUUID().toString(), executor, prior.fingerprint(),
                prior.login(), prior.credential(), prior.tables(), readers);
        write(stored);
        return view(stored, State.ACTIVE);
    }

    synchronized View readerView(String id, String revision, String actor, String actorKey) throws IOException {
        Stored stored = readable(id, revision, actor, actorKey);
        return new View(stored.connectionId(), stored.connectionRevision(), stored.profileRevision(), stored.executor(),
                State.ACTIVE, stored.tables().size(), List.of());
    }

    synchronized Page readerPage(String after, int limit, String actor, String actorKey) throws IOException {
        if (after == null || !after.isEmpty() && !CONNECTION_ID.matcher(after).matches() || limit < 1 || limit > 50)
            throw invalid();
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) return new Page(List.of(), null);
        List<String> ids;
        try (var paths = Files.list(directory)) {
            ids = paths.map(p -> p.getFileName().toString()).filter(name -> name.endsWith(".query-profile"))
                    .map(name -> name.substring(0, name.length() - ".query-profile".length()))
                    .filter(id -> CONNECTION_ID.matcher(id).matches() && id.compareTo(after) > 0).sorted().toList();
        }
        List<Entry> entries = new ArrayList<>();
        for (String id : ids) {
            Stored stored = read(id);
            if (!granted(stored, actor, actorKey)) continue;
            try {
                var definition = connection(id, stored.connectionRevision());
                if (!matches(stored, definition)) continue;
                if (entries.size() == limit)
                    return new Page(List.copyOf(entries), entries.getLast().id());
                entries.add(new Entry(id, definition.name(), definition.revision(), definition.product()));
            } catch (TaskService.Conflict | NoSuchElementException stale) {
                // Stale or removed connections are omitted from the granted directory.
            }
        }
        return new Page(List.copyOf(entries), null);
    }

    private Stored readable(String id, String revision, String actor, String actorKey) throws IOException {
        if (id == null || !CONNECTION_ID.matcher(id).matches()) throw invalid();
        Stored stored = read(id);
        if (!granted(stored, actor, actorKey)) throw new SecurityException("FORBIDDEN");
        if (!matches(stored, connection(id, revision))) throw changed();
        return stored;
    }

    private static boolean granted(Stored stored, String actor, String actorKey) {
        return stored != null && actorKey != null && actorKey.equals(stored.readers().get(actor));
    }

    private static void validateReaders(Map<String, String> readers) {
        if (readers == null || readers.size() > AccountDirectory.MAX_USERS) throw invalid();
        for (var reader : readers.entrySet()) {
            if (!reader.getKey().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || !reader.getValue().matches("[0-9a-f]{64}")) throw invalid();
        }
    }

    private void write(Stored stored) throws IOException {
        String connectionId = stored.connectionId();
        String sealed = cipher(true).seal(scope(connectionId), Model.JSON.writeValueAsString(stored));
        if (sealed.length() > MAX_RECORD_BYTES) throw invalid();
        PrivateFiles.write(path(connectionId), sealed.getBytes(StandardCharsets.US_ASCII));
    }

    synchronized void revoke(String connectionId, String expectedConnectionRevision, String expectedProfileRevision) throws IOException {
        connection(connectionId, expectedConnectionRevision);
        Stored previous = read(connectionId);
        if (expectedProfileRevision == null || previous == null) throw changed();
        compare(previous, expectedProfileRevision);
        PrivateFiles.delete(path(connectionId));
    }

    /** Can be passed directly as the bounded query resolver. No profile is returned across executors or revisions. */
    synchronized ConnectionQuery.Profile resolve(ConnectionQuery.Scope request) {
        Active current = active(request);
        if (current == null) return null;
        var address = current.address();
        var stored = current.stored();
        if (request.profileRevision() != null && !request.profileRevision().equals(stored.profileRevision())) return null;
        var tables = tables(stored.tables());
        if ("MYSQL".equals(address.product())) {
            return new MysqlQueryProfile(address.host(), address.port(), address.database(), stored.login(),
                    stored.credential(), mysqlTrustStore, mysqlTrustStorePassword, address.transport(), address.allowPublicKeyRetrieval(), tables,
                    () -> requireActive(request, stored.profileRevision()));
        }
        if ("SQLSERVER".equals(address.product())) {
            return new SqlServerQueryProfile(address.host(), address.port(), address.database(), stored.login(),
                    stored.credential(), sqlServerTrustStore, sqlServerTrustStorePassword, address.transport(), address.trustServerCertificate(), tables,
                    () -> requireActive(request, stored.profileRevision()));
        }
        return new PostgresQueryProfile(address.database(), stored.login(), tables, () -> {
            requireActive(request, stored.profileRevision());
            return PostgresQueryProfile.openQuery(address.host(), address.port(), address.database(), stored.login(),
                    stored.credential(), rootCertificate, address.transport());
        });
    }

    Catalog catalog(ConnectionQuery.Scope scope) {
        var profile = catalogProfile(scope);
        return new Catalog(profile.address().database(), profile.stored().tables().stream()
                .map(table -> new CatalogTable(table.schema(), table.table(), table.columns().entrySet().stream()
                        .map(column -> new CatalogColumn(column.getKey(), column.getValue().type().name(),
                                column.getValue().redacted())).toList())).toList());
    }

    Relation relation(ConnectionQuery.Scope scope, String schema, String name) {
        var selection = new BoundedSelect.Table(schema, name);
        var access = catalogProfile(scope);
        var rule = access.stored().tables().stream()
                .filter(table -> table.schema().equals(selection.schema()) && table.table().equals(selection.name()))
                .findFirst().orElseThrow(() -> new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN));
        var profile = resolve(scope);
        if (profile == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        if (!catalogSlots.tryAcquire()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.BUSY);
        try (var connection = profile.open()) {
            if ("SQLSERVER".equals(access.address().product())) {
                var relation = sqlServerRelation(connection, rule);
                requireActive(scope, access.stored().profileRevision());
                return relation;
            }
            var metadata = connection.getMetaData();
            boolean mysql = "MYSQL".equals(access.address().product());
            String catalog = mysql ? schema : access.address().database();
            String schemaPattern = mysql ? null : catalogPattern(schema, metadata.getSearchStringEscape());
            String namePattern = catalogPattern(name, metadata.getSearchStringEscape());
            String kind = null;
            String comment = null;
            try (var result = metadata.getTables(catalog, schemaPattern, namePattern, new String[]{"TABLE", "VIEW"})) {
                while (result.next()) {
                    if (!name.equals(result.getString("TABLE_NAME"))
                            || !schema.equals(result.getString(mysql ? "TABLE_CAT" : "TABLE_SCHEM"))) continue;
                    kind = result.getString("TABLE_TYPE");
                    comment = catalogText(result.getString("REMARKS"));
                    break;
                }
            }
            if (kind == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
            var columns = new LinkedHashMap<String, ColumnDetail>();
            try (var result = metadata.getColumns(catalog, schemaPattern, namePattern, "%")) {
                while (result.next()) {
                    String column = result.getString("COLUMN_NAME");
                    if (!name.equals(result.getString("TABLE_NAME"))
                            || !schema.equals(result.getString(mysql ? "TABLE_CAT" : "TABLE_SCHEM"))
                            || !rule.columns().containsKey(column)) continue;
                    columns.put(column, new ColumnDetail(column, catalogText(result.getString("TYPE_NAME")),
                            result.getInt("NULLABLE") != java.sql.DatabaseMetaData.columnNoNulls,
                            catalogText(result.getString("REMARKS")),
                            "TABLE".equals(kind) && !"YES".equals(result.getString("IS_GENERATEDCOLUMN"))));
                }
            }
            var indexes = new LinkedHashMap<String, List<String>>();
            var hidden = new java.util.HashSet<String>();
            if (!"VIEW".equals(kind)) {
                try (var result = metadata.getIndexInfo(catalog, mysql ? null : schema, name, false, true)) {
                    while (result.next()) {
                        String index = result.getString("INDEX_NAME");
                        if (index == null) continue;
                        String column = result.getString("COLUMN_NAME");
                        if (column == null || !columns.containsKey(column)) hidden.add(index);
                        else if (indexes.size() < 64 || indexes.containsKey(index)) {
                            var fields = indexes.computeIfAbsent(index, ignored -> new ArrayList<>());
                            if (fields.size() < MAX_COLUMNS_PER_TABLE) fields.add(column);
                            else hidden.add(index);
                        }
                    }
                }
            }
            indexes.keySet().removeAll(hidden);
            requireActive(scope, access.stored().profileRevision());
            return new Relation(kind, comment, List.copyOf(columns.values()), indexes);
        } catch (java.sql.SQLTimeoutException timeout) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.TIMEOUT);
        } catch (SQLException rejected) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
        } finally {
            catalogSlots.release();
        }
    }

    private static Relation sqlServerRelation(java.sql.Connection connection, TableRule rule) throws SQLException {
        String relationSql = """
                SELECT o.object_id, o.type, CONVERT(nvarchar(1024), p.value)
                FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id
                LEFT JOIN sys.extended_properties p ON p.class=1 AND p.major_id=o.object_id
                    AND p.minor_id=0 AND p.name=N'MS_Description'
                WHERE s.name=? AND o.name=? AND o.type IN ('U','V') AND o.is_ms_shipped=0
                    AND HAS_PERMS_BY_NAME(QUOTENAME(s.name)+N'.'+QUOTENAME(o.name),'OBJECT','SELECT')=1
                """;
        int object;
        String kind;
        String comment;
        try (var statement = connection.prepareStatement(relationSql)) {
            statement.setQueryTimeout(3);
            statement.setNString(1, rule.schema());
            statement.setNString(2, rule.table());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_REJECTED);
                object = result.getInt(1);
                kind = "V".equals(result.getString(2).trim()) ? "VIEW" : "TABLE";
                comment = result.getString(3);
            }
        }
        var columns = new LinkedHashMap<String, ColumnDetail>();
        try (var statement = connection.prepareStatement("""
                SELECT c.name, TYPE_NAME(c.user_type_id), c.is_nullable, CONVERT(nvarchar(1024), p.value),
                    CASE WHEN c.is_computed=0 AND c.encryption_type IS NULL AND c.user_type_id=c.system_type_id
                         THEN 1 ELSE 0 END
                FROM sys.columns c LEFT JOIN sys.extended_properties p ON p.class=1 AND p.major_id=c.object_id
                    AND p.minor_id=c.column_id AND p.name=N'MS_Description'
                WHERE c.object_id=? AND c.is_hidden=0 ORDER BY c.column_id
                """)) {
            statement.setQueryTimeout(3);
            statement.setInt(1, object);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    String column = result.getString(1);
                    if (rule.columns().containsKey(column)) columns.put(column, new ColumnDetail(column,
                            result.getString(2), result.getBoolean(3), result.getString(4),
                            "TABLE".equals(kind) && result.getBoolean(5)));
                }
            }
        }
        var indexes = new LinkedHashMap<String, List<String>>();
        var hidden = new java.util.HashSet<String>();
        try (var statement = connection.prepareStatement("""
                SELECT TOP (4096) i.name, c.name
                FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
                LEFT JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
                WHERE i.object_id=? AND i.name IS NOT NULL AND i.is_hypothetical=0
                ORDER BY i.index_id, ic.index_column_id
                """)) {
            statement.setQueryTimeout(3);
            statement.setInt(1, object);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    String index = result.getString(1), column = result.getString(2);
                    if (column == null || !columns.containsKey(column)) hidden.add(index);
                    else if (indexes.size() < 64 || indexes.containsKey(index)) {
                        var fields = indexes.computeIfAbsent(index, ignored -> new ArrayList<>());
                        if (fields.size() < MAX_COLUMNS_PER_TABLE) fields.add(column);
                        else hidden.add(index);
                    }
                }
            }
        }
        indexes.keySet().removeAll(hidden);
        return new Relation(kind, comment, List.copyOf(columns.values()), indexes);
    }

    private synchronized Active catalogProfile(ConnectionQuery.Scope scope) {
        Active current = active(scope);
        if (current == null || scope.profileRevision() != null
                && !scope.profileRevision().equals(current.stored().profileRevision()))
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        return current;
    }

    private static String catalogPattern(String value, String escape) {
        return escape == null || escape.isEmpty() ? value
                : value.replace(escape, escape + escape).replace("_", escape + "_");
    }

    private static String catalogText(String value) {
        return value == null || value.length() <= 1024 ? value : value.substring(0, 1024);
    }

    private synchronized void requireActive(ConnectionQuery.Scope request, String profileRevision) {
        Active current = active(request);
        if (current == null || !current.stored().profileRevision().equals(profileRevision)) {
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        }
    }

    private Active active(ConnectionQuery.Scope request) {
        if (request == null || !executor.equals(request.executor())) return null;
        try {
            var definition = connection(request.connectionId(), request.revision());
            Stored stored = read(request.connectionId());
            if (stored == null || !matches(stored, definition)) return null;
            return new Active(stored, address(definition));
        } catch (IOException | NoSuchElementException | IllegalArgumentException | TaskService.Conflict unavailable) {
            return null;
        }
    }

    private ConnectionRegistry.Definition connection(String id, String revision) throws IOException {
        if (id == null || !CONNECTION_ID.matcher(id).matches() || !revision(revision)) throw invalid();
        var definition = registry.binding(id, revision);
        if (!supports(definition.product())) {
            throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE");
        }
        return definition;
    }

    private static boolean matches(Stored stored, ConnectionRegistry.Definition definition) {
        if (!stored.connectionRevision().equals(definition.revision())) return false;
        return stored.fingerprint().equals(address(definition).fingerprint());
    }

    static Address address(ConnectionRegistry.Definition definition) {
        String incompatible = "CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED";
        String endpoint = definition.endpoint();
        if ("SQLSERVER".equals(definition.product())) return sqlServerAddress(endpoint, incompatible);
        boolean mysql = "MYSQL".equals(definition.product());
        String prefix = mysql ? "jdbc:mysql://" : "jdbc:postgresql://";
        if (endpoint == null || !endpoint.startsWith(prefix)) throw new IllegalArgumentException(incompatible);
        URI address;
        try {
            address = URI.create(endpoint.substring("jdbc:".length()));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(incompatible);
        }
        String host = address.getHost();
        String path = address.getRawPath();
        int defaultPort = mysql ? 3306 : 5432;
        int port = address.getPort() < 0 ? defaultPort : address.getPort();
        String expectedAuthority = host + (address.getPort() < 0 ? "" : ":" + address.getPort());
        if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
                || !expectedAuthority.equals(address.getRawAuthority()) || port < 1 || port > 65535
                || address.getRawFragment() != null
                || path == null || !path.startsWith("/") || !BoundedSelect.identifier(path.substring(1))) {
            throw new IllegalArgumentException(incompatible);
        }
        String database = path.substring(1);
        if (mysql && List.of("mysql", "sys", "performance_schema", "information_schema").contains(database)) {
            throw new IllegalArgumentException(incompatible);
        }
        var options = endpointOptions(address.getRawQuery(), "&", mysql ? MYSQL_OPTIONS : POSTGRES_OPTIONS, incompatible);
        if (mysql) {
            String legacy = options.get("useSSL");
            if (legacy != null && options.containsKey("sslMode")) throw new IllegalArgumentException(incompatible);
            String transport = options.getOrDefault("sslMode", "false".equals(legacy) ? "DISABLED" : "PREFERRED");
            if (!Set.of("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY").contains(transport))
                throw new IllegalArgumentException(incompatible);
            return new Address(definition.product(), host.toLowerCase(Locale.ROOT), port, database, transport,
                    "true".equals(options.get("allowPublicKeyRetrieval")), false);
        }
        String transport = options.getOrDefault("sslmode", "prefer");
        if (!Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full").contains(transport))
            throw new IllegalArgumentException(incompatible);
        return new Address(definition.product(), host.toLowerCase(Locale.ROOT), port, database, transport, false, false);
    }

    private static Address sqlServerAddress(String endpoint, String incompatible) {
        if (endpoint == null) throw new IllegalArgumentException(incompatible);
        var match = SQLSERVER_ENDPOINT.matcher(endpoint);
        if (!match.matches()) throw new IllegalArgumentException(incompatible);
        int port = match.group(2) == null ? 1433 : Integer.parseInt(match.group(2));
        String database = match.group(3);
        if (port < 1 || port > 65535
                || List.of("master", "msdb", "model", "tempdb").contains(database.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException(incompatible);
        }
        var options = endpointOptions(match.group(4), ";", SQLSERVER_OPTIONS, incompatible);
        return new Address("SQLSERVER", match.group(1).toLowerCase(Locale.ROOT), port, database,
                options.getOrDefault("encrypt", "false"), false, "true".equals(options.get("trustServerCertificate")));
    }

    private static Map<String, String> endpointOptions(String parameters, String separator, Set<String> allowed,
                                                       String incompatible) {
        if (parameters == null) return Map.of();
        var result = new HashMap<String, String>();
        for (String parameter : parameters.split(separator, -1)) {
            var parts = parameter.split("=", 2);
            if (parts.length != 2 || !allowed.contains(parts[0]) || result.putIfAbsent(parts[0], parts[1]) != null)
                throw new IllegalArgumentException(incompatible);
            if ((parts[0].endsWith("Timeout") && !parts[1].matches("[0-9]{1,9}"))
                    || (Set.of("useSSL", "allowPublicKeyRetrieval", "encrypt", "trustServerCertificate").contains(parts[0])
                    && !Set.of("true", "false").contains(parts[1]))) throw new IllegalArgumentException(incompatible);
        }
        return result;
    }

    static void validateCredentials(ConnectionRegistry.Definition definition, String login, String credential) {
        if (!BoundedSelect.identifier(login) || !credential(credential)
                || login.equals(definition.username()) || sameCredential(credential, definition.credential())
                || definition.username().isEmpty() && login.equals(System.getProperty("user.name"))) {
            throw credentialsInvalid();
        }
        if (definition.roles() != null) {
            for (var role : definition.roles().values()) {
                if (login.equals(role.username()) || sameCredential(credential, role.credential())) throw credentialsInvalid();
            }
        }
    }

    synchronized void requireDistinctWriter(String connectionId, String login, String credential) throws IOException {
        Stored stored = read(connectionId);
        if (stored != null && (login.equals(stored.login()) || sameCredential(credential, stored.credential()))) {
            throw credentialsInvalid();
        }
    }

    static boolean sameCredential(String query, String operational) {
        if (operational == null) return false;
        byte[] candidate = query.getBytes(StandardCharsets.UTF_8);
        byte[] existing = operational.getBytes(StandardCharsets.UTF_8);
        try {
            return MessageDigest.isEqual(candidate, existing);
        } finally {
            Arrays.fill(candidate, (byte) 0);
            Arrays.fill(existing, (byte) 0);
        }
    }

    private static boolean credential(String value) {
        return value != null && !value.isEmpty() && value.length() <= MAX_CREDENTIAL_LENGTH
                && value.codePoints().noneMatch(cp -> cp == 0 || cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE);
    }

    private static List<TableRule> tableRules(Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables) {
        if (tables == null || tables.isEmpty() || tables.size() > MAX_TABLES) throw invalid();
        var allowed = new ArrayList<TableRule>();
        int count = 0;
        for (var item : tables.entrySet()) {
            var table = item.getKey();
            var columns = item.getValue();
            if (table == null || columns == null || columns.isEmpty() || columns.size() > MAX_COLUMNS_PER_TABLE) throw invalid();
            count += columns.size();
            if (count > MAX_TOTAL_COLUMNS) throw invalid();
            for (var column : columns.entrySet()) {
                if (!BoundedSelect.identifier(column.getKey()) || column.getValue() == null) throw invalid();
            }
            allowed.add(new TableRule(table.schema(), table.name(), Map.copyOf(columns)));
        }
        return List.copyOf(allowed);
    }

    private static Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables(List<TableRule> rules) {
        var tables = new HashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
        if (rules == null || rules.size() > MAX_TABLES) throw invalid();
        for (TableRule rule : rules) {
            if (rule == null || tables.putIfAbsent(new BoundedSelect.Table(rule.schema(), rule.table()), rule.columns()) != null)
                throw invalid();
        }
        return tables;
    }

    private Stored read(String connectionId) throws IOException {
        Path path = path(connectionId);
        try {
            if (Files.isSymbolicLink(directory) || Files.isSymbolicLink(path)) throw corrupt();
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return null;
                throw corrupt();
            }
            String sealed = new String(PrivateFiles.read(path, MAX_RECORD_BYTES), StandardCharsets.US_ASCII);
            String decoded = cipher(false).open(scope(connectionId), sealed);
            Stored stored = Model.JSON.readValue(decoded, Stored.class);
            if (stored == null || !connectionId.equals(stored.connectionId()) || !executor.equals(stored.executor())
                    || !revision(stored.connectionRevision()) || !revision(stored.profileRevision())
                    || stored.fingerprint() == null || !stored.fingerprint().matches("[0-9a-f]{64}")
                    || !BoundedSelect.identifier(stored.login()) || !credential(stored.credential())) throw corrupt();
            tableRules(tables(stored.tables()));
            validateReaders(stored.readers());
            return stored;
        } catch (NoSuchFileException | com.fasterxml.jackson.core.JsonProcessingException | IllegalArgumentException
                 | TaskService.Conflict | ConnectionQuery.Failure failure) {
            throw corrupt();
        }
    }

    private ControlCipher cipher(boolean create) throws IOException {
        Path keyPath = directory.resolve("query-profile.key");
        if (Files.isSymbolicLink(keyPath)) throw corrupt();
        if (Files.notExists(keyPath, LinkOption.NOFOLLOW_LINKS) && create) {
            PrivateFiles.directory(directory);
            try (var previous = Files.newDirectoryStream(directory, "*.query-profile")) {
                if (previous.iterator().hasNext()) throw corrupt();
            }
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            try {
                PrivateFiles.write(keyPath, Base64.getEncoder().encode(key));
            } finally {
                Arrays.fill(key, (byte) 0);
            }
        }
        if (!Files.isRegularFile(keyPath, LinkOption.NOFOLLOW_LINKS)) throw corrupt();
        String encoded = new String(PrivateFiles.read(keyPath, 128), StandardCharsets.US_ASCII);
        try {
            return new ControlCipher(encoded, "local", "connection-query-profiles:" + executor);
        } catch (IllegalArgumentException invalidKey) {
            throw corrupt();
        }
    }

    private Path path(String connectionId) { return directory.resolve(connectionId + ".query-profile"); }
    private String scope(String connectionId) { return "query-profiles/" + connectionId; }

    private static boolean revision(String value) {
        return value != null && REVISION.matcher(value).matches();
    }

    private static void compare(Stored previous, String expectedProfileRevision) {
        if (expectedProfileRevision != null && !revision(expectedProfileRevision)) throw invalid();
        if (!Objects.equals(previous == null ? null : previous.profileRevision(), expectedProfileRevision)) throw changed();
    }

    private static View view(Stored stored, State state) {
        return new View(stored.connectionId(), stored.connectionRevision(), stored.profileRevision(), stored.executor(),
                state, stored.tables().size(), stored.readers().keySet().stream().sorted().toList());
    }

    private static TaskService.Conflict changed() { return new TaskService.Conflict("CONNECTION_QUERY_PROFILE_CHANGED"); }
    private static TaskService.Conflict corrupt() { return new TaskService.Conflict("CONNECTION_QUERY_PROFILE_CORRUPT"); }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("CONNECTION_QUERY_PROFILE_INVALID"); }

    private static IllegalArgumentException credentialsInvalid() {
        return new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID");
    }
}
