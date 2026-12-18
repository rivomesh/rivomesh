package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import io.github.rivomesh.cdc.SnapshotFiles;

import java.io.IOException;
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
                State state, int tableCount, List<String> readers,
                @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                boolean usesConnectionCredential) {
        @com.fasterxml.jackson.annotation.JsonProperty("maxRows")
        public int maxRows() { return BoundedSelect.MAX_ROWS; }

        View(String connectionId, String connectionRevision, String profileRevision, String executor,
             State state, int tableCount, List<String> readers) {
            this(connectionId, connectionRevision, profileRevision, executor, state, tableCount, readers, false);
        }
    }
    record ReaderAccess(String actor, String key, AccountGrants.ResourceScope workspaceConnections,
                        AccountGrants.ResourceScope writerConnections, TenantDirectory.ConnectionAccess tenantAccess) {
        ReaderAccess(String actor,String key,AccountGrants.ResourceScope workspaceConnections,
                     AccountGrants.ResourceScope writerConnections) {
            this(actor,key,workspaceConnections,writerConnections,null);
        }

        static ReaderAccess direct(String actor, String key) {
            return new ReaderAccess(actor, key, AccountGrants.ResourceScope.EMPTY, AccountGrants.ResourceScope.EMPTY);
        }

        boolean canDiscoverConnections() {
            return workspaceConnections.available() || writerConnections.available();
        }

        boolean mayRead(String id) {
            return workspaceConnections.contains(id) || writerConnections.contains(id);
        }

        boolean permits(Stored stored, ConnectionRegistry.Definition definition) {
            return permitsJdbc(definition) || isDirectReader(stored);
        }

        boolean permitsJdbc(ConnectionRegistry.Definition definition) {
            if (tenantAccess != null && (!tenantAccess.owns(definition.id()) || !tenantAccess.canUseTrust(definition))) return false;
            return workspaceConnections.contains(definition.id())
                    || writerConnections.contains(definition.id()) && WorkspaceWriter.supports(definition.product());
        }

        private boolean isDirectReader(Stored stored) {
            return key != null && stored != null && key.equals(stored.readers().get(actor));
        }

        boolean connectionActive(ConnectionRegistry.Definition definition, Stored stored) {
            return definition.archivedAt() == null || isDirectReader(stored);
        }
    }
    record Entry(String id, String name, String revision, String product,
                 @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                 boolean filePreview) {
        Entry(String id, String name, String revision, String product) {
            this(id, name, revision, product, false);
        }
    }
    record Unavailable(String id, String name, String product, String reason) {}
    record Page(List<Entry> connections, String next,
                @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                boolean filePreviewRouting,
                @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                List<Unavailable> unavailable) {
        Page(List<Entry> connections, String next, boolean filePreviewRouting) {
            this(connections, next, filePreviewRouting, List.of());
        }
        Page(List<Entry> connections, String next) {
            this(connections, next, false);
        }
    }
    record CatalogTable(String schema, String name, List<CatalogColumn> columns) {}
    record CatalogColumn(String name, String type, boolean redacted) {}
    record Catalog(String database, List<CatalogTable> relations,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   List<String> schemas) {
        Catalog(String database, List<CatalogTable> relations) { this(database, relations, null); }
    }

    record DestinationSchemas(String uniqueBusinessSchema, Set<String> managementSchemas) {}
    record Relation(String type, String comment, List<ColumnDetail> columns, Map<String, List<String>> indexes) {}
    record ColumnDetail(String name, String nativeType, boolean nullable, String comment, boolean queryable) {}

    record Address(String product, String host, int port, String database, String transport,
                   boolean allowPublicKeyRetrieval, boolean trustServerCertificate,
                   String certificatePath, boolean explicitTransport, ManagedJdbcTrust.Selection managedTrust) {
        Address(String product, String host, int port, String database, String transport,
                boolean allowPublicKeyRetrieval, boolean trustServerCertificate) {
            this(product, host, port, database, transport, allowPublicKeyRetrieval, trustServerCertificate, null, false, null);
        }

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

    private record Active(Stored stored, Address address, String businessSchema, Set<String> managementSchemas,
                          boolean discoversSchemas) {
        Active(Stored stored, Address address) { this(stored, address, null, Set.of(), false); }
        boolean usesConnectionCredential() { return stored.tables().isEmpty(); }
    }

    private static final Pattern CONNECTION_ID = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");
    private static final Pattern EXECUTOR_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Pattern REVISION = Pattern.compile("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    private static final int MAX_TABLES = 32;
    private static final int MAX_COLUMNS_PER_TABLE = 32;
    private static final int MAX_TOTAL_COLUMNS = 256;
    private static final int MAX_CREDENTIAL_LENGTH = 4096;
    private static final int MAX_RECORD_BYTES = 96 * 1024;

    private final Path directory;
    private final String executor;
    private final ConnectionRegistry registry;
    private final Path rootCertificate;
    private final Path certificateDirectory;
    private final Map<String, WorkspaceQueryTrust.Trust> queryTrustStores;
    private final java.util.function.BiFunction<String, String, DestinationSchemas> destinationSchemas;
    private final java.util.concurrent.Semaphore catalogSlots = new java.util.concurrent.Semaphore(4);

    /**
     * Use one store per controller and executor. The certificate path is trusted controller configuration
     * and is independent of the saved JDBC endpoint and of any provisioning request.
     */
    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate) {
        this(privateDirectory, localExecutor, registry, trustedRootCertificate, Map.of());
    }

    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate, Map<String, WorkspaceQueryTrust.Trust> queryTrustStores) {
        this(privateDirectory, localExecutor, registry, trustedRootCertificate, null, queryTrustStores);
    }

    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate, Path certificateDirectory, Map<String, WorkspaceQueryTrust.Trust> queryTrustStores) {
        this(privateDirectory, localExecutor, registry, trustedRootCertificate, certificateDirectory, queryTrustStores,
                (connection, revision) -> new DestinationSchemas(null, Set.of()));
    }

    ConnectionQueryProfiles(Path privateDirectory, String localExecutor, ConnectionRegistry registry,
                            Path trustedRootCertificate, Path certificateDirectory, Map<String, WorkspaceQueryTrust.Trust> queryTrustStores,
                            java.util.function.BiFunction<String, String, DestinationSchemas> destinationSchemas) {
        if (localExecutor == null || !EXECUTOR_ID.matcher(localExecutor).matches()) throw invalid();
        this.directory = Objects.requireNonNull(privateDirectory).toAbsolutePath().normalize();
        this.executor = localExecutor;
        this.registry = Objects.requireNonNull(registry);
        this.rootCertificate = trustedRootCertificate == null ? null : trustedRootCertificate.toAbsolutePath().normalize();
        this.certificateDirectory = certificateDirectory;
        this.queryTrustStores = Map.copyOf(queryTrustStores);
        this.destinationSchemas = Objects.requireNonNull(destinationSchemas);
        if (this.queryTrustStores.values().stream().anyMatch(trust -> !credential(trust.password())))
            throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CA_REQUIRED");
    }

    private Path trustStorePath(String product) {
        var trust = queryTrustStores.get(product);
        return trust == null ? null : trust.path();
    }

    private String trustStorePassword(String product) {
        var trust = queryTrustStores.get(product);
        return trust == null ? null : trust.password();
    }

    private static boolean trustAvailable(Path path) {
        return path == null || Files.isRegularFile(path);
    }

    boolean supports(String product) {
        return NativeQueryProfile.supports(product) && trustAvailable(
                NativeQueryProfile.provider(product).trustFormat() == RestrictedJdbcQueryProvider.TrustFormat.KEYSTORE
                        ? trustStorePath(product) : rootCertificate);
    }

    private boolean supports(ConnectionRegistry.Definition definition) {
        if (JdbcConnections.hasManagedCaReference(definition.endpoint()))
            return NativeQueryProfile.supports(definition.product());
        return supports(definition.product());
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
        if (NativeQueryProfile.provider(definition.product()).usesSavedSourceCredential())
            throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE");
        Address address = address(definition);
        validateCredentials(definition, login, credential);
        List<TableRule> allowed = tableRules(tables);
        if (NativeQueryProfile.supports(address.product())) {
            var provider = NativeQueryProfile.provider(address.product());
            if (allowed.stream().anyMatch(table -> !provider.allowedSchema(table.schema())
                    || provider.requireConnectedDatabaseScope() && !address.database().equals(table.schema()))) throw invalid();
        }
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
        return readerView(id, revision, ReaderAccess.direct(actor, actorKey));
    }

    synchronized View readerView(String id, String revision, ReaderAccess access) throws IOException {
        Stored stored = readable(id, revision, access);
        return new View(stored.connectionId(), stored.connectionRevision(), stored.profileRevision(), stored.executor(),
                State.ACTIVE, stored.tables().size(), List.of(), stored.tables().isEmpty());
    }

    synchronized Page readerPage(String after, int limit, String actor, String actorKey) throws IOException {
        return readerPage(after, limit, ReaderAccess.direct(actor, actorKey));
    }

    synchronized Page readerPage(String after, int limit, ReaderAccess access) throws IOException {
        return readerPage(after, limit, access, true, true);
    }

    synchronized Page readerPage(String after, int limit, ReaderAccess access, boolean jdbc, boolean files) throws IOException {
        if (after == null || !after.isEmpty() && !CONNECTION_ID.matcher(after).matches() || limit < 1 || limit > 50)
            throw invalid();
        if (jdbc && !files && access.tenantAccess() != null
                && access.tenantAccess().roles().contains(TenantDirectory.Role.TENANT_ADMIN.name()))
            return administratorPage(after, limit, access);
        List<String> ids = List.of();
        if (jdbc && Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            try (var paths = Files.list(directory)) {
                ids = paths.map(p -> p.getFileName().toString()).filter(name -> name.endsWith(".query-profile"))
                        .map(name -> name.substring(0, name.length() - ".query-profile".length()))
                        .filter(id -> CONNECTION_ID.matcher(id).matches() && id.compareTo(after) > 0).sorted().toList();
            }
        }
        var entries = new java.util.TreeMap<String, Entry>();
        for (String id : ids) {
            if (access.tenantAccess() != null && !access.mayRead(id)) continue;
            Stored stored = read(id);
            if (stored == null || !access.mayRead(id) && !access.isDirectReader(stored)) continue;
            try {
                var definition = connection(id, stored.connectionRevision());
                if (!access.permits(stored, definition) || !matches(stored, definition)
                        || !access.connectionActive(definition, stored)) continue;
                entries.put(id, new Entry(id, definition.name(), definition.revision(), definition.product()));
                if (entries.size() > limit) break;
            } catch (TaskService.Conflict | NoSuchElementException stale) {
                // Stale or removed connections are omitted from the granted directory.
            }
        }
        if (access.canDiscoverConnections()) {
            Set<String> explicit = Set.copyOf(ids);
            for (var definition : registry.queryCandidates(after, limit, candidate ->
                    !explicit.contains(candidate.id())
                            && (files && access.workspaceConnections().contains(candidate.id())
                                      && SnapshotFiles.supports(candidate.product())
                            || jdbc && access.permitsJdbc(candidate)
                                      && savedConnection(candidate, access.writerConnections().contains(candidate.id())) != null))) {
                entries.put(definition.id(), new Entry(definition.id(), definition.name(), definition.revision(),
                        definition.product(), SnapshotFiles.supports(definition.product())));
            }
        }
        var visible = entries.values().stream().limit(limit).toList();
        return new Page(visible, entries.size() > limit ? visible.getLast().id() : null);
    }

    // Page the owned directory once, including explanations only for administrators.
    private Page administratorPage(String after, int limit, ReaderAccess access) throws IOException {
        var candidates = registry.queryCandidates(after, limit, entry ->
                access.mayRead(entry.id()) && access.tenantAccess().canList(entry));
        var available = new ArrayList<Entry>();
        var unavailable = new ArrayList<Unavailable>();
        for (var entry : candidates.stream().limit(limit).toList()) {
            String reason;
            if (!access.permitsJdbc(entry)) reason = "TRUST";
            else if (!NativeQueryProfile.supports(entry.product())) reason = "PRODUCT";
            else if (!supports(entry)) reason = "TRUST";
            else {
                try {
                    readable(entry.id(), entry.revision(), access);
                    available.add(new Entry(entry.id(), entry.name(), entry.revision(), entry.product()));
                    continue;
                } catch (TaskService.Conflict | NoSuchElementException stale) {
                    reason = "STALE";
                } catch (SecurityException | IllegalArgumentException missing) {
                    var provider = NativeQueryProfile.provider(entry.product());
                    reason = provider.usesSavedSourceCredential() || provider.usesSavedDestinationCredential()
                            ? "SETTINGS" : "PROFILE";
                }
            }
            unavailable.add(new Unavailable(entry.id(), entry.name(), entry.product(), reason));
        }
        return new Page(available, candidates.size() > limit ? candidates.get(limit - 1).id() : null,
                false, unavailable);
    }

    private Stored readable(String id, String revision, ReaderAccess access) throws IOException {
        if (id == null || !CONNECTION_ID.matcher(id).matches()) throw invalid();
        if (access.tenantAccess() != null && !access.mayRead(id)) throw new SecurityException("FORBIDDEN");
        Stored stored = read(id);
        if (!access.mayRead(id) && !access.isDirectReader(stored)) throw new SecurityException("FORBIDDEN");
        var definition = connection(id, revision);
        if (stored == null && access.permitsJdbc(definition)) {
            var saved = savedConnection(definition, access.writerConnections().contains(id));
            if (saved != null) return saved.stored();
        }
        if (stored == null || !access.permits(stored, definition)) throw new SecurityException("FORBIDDEN");
        if (!access.connectionActive(definition, stored)) throw new SecurityException("FORBIDDEN");
        if (!matches(stored, definition)) throw changed();
        return stored;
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
    ConnectionQuery.Profile resolve(ConnectionQuery.Scope request) {
        Active current = active(request);
        if (current == null) return null;
        var address = current.address();
        var stored = current.stored();
        if (request.profileRevision() != null && !request.profileRevision().equals(stored.profileRevision())) return null;
        var tables = current.discoversSchemas() ? Map.<BoundedSelect.Table, Map<String, BoundedSelect.Column>>of()
                : current.usesConnectionCredential() ? connectionTables(current, current.businessSchema(), null) : tables(stored.tables());
        if (tables.isEmpty() && !current.discoversSchemas()) return null;
        var provider = NativeQueryProfile.provider(address.product());
        return new NativeQueryProfile(provider, address.database(), stored.login(), tables, () -> {
            requireActive(request, stored.profileRevision());
            if (address.managedTrust() != null) return openManaged(provider, address, stored);
            if (provider.trustFormat() == RestrictedJdbcQueryProvider.TrustFormat.KEYSTORE) {
                var endpoint = new RestrictedJdbcQueryProvider.Endpoint(address.host(), address.port(), address.database(),
                        stored.login(), stored.credential(), null, address.transport(), "rivomesh-connection-query");
                return provider.open(endpoint, new RestrictedJdbcQueryProvider.Transport(
                        trustStorePath(address.product()) == null ? null : trustStorePath(address.product()).toString(),
                        trustStorePassword(address.product()),
                        address.trustServerCertificate(), JdbcConnections::open, address.allowPublicKeyRetrieval()));
            }
            return NativeQueryProfile.open(provider, address.host(), address.port(), address.database(), stored.login(),
                    stored.credential(), certificate(address), verifiedTransport(address));
        }, current.usesConnectionCredential(), current.discoversSchemas()
                ? table -> connectionTables(current, table.schema(), table.name()).get(table) : null);
    }

    private java.sql.Connection openManaged(RestrictedJdbcQueryProvider provider, Address address, Stored stored)
            throws SQLException {
        boolean pem = provider.trustFormat() == RestrictedJdbcQueryProvider.TrustFormat.ROOT_CERTIFICATE;
        try {
            return ManagedJdbcTrust.openScoped(registry.managedFiles(), address.managedTrust(), pem, material -> {
                if (pem) return NativeQueryProfile.open(provider, address.host(), address.port(), address.database(),
                        stored.login(), stored.credential(), material.path(), address.transport());
                var endpoint = new RestrictedJdbcQueryProvider.Endpoint(address.host(), address.port(), address.database(),
                        stored.login(), stored.credential(), null, address.transport(), "rivomesh-connection-query");
                return provider.open(endpoint, new RestrictedJdbcQueryProvider.Transport(material.path().toString(),
                        material.password(), false, JdbcConnections::open, false));
            });
        } catch (SQLException failure) {
            if (ManagedJdbcTrust.trustRejected(failure))
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.TRUST_REJECTED);
            throw failure;
        }
    }

    Catalog catalog(ConnectionQuery.Scope scope, String schema) {
        var profile = catalogProfile(scope);
        if (schema != null && (!profile.discoversSchemas() || !BoundedSelect.identifier(schema)))
            throw new ConnectionQuery.Failure(ConnectionQuery.Code.INVALID);
        if (profile.discoversSchemas() && schema == null) {
            var schemas = connectionCatalog(profile, (provider, connection) -> provider.querySchemas(connection)).stream()
                    .filter(name -> !profile.managementSchemas().contains(name)).toList();
            requireActive(scope, profile.stored().profileRevision());
            return new Catalog(profile.address().database(), List.of(), schemas);
        }
        if (profile.usesConnectionCredential()) {
            var relations = connectionTables(profile, profile.discoversSchemas() ? schema : profile.businessSchema(), null)
                    .entrySet().stream().map(entry ->
                    new CatalogTable(entry.getKey().schema(), entry.getKey().name(), entry.getValue().entrySet().stream()
                            .map(column -> new CatalogColumn(column.getKey(), column.getValue().type().name(), false)).toList()))
                    .toList();
            requireActive(scope, profile.stored().profileRevision());
            return new Catalog(profile.address().database(), relations);
        }
        return new Catalog(profile.address().database(), profile.stored().tables().stream()
                .map(table -> new CatalogTable(table.schema(), table.table(), table.columns().entrySet().stream()
                        .map(column -> new CatalogColumn(column.getKey(), column.getValue().type().name(),
                                column.getValue().redacted())).toList())).toList());
    }

    Relation relation(ConnectionQuery.Scope scope, String schema, String name) {
        var selection = new BoundedSelect.Table(schema, name);
        var access = catalogProfile(scope);
        if (access.usesConnectionCredential()) {
            if (access.businessSchema() != null && !access.businessSchema().equals(schema))
                throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
            var columns = connectionTables(access, access.discoversSchemas() ? schema : access.businessSchema(),
                    access.discoversSchemas() ? name : null).get(selection);
            if (columns == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN);
            requireActive(scope, access.stored().profileRevision());
            return new Relation("TABLE", null, columns.entrySet().stream().map(column ->
                    new ColumnDetail(column.getKey(), column.getValue().type().name(), true, null, true)).toList(), Map.of());
        }
        var rule = access.stored().tables().stream()
                .filter(table -> table.schema().equals(selection.schema()) && table.table().equals(selection.name()))
                .findFirst().orElseThrow(() -> new ConnectionQuery.Failure(ConnectionQuery.Code.FORBIDDEN));
        var profile = resolve(scope);
        if (profile == null) throw new ConnectionQuery.Failure(ConnectionQuery.Code.PROFILE_UNAVAILABLE);
        if (!catalogSlots.tryAcquire()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.BUSY);
        try (var connection = profile.open()) {
            if (NativeQueryProfile.supports(access.address().product())) {
                var provider = NativeQueryProfile.provider(access.address().product());
                var nativeRelation = provider.relation(connection, schema, name, rule.columns().keySet());
                if (nativeRelation != null) {
                    requireActive(scope, access.stored().profileRevision());
                    return new Relation(nativeRelation.type(), nativeRelation.comment(), nativeRelation.columns().stream()
                            .map(column -> new ColumnDetail(column.name(), column.nativeType(), column.nullable(),
                                    column.comment(), column.queryable())).toList(), nativeRelation.indexes());
                }
            }
            var metadata = connection.getMetaData();
            boolean catalogByDatabase = NativeQueryProfile.provider(access.address().product()).databaseIsJdbcCatalog();
            String catalog = catalogByDatabase ? schema : access.address().database();
            String schemaPattern = catalogByDatabase ? null : catalogPattern(schema, metadata.getSearchStringEscape());
            String namePattern = catalogPattern(name, metadata.getSearchStringEscape());
            String kind = null;
            String comment = null;
            try (var result = metadata.getTables(catalog, schemaPattern, namePattern, new String[]{"TABLE", "VIEW"})) {
                while (result.next()) {
                    if (!name.equals(result.getString("TABLE_NAME"))
                            || !schema.equals(result.getString(catalogByDatabase ? "TABLE_CAT" : "TABLE_SCHEM"))) continue;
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
                            || !schema.equals(result.getString(catalogByDatabase ? "TABLE_CAT" : "TABLE_SCHEM"))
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
                try (var result = metadata.getIndexInfo(catalog, catalogByDatabase ? null : schema, name, false, true)) {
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
            if (stored == null) {
                // Only a server-selected reader view carries the discovery revision.
                if (request.profileRevision() != null) {
                    var discovery = savedConnection(definition, true);
                    if (discovery != null && request.profileRevision().equals(discovery.stored().profileRevision()))
                        return discovery;
                }
                return savedConnection(definition, false);
            }
            if (!matches(stored, definition)) return null;
            return new Active(stored, address(definition));
        } catch (IOException | NoSuchElementException | IllegalArgumentException | TaskService.Conflict unavailable) {
            return null;
        }
    }

    private Active savedConnection(ConnectionRegistry.Definition definition, boolean writerGrant) {
        if (definition.archivedAt() != null || !supports(definition)) return null;
        var provider = NativeQueryProfile.provider(definition.product());
        boolean source = provider.usesSavedSourceCredential() && definition.roleEnabled(ConnectionRegistry.Role.SOURCE);
        boolean destination = provider.usesSavedDestinationCredential() && definition.roleEnabled(ConnectionRegistry.Role.SINK);
        if (!source && !destination) return null;
        var role = source ? ConnectionRegistry.Role.SOURCE : ConnectionRegistry.Role.SINK;
        try {
            var address = address(definition);
            var settings = definition.roleSettings(role);
            if (!BoundedSelect.identifier(definition.username()) || !credential(definition.credential())
                    || settings.database() != null && !address.database().equals(settings.database())) return null;
            String schema = settings.businessSchema(), profileRevision = definition.revision();
            var management = new java.util.TreeSet<String>();
            if (settings.managementSchema() != null) management.add(settings.managementSchema());
            boolean discover = role == ConnectionRegistry.Role.SINK && writerGrant && schema == null;
            if (role == ConnectionRegistry.Role.SINK) {
                var mapped = destinationSchemas.apply(definition.id(), definition.revision());
                management.addAll(mapped.managementSchemas());
                if (!discover && schema == null) schema = mapped.uniqueBusinessSchema();
                if (!discover && (!BoundedSelect.identifier(schema) || management.contains(schema))) return null;
                String scope = discover ? "all-schemas\n" + String.join("\n", management) : schema;
                profileRevision = UUID.nameUUIDFromBytes((definition.revision() + "\n" + scope)
                        .getBytes(StandardCharsets.UTF_8)).toString();
            }
            var stored = new Stored(definition.id(), definition.revision(), profileRevision, executor,
                    address.fingerprint(), definition.username(), definition.credential(), List.of(), Map.of());
            return new Active(stored, address, schema, Set.copyOf(management), discover);
        } catch (TaskService.Conflict | IllegalArgumentException unavailable) {
            return null;
        }
    }

    private Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> connectionTables(
            Active profile, String schema, String tableName) {
        if (schema != null && profile.managementSchemas().contains(schema)) return Map.of();
        var rows = connectionCatalog(profile, (provider, connection) -> tableName == null
                ? provider.queryTables(connection, schema) : provider.queryTables(connection, schema, tableName));
        var tables = new LinkedHashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
        for (var table : rows) {
            if (profile.managementSchemas().contains(table.schema())
                    || profile.discoversSchemas() && io.github.rivomesh.TargetOwnership.reserved(table.name())) continue;
            var columns = new LinkedHashMap<String, BoundedSelect.Column>();
            for (var column : table.columns())
                columns.put(column.name(), new BoundedSelect.Column(BoundedSelect.Type.valueOf(column.type().name()), false));
            if (!columns.isEmpty()) tables.put(new BoundedSelect.Table(table.schema(), table.name()), columns);
        }
        return tables;
    }

    @FunctionalInterface
    private interface CatalogRead<T> {
        T read(RestrictedJdbcQueryProvider provider, java.sql.Connection connection) throws SQLException;
    }

    private <T> T connectionCatalog(Active profile, CatalogRead<T> read) {
        if (!catalogSlots.tryAcquire()) throw new ConnectionQuery.Failure(ConnectionQuery.Code.BUSY);
        var address = profile.address();
        var stored = profile.stored();
        var provider = NativeQueryProfile.provider(address.product());
        try (var connection = address.managedTrust() != null ? openManaged(provider, address, stored)
                : NativeQueryProfile.open(provider, address.host(), address.port(), address.database(),
                        stored.login(), stored.credential(), certificate(address), verifiedTransport(address))) {
            return read.read(provider, connection);
        } catch (SQLException failure) {
            throw new ConnectionQuery.Failure(provider.queryTimedOut(failure)
                    ? ConnectionQuery.Code.TIMEOUT : ConnectionQuery.Code.PROFILE_REJECTED);
        } finally {
            catalogSlots.release();
        }
    }

    private ConnectionRegistry.Definition connection(String id, String revision) throws IOException {
        if (id == null || !CONNECTION_ID.matcher(id).matches() || !revision(revision)) throw invalid();
        var definition = registry.jdbcBinding(id, revision);
        if (!supports(definition)) {
            throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE");
        }
        return definition;
    }

    private static boolean matches(Stored stored, ConnectionRegistry.Definition definition) {
        if (!stored.connectionRevision().equals(definition.revision())) return false;
        return stored.fingerprint().equals(address(definition).fingerprint());
    }

    private Path certificate(Address address) {
        if (address.certificatePath() == null) {
            if (address.explicitTransport() && !address.transport().startsWith("verify-")) return null;
            return rootCertificate;
        }
        return WorkspaceQueryTrust.selectCertificate(certificateDirectory, address.certificatePath(),
                "CONNECTION_QUERY_PROFILE_CA_REQUIRED");
    }

    private static String verifiedTransport(Address address) {
        if (address.certificatePath() == null || address.transport().startsWith("verify-")) return address.transport();
        if (!address.explicitTransport()) return "verify-full";
        throw new TaskService.Conflict("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
    }

    static Address address(ConnectionRegistry.Definition definition) {
        if (!NativeQueryProfile.supports(definition.product()))
            throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
        var provider = NativeQueryProfile.provider(definition.product());
        String endpoint = definition.endpoint();
        if (JdbcConnections.hasManagedCaReference(endpoint)) {
            var trust = ManagedJdbcTrust.parse(definition.product(), endpoint);
            if (trust.requiresChannelBinding())
                throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
            var address = provider.address(trust.endpoint());
            String transport = switch (definition.product()) {
                case "MYSQL" -> "VERIFY_IDENTITY";
                case "SQLSERVER" -> "true";
                default -> "verify-full";
            };
            return new Address(definition.product(), address.host(), address.port(), address.database(),
                    transport, false, false, null, true, trust);
        }
        int params = endpoint.indexOf('?');
        String root = null;
        var retained = new ArrayList<String>();
        if (params >= 0 && provider.trustFormat() == RestrictedJdbcQueryProvider.TrustFormat.ROOT_CERTIFICATE
                && endpoint.startsWith("jdbc:postgresql://")) {
            for (String pair : endpoint.substring(params + 1).split("&", -1)) {
                if (pair.startsWith("sslrootcert=")) {
                    String path = pair.substring("sslrootcert=".length());
                    if (root != null || !path.matches("/[A-Za-z0-9/_.-]{1,512}\\.(pem|crt)"))
                        throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
                    root = path;
                } else retained.add(pair);
            }
            endpoint = endpoint.substring(0, params) + (retained.isEmpty() ? "" : "?" + String.join("&", retained));
        }
        var address = provider.address(endpoint);
        return new Address(definition.product(), address.host(), address.port(), address.database(),
                address.transport(), address.allowPublicKeyRetrieval(), address.trustServerCertificate(), root,
                retained.stream().anyMatch(pair -> pair.startsWith("sslmode=")), null);
    }

    static void validateCredentials(ConnectionRegistry.Definition definition, String login, String credential) {
        if (!BoundedSelect.identifier(login) || !credential(credential)
                || login.equals(definition.username()) || sameCredential(credential, definition.credential())
                || definition.username().isEmpty() && login.equals(System.getProperty("user.name"))) {
            throw credentialsInvalid();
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
