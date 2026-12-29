package io.github.rivomesh.platform;


import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import io.github.rivomesh.api.SavedConnectionCommand;
import io.github.rivomesh.api.DatabaseSourceProvider.SavedSourceBinding.Members;
import io.github.rivomesh.api.JdbcConnectionReview;
import io.github.rivomesh.api.JdbcSourceRoleReview.Check;
import io.github.rivomesh.api.JdbcSourceRoleReview.Status;
import io.github.rivomesh.cdc.AnalyticalJdbcProfile;

import io.github.rivomesh.cdc.AnalyticalConnectionV1;

import io.github.rivomesh.cdc.StatefulTargets;
import io.github.rivomesh.cdc.MessageConnectorV1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.Model;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.cdc.JdbcVendorProfiles;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.JdbcEndpointProfiles;
import io.github.rivomesh.api.JdbcEndpointProfile.Purpose;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.cdc.MessageSourceTasks;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.JournalStores;
import io.github.rivomesh.cdc.AnalyticalTargets;
import io.github.rivomesh.cdc.DataWorkspaces;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.NativeSnapshots;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.AnalyticalTargetProvider;

import io.github.rivomesh.cdc.BrokerMessageBindings;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Validated connection definitions with write-only credentials and revision-checked changes. */
final class ConnectionRegistry implements AutoCloseable {
    private static final String PREFIX = "connections/";
    private static final String ACCESS_PREFIX = "connection-status-access/";
    private static final int MAX_STATUS_CONNECTIONS = 200;
    private static final int MAX_RECORD_BYTES = 128 * 1024;
    private static final Pattern ID = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");
    private static final Pattern REPORTED_VERSION = Pattern.compile("(?im)(?:^|\\bVersion +)([0-9]{1,3}(?:[.][0-9]{1,8}){1,4})(?![.0-9])");
    private static final Map<String, List<Map<String, String>>> PRODUCT_ROLES = new LinkedHashMap<>();
    private static final Set<String> JOURNAL_ONLY_SINK_ROLES = new HashSet<>();

    static {
        for (var row : AdapterCatalog.entries()) {
            if ("JOURNAL".equals(row.get("role"))) continue;
            String product = row.get("id");
            if ("SINK".equals(row.get("role")) && NativeSnapshots.supports(product)
                    && !row.containsKey("snapshotPeer")) continue;
            if ("SINK".equals(row.get("role")) && "PLANNED".equals(row.get("status"))
                    && JdbcWorkspaces.boundCatalog(product)) continue;
            if (!NativeSnapshots.supports(product) && !SnapshotFiles.legacy(product) && !StatefulTargets.supports(product)
                    && !CatalogSnapshots.hasCatalogProfile(product) && JdbcWorkspaces.profile(product) == null
                    && !NativeDataWorkspace.externalSource(product) && !MessageSources.external(product)
                    && (RelationalConnections.profile(product) == null && !AnalyticalConnectionV1.known(product) && BrokerMessageBindings.connectionSchemes(product).isEmpty()
                        && MessageConnectorV1.destination(product) == null
                        || "PLANNED".equals(row.get("status")) && !row.containsKey("providerProblem"))) continue;
            var role = new LinkedHashMap<>(row);
            role.remove("id");
            var profile = Map.copyOf(role);
            PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>()).add(profile);
            String connectionProduct = BrokerMessageBindings.connectionTargetProduct(product);
            if (connectionProduct.equals(product)) connectionProduct = BrokerMessageBindings.connectionSourceProduct(product);
            if (!connectionProduct.equals(product))
                PRODUCT_ROLES.computeIfAbsent(connectionProduct, ignored -> new ArrayList<>()).add(profile);
        }
        RelationalConnections.PROFILES.forEach((product, profile) -> {
            if (profile.sqlRoleStatus() != null)
                PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>())
                        .addFirst(sqlRole(product, profile.sqlRoleStatus()));
        });
        for (String product : JdbcWorkspaces.products()) {
            String status = JdbcWorkspaces.sqlRoleStatus(product);
            if (status != null)
                PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>()).addFirst(sqlRole(product, status));
        }
        for (var profile : EndpointJdbcCatalog.profiles())
            PRODUCT_ROLES.computeIfAbsent(profile.product(), ignored -> new ArrayList<>())
                    .addFirst(sqlRole(profile.product(), profile.sqlStatus()));
        for (var profile : AnalyticalConnectionV1.profiles())
            PRODUCT_ROLES.get(profile.product()).addFirst(sqlRole(profile.product(), profile.sqlStatus()));
        for (String product : CatalogSnapshots.catalogProducts())
            PRODUCT_ROLES.get(product).addFirst(sqlRole(product, CatalogSnapshots.hasCatalogTargetProfile(product) ? "VERIFIED" : "AVAILABLE"));
        for (String product : StatefulTargets.legacyProducts())
            PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>()).addFirst(sqlRole(product, "VERIFIED"));
        for (String product : StatefulTargets.entries()) {
            var roles = PRODUCT_ROLES.get(product);
            if (roles != null && StatefulTargets.external(product) && DataWorkspaces.find(product) != null)
                roles.addFirst(sqlRole(product, "AVAILABLE"));
        }
        for (String product : io.github.rivomesh.cdc.DatabaseSources.externalNativeProducts()) {
            var roles = PRODUCT_ROLES.get(product);
            if (roles != null && NativeDataWorkspace.externalSource(product)
                    && roles.stream().noneMatch(role -> "SQL".equals(role.get("role"))))
                roles.addFirst(sqlRole(product, "AVAILABLE"));
        }
        for (var product : PRODUCT_ROLES.entrySet()) {
            if (!NativeSnapshots.supports(product.getKey())) continue;
            String status = product.getValue().stream().anyMatch(role -> "VERIFIED".equals(role.get("status"))) ? "VERIFIED"
                    : NativeSnapshotWorkspace.available(product.getKey()) ? "AVAILABLE" : "PLANNED";
            product.getValue().addFirst(Map.of("role", "SQL", "status", status));
        }
        for (var connector : MessageConnectors.entries()) {
            String id = connector.profile().product();
            if (MessageConnectors.externalProduct(id)) addMissingSinkRole(id, connector.problem());
        }
        for (var connector : JdbcTargets.entries()) {
            String id = connector.profile().product();
            if (JdbcTargets.external(id)) addMissingSinkRole(id, connector.problem());
        }
        for (var connector : AnalyticalTargets.entries()) {
            if (connector.external()) addMissingSinkRole(connector.profile().product(), connector.problem());
        }
        for (String product : SnapshotFiles.legacyProducts()) {
            if (SnapshotFiles.find(product) == null)
                PRODUCT_ROLES.get(product).addFirst(Map.of("role", "SQL", "status", "PLANNED"));
        }
        for (var connector : SnapshotFiles.entries()) {
            String source = MountedFileWorkspace.status(connector, SnapshotFileProvider.Role.SOURCE);
            String sink = MountedFileWorkspace.status(connector, SnapshotFileProvider.Role.SINK);
            PRODUCT_ROLES.put(connector.profile().product(),
                    List.of(Map.of("role", "SOURCE", "status", source), Map.of("role", "SINK", "status", sink),
                            Map.of("role", "SQL", "status", source)));
        }
        for (String product : new java.util.TreeSet<>(JournalStores.entries().keySet())) {
            if (!AdapterCatalog.providedJournal(product)) continue;
            if (addMissingSinkRole(product, null)) JOURNAL_ONLY_SINK_ROLES.add(product);
        }
    }

    private static boolean addMissingSinkRole(String product, String problem) {
        var roles = PRODUCT_ROLES.computeIfAbsent(product, ignored -> new ArrayList<>());
        if (roles.stream().anyMatch(profile -> "SINK".equals(profile.get("role")))) return false;
        roles.add(problem == null ? Map.of("role", "SINK", "status", "AVAILABLE")
                : Map.of("role", "SINK", "status", "PLANNED", "providerProblem", problem));
        return true;
    }

    private static Map<String, String> sqlRole(String product, String status) {
        String problem = InstalledProductRoles.problem(product, "SQL");
        return problem == null ? Map.of("role", "SQL", "status", status)
                : Map.of("role", "SQL", "status", "PLANNED", "providerProblem", problem);
    }

    enum Role { SOURCE, SINK, SQL }

    record RoleSettings(String database, String businessSchema,
                        String managementSchema, Members sourceMembers, String expectedVersion,
                        Map<String, JsonNode> messageOptions) {
        private static final RoleSettings DEFAULTS = new RoleSettings(null, null, null, null, null, Map.of());

        RoleSettings {
            messageOptions = messageOptions == null ? Map.of() : Map.copyOf(messageOptions);
        }

        Map<String, Object> view(String membersField) {
            var view = new LinkedHashMap<String, Object>();
            if (database != null) view.put("database", database);
            if (businessSchema != null) view.put("businessSchema", businessSchema);
            if (managementSchema != null) view.put("managementSchema", managementSchema);
            messageOptions.forEach((field, value) -> view.put(field, value.deepCopy()));
            if (sourceMembers != null && membersField != null) view.put(membersField, sourceMembers);
            if (expectedVersion != null) view.put("expectedVersion", expectedVersion);
            return view;
        }
    }

    record ProbeObservation(String status, String code, String nodeId, String observedAt, String revision, long elapsedMillis,
                            Role role, String serverVersion,
                            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                            String serverTopology) {}

    record CreatorAccess(String accountKey, String requestId, String signature, boolean revoked) {
        CreatorAccess {
            if (!accountKey.matches("[a-f0-9]{64}") || !requestId.matches("[A-Za-z0-9_-]{8,128}")
                    || !signature.matches("[A-Za-z0-9_-]{43}"))
                throw new IllegalArgumentException("CONNECTION_STORAGE_INVALID");
        }

        boolean belongsTo(String account) { return !revoked && accountKey.equals(account); }
    }

    record Definition(String id, String revision, String name, String product, String endpoint, String username,
                      String credential, String createdAt, String updatedAt, ProbeObservation lastTest,
                      Map<Role, RoleSettings> roles,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      String archivedAt,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      CreatorAccess creatorAccess,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      WorkspaceReadAccess workspaceAccess) {
        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest, Map<Role, RoleSettings> roles,
                   String archivedAt, CreatorAccess creatorAccess) {
            this(id,revision,name,product,endpoint,username,credential,createdAt,updatedAt,lastTest,roles,archivedAt,creatorAccess,null);
        }

        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, null);
        }

        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest, Map<Role, RoleSettings> roles) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, roles, null, null);
        }

        Definition(String id, String revision, String name, String product, String endpoint, String username,
                   String credential, String createdAt, String updatedAt, ProbeObservation lastTest, Map<Role, RoleSettings> roles,
                   String archivedAt) {
            this(id, revision, name, product, endpoint, username, credential, createdAt, updatedAt, lastTest, roles, archivedAt, null);
        }

        Definition withWorkspaceAccess(WorkspaceReadAccess grant) {
            return new Definition(id, revision, name, product, endpoint, username, credential, createdAt,
                    updatedAt, lastTest, roles, archivedAt, creatorAccess, grant);
        }

        Definition {
            product = TargetProduct.canonicalName(product);
            if (roles != null) roles = Map.copyOf(roles);
        }

        private Map<Role, RoleSettings> enabledRoles() {
            return roles == null ? implicitRoles(product) : roles;
        }

        boolean roleEnabled(Role role) {
            return enabledRoles().containsKey(role);
        }

        RoleSettings roleSettings(Role role) {
            RoleSettings settings = enabledRoles().get(role);
            if (settings == null) throw new TaskService.Conflict("CONNECTION_ROLE_DISABLED");
            return settings;
        }

        String brokerTrust(Role role) {
            var settings = role == null ? null : enabledRoles().get(role);
            if (settings == null) return null;
            var options = settings.messageOptions();
            var profile = BrokerMessageBindings.savedOptions(product);
            if (options.containsKey("tlsTrustCertsFilePath")) return options.get("tlsTrustCertsFilePath").textValue();
            if (profile == null) return null;
            var group = options.get(profile.group());
            JsonNode value = group == null ? null : group.get("tlsTrustCertsFilePath");
            return value == null ? null : value.textValue();
        }

        java.util.stream.Stream<ManagedJdbcTrust.Selection> trustSelections() {
            return java.util.stream.Stream.concat(
                    java.util.stream.Stream.of(ManagedJdbcTrust.parse(product, endpoint)).filter(s -> s.reference() != null),
                    enabledRoles().keySet().stream().map(this::brokerTrust).map(ManagedJdbcTrust::broker)
                            .filter(Objects::nonNull));
        }

        Map<String, Object> view() {
            return view(WorkspaceReadAccess.PLATFORM);
        }

        Map<String, Object> view(String tenant) {
            Map<String, Object> view = new LinkedHashMap<>(Map.of("id", id, "revision", revision, "name", name,
                    "product", product, "endpoint", endpoint, "username", username, "credentialConfigured", credential != null,
                    "createdAt", createdAt, "updatedAt", updatedAt, "status", lastTest == null ? "UNTESTED" : lastTest.status));
            if (lastTest != null) view.put("lastTest", lastTest);
            if (archivedAt != null) view.put("archivedAt", archivedAt);
            if (creatorAccess != null) view.put("creatorAccessActive", !creatorAccess.revoked());
            Map<Role, Map<String, Object>> enabled = new EnumMap<>(Role.class);
            enabledRoles().forEach((role, settings) -> enabled.put(role, settings.view(DatabaseSources.savedSourceMembersField(product))));
            view.put("roles", enabled);
            boolean managedTrust = trustSelections().findAny().isPresent();
            if (managedTrust) view.put("managedCa", true);
            if (archivedAt==null) {
                if (tenantNativeData(product)) view.put("readSurfaces",WorkspaceReadAccess.surfaces(this));
                if (WorkspaceReadAccess.operations(this).contains(WorkspaceReadAccess.GROUP_PROGRESS)) view.put("groupProgress",true);
            }
            boolean workspaceWrites = WorkspaceWriter.supports(product);
            view.put("workspaceWrites", workspaceWrites);
            if (workspaceWrites && WorkspaceWriter.requireProvider(product).gridOnly()) view.put("gridOnly",true);
            if (workspaceWrites && WorkspaceWriter.supportsDelete(product)) view.put("workspaceDeleteWrites", true);
            if (workspaceWrites && !WorkspaceWriter.supportsDdl(product)) view.put("workspaceDdlWrites", false);
            if (NativeQueryProfile.supports(product) || JdbcWorkspaces.legacy(product))
                view.put("restrictedQuery", NativeQueryProfile.supports(product));
            return view;
        }
    }

    record Page(List<Map<String, Object>> connections, String next) {}

    record FileReference(String connectionId, String name, String connectionRevision, int version) {}

    List<FileReference> managedFileReferences(String file) throws IOException {
        var references = new ArrayList<FileReference>();
        for (var definition : matchingDefinitions("", 50, entry ->
                entry.trustSelections().anyMatch(selected -> selected.id().equals(file)))) {
            definition.trustSelections().filter(selected -> selected.id().equals(file))
                    .map(ManagedJdbcTrust.Selection::version).distinct().forEach(version ->
                            references.add(new FileReference(definition.id, definition.name, definition.revision, version)));
        }
        return List.copyOf(references);
    }

    record Filters(String query, String product, Role role, String status, String archive) {
        static Filters read(Map<String, String> fields) {
            String query = fields.getOrDefault("q", "").trim().toLowerCase(Locale.ROOT);
            String product = fields.get("product");
            String role = fields.get("role");
            String status = fields.get("status");
            String archive = fields.getOrDefault("archive", "ACTIVE");
            if (query.length() > 128 || query.chars().anyMatch(Character::isISOControl)
                    || product != null && !product.matches("[A-Z][A-Z0-9_]{0,31}")
                    || role != null && !Set.of("SOURCE", "SINK", "SQL").contains(role)
                    || status != null && !Set.of("UNTESTED", "REACHABLE", "FAILED").contains(status)
                    || !Set.of("ACTIVE", "ARCHIVED", "ALL").contains(archive))
                throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
            return new Filters(query, product, role == null ? null : Role.valueOf(role), status, archive);
        }

        boolean matches(Definition entry, ProbeObservation observation, boolean includeEndpoint) {
            if ("ACTIVE".equals(archive) && entry.archivedAt != null || "ARCHIVED".equals(archive) && entry.archivedAt == null
                    || product != null && !product.equals(entry.product)
                    || role != null && !entry.enabledRoles().containsKey(role)
                    || status != null && !status.equals(observation == null ? "UNTESTED" : observation.status()))
                return false;
            if (query.isEmpty()) return true;
            String text = entry.id + " " + entry.name + " " + entry.product + (includeEndpoint ? " " + entry.endpoint : "");
            String searchable = text.toLowerCase(Locale.ROOT).replace('_', ' ');
            return java.util.Arrays.stream(query.split("\\s+")).allMatch(term -> searchable.contains(term.replace('_', ' ')));
        }
    }
    record StatusAccess(String revision, List<String> connections) {
        StatusAccess { connections = List.copyOf(connections); }
    }
    private record Current(Definition definition, long revision) {}
    private record AccessState(StatusAccess access, long revision) {}

    private final Path directory;
    private final RatisControlStore ratis;
    private final ControlCipher clusterCipher;
    private final Runnable authorizeStore;
    private ControlCipher localCipher;
    private final ThreadPoolExecutor probes = new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), job -> {
                Thread thread = new Thread(job, "rivomesh-connection-probe");
                thread.setDaemon(true);
                return thread;
            });

    private final ManagedFiles managedFiles;

    ManagedFiles managedFiles() { return managedFiles; }

    ConnectionRegistry(Path directory, RatisControlStore ratis, ControlCipher clusterCipher, Runnable authorizeStore) {
        this(directory, ratis, clusterCipher, authorizeStore, null);
    }

    ConnectionRegistry(Path directory, RatisControlStore ratis, ControlCipher clusterCipher, Runnable authorizeStore,
                       ManagedFiles managedFiles) {
        this.directory = directory;
        this.ratis = ratis;
        this.clusterCipher = clusterCipher;
        this.authorizeStore = authorizeStore;
        this.managedFiles = managedFiles;
    }

    Page page(String after, int limit) throws IOException {
        return page(after, limit, Filters.read(Map.of()));
    }

    synchronized Page page(String after, int limit, Filters filters) throws IOException {
        return mappedPage(matchingDefinitions(after, limit, entry -> filters.matches(entry, entry.lastTest, true)),
                limit, Definition::view);
    }

    List<Definition> queryCandidates(String after, int limit, java.util.function.Predicate<Definition> permitted) throws IOException {
        var matches = new ArrayList<Definition>();
        String cursor = after;
        while (true) {
            // Eligibility can consult task bindings. Evaluate it after releasing the registry lock.
            var batch = matchingDefinitions(cursor, limit, entry -> entry.archivedAt() == null);
            for (var candidate : batch) {
                if (permitted.test(candidate)) matches.add(candidate);
                if (matches.size() > limit) return matches;
            }
            if (batch.size() <= limit) return matches;
            cursor = batch.getLast().id();
        }
    }

    private synchronized List<Definition> matchingDefinitions(String after, int limit,
                                                               java.util.function.Predicate<Definition> visible) throws IOException {
        if (!after.isEmpty()) requireId(after);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
        authorizeStore.run();
        List<Definition> matches = new ArrayList<>();
        if (ratis != null) {
            String cursor = after.isEmpty() ? "" : PREFIX + after;
            int batchSize = limit + 1;
            while (matches.size() <= limit) {
                var batch = ratis.scan(PREFIX, cursor, batchSize);
                if (batch.isEmpty()) break;
                var grants = WorkspaceClusterAccess.page(ratis, cursor.isEmpty() ? "" : cursor.substring(PREFIX.length()),
                        batch.getLast().key().substring(PREFIX.length()), batchSize);
                for (var item : batch) {
                    String id = item.key().substring(PREFIX.length());
                    String envelope = item.value().value();
                    Definition entry = WorkspaceClusterAccess.attach(decode(id, envelope), envelope, cipher(), grants.get(id));
                    if (visible.test(entry)) matches.add(entry);
                    if (matches.size() > limit) break;
                }
                if (batch.size() < batchSize) break;
                cursor = batch.getLast().key();
            }
        } else if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            try (var paths = Files.list(directory)) {
                List<String> ids = paths.map(Path::getFileName).map(Path::toString)
                        .filter(name -> name.endsWith(".connection"))
                        .map(name -> name.substring(0, name.length() - ".connection".length()))
                        .filter(id -> ID.matcher(id).matches() && id.compareTo(after) > 0)
                        .sorted().toList();
                for (String id : ids) {
                    Definition entry = readLocal(id);
                    if (visible.test(entry)) matches.add(entry);
                    if (matches.size() > limit) break;
                }
            }
        }
        return matches;
    }

    private static Page mappedPage(List<Definition> matches, int limit,
                                   java.util.function.Function<Definition, Map<String,Object>> view) {
        int end = Math.min(limit, matches.size());
        return new Page(matches.subList(0, end).stream().map(view).toList(),
                end < matches.size() ? matches.get(end - 1).id : null);
    }

    static boolean tenantNativeData(String product) {
        return NativeDataWorkspace.supports(product) && !MountedFileWorkspace.supports(product);
    }

    static boolean tenantSqlProduct(String product) {
        return NativeSqlWorkspace.supports(product) && !NativeDataWorkspace.supports(product)
                && !MountedFileWorkspace.supports(product);
    }

    Page tenantSqlPage(TenantDirectory.ConnectionAccess access, String actor, String after, int limit) throws IOException {
        var rows = queryCandidates(after, limit, row -> access.canList(row) && access.canUseTrust(row));
        return mappedPage(rows, limit, row -> {
            var view = new LinkedHashMap<String,Object>();
            view.put("id",row.id());
            view.put("name",row.name());
            view.put("revision",row.revision());
            view.put("product",row.product());
            if (row.roleEnabled(Role.SOURCE) && MessageWorkspace.streamCatalog(row.product()))
                view.put("streamCatalog",true);
            var cursor = MessageWorkspace.example(row.product());
            if (cursor!=null && row.roleEnabled(Role.SOURCE)) view.put("messageCursor",cursor);
            if (row.roleEnabled(Role.SOURCE) && MessageWorkspace.hasDirectory(row) && !MessageWorkspace.hasStreamProgress(row.product()))
                view.put("messageDirectory",true);
            if (WorkspaceReadAccess.operations(row).contains(WorkspaceReadAccess.GROUP_PROGRESS))
                view.put("groupProgress",true);
            if (tenantNativeData(row.product())) {
                view.put("nativeData",true);
                var reader=access.reader(actor);
                if(WorkspaceReadAccess.allows(row,reader))
                    view.put("inspectorGrant",ConnectionQueryProfiles.Entry.nativeEntry(row,reader).nativeRead());
                view.put("readSurfaces", WorkspaceReadAccess.surfaces(row));
            }
            view.put("nativeSql",tenantSqlProduct(row.product()) || tenantNativeData(row.product()));
            view.put("nativeSqlCancel",NativeSqlWorkspace.supportsCancellation(row.product()));
            if (tenantSqlProduct(row.product()) && WorkspaceExtensions.local().estimate(row.product())!=null)
                view.put("sqlEstimate",true);
            var hints = JdbcWorkspaces.completionProfile(row.product());
            if (hints != null) view.put("sqlCompletion",hints);
            var dialect = JdbcWorkspaces.editorDialect(row.product());
            if (dialect != null) view.put("sqlEditorDialect",dialect.name());
            var roles = new LinkedHashMap<String,Object>();
            for (var role : Role.values()) if (row.roleEnabled(role)) roles.put(role.name(),Map.of());
            view.put("roles",roles);
            return view;
        });
    }

    synchronized void requireTenantSql(TenantDirectory.ConnectionAccess access,String id) throws IOException {
        if (!access.owns(id)) throw new SecurityException("FORBIDDEN");
        authorizeStore.run();
        var row = require(read(id));
        if (row.archivedAt() != null || !access.canList(row) || !access.canUseTrust(row)
                || !(tenantSqlProduct(row.product()) || tenantNativeData(row.product()))) throw new SecurityException("FORBIDDEN");
    }

    synchronized boolean archived(String id) throws IOException {
        authorizeStore.run();
        var row = read(id).definition;
        return row != null && row.archivedAt != null;
    }

    static boolean canManage(TenantDirectory.ConnectionAccess access, Definition row) {
        return access.administrator() && access.canCreate() && access.owns(row.id) && access.canUseTrust(row)
                && tenantNetworkProduct(row.product) && access.allows(row,CONNECTION_CONFIGURE)
                && access.allows(row,CONNECTION_CONTROL) && access.allows(row,CONNECTION_CREDENTIAL_ROTATE)
                && access.allows(row,CONNECTION_ARCHIVE) && access.allows(row,CONNECTION_TEST)
                && access.allows(row,CONNECTION_READ);
    }


    synchronized Map<String,Object> updateTenant(TenantDirectory.ConnectionAccess access,String id,JsonNode request, RatisControlStore.Change authority)
            throws IOException {
        if (!access.administrator() || !access.owns(id) || request.toString().contains("${"))
            throw new SecurityException("FORBIDDEN");
        authorizeStore.run();
        if (!canManage(access,require(read(id)))) throw new SecurityException("FORBIDDEN");
        requireDelegatedAuthority(authority);
        return save(id,request,null,authority,null,access);
    }

    Page tenantStatusPage(TenantDirectory.ConnectionAccess access, String after, int limit, Filters filters)
            throws IOException {
        var entries = matchingDefinitions(after,limit,row -> access.canList(row) && filters.matches(row,row.lastTest,canManage(access,row)));
        return mappedPage(entries,limit,row -> {
            if (canManage(access,row)) {
                var full = row.view(access.tenant());
                full.remove("creatorAccessActive");
                full.put("canEdit",true);
                full.put("metadataRevision",metadataRevision(row));
                full.put("canReadMetrics",true);
                full.put("archiveRevision",metadataRevision(row));
                addProbeFields(row,full);
                return full;
            }
            var view = managedStatus(row,delegatedObservation(row.lastTest),access.allows(row,CONNECTION_READ)
                    || access.allows(row,CONNECTION_TEST),access.allows(row,CONNECTION_CONTROL));
            if (access.allows(row,CONNECTION_READ)) view.put("canReadMetrics",true);
            if (access.allows(row,CONNECTION_TEST)) addProbeFields(row,view);
            if (access.allows(row,CONNECTION_CONFIGURE)) addConfigurationFields(row,view);
            if (access.allows(row,CONNECTION_ARCHIVE)) view.put("archiveRevision",metadataRevision(row));
            if (access.allows(row,CONNECTION_CREDENTIAL_ROTATE)) credentialRevision(row,view);
            return view;
        });
    }

    synchronized void requireTenantAccess(TenantDirectory.ConnectionAccess access,String id,
                                          AccountGrants.Permission permission) throws IOException {
        if (!access.owns(id)) throw new SecurityException("FORBIDDEN");
        authorizeStore.run();
        var row = require(read(id));
        if (!access.allows(row,permission) || !access.ownsTrust(row)) throw new SecurityException("FORBIDDEN");
        if (permission == CONNECTION_TEST)
            for (var ref : row.trustSelections().toList()) ManagedJdbcTrust.validateFile(managedFiles,ref,true);
    }

    Page scopedStatusPage(String accountKey, String after, int limit, Set<String> allowedNodes, Filters filters,
                          AccountGrants.ResourceScope scope, AccountGrants.ResourceScope control,
                          AccountGrants.ResourceScope archive, AccountGrants.ResourceScope credentials,
                          AccountGrants.ResourceScope tests, AccountGrants.ResourceScope configuration,
                          boolean creatorOperations) throws IOException {
        var legacy = statusAccess(accountKey);
        var previousIds = Set.copyOf(legacy.connections());
        var authorized = scope.union(control).union(archive).union(credentials).union(tests).union(configuration)
                .union(AccountGrants.ResourceScope.selected(previousIds));
        var entries = matchingDefinitions(after, limit, entry -> (authorized.contains(entry.id) || owns(entry, accountKey))
                && filters.matches(entry, visibleTest(entry, allowedNodes), false));
        if (!Objects.equals(legacy.revision(), statusAccess(accountKey).revision()))
            throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        return mappedPage(entries, limit, row -> {
            boolean creator = creatorOperations && owns(row, accountKey);
            boolean canTest = creator || tests.contains(row.id);
            boolean legacyStatus = previousIds.contains(row.id);
            var observation = visibleTest(row, allowedNodes);
            var view = managedStatus(row, legacyStatus ? observation : delegatedObservation(observation),
                    legacyStatus || scope.contains(row.id) || canTest, control.contains(row.id) || owns(row, accountKey));
            if (canTest) addProbeFields(row, view);
            if (creator || configuration.contains(row.id)) addConfigurationFields(row, view);
            if (archive.contains(row.id)) view.put("archiveRevision", metadataRevision(row));
            if (credentials.contains(row.id)) credentialRevision(row, view);
            return view;
        });
    }

    Page delegatedBindings(String after, int limit, java.util.function.Predicate<Definition> allowed) throws IOException {
        var entries = matchingDefinitions(after, limit, entry -> allowed.test(entry) && entry.archivedAt == null
                && delegatedProduct(entry.product) && !delegatedBindingRoles(entry).isEmpty());
        return mappedPage(entries, limit, row -> {
            var roles = delegatedBindingRoles(row);
            return Map.of("id", row.id, "name", row.name, "product", row.product, "revision", row.revision, "roles", roles,
                    "sourceLevel",roles.contains(Role.SOURCE) ? DelegatedTaskCreation.sourceLevel(row.product).name() : "",
                    "publicationRequired", DelegatedTaskCreation.requiresPublication(row.product), "streamingTargets",
                    roles.contains(Role.SOURCE) ? DelegatedTaskCreation.streamingTargets(row.product) : Map.of());
        });
    }

    void requireWriteTrust(String id, TenantDirectory.ConnectionAccess access) throws IOException {
        authorizeStore.run();
        var entry = require(read(id));
        if (!access.owns(id) || !access.canUseTrust(entry))
            throw new SecurityException("FORBIDDEN");
    }

    Page workspaceWriteConnections(String after, int limit, AccessControl.Principal actor,
                                   java.util.function.Predicate<String> placed, String unavailable, boolean archived) throws IOException {
        return workspaceWriteConnections(after,limit,actor,placed,unavailable,archived,false);
    }

    Page workspaceWriteConnections(String after,int limit,AccessControl.Principal actor,
            java.util.function.Predicate<String> placed,String unavailable,boolean archived,boolean scalar) throws IOException {
        var scope = actor.administers() ? AccountGrants.ResourceScope.ALL : actor.workspaceWriteScope();
        var entries = matchingDefinitions(after, limit, entry -> scope.contains(entry.id) && archived == (entry.archivedAt != null)
                && placed.test(entry.id));
        return mappedPage(entries, limit, row -> {
            String problem = archived || WorkspaceWriter.supports(row.product) ? unavailable : "WORKSPACE_WRITE_PRODUCT_UNAVAILABLE";
            var item = new LinkedHashMap<String, Object>();
            item.put("id", row.id);
            item.put("name", row.name);
            item.put("product", row.product);
            item.put("revision", row.revision);
            if (archived) item.put("archivedAt", row.archivedAt);
            item.put("workspaceWrites", problem == null);
            if (scalar && !archived && unavailable==null && WorkspaceReadAccess.operations(row).stream()
                    .anyMatch(WorkspaceReadAccess.CHANGES::contains))
                item.put("scalarChanges",true);
            if (WorkspaceWriter.supports(row.product) && WorkspaceWriter.requireProvider(row.product).gridOnly())
                item.put("gridOnly",true);
            var actions = WorkspaceWrites.WRITE_PERMISSIONS.stream()
                    .filter(permission -> actor.grants.scope(permission).contains(row.id)).map(Enum::name).toList();
            item.put("actions", actions);
            item.put("workspaceCapabilities", WorkspaceResourceCapabilities.write(
                    !archived && (problem == null || item.containsKey("scalarChanges")), actions));
            if (problem != null) item.put("problem", problem);
            return item;
        });
    }

    private static List<Role> delegatedBindingRoles(Definition entry) {
        var roles = new ArrayList<Role>();
        if (DelegatedTaskCreation.sourceLevel(entry.product) != null && entry.enabledRoles().containsKey(Role.SOURCE)
                && bindingAvailable(entry.product, Role.SOURCE)) roles.add(Role.SOURCE);
        if (JdbcTargets.find(entry.product) != null && entry.enabledRoles().containsKey(Role.SINK)
                && bindingAvailable(entry.product, Role.SINK)) roles.add(Role.SINK);
        return roles;
    }

    Map<String, Object> get(String id) throws IOException {
        requireId(id);
        authorizeStore.run();
        return require(read(id)).view();
    }

    StatusAccess statusAccess(String accountKey) throws IOException {
        authorizeStore.run();
        return readStatusAccess(accountKey).access();
    }

    synchronized StatusAccess grantStatus(String accountKey, JsonNode request) throws IOException {
        if (accountKey == null || !accountKey.matches("[a-f0-9]{64}") || !request.isObject()
                || request.size() != 2 || !request.has("expectedRevision")
                || !request.path("connections").isArray() || request.path("connections").size() > MAX_STATUS_CONNECTIONS)
            throw new IllegalArgumentException("CONNECTION_STATUS_ACCESS_INVALID");
        String expected = request.get("expectedRevision").isNull() ? null : text(request, "expectedRevision", 36, false);
        authorizeStore.run();
        var current = readStatusAccess(accountKey);
        if (!Objects.equals(expected, current.access().revision())) throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        var ids = new java.util.TreeSet<String>();
        for (JsonNode value : request.path("connections")) {
            if (!value.isTextual() || !ids.add(value.textValue())) throw new IllegalArgumentException("CONNECTION_STATUS_ACCESS_INVALID");
            requireId(value.textValue());
            if (java.util.Collections.binarySearch(current.access().connections(), value.textValue()) < 0) require(read(value.textValue()));
        }
        var next = new StatusAccess(UUID.randomUUID().toString(), List.copyOf(ids));
        String key = ACCESS_PREFIX + accountKey;
        String sealed = cipher().seal(key, Model.JSON.writeValueAsString(next));
        if (ratis == null) {
            PrivateFiles.write(statusAccessPath(accountKey), sealed.getBytes(StandardCharsets.US_ASCII));
        } else if (ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), key, current.revision(), sealed)).status()
                != RatisControlStore.Status.APPLIED) {
            throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        }
        return next;
    }

    Page statusPage(String accountKey, String after, int limit, Set<String> allowedNodes) throws IOException {
        return statusPage(accountKey, after, limit, allowedNodes, Filters.read(Map.of()));
    }

    Page statusPage(String accountKey, String after, int limit, Set<String> allowedNodes, Filters filters) throws IOException {
        if (!after.isEmpty()) requireId(after);
        if (limit < 1 || limit > 50) throw new IllegalArgumentException("CONNECTION_PAGE_INVALID");
        var access = statusAccess(accountKey);
        var rows = new ArrayList<Map<String, Object>>();
        String last = null;
        boolean more = false;
        for (String id : access.connections()) {
            if (id.compareTo(after) <= 0) continue;
            var definition = read(id).definition();
            if (definition == null) continue;
            var observation = visibleTest(definition, allowedNodes);
            if (!filters.matches(definition, observation, false)) continue;
            if (rows.size() == limit) {
                more = true;
                break;
            }
            rows.add(statusView(definition, observation, true));
            last = id;
        }
        if (!Objects.equals(access.revision(), statusAccess(accountKey).revision()))
            throw new TaskService.Conflict("CONNECTION_STATUS_ACCESS_CHANGED");
        return new Page(List.copyOf(rows), more ? last : null);
    }

    private static ProbeObservation visibleTest(Definition definition, Set<String> allowedNodes) {
        var observation = definition.lastTest();
        return observation == null || allowedNodes != null && !allowedNodes.contains(observation.nodeId())
                ? null : observation;
    }

    private static Map<String,Object> statusView(Definition definition, ProbeObservation observation, boolean includeObservation) {
        var row = new LinkedHashMap<String, Object>(Map.of("id", definition.id(), "product", definition.product(),
                "name", definition.name(), "roles", definition.enabledRoles().keySet().stream().sorted().toList(),
                "status", observation == null ? "UNTESTED" : observation.status()));
        if (includeObservation && observation != null) row.put("lastTest", observation);
        if (definition.archivedAt != null) row.put("archivedAt", definition.archivedAt);
        return row;
    }

    private static Map<String, Object> managedStatus(Definition definition, ProbeObservation observation,
                                                     boolean includeObservation, boolean canRename) {
        var row = statusView(definition, observation, includeObservation);
        if (canRename && definition.archivedAt == null) {
            row.put("metadataRevision", metadataRevision(definition));
            row.put("canRename", true);
        }
        return row;
    }

    private Path statusAccessPath(String accountKey) {
        return directory.resolve(accountKey + ".status-access");
    }

    private AccessState readStatusAccess(String accountKey) throws IOException {
        var empty = new AccessState(new StatusAccess(null, List.of()), 0);
        if (accountKey == null || !accountKey.matches("[a-f0-9]{64}")) return empty;
        String key = ACCESS_PREFIX + accountKey;
        String sealed;
        long revision = 0;
        if (ratis == null) {
            Path file = statusAccessPath(accountKey);
            if (Files.isSymbolicLink(file)) throw new IOException("CONNECTION_STORAGE_INVALID");
            try {
                sealed = new String(PrivateFiles.read(file, MAX_RECORD_BYTES), StandardCharsets.US_ASCII);
            } catch (NoSuchFileException absent) { return empty; }
        } else {
            var state = ratis.value(key);
            revision = state.revision();
            if (revision == 0) return empty;
            sealed = state.value();
        }
        var saved = Model.JSON.readValue(cipher().open(key, sealed), StatusAccess.class);
        if (saved.revision() == null || saved.connections().size() > MAX_STATUS_CONNECTIONS
                || !saved.connections().equals(saved.connections().stream().distinct().sorted().toList())
                || saved.connections().stream().anyMatch(id -> !ID.matcher(id).matches()))
            throw new IOException("CONNECTION_STORAGE_INVALID");
        return new AccessState(saved, revision);
    }

    Definition binding(String id, String expectedRevision) throws IOException {
        var entry = jdbcBinding(id, expectedRevision);
        requireUnmanagedOperation(entry);
        return entry;
    }

    Definition jdbcBinding(String id, String expectedRevision) throws IOException {
        requireId(id);
        authorizeStore.run();
        Definition entry = require(read(id));
        if (!entry.revision.equals(expectedRevision)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        return entry;
    }

    private static void requireUnmanagedOperation(Definition connection) {
        if (JdbcConnections.hasManagedCaReference(connection.endpoint))
            throw new TaskService.Conflict("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED");
    }

    RatisControlStore.Change delegatedBindingGuard(DelegatedTaskCreation.Reference ref) throws IOException {
        requireId(ref.id());
        authorizeStore.run();
        var stored = ratis.value(PREFIX + ref.id());
        var connection = jdbcBinding(ref.id(), ref.revision());
        if (connection.archivedAt() != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        if (ratis.value(PREFIX + ref.id()).revision() != stored.revision())
            throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        return new RatisControlStore.Change(PREFIX + ref.id(), stored.revision(), stored.value());
    }

    synchronized Map<String, Object> setArchived(String id, JsonNode request, boolean archived) throws IOException {
        return setArchived(id, request, archived, null, null);
    }

    synchronized Map<String, Object> setArchivedDelegated(String id, JsonNode request, boolean archived,
                                                          AccountGrants.ResourceScope scope, RatisControlStore.Change authority)
            throws IOException {
        if (!scope.contains(id)) throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        requireDelegatedAuthority(authority);
        return setArchived(id, request, archived, scope, authority);
    }

    private Map<String, Object> setArchived(String id, JsonNode request, boolean archived,
                                            AccountGrants.ResourceScope delegated, RatisControlStore.Change authority) throws IOException {
        requireId(id);
        if (!request.isObject() || request.size() != 1)
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        boolean restricted = delegated != null;
        String expected = text(request, "expectedRevision", restricted ? 64 : 36, false);
        authorizeStore.run();
        Current current = read(id);
        Definition saved = require(current);
        if (!(restricted ? metadataRevision(saved) : saved.revision).equals(expected))
            throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (archived != (saved.archivedAt != null)) {
            // Catalog visibility does not invalidate the revision pinned by existing tasks.
            String now = Instant.now().toString();
            saved = new Definition(id, saved.revision, saved.name, saved.product, saved.endpoint, saved.username,
                    saved.credential, saved.createdAt, now, saved.lastTest, saved.roles, archived ? now : null, saved.creatorAccess,
                    WorkspaceReadAccess.invalidate(saved, now));
            store(saved, current.revision, "CONNECTION_REVISION_CHANGED", authority);
        }
        if (!restricted) return saved.view();
        var view = statusView(saved, null, false);
        view.put("archiveRevision", metadataRevision(saved));
        return view;
    }

    synchronized Map<String, Object> save(String id, JsonNode request) throws IOException {
        return save(id, request, null, null, null, null);
    }

    @FunctionalInterface
    interface BindConnection { void bind(String id, List<RatisControlStore.Change> writes) throws IOException; }

    private Map<String, Object> save(String id, JsonNode request, CreatorAccess creator,
                                     RatisControlStore.Change authority, BindConnection owner, TenantDirectory.ConnectionAccess access) throws IOException {
        boolean create = id == null;
        Set<String> allowed = new HashSet<>(List.of("name", "endpoint", "username", "credential", "roles"));
        allowed.addAll(create ? List.of("id", "product") : List.of("expectedRevision"));
        if (!request.isObject()) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        for (var fields = request.fieldNames(); fields.hasNext();)
            if (!allowed.contains(fields.next())) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        id = create ? text(request, "id", 64, false) : id;
        requireId(id);
        authorizeStore.run();
        var current = read(id);
        Definition prior = current.definition;
        if (create && prior != null) throw new TaskService.Conflict("CONNECTION_EXISTS");
        if (!create && !require(current).revision.equals(text(request, "expectedRevision", 36, false)))
            throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (prior != null && prior.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");

        String name = text(request, "name", 120, false);
        String product = create ? TargetProduct.canonicalName(text(request, "product", 32, false)) : prior.product;
        var selectedTrust = ManagedJdbcTrust.parse(product, text(request, "endpoint", 4096, false));
        var priorTrust = ManagedJdbcTrust.parse(product, prior == null ? "" : prior.endpoint);
        String nativeAddress = selectedTrust.endpoint();
        var endpointPolicy = endpointPolicy(product);
        if (endpointPolicy != null) nativeAddress = endpointPolicy.forStorage(nativeAddress);
        String endpoint = selectedTrust.url(nativeAddress);
        if (endpoint.length() > 4096) throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        try {
            ManagedJdbcTrust.validateFile(managedFiles, selectedTrust,
                    java.util.Objects.equals(selectedTrust.reference(), priorTrust.reference()));
        } catch (NoSuchElementException absent) {
            throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
        }
        String username = text(request, "username", 256, true);
        if (create && CatalogSnapshots.hasCatalogProfile(product)) {
            String problem = InstalledProductRoles.problem(product, "SOURCE");
            if (problem != null) throw new IllegalArgumentException(problem);
        }
        validateEndpoint(product, nativeAddress);
        String credential = request.has("credential") ? credential(request.get("credential")) : prior == null ? null : prior.credential;
        boolean reuseCredential = prior != null && !request.has("credential") && credential != null;
        if (reuseCredential && (!nativeAddress.equals(priorTrust.endpoint()) || !username.equals(prior.username)))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        Map<Role, RoleSettings> roles = readRoles(product, request.get("roles"), prior);
        if (SnapshotFiles.find(product) != null && !SnapshotFiles.legacy(product) && (!username.isEmpty() || credential != null))
            throw new IllegalArgumentException("SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED");
        String now = Instant.now().toString();
        var changed = new Definition(id, UUID.randomUUID().toString(), name, product, endpoint, username,
                credential, prior == null ? now : prior.createdAt, now, null, roles, null,
                prior == null ? creator : prior.creatorAccess);
        if (access != null && !access.canUseTrust(changed)) throw new SecurityException("FORBIDDEN");
        if (reuseCredential && roles.keySet().stream().anyMatch(role -> !Objects.equals(prior.brokerTrust(role),changed.brokerTrust(role))))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        if (AnalyticalTargets.external(product)) {
            changed.roleSettings(Role.SINK);
            AnalyticalTargets.require(product).provider().validateLogin(
                    new AnalyticalTargetProvider.Login(endpoint, username, credential));
        }
        if (MessageSources.external(product) && roles.containsKey(Role.SOURCE))
            MessageSources.require(product).validateLogin(messageLogin(changed));
        if (MessageConnectors.externalProduct(product)
                && (!MessageSources.external(product) || roles.containsKey(Role.SINK))) {
            changed.roleSettings(Role.SINK);
            MessageConnectors.require(product).provider().validateConnection(endpoint, username, credential);
        }
        if (io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(product)) {
            for (Role role : roles.keySet()) {
                String ca = changed.brokerTrust(role);
                if (ca != null && !ca.isEmpty() && (!endpoint.startsWith(io.github.rivomesh.api.BrokerCa.BROKER_TLS.get(product))
                        || ManagedJdbcTrust.broker(ca) == null))
                    throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
            }
        }
        if ("PULSAR".equals(product) && !endpoint.startsWith("pulsar+ssl:")
                && changed.brokerTrust(Role.SINK) != null && !changed.brokerTrust(Role.SINK).isEmpty())
            throw new IllegalArgumentException("PULSAR_TLS_TRUST_CONFIG_INVALID");
        for (Role role : roles.keySet()) {
            var selected = ManagedJdbcTrust.broker(changed.brokerTrust(role));
            if (selected == null) continue;
            try {
                ManagedJdbcTrust.validateFile(managedFiles, selected,
                        prior != null && selected.endpoint().equals(prior.brokerTrust(role)));
            } catch (NoSuchElementException absent) {
                throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
            }
        }
        validateSavedBrokerRoles(changed, request.hasNonNull("credential") ? null : prior);
        if (MessageConnectorV1.source(product) != null && roles.containsKey(Role.SOURCE))
            validateLegacyStreamSource(changed, reuseCredential ? prior : null);
        if (BrokerMessageBindings.simpleSourceConnection(product) && roles.containsKey(Role.SOURCE))
            MessageSources.require(product).validateLogin(messageLogin(changed));
        if (BrokerMessageBindings.simpleTargetConnection(product) && roles.containsKey(Role.SINK)) {
            MessageConnectors.require(product).provider().validateConnection(endpoint, username, credential);
        }
        var sourceBinding = DatabaseSources.savedSourceBinding(product);
        if (sourceBinding != null && roles.containsKey(Role.SOURCE)) {
            var members = roles.get(Role.SOURCE).sourceMembers();
            sourceBinding.validateEndpoint(nativeAddress, members);
            if (reuseCredential && prior.roleEnabled(Role.SOURCE)
                    && !Objects.equals(members, prior.roleSettings(Role.SOURCE).sourceMembers()))
                throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
        }
        if (create && ratis != null && owner != null) {
            owner.bind(id,List.of(new RatisControlStore.Change(PREFIX + id,current.revision,seal(changed))));
            return changed.view();
        }
        if (create && ratis == null) {
            Path pending = directory.resolve(id + ".pending");
            var staged = changed;
            if (!Files.notExists(pending, LinkOption.NOFOLLOW_LINKS)) {
                if (owner == null) throw new TaskService.Conflict("CONNECTION_EXISTS");
                staged = readLocal(id,pending);
                if (!creator.equals(staged.creatorAccess)) throw new TaskService.Conflict("REQUEST_ID_REUSED");
            } else if (owner != null) {
                PrivateFiles.write(pending,seal(changed).getBytes(StandardCharsets.US_ASCII));
            }
            if (owner != null) {
                owner.bind(id,List.of());
                PrivateFiles.moveWithinDirectory(pending,path(id));
                return staged.view();
            }
        }
        store(changed, current.revision, create ? "CONNECTION_EXISTS" : "CONNECTION_REVISION_CHANGED", authority);
        return changed.view();
    }

    static boolean tenantNetworkProduct(String product) {
        return SnapshotFiles.find(product) == null && !SnapshotFiles.legacy(product);
    }

    private static boolean wizardBinding(TenantDirectory.ConnectionAccess access, Definition row) {
        return row.archivedAt == null && access.canBind(row) && tenantNetworkProduct(row.product);
    }

    void requireWizardBinding(TenantDirectory.ConnectionAccess access, String id) throws IOException {
        if (!access.administrator() || !access.owns(id)) throw new SecurityException("FORBIDDEN");
        authorizeStore.run();
        if (!wizardBinding(access,require(read(id)))) throw new SecurityException("FORBIDDEN");
    }

    Page wizardBindings(TenantDirectory.ConnectionAccess access,String after,int limit) throws IOException {
        if (!access.administrator()) throw new SecurityException("FORBIDDEN");
        var entries = matchingDefinitions(after,limit,row -> wizardBinding(access,row));
        return mappedPage(entries,limit,Definition::view);
    }

    static boolean delegatedProduct(String product) {
        var profile = RelationalConnections.profile(product);
        var workspace = JdbcWorkspaces.profile(product);
        var vendor = JdbcVendorProfiles.find(product);
        String prefix = profile != null ? profile.endpointPrefix() : workspace != null ? workspace.endpointPrefix()
                : vendor == null ? "" : vendor.endpointPrefix();
        return prefix.matches("jdbc:[a-z][a-z0-9]*://");
    }

    synchronized Map<String, Object> createDelegated(JsonNode request, String requestId, String accountKey,
                                                     RatisControlStore.Change authority) throws IOException {
        return createDelegated(request,requestId,accountKey,authority,null,null);
    }

    synchronized Map<String,Object> createDelegated(JsonNode request, String requestId, String accountKey,
            RatisControlStore.Change authority, TenantDirectory.ConnectionAccess access, BindConnection owner) throws IOException {
        requireDelegatedAuthority(authority);
        if ((access == null) != (owner == null) || access != null && !access.canCreate())
            throw new SecurityException("FORBIDDEN");
        if (!AccountDirectory.requestId(requestId))
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        String id = text(request, "id", 64, false);
        requireId(id);
        authorizeStore.run();
        String purpose = "DELEGATED_CONNECTION_CREATE\n" + accountKey + "\n" + requestId + "\n" + request;
        if (access != null) purpose = "TENANT:" + access.tenant() + "\n" + purpose;
        Definition prior = read(id).definition;
        if (prior != null) {
            if (access != null && (!access.owns(id) || !access.ownsTrust(prior)))
                throw new SecurityException("FORBIDDEN");
            var receipt = prior.creatorAccess;
            if (receipt == null || !receipt.belongsTo(accountKey) || !receipt.requestId().equals(requestId))
                throw new TaskService.Conflict("CONNECTION_EXISTS");
            if (!cipher().matches(purpose, receipt.signature())) throw new TaskService.Conflict("REQUEST_ID_REUSED");
            return createdConnectionView(prior);
        }
        if (access != null && access.owners().assigned(TenantOwnership.Kind.CONNECTION,id) && !access.owns(id))
            throw new SecurityException("FORBIDDEN");
        String product = TargetProduct.canonicalName(text(request, "product", 32, false));
        String endpoint = text(request, "endpoint", 4096, false);
        if (access != null) {
            var trust = ManagedJdbcTrust.parse(product,endpoint);
            if (trust.reference() != null) {
                if (!access.useFiles() || !access.owners().owns(access.tenant(),TenantOwnership.Kind.FILE,trust.id()))
                    throw new SecurityException("FORBIDDEN");
                endpoint = trust.endpoint().replaceFirst("(?i)\\?sslmode=(verify-full|verify_identity)$","");
            }
        }
        boolean full = access != null && access.administrator() && tenantNetworkProduct(product);
        if (request.toString().contains("${")) throw new IllegalArgumentException("CONNECTION_CREDENTIAL_INVALID");
        if (!full && (!delegatedProduct(product)
                || !endpoint.matches("jdbc:[a-z][a-z0-9]*://(?:[A-Za-z0-9.-]+|\\[[A-Fa-f0-9:]+\\])(?::[0-9]{1,5})?/[A-Za-z0-9_.-]+")))
            throw new IllegalArgumentException("CONNECTION_DELEGATED_ENDPOINT_INVALID");
        if (request.path("username").asText().contains("${") || request.path("credential").asText().contains("${"))
            throw new IllegalArgumentException("CONNECTION_CREDENTIAL_INVALID");
        var roles = request.path("roles");
        if (!roles.isObject()) throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
        if (!full) for (var field : roles.properties()) {
            var role = field.getValue();
            boolean schema = access != null && "SINK".equals(field.getKey()) && role.has("businessSchema");
            if (!role.isObject() || role.size() != (role.has("database") ? 1 : 0)+(schema ? 1 : 0)
                    || role.has("database") && !text(role, "database", 128, false).matches("[A-Za-z0-9_.-]+")
                    || schema && !text(role, "businessSchema", 63, false).matches("[A-Za-z_][A-Za-z0-9_]*"))
                throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
        }
        save(null, request, new CreatorAccess(accountKey, requestId, cipher().signature(purpose), false), authority, owner, access);
        return createdConnectionView(require(read(id)));
    }

    boolean hasCreatorAccess(String accountKey) throws IOException {
        return accountKey != null && !matchingDefinitions("", 1, entry -> owns(entry, accountKey)).isEmpty();
    }

    boolean creatorOwnsConnection(String id, String accountKey) throws IOException {
        requireId(id);
        authorizeStore.run();
        return owns(read(id).definition, accountKey);
    }

    private static Map<String, Object> createdConnectionView(Definition saved) {
        var view = managedStatus(saved, null, false, true);
        addProbeFields(saved, view);
        addConfigurationFields(saved, view);
        return view;
    }

    private static boolean owns(Definition entry, String accountKey) {
        return entry != null && accountKey != null && entry.creatorAccess != null && entry.creatorAccess.belongsTo(accountKey);
    }

    synchronized Map<String, Object> renameDelegated(String id, JsonNode request, String accountKey,
                                                     AccountGrants.ResourceScope scope,
                                                     RatisControlStore.Change authority) throws IOException {
        requireDelegatedAuthority(authority);
        requireId(id);
        if (!request.isObject() || request.size() != 2) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String name = text(request, "name", 120, false);
        String expected = text(request, "expectedRevision", 64, false);
        authorizeStore.run();
        var current = read(id);
        var prior = current.definition;
        if (prior == null || !scope.contains(id) && !owns(prior, accountKey))
            throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        if (!metadataRevision(prior).equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (prior.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        var updated = new Definition(id, prior.revision, name, prior.product, prior.endpoint, prior.username, prior.credential,
                prior.createdAt, Instant.now().toString(), prior.lastTest, prior.roles, null, prior.creatorAccess, prior.workspaceAccess);
        store(updated, current.revision, "CONNECTION_REVISION_CHANGED", authority);
        return managedStatus(updated, null, false, true);
    }

    private static List<Role> delegatedProbeRoles(Definition saved) {
        if (saved.archivedAt != null) return List.of();
        var profiles = PRODUCT_ROLES.getOrDefault(saved.product, List.of());
        var supported = probeRoles(saved.product, profiles);
        return saved.enabledRoles().keySet().stream().filter(role -> supported.contains(role.name())).sorted().toList();
    }

    private static ProbeObservation delegatedObservation(ProbeObservation observed) {
        return observed == null ? null : new ProbeObservation(observed.status, observed.code, observed.nodeId,
                observed.observedAt, observed.revision, observed.elapsedMillis, observed.role, null, null);
    }

    private static void addProbeFields(Definition saved, Map<String, Object> view) {
        var roles = delegatedProbeRoles(saved);
        if (!roles.isEmpty()) {
            view.put("probeRevision", saved.revision);
            view.put("probeRoles", roles);
        }
    }

    Map<String, Object> delegatedProbeView(Definition saved) {
        var view = statusView(saved, delegatedObservation(saved.lastTest), true);
        addProbeFields(saved, view);
        view.put("revision", saved.revision);
        return view;
    }

    private static Set<String> delegatedConfigurationFields(String product, Role role) {
        if (!delegatedProduct(product)) return Set.of();
        return Set.copyOf(standardRoleFields(product, role));
    }

    private static void addConfigurationFields(Definition saved, Map<String, Object> view) {
        if (saved.archivedAt != null) return;
        var result = new EnumMap<Role, Map<String, String>>(Role.class);
        saved.enabledRoles().forEach((role, settings) -> {
            var values = new LinkedHashMap<String, String>();
            for (String field : delegatedConfigurationFields(saved.product, role).stream().sorted().toList()) {
                values.put(field, Objects.toString(switch (field) {
                    case "database" -> settings.database;
                    case "expectedVersion" -> settings.expectedVersion;
                    case "businessSchema" -> settings.businessSchema;
                    case "managementSchema" -> settings.managementSchema;
                    default -> throw new IllegalStateException();
                }, ""));
            }
            if (!values.isEmpty()) result.put(role, values);
        });
        if (!result.isEmpty()) {
            view.put("configurationRevision", saved.revision);
            view.put("configurationRoles", result);
        }
    }

    synchronized Map<String, Object> configureDelegatedRole(String id, JsonNode request, String creatorAccountKey,
            AccountGrants.ResourceScope scope, RatisControlStore.Change authority) throws IOException {
        requireDelegatedAuthority(authority);
        requireId(id);
        authorizeStore.run();
        var current = read(id);
        var prior = current.definition;
        if (prior == null || !scope.contains(id) && !owns(prior, creatorAccountKey))
            throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        if (!request.isObject() || request.size() != 3 || !request.path("settings").isObject()
                || request.path("settings").isEmpty()) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        Role role = role(text(request, "role", 6, false));
        if (!expected.equals(prior.revision)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (prior.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        prior.roleSettings(role);
        var allowed = delegatedConfigurationFields(prior.product, role);
        var fields = request.get("settings").fieldNames();
        while (fields.hasNext()) {
            if (!allowed.contains(fields.next())) throw new IllegalArgumentException("CONNECTION_ROLE_OPTIONS_INVALID");
        }
        var patch = Model.JSON.createObjectNode().set(role.name(), request.get("settings"));
        var roles = new EnumMap<Role, RoleSettings>(Role.class);
        roles.putAll(prior.enabledRoles());
        roles.putAll(readRoles(prior.product, patch, prior));
        var saved = new Definition(id, UUID.randomUUID().toString(), prior.name, prior.product, prior.endpoint,
                prior.username, prior.credential, prior.createdAt, Instant.now().toString(), null, roles, null, prior.creatorAccess);
        store(saved, current.revision, "CONNECTION_REVISION_CHANGED", authority);
        var result = managedStatus(saved, null, false, false);
        addConfigurationFields(saved, result);
        return result;
    }

    private static void credentialRevision(Definition definition, Map<String, Object> view) {
        if (definition.archivedAt == null && delegatedProduct(definition.product)
                && definition.endpoint.startsWith("jdbc:") && !definition.enabledRoles().isEmpty())
            view.put("credentialRevision", definition.revision);
    }

    synchronized Map<String, Object> rotateDelegatedCredential(String id, JsonNode request,
            AccountGrants.ResourceScope scope, RatisControlStore.Change authority) throws IOException {
        requireDelegatedAuthority(authority);
        requireId(id);
        if (!scope.contains(id)) throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        if (!request.isObject() || request.size() != 2 || !request.hasNonNull("credential"))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        String secret = credential(request.get("credential"));
        if (secret.contains("${")) throw new IllegalArgumentException("CONNECTION_CREDENTIAL_INVALID");

        authorizeStore.run();
        var current = read(id);
        var prior = require(current);
        if (!prior.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (prior.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        if (!delegatedProduct(prior.product) || !prior.endpoint.startsWith("jdbc:"))
            throw new TaskService.Conflict("CONNECTION_DELEGATION_UNAVAILABLE");
        var changed = new Definition(id, UUID.randomUUID().toString(), prior.name, prior.product, prior.endpoint,
                prior.username, secret, prior.createdAt, Instant.now().toString(), null, prior.roles, null, prior.creatorAccess);
        store(changed, current.revision, "CONNECTION_REVISION_CHANGED", authority);
        var result = managedStatus(changed, null, false, false);
        credentialRevision(changed, result);
        return result;
    }

    private static String metadataRevision(Definition definition) {
        return AuditStore.hash(definition.revision + "\n" + definition.updatedAt + "\n" + definition.name);
    }

    synchronized Map<String, Object> revokeCreatorAccess(String id, JsonNode request,
                                                         RatisControlStore.Change authority) throws IOException {
        requireDelegatedAuthority(authority);
        requireId(id);
        if (!request.isObject() || request.size() != 1) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        authorizeStore.run();
        var current = read(id);
        var prior = require(current);
        if (!prior.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        var creator = prior.creatorAccess;
        if (creator == null || creator.revoked()) return prior.view();
        var updated = new Definition(id, prior.revision, prior.name, prior.product, prior.endpoint, prior.username, prior.credential,
                prior.createdAt, prior.updatedAt, prior.lastTest, prior.roles, prior.archivedAt,
                new CreatorAccess(creator.accountKey(), creator.requestId(), creator.signature(), true),prior.workspaceAccess);
        store(updated, current.revision, "CONNECTION_REVISION_CHANGED", authority);
        return updated.view();
    }

    private void requireDelegatedAuthority(RatisControlStore.Change authority) {
        if (ratis != null && authority == null) throw new TaskService.Conflict("CONNECTION_DELEGATION_UNAVAILABLE");
    }

    private void store(Definition changed, long expected, String conflict) throws IOException {
        store(changed, expected, conflict, null);
    }

    private void store(Definition changed, long expected, String conflict, RatisControlStore.Change authority)
            throws IOException {
        String id = changed.id;
        String sealed = seal(changed);
        if (ratis == null) {
            PrivateFiles.write(path(id), sealed.getBytes(StandardCharsets.US_ASCII));
        } else {
            var write = new RatisControlStore.Change(PREFIX + id, expected, sealed);
            var changes = new ArrayList<RatisControlStore.Change>();
            changes.add(write);
            if (changed.workspaceAccess != null)
                changes.add(WorkspaceClusterAccess.change(ratis, cipher(), id, sealed, changed.workspaceAccess));
            if (authority != null) changes.add(authority);
            var result = ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), changes));
            if (result.status() != RatisControlStore.Status.APPLIED) {
                if (authority != null && ratis.value(authority.key()).revision() != authority.expectedRevision())
                    throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                throw new TaskService.Conflict(conflict);
            }
        }
    }

    record ProbeRequest(String revision, Role role, String executorNodeId) {
        static ProbeRequest read(JsonNode request) {
            if (!request.isObject() || request.size() != 1 + (request.has("role") ? 1 : 0)
                    + (request.has("executorNodeId") ? 1 : 0))
                throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
            String expected = text(request, "expectedRevision", 36, false);
            Role role = request.has("role") ? ConnectionRegistry.role(text(request, "role", 6, false)) : null;
            String node = request.has("executorNodeId") ? text(request, "executorNodeId", 64, false) : null;
            if (node != null && !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))
                throw new IllegalArgumentException("CONNECTION_EXECUTOR_INVALID");
            return new ProbeRequest(expected, role, node);
        }
    }

    @FunctionalInterface
    interface ProbeGuard {
        void check() throws IOException;
    }

    Definition test(String id, String expected, Role role, String executor, ProbeGuard guard) throws IOException {
        var observation = observeSavedConnection(id, expected, role, executor, guard, false, null);
        guard.check();
        return persistProbe(id, observation, false, null, null);
    }

    ProbeObservation observeSavedConnection(String id, String expected, Role role, String executor,
                                            ProbeGuard guard, boolean delegated, String creatorAccountKey) throws IOException {
        return observeSavedConnection(id,expected,role,executor,guard,delegated,creatorAccountKey,null);
    }

    ProbeObservation observeSavedConnection(String id, String expected, Role role, String executor,
            ProbeGuard guard, boolean delegated, String creatorAccountKey, TenantInFlight.Permit permit) throws IOException {
        requireId(id);
        guard.check();
        authorizeStore.run();
        Definition login = require(read(id));
        if (creatorAccountKey != null && !owns(login, creatorAccountKey)) throw new SecurityException("FORBIDDEN");
        if (!login.revision.equals(expected)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (delegated && (role == null || !delegatedProbeRoles(login).contains(role)))
            throw new TaskService.Conflict("CONNECTION_PROBE_UNAVAILABLE");
        String messageSourceProduct = BrokerMessageBindings.connectionSourceProduct(login.product);
        var messageSource = role == Role.SOURCE ? BrokerMessageBindings.sourceConnection(messageSourceProduct) : null;
        boolean externalMessageSource = MessageSources.external(login.product)
                && (role == null || role == Role.SOURCE);
        boolean messageDestination = role == Role.SINK && MessageDestinationConnection.supports(login.product);
        boolean jdbcDestination = role == Role.SINK && JdbcTargets.external(login.product);
        boolean analyticalDestination = role == Role.SINK && AnalyticalTargets.external(login.product);
        boolean journalLogin = (role == null || role == Role.SINK) && journalOnlySink(login.product);
        boolean nativeSnapshot = NativeSnapshots.supports(login.product);
        if (!nativeSnapshot && !externalMessageSource && messageSource == null && !messageDestination && !jdbcDestination
                && !analyticalDestination && !journalLogin && !jdbcProbe(login.product) && !CatalogSnapshots.httpWorkspaceProfile(login.product)
                && !NativeDataWorkspace.supports(login.product))
            throw new TaskService.Conflict("CONNECTION_PROBE_UNAVAILABLE");
        if (role != null) login.roleSettings(role);

        long started = System.nanoTime();
        Callable<ProbeResult> probe = () -> {
            if (JdbcConnections.hasManagedCaReference(login.endpoint)) return managedJdbcObservation(login);
            String problem = role == null && !CatalogSnapshots.hasCatalogProfile(login.product)
                    ? null : InstalledProductRoles.problem(login.product, role == null ? "SOURCE" : role.name());
            if (problem != null) return new ProbeResult(problem);
            if (nativeSnapshot) {
                try {
                    var provider = NativeSnapshots.require(login.product);
                    return new ProbeResult("CONNECTION_REACHABLE", provider.probe(NativeSnapshotWorkspace.login(login)));
                } catch (Exception failure) {
                    return new ProbeResult(NativeSnapshotWorkspace.error(failure, "CONNECTION_PROBE_FAILED"));
                }
            }
            if (MountedFileWorkspace.supports(login.product)) {
                try {
                    return new ProbeResult("CONNECTION_REACHABLE", MountedFileWorkspace.probe(login, role));
                } catch (Exception failure) {
                    return new ProbeResult(MountedFileWorkspace.code(failure, login.product, "CONNECTION_PROBE_FAILED"));
                }
            }
            if (externalMessageSource)
                return new ProbeResult(MessageSources.require(login.product).probeStatus(messageLogin(login)));
            if (NativeDataWorkspace.supports(login.product)) return new ProbeResult(NativeDataWorkspace.probe(login));
            if (CatalogSnapshots.httpWorkspaceProfile(login.product)) return catalogObservation(login);
            if (jdbcDestination) return jdbcTargetObservation(login);
            if (journalLogin) return journalObservation(login);
            if (analyticalDestination) return analyticalTargetObservation(login);
            if (messageSource != null || messageDestination) {
                java.util.function.Supplier<ProbeResult> check = () -> new ProbeResult(messageSource != null
                        ? messageSourceObservation(login, messageSourceProduct, messageSource)
                        : MessageDestinationConnection.observe(login));
                var ca = ManagedJdbcTrust.broker(login.brokerTrust(role));
                if (ca == null) return check.get();
                try {
                    return WorkerJdbcTrust.withFiles(managedFiles, () -> {
                        var resultCode = check.get();
                        if ("CONNECTION_NETWORK_UNAVAILABLE".equals(resultCode.code())
                                && activeMqCertificateRejected(login, ca.endpoint()))
                            return new ProbeResult("CONNECTION_TLS_REJECTED");
                        return resultCode;
                    });
                } catch (Exception unavailable) {
                    return new ProbeResult("CONNECTION_MANAGED_CA_UNAVAILABLE");
                }
            }
            return jdbcObservation(login);
        };
        ProbeResult result = observe(() -> {
            try (var worker = permit == null ? null : permit.transfer()) {
                return probe.call();
            }
        }, () -> new ProbeResult("CONNECTION_TIMEOUT"));
        String code = result.code();
        return new ProbeObservation(code.equals("CONNECTION_REACHABLE") ? "REACHABLE" : "FAILED",
                code, executor, Instant.now().toString(), expected,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), role, result.serverVersion(), result.serverTopology());
    }

    synchronized Definition persistProbe(String id, ProbeObservation observation, boolean delegated,
                                         String creatorAccountKey, RatisControlStore.Change authority) throws IOException {
        if (delegated) requireDelegatedAuthority(authority);
        authorizeStore.run();
        Current current = read(id);
        Definition latest = require(current);
        if (creatorAccountKey != null && !owns(latest, creatorAccountKey)) throw new SecurityException("FORBIDDEN");
        if (!latest.revision.equals(observation.revision)) throw new TaskService.Conflict("CONNECTION_REVISION_CHANGED");
        if (delegated && latest.archivedAt != null) throw new TaskService.Conflict("CONNECTION_ARCHIVED");
        var tested = new Definition(id, latest.revision, latest.name, latest.product, latest.endpoint, latest.username,
                latest.credential, latest.createdAt, latest.updatedAt, observation, latest.roles, latest.archivedAt, latest.creatorAccess, latest.workspaceAccess);
        store(tested, current.revision, "CONNECTION_TEST_SUPERSEDED", authority);
        return tested;
    }

    private static boolean journalReadinessAvailable(String product) {
        var review = JdbcConnectionReviews.find(product);
        return JournalStores.hasProfile(product) || review != null && review.journalReadiness(product);
    }

    Map<String, Object> preflight(String id, JsonNode request, String executor) throws IOException {
        boolean journal = request.has("journalNamespace");
        if (!request.isObject() || request.size() != (journal ? 3 : 2))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String expected = text(request, "expectedRevision", 36, false);
        Role role = role(text(request, "role", 6, false));
        String namespace = journal ? text(request, "journalNamespace", 63, false) : null;
        Definition defined = binding(id, expected);
        boolean providedJournal = role == Role.SINK && AdapterCatalog.providedJournal(defined.product)
                && (journal || journalOnlySink(defined.product));
        if (journal && (role != Role.SINK || !(providedJournal || journalReadinessAvailable(defined.product))
                || !namespace.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        RoleSettings settings = defined.roleSettings(role);
        if (!providedJournal && !ConnectionRoleChecks.supports(defined.product))
            throw new TaskService.Conflict("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        if (CatalogSnapshots.hasCatalogProfile(defined.product)) {
            String problem = InstalledProductRoles.problem(defined.product, role.name());
            if (problem != null) throw new TaskService.Conflict(problem);
        }
        var checks = observe(() -> providedJournal ? providedJournalChecks(defined, namespace)
                : roleChecks(defined, role, settings, namespace), () -> failedLogin("CONNECTION_TIMEOUT"));
        binding(id, expected);
        Map<String, Object> result = new LinkedHashMap<>(Map.of("role", role, "nodeId", executor, "revision", expected,
                "observedAt", Instant.now().toString(), "checks", checks));
        if (journal) result.put("journalNamespace", namespace);
        var provider = JdbcWorkspaces.find(defined.product);
        if (provider != null && provider.jdbcConsoleText() != null) result.put("jdbcConsoleText", provider.jdbcConsoleText());
        return result;
    }

    Map<String, Object> productOperation(String id, String operation, JsonNode request, ProbeGuard guard) throws IOException {
        var handler = SavedConnectionOperations.find(operation);
        try {
            return handler.run(request, new SavedConnectionCommand.Context() {
                @Override public SavedConnectionCommand.Source bind(String revision) throws IOException {
                    var definition = binding(id, revision);
                    return new SavedConnectionCommand.Source() {
                        @Override public String product() { return definition.product(); }
                        @Override public String endpoint() { return definition.endpoint(); }
                        @Override public String revision() { return definition.revision(); }
                        @Override public Connection open(String endpoint, Map<String, String> properties) throws SQLException {
                            definition.roleSettings(Role.SOURCE);
                            return JdbcConnections.open(PipelineConfig.driver(TargetProduct.fromName(product()), product()), endpoint,
                                    definition.username().isEmpty() ? null : definition.username(), definition.credential(), properties);
                        }
                        @Override public String sqlError(SQLException error) {
                            return jdbcError(TargetProduct.fromName(product()), product(), error);
                        }
                        @Override public Map<String, String> observationProperties() {
                            return ConnectionExplorer.timeoutProperties(product());
                        }
                    };
                }
                @Override public void authorize() throws IOException { guard.check(); }
                @Override public Map<String, Object> observe(Callable<Map<String, Object>> query,
                        Supplier<Map<String, Object>> timeout, int seconds) {
                    return ConnectionRegistry.this.observe(query, timeout, seconds);
                }
            });
        } catch (SavedConnectionCommand.Rejected failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    private <T> T observe(Callable<T> inspect, Supplier<T> timeout) {
        return observe(inspect, timeout, 8);
    }

    private <T> T observe(Callable<T> inspect, Supplier<T> timeout, int seconds) {
        try {
            var attempt = probes.submit(inspect);
            try {
                return attempt.get(seconds, TimeUnit.SECONDS);
            } catch (TimeoutException expired) {
                attempt.cancel(true);
                return timeout.get();
            } catch (InterruptedException interrupted) {
                attempt.cancel(true);
                Thread.currentThread().interrupt();
                throw new ControlStore.Unavailable(interrupted);
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof TaskService.Conflict conflict) throw conflict;
                if (failed.getCause() instanceof SavedConnectionCommand.Rejected rejected) throw rejected;
                if (failed.getCause() instanceof SecurityException denied) throw denied;
                throw new ControlStore.Unavailable(failed);
            }
        } catch (RejectedExecutionException busy) {
            throw new TaskService.Conflict("CONNECTION_PROBE_BUSY");
        }
    }

    /** Checks the existing destination's native engine without updating the saved connection. */
    void verifyTargetProfileUpgrade(Definition connection) throws IOException {
        var profile = RelationalConnections.catalog(connection.product);
        if (profile == null || profile.bindingUpgradeFrom() == null)
            throw new IllegalArgumentException("CONNECTION_PRODUCT_MISMATCH");
        String code = observe(() -> jdbcObservation(connection), () -> new ProbeResult("CONNECTION_TIMEOUT")).code();
        if (!"CONNECTION_REACHABLE".equals(code)) throw new TaskService.Conflict(code);
        binding(connection.id, connection.revision);
    }

    private ProbeResult managedJdbcObservation(Definition login) {
        try {
            var product = jdbcProduct(login.product);
            try (var connection = ManagedJdbcTrust.open(managedFiles, login.product, jdbcDriver(login.product, product),
                    login.endpoint, login.username, login.credential, ConnectionExplorer.timeoutProperties(login.product))) {
                var workspace = JdbcWorkspaces.find(login.product);
                if (workspace != null) workspace.inspect(connection);
                return new ProbeResult("CONNECTION_REACHABLE", serverVersion(connection));
            }
        } catch (SQLException failure) {
            if (failure.getMessage() != null && failure.getMessage().startsWith("CONNECTION_MANAGED_CA_"))
                return new ProbeResult(failure.getMessage());
            return new ProbeResult(jdbcError(jdbcProduct(login.product), login.product, failure));
        } catch (IllegalArgumentException | IllegalStateException mismatch) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static Connection open(Definition connection, TargetProduct product) throws SQLException {
        requireUnmanagedOperation(connection);
        return JdbcConnections.open(jdbcDriver(connection.product, product), connection.endpoint,
                connection.username.isEmpty() ? null : connection.username, connection.credential,
                ConnectionExplorer.timeoutProperties(connection.product));
    }

    private static String jdbcDriver(String product, TargetProduct engine) {
        var workspace = JdbcWorkspaces.find(product);
        return workspace != null ? workspace.driver() : engine == TargetProduct.PROVIDED_CATALOG
                ? CatalogSnapshots.requireConnectionProfile(product).jdbcDriver()
                : PipelineConfig.driver(engine, product);
    }

    static Map<String, String> managedCaParameters() {
        return ManagedJdbcTrust.parameters().entrySet().stream().filter(item -> managedCaDriverAvailable(item.getKey()))
                .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private static boolean managedCaDriverAvailable(String product) {
        if (!jdbcProbe(product)) return false;
        try {
            // A selected-products build may retain a JDBC profile without its writer provider.
            String driver = jdbcDriver(product, jdbcProduct(product));
            return driver != null && java.sql.Driver.class.isAssignableFrom(
                    Class.forName(driver, false, ConnectionRegistry.class.getClassLoader()));
        } catch (ClassNotFoundException | LinkageError | IllegalArgumentException | IllegalStateException unavailable) {
            return false;
        }
    }

    // Both ActiveMQ drivers may discard the handshake cause. Only diagnose a
    // failed saved-connection probe, without sending credentials or broker commands.
    private static boolean activeMqCertificateRejected(Definition login, String ca) {
        int defaultPort = switch (login.product()) {
            case "ACTIVEMQ_CLASSIC" -> 61617;
            case "ACTIVEMQ_ARTEMIS" -> 61616;
            default -> -1;
        };
        if (defaultPort < 0) return false;
        var address = java.net.URI.create(login.endpoint());
        var factory = io.github.rivomesh.api.BrokerCa.context(ca).getSocketFactory();
        try (var socket = (javax.net.ssl.SSLSocket) factory.createSocket()) {
            var parameters = socket.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            socket.setSSLParameters(parameters);
            socket.setSoTimeout(1500);
            socket.connect(new java.net.InetSocketAddress(address.getHost(),
                    address.getPort() < 0 ? defaultPort : address.getPort()), 1500);
            socket.startHandshake();
        } catch (IOException failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause())
                if (cause instanceof java.security.cert.CertificateException) return true;
        }
        return false;
    }

    private record ProbeResult(String code, String serverVersion, String serverTopology) {
        ProbeResult(String code) { this(code, null, null); }
        ProbeResult(String code, String serverVersion) { this(code, serverVersion, null); }
    }

    private static ProbeResult catalogObservation(Definition definition) {
        var provider = CatalogSnapshots.require(definition.product());
        try {
            String version = provider.inspect(ConnectionExplorer.catalogLogin(definition));
            return version != null ? new ProbeResult("CONNECTION_REACHABLE", version)
                    : new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (Exception rejected) {
            return new ProbeResult(provider.connectionFailure(rejected));
        }
    }

    static Connection openJdbcTarget(Definition definition) throws SQLException {
        var entry = JdbcTargets.require(definition.product);
        return JdbcConnections.open(entry.jdbcDriver(), definition.endpoint,
                definition.username, definition.credential, entry.observationProperties(ConnectionExplorer.observationTimeoutMillis()));
    }

    private static ProbeResult analyticalTargetObservation(Definition definition) {
        try {
            var entry = AnalyticalTargets.require(definition.product);
            var options = MessageConnectors.options(entry.profile().options(), Map.of(), "ANALYTICAL_TARGET");
            var settings = new AnalyticalTargetProvider.Settings(
                    new AnalyticalTargetProvider.Login(definition.endpoint,definition.username,definition.credential),
                    null,null,null,null,"sync_meta",Map.of(),null,null,options);
            var report = AnalyticalTargets.probe(definition.product,settings);
            Object version = report.get("version");
            return new ProbeResult("CONNECTION_REACHABLE",version == null ? null : version.toString());
        } catch (io.github.rivomesh.SyncFailure failure) {
            return new ProbeResult(failure.code);
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (Exception unavailable) {
            return new ProbeResult("CONNECTION_PROBE_FAILED");
        }
    }

    private static ProbeResult jdbcTargetObservation(Definition definition) {
        try (var connection = openJdbcTarget(definition)) {
            connection.setReadOnly(true);
            var database = JdbcTargets.require(definition.product).provider().inspect(connection);
            return new ProbeResult("CONNECTION_REACHABLE", database.version());
        } catch (SQLException failure) {
            return new ProbeResult(jdbcError(JdbcTargets.require(definition.product).engine(), definition.product, failure));
        } catch (IllegalStateException invalid) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static ProbeResult jdbcObservation(Definition connection) {
        if (EndpointJdbcCatalog.supports(connection.product)) {
            try (var database = EndpointJdbcCatalog.open(connection)) {
                return new ProbeResult("CONNECTION_REACHABLE", serverVersion(database));
            } catch (SQLException failure) {
                return new ProbeResult(jdbcError(failure));
            } catch (TaskService.Conflict mismatch) {
                return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
            }
        }
        if (AnalyticalConnectionV1.uses(connection.product, AnalyticalConnectionV1.Transport.SESSION)) {
            try {
                String version = AnalyticalTargets.sqlSession(connection.product).serverVersion(
                        new AnalyticalTargetProvider.Login(connection.endpoint, connection.username, connection.credential));
                return version == null ? new ProbeResult("CONNECTION_PROFILE_MISMATCH")
                        : new ProbeResult("CONNECTION_REACHABLE", version);
            } catch (Exception failure) {
                return new ProbeResult("CONNECTION_PROBE_FAILED");
            }
        }
        var relational = RelationalConnections.profile(connection.product);
        if (relational != null && relational.workspaceProbe()) {
            try (var database = open(connection, TargetProduct.fromName(connection.product))) {
                JdbcWorkspaces.inspect(connection.product, database);
                return new ProbeResult("CONNECTION_REACHABLE", serverVersion(database));
            } catch (SQLException rejected) {
                return new ProbeResult(jdbcError(rejected));
            } catch (TaskService.Conflict mismatch) {
                return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
            }
        }
        if (AnalyticalConnectionV1.uses(connection.product, AnalyticalConnectionV1.Transport.JDBC)) {
            var profile = AnalyticalConnectionV1.find(connection.product);
            try (var database = JdbcConnections.open(profile.driver(), connection.endpoint, connection.username,
                    connection.credential, ConnectionExplorer.timeoutProperties(connection.product))) {
                return new ProbeResult("CONNECTION_REACHABLE", AnalyticalJdbcProfile.require(connection.product).verify(database));
            } catch (SQLException rejected) {
                return new ProbeResult(jdbcError(rejected));
            } catch (IllegalArgumentException | IllegalStateException mismatch) {
                return new ProbeResult("CONNECTION_PROBE_FAILED");
            }
        }
        if (JdbcWorkspaces.boundCatalog(connection.product)) {
            var provider = JdbcWorkspaces.require(connection.product);
            try (var database = open(connection, null)) {
                return new ProbeResult("CONNECTION_REACHABLE", provider.inspect(database));
            } catch (SQLException failure) {
                return new ProbeResult(jdbcError(failure));
            } catch (IllegalArgumentException | IllegalStateException mismatch) {
                return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
            }
        }
        TargetProduct product = jdbcProduct(connection.product);
        var review = JdbcConnectionReviews.find(connection.product);
        boolean verifyProfile = review != null && review.verifiesEndpoint(connection.product);
        try (var database = open(connection, product)) {
            var clusterCatalog = RelationalConnections.catalog(connection.product);
            if (clusterCatalog != null) {
                var identity = JdbcEndpointProfiles.require(connection.product).inspect(database, Purpose.OBSERVE);
                var release = Pattern.compile(clusterCatalog.engineVersionPattern()).matcher(identity.get("version"));
                return new ProbeResult("CONNECTION_REACHABLE", release.find() ? release.group(1) : null,
                        clusterCatalog.reportsTopology() ? identity.get("topology") : null);
            }
            var workspace = JdbcWorkspaces.find(connection.product);
            String version = workspace != null && (workspace.fixedRoleProbe() || workspace.validateSqlConnection())
                    ? JdbcWorkspaces.inspect(connection.product, database)
                    : AnalyticalJdbcProfile.supports(product) ? AnalyticalJdbcProfile.verify(database, connection.product)
                    : verifyProfile ? review.inspect(database, connection.product, JdbcConnectionReview.Purpose.PROBE)
                    : switch (product) {
                case PROVIDED_CATALOG -> CatalogSnapshots.require(connection.product).inspectSource(database);
                default -> serverVersion(database);
            };
            return new ProbeResult("CONNECTION_REACHABLE", version);
        } catch (SQLException rejected) {
            return new ProbeResult(jdbcError(product, connection.product, rejected));
        } catch (TaskService.Conflict mismatch) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        } catch (IllegalArgumentException | IllegalStateException profile) {
            return new ProbeResult(product.requiresEndpointProfile() || verifyProfile || JdbcWorkspaces.compatiblePg(connection.product) || product == TargetProduct.PROVIDED_CATALOG
                    || product.mppCatalog() ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED");
        }
    }

    private static String serverVersion(Connection database) {
        try {
            var metadata = database.getMetaData();
            String raw = metadata.getDatabaseProductVersion();
            var reported = REPORTED_VERSION.matcher(raw == null ? "" : raw);
            if (reported.find()) return reported.group(1);
            int major = metadata.getDatabaseMajorVersion();
            int minor = metadata.getDatabaseMinorVersion();
            return major > 0 && minor >= 0 ? major + "." + minor : null;
        } catch (SQLException unavailable) {
            return null;
        }
    }

    private static String messageSourceObservation(Definition login, String product,
                                                   BrokerMessageBindings.SourceConnection profile) {
        if (MessageConnectorV1.source(product) != null)
            return profile.structured() ? legacyStreamObservation(login)
                    : MessageSources.require(product).probeStatus(messageLogin(login));
        if (!profile.structured()) return MessageDestinationConnection.observeSource(login);
        return structuredMessageObservation(login, product, profile.group());
    }

    static Config.Source structuredMessageSource(Definition login, String group) {
        var profile = BrokerMessageBindings.savedAdmission(login.product());
        if (profile == null) return v1StreamSource(login);
        String sourceProduct = BrokerMessageBindings.connectionSourceProduct(login.product());
        var projection = BrokerMessageBindings.savedProjection(sourceProduct);
        if (projection != null && projection.bootstrap() != null)
            return securedMessageSource(login, Role.SOURCE, group, projection.bootstrap());
        if (projection != null && projection.endpointParts() != null)
            return sourceDocument(login, group, endpointParts(login, projection.endpointParts(), profile.missingProfileCode()));

        if (!(brokerRoleOptions(login, Role.SOURCE, group) instanceof ObjectNode savedOptions))
            throw new IllegalArgumentException(profile.missingProfileCode());
        ObjectNode options = savedOptions.deepCopy();
        options.put(BrokerMessageBindings.savedEndpointField(sourceProduct), login.endpoint());
        return sourceDocument(login, group, options);
    }

    static void checkSecuredMessageConnection(Definition login, Role role) throws Exception {
        var layout = BrokerMessageBindings.savedProjection(login.product()).bootstrap();
        String group = BrokerMessageBindings.sourceConnection(login.product()).group();
        if (role == Role.SINK && brokerRoleOptions(login, role, group) == null
                && (!login.username().isEmpty() || login.credential() != null))
            throw new io.github.rivomesh.SyncFailure(layout.missingSinkCode(), "CONNECTION_PROBE", false, layout.missingSinkMessage());
        MessageSources.require(login.product()).probeConnection(securedMessageSettings(login, role, group, layout));
    }

    private static JsonNode brokerRoleOptions(Definition login, Role role, String group) {
        return login.roleSettings(role).messageOptions().get(group);
    }

    private static Config.Source sourceDocument(Definition login, String group, ObjectNode options) {
        var document = Model.JSON.createObjectNode();
        document.put("username", login.username());
        document.put("password", login.credential());
        document.set(group, options);
        if (io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(login.product())) document.put("brokerCa", login.brokerTrust(Role.SOURCE));
        return Model.JSON.convertValue(document, Config.Source.class);
    }

    private static Config.Source securedMessageSource(Definition login, Role role, String group,
                                                       BrokerMessageBindings.BootstrapFields layout) {
        var options = Model.JSON.createObjectNode();
        layout.defaults().forEach(options::put);
        if (brokerRoleOptions(login, role, group) instanceof ObjectNode saved) options.setAll(saved);
        var addresses = Model.JSON.createArrayNode()
                .add(MessageSources.require(login.product()).sourceAddressKey(login.endpoint()));
        if (options.remove(layout.additionalField()) instanceof com.fasterxml.jackson.databind.node.ArrayNode extra)
            addresses.addAll(extra);
        options.set(layout.destinationField(), addresses);
        return sourceDocument(login, group, options);
    }

    private static MessageSourceProvider.Settings securedMessageSettings(Definition login, Role role, String group,
                                                                         BrokerMessageBindings.BootstrapFields layout) {
        return BrokerMessageBindings.savedSourceSettings(login.product(), securedMessageSource(login, role, group, layout));
    }

    private static ObjectNode endpointParts(Definition login, BrokerMessageBindings.EndpointFields layout, String invalidCode) {
        List<MessageSourceProvider.Endpoint> endpoints;
        try {
            endpoints = MessageSources.require(login.product()).connectionEndpoints(login.endpoint());
            if (login.username().isBlank() || login.credential() == null) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(invalidCode);
        }
        var endpoint = endpoints.getFirst();
        var options = Model.JSON.createObjectNode();
        options.put(layout.hostField(), endpoint.host());
        options.put(layout.portField(), endpoint.port());
        options.put(layout.pathField(), endpoint.path());
        options.put(layout.tlsField(), endpoint.tls());
        options.set(layout.fallbacksField(), Model.JSON.valueToTree(endpoints.stream().skip(1)
                .map(MessageSourceProvider.Endpoint::uri).toList()));
        return options;
    }

    static MessageSourceProvider.Login messageLogin(Definition login) {
        return new MessageSourceProvider.Login(login.endpoint(), login.username(), login.credential(), List.of(), login.brokerTrust(Role.SOURCE));
    }

    static Config.Source v1StreamSource(Definition login) {
        var profile = MessageConnectorV1.source(login.product);
        var configured = login.roleSettings(Role.SOURCE).messageOptions().get(profile.group());
        var source = new Config.Source();
        source.type = login.product;
        source.brokerCa = login.brokerTrust(Role.SOURCE);
        source.username = login.username;
        source.password = login.credential;
        var settings = source.initializeMessageSource(login.product);
        settings.url = login.endpoint;
        if (configured != null) configured.path("endpoints").forEach(address -> settings.endpoints.add(address.textValue()));
        return source;
    }

    private static String legacyStreamObservation(Definition login) {
        try {
            return MessageSourceTasks.probeStatus(v1StreamSource(login));
        } catch (IllegalArgumentException | IllegalStateException unavailable) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    private static void validateLegacyStreamSource(Definition changed, Definition prior) {
        var profile = MessageConnectorV1.source(changed.product);
        if (!profile.fallbackEndpoints()) {
            MessageSources.require(changed.product()).validateLogin(messageLogin(changed));
            return;
        }
        var configured = v1StreamSource(changed);
        MessageSourceTasks.validateConnection(configured);
        if (prior == null || !prior.roleEnabled(Role.SOURCE)) return;
        var original = v1StreamSource(prior);
        if (!original.messageSource(original.type).endpoints.equals(configured.messageSource(configured.type).endpoints))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static String structuredMessageObservation(Definition login, String product, String group) {
        try {
            return MessageSources.require(product).probeStatus(
                    BrokerMessageBindings.savedSourceSettings(product, structuredMessageSource(login, group)));
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        }
    }

    static String structuredMessageSinkObservation(Definition login) {
        var source = structuredMessageSource(login, BrokerMessageBindings.sourceConnection(login.product()).group());
        source.brokerCa = login.brokerTrust(Role.SINK);
        return MessageSources.require(login.product()).probeStatus(BrokerMessageBindings.savedSourceSettings(login.product(), source));
    }

    // Preserve all fields by default, including unknown options from other connector versions.
    private static JsonNode credentialOptions(Definition login, String group) {
        var options = brokerRoleOptions(login, Role.SOURCE, group);
        var schema = BrokerMessageBindings.savedOptions(login.product());
        if (!(options instanceof ObjectNode saved) || schema == null || !group.equals(schema.group())) return options;
        var identity = saved.deepCopy();
        schema.fields().forEach((key, rule) -> {
            if (rule.credentialIndependent()) identity.remove(key);
        });
        return identity;
    }

    private static void validateSavedBrokerRoles(Definition changed, Definition prior) {
        var admission = BrokerMessageBindings.savedAdmission(changed.product());
        if (admission == null) return;
        var roles = changed.enabledRoles();
        String sourceProduct = BrokerMessageBindings.connectionSourceProduct(changed.product());
        String group = BrokerMessageBindings.sourceConnection(sourceProduct).group();
        if (admission.source() != null && roles.containsKey(Role.SOURCE)) {
            if (admission.source() == BrokerMessageBindings.SavedValidation.SECURITY_PROFILE) {
                validateSecurityProfile(changed, prior, Role.SOURCE);
            } else {
                var configured = structuredMessageSource(changed, group);
                if (admission.source() == BrokerMessageBindings.SavedValidation.PROVIDER)
                    MessageSources.require(sourceProduct).validateConnection(BrokerMessageBindings.savedSourceSettings(sourceProduct, configured));
                var guard = admission.credentialGuard();
                if (guard != null && prior != null && prior.roleEnabled(Role.SOURCE)
                        && (guard == BrokerMessageBindings.CredentialGuard.ALWAYS || changed.credential != null)
                        && !Objects.equals(credentialOptions(changed, group), credentialOptions(prior, group)))
                    throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
            }
        }
        if (admission.sink() != null && roles.containsKey(Role.SINK)) {
            if (admission.sink() == BrokerMessageBindings.SavedValidation.PARSE_SETTINGS)
                structuredMessageSource(changed, group);
            else if (brokerRoleOptions(changed, Role.SINK, group) != null)
                validateSecurityProfile(changed, prior, Role.SINK);
        }
    }

    private static void validateSecurityProfile(Definition changed, Definition prior, Role role) {
        var layout = BrokerMessageBindings.savedProjection(changed.product()).bootstrap();
        String group = BrokerMessageBindings.sourceConnection(changed.product()).group();
        var updated = securedMessageSettings(changed, role, group, layout);
        MessageSources.require(changed.product()).validateConnection(updated);
        if (role == Role.SINK && !updated.options().get(layout.protocolOption()).startsWith(layout.credentialProtocolPrefix())
                && (!changed.username().isEmpty() || changed.credential() != null))
            throw new IllegalArgumentException(layout.invalidProfileCode());
        if (prior == null || changed.credential == null || !prior.roleEnabled(role)) return;
        var previous = securedMessageSettings(prior, role, group, layout);
        if (!previous.login().fallbackEndpoints().equals(updated.login().fallbackEndpoints())
                || !previous.options().equals(updated.options()))
            throw new TaskService.Conflict("CONNECTION_REENTER_CREDENTIAL");
    }

    private static Connection openJournalProbe(Definition login) throws SQLException {
        var profile = JournalStores.requireExternalConnection(login.product);
        String url = profile.probeParameters() == null || profile.probeParameters().isBlank()
                ? login.endpoint : profile.probeUrl(login.endpoint);
        return JdbcConnections.open(profile.driver(), url, login.username, login.credential);
    }

    private static ProbeResult journalObservation(Definition login) {
        try (var connection = openJournalProbe(login)) {
            var observation = JournalStores.require(login.product).inspect(connection);
            return new ProbeResult("CONNECTION_REACHABLE", observation.version());
        } catch (SQLException failure) {
            return new ProbeResult(jdbcError(failure));
        } catch (IllegalArgumentException | IllegalStateException failure) {
            return new ProbeResult("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static List<Check> providedJournalChecks(Definition login, String namespace) {
        try (var connection = openJournalProbe(login)) {
            JdbcConnections.tryNetworkTimeout(connection, 5000);
            try { connection.setReadOnly(true); }
            catch (SQLFeatureNotSupportedException unsupported) { /* Provider probes are read-only. */ }
            return ConnectionRoleChecks.inspectJournal(login.product, connection, namespace, null);
        } catch (SQLException failure) {
            return failedLogin(jdbcError(failure));
        } catch (IllegalArgumentException | IllegalStateException failure) {
            return failedLogin("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static List<Check> roleChecks(Definition login, Role role, RoleSettings settings,
                                                                String journalNamespace) {
        TargetProduct product = jdbcProduct(login.product);
        try (var connection = open(login, product)) {
            var endpointProfile = JdbcEndpointProfiles.find(login.product);
            Map<String, String> endpointIdentity = Map.of();
            if (product.requiresEndpointProfile() || endpointProfile != null) {
                try {
                    endpointIdentity = JdbcEndpointProfiles.require(login.product).inspect(connection, Purpose.OBSERVE);
                } catch (SQLException failure) {
                    return ConnectionRoleChecks.profileUnavailable(connection, jdbcError(failure));
                } catch (IllegalStateException mismatch) {
                    return ConnectionRoleChecks.profileMismatch(connection, login.product);
                }
            }
            String vendorVersion = null;
            var review = JdbcConnectionReviews.find(login.product);
            try {
                var workspace = JdbcWorkspaces.find(login.product);
                if (JdbcWorkspaces.compatiblePg(login.product)) {
                    String observed = JdbcWorkspaces.require(login.product).inspect(connection);
                    if (workspace != null && workspace.roleIdentityEvidence() != null) vendorVersion = observed;
                } else if (product.mppCatalog())
                    vendorVersion = role == Role.SOURCE ? AnalyticalJdbcProfile.verify(connection, login.product)
                            : AnalyticalJdbcProfile.requireWritableCoordinator(connection, login.product);
                else if (workspace != null && workspace.boundRead() != null) {
                    String observed = JdbcWorkspaces.inspect(login.product, connection);
                    if (workspace.roleIdentityEvidence() != null) vendorVersion = observed;
                }
                else if (review != null && review.verifiesEndpoint(login.product))
                    vendorVersion = review.inspect(connection, login.product, JdbcConnectionReview.Purpose.ROLE_REVIEW);
                else switch (product) {
                    case PROVIDED_CATALOG -> vendorVersion = role == Role.SINK && CatalogSnapshots.hasCatalogTargetProfile(login.product)
                            ? CatalogSnapshots.target(login.product).inspectTarget(connection)
                            : CatalogSnapshots.require(login.product).inspectSource(connection);
                    default -> { }
                }
            } catch (IllegalStateException | IllegalArgumentException mismatch) {
                return ConnectionRoleChecks.profileMismatch(connection, login.product);
            } catch (SQLException failure) {
                return ConnectionRoleChecks.profileUnavailable(connection, jdbcError(product, login.product, failure));
            }
            // Some server profiles accept fixed SELECTs but reject JDBC session setup.
            if (product != TargetProduct.PROVIDED_CATALOG && (review == null || !review.fixedRoleProbe(login.product))
                    && (JdbcWorkspaces.find(login.product) == null || !JdbcWorkspaces.find(login.product).fixedRoleProbe())
                    && (endpointProfile == null || endpointProfile.allowsRoleProbeSessionSetup(endpointIdentity))) {
                JdbcConnections.tryNetworkTimeout(connection, 5000);
                try { connection.setReadOnly(true); }
                catch (SQLFeatureNotSupportedException unsupported) { /* The observed statements are fixed SELECTs. */ }
            }
            if (journalNamespace != null) return ConnectionRoleChecks.inspectJournal(login.product, connection, journalNamespace, vendorVersion);
            ConnectionRoleChecks.Role checked = role == Role.SOURCE ? ConnectionRoleChecks.Role.SOURCE
                    : ConnectionRoleChecks.Role.DESTINATION;
            var checks = ConnectionRoleChecks.inspect(login.product, checked, connection, settings.database,
                    settings.businessSchema, settings.managementSchema, endpointIdentity);
            if (vendorVersion == null) return checks;
            var vendorChecks = new ArrayList<>(checks);
            vendorChecks.add(1, ConnectionRoleChecks.vendorIdentity(login.product, vendorVersion));
            return List.copyOf(vendorChecks);
        } catch (SQLException failure) {
            return failedLogin(jdbcError(product, login.product, failure));
        } catch (IllegalArgumentException | IllegalStateException profile) {
            return failedLogin("CONNECTION_PROFILE_MISMATCH");
        }
    }

    private static List<Check> failedLogin(String code) {
        return List.of(new Check("LOGIN", Status.FAILED, code, "REVIEW_CONNECTION_LOGIN"));
    }

    private static String jdbcError(SQLException failure) {
        return jdbcError(null, null, failure);
    }

    private static String jdbcError(TargetProduct product, String productId, SQLException failure) {
        if (failure instanceof JdbcConnections.DriverFailure) return "CONNECTION_DRIVER_UNAVAILABLE";
        var vendor = JdbcVendorProfiles.find(productId);
        if (vendor == null && product != null) vendor = JdbcVendorProfiles.find(product.wireId());
        if (vendor != null && JdbcConnections.tlsRejected(vendor.driver(), failure)) return "CONNECTION_TLS_REJECTED";
        String state = failure.getSQLState();
        if (state != null && state.startsWith("28") || vendor != null && vendor.authenticationRejected(failure))
            return "CONNECTION_AUTHENTICATION_REJECTED";
        if (failure instanceof SQLTimeoutException || "HYT00".equals(state) || "HYT01".equals(state)) return "CONNECTION_TIMEOUT";
        if (state != null && state.startsWith("08")) return "CONNECTION_NETWORK_UNAVAILABLE";
        if (product != null && product.requiresEndpointProfile() && "0A000".equals(state)) return "CONNECTION_PROFILE_MISMATCH";
        return "CONNECTION_PROBE_FAILED";
    }

    // Only expose generic fields consumed by a probe or a task binding. Connector-specific
    // controls (broker profiles, members, trust, etc.) are supplied by the connector wizard.
    static List<String> standardRoleFields(String product, Role role) {
        var supported = allowedRoleFields(product, role);
        boolean jdbc = "LOCAL_JDBC".equals(probeCapability(product));
        List<String> candidates = switch (role) {
            case SOURCE -> jdbc ? List.of("database", "expectedVersion") : List.of("expectedVersion");
            case SINK -> jdbc || CatalogSnapshots.httpWorkspaceProfile(product) || AnalyticalTargets.find(product) != null
                    ? List.of("businessSchema", "managementSchema") : List.of();
            case SQL -> List.of();
        };
        return candidates.stream().filter(supported::contains).toList();
    }

    private static Map<String, Object> connectionForm(String product, ConnectionFormProfile profile) {
        var fields = new EnumMap<Role, List<String>>(Role.class);
        for (Role role : defaultRoles(product).keySet()) fields.put(role, standardRoleFields(product, role));
        var authentication = SnapshotFiles.find(product) == null
                ? profile.authentication() : ConnectionFormProfile.Authentication.NONE;
        return Map.of("authentication", authentication.name(), "loginFields", ConnectionFormProfile.LoginFields.forMode(authentication),
                "authenticationRoles", profile.authenticationRoles(), "roleFields", fields);
    }

    static List<Map<String, Object>> products() {
        return PRODUCT_ROLES.entrySet().stream().map(product -> {
            String id = product.getKey();
            Map<String,Object> view = new LinkedHashMap<>(Map.of(
                    "id",id,"roles",List.copyOf(product.getValue()),"connectionProbe",probeCapability(id),
                    "connectionProbeRoles",probeRoles(id,product.getValue()),
                    "connectionPreflight",ConnectionRoleChecks.supports(id) || journalOnlySink(id)?"LOCAL_JDBC":"UNAVAILABLE",
                    "connectionExplorer",ConnectionExplorer.capability(id)));
            // Creation delegates may not have access to the full capability catalog.
            String logo = NativeSnapshots.logoUrl(id);
            if (logo != null) view.put("logo",logo);
            var details = AdapterCatalog.productDetails(id, product.getValue());
            view.put("connectionForm", connectionForm(id, AdapterCatalog.connectionForm(id, product.getValue())));
            if (details != null) view.put("productDetails", details);
            var connector = MessageConnectors.find(id);
            if (connector != null) view.put("messageConnector",MessageConnectors.describe(connector));
            if (MessageSources.external(id)) view.put("messageSource", MessageSources.describe(id));
            if (NativeDataWorkspace.externalSource(id) || DatabaseSources.externalConfigured(id))
                view.put("databaseSource", AdapterCatalog.databaseSource(id));
            var messageBrand = MessageConnectorV1.product(id);
            if (messageBrand != null && messageBrand.logoPath() != null)
                view.put("messageBrand", messageBrand);
            var jdbc = JdbcTargets.find(id);
            if (jdbc != null) view.put("jdbcConnector", JdbcTargets.describe(jdbc));
            var captureWizard = DatabaseSources.captureWizard(id);
            if (captureWizard != null) view.put("jdbcCaptureWizard", captureWizard);
            var selection = DatabaseSources.objectScope(id);
            if (selection != null) view.put("sourceObjectScope", selection);
            var legacyTargets = DatabaseSources.legacyWizardTargets(id);
            if (legacyTargets != null) view.put("legacyWizardTargets", legacyTargets);
            var analytical = AnalyticalTargets.find(id);
            if (analytical != null) view.put("analyticalConnector", AnalyticalTargets.describe(analytical));
            var file = SnapshotFiles.find(id);
            if (file != null) view.put("fileConnector", SnapshotFiles.describe(file));
            var catalogBrand = CatalogSnapshots.brand(id);
            if (catalogBrand.isEmpty()) catalogBrand = JdbcWorkspaces.brand(id);
            if (!catalogBrand.isEmpty()) view.put("catalogSnapshotBrand", catalogBrand);
            var workspace = JdbcWorkspaces.profile(id);
            if (workspace != null) view.put("jdbcWorkspace", workspace);
            var jdbcWorkspace = JdbcWorkspaces.find(id);
            if (jdbcWorkspace != null && jdbcWorkspace.jdbcConsoleText() != null)
                view.put("jdbcConsoleText", jdbcWorkspace.jdbcConsoleText());
            if (JournalStores.find(id) != null) view.put("journalConnection", true);
            view.put("journalReadiness", journalReadinessAvailable(id));
            if (AdapterCatalog.providedJournal(id)) {
                var store = JournalStores.require(id);
                view.put("journalConnector", Map.of("profile", store.profile().id(),
                        "endpointPrefix", store.connectionProfile().endpointPrefix()));
                if (journalOnlySink(id)) view.put("journalOnly", true);
            }
            if (WorkspaceWriter.supports(id) || JdbcWorkspaces.legacy(id))
                view.put("workspaceWrites", WorkspaceWriter.supports(id));
            if (NativeQueryProfile.supports(id) || JdbcWorkspaces.legacy(id))
                view.put("restrictedQuery", NativeQueryProfile.supports(id));
            var catalog = AdapterCatalog.catalogSnapshot(id);
            if (!catalog.isEmpty()) view.put("catalogSnapshot", catalog);
            var stateful = StatefulTargets.describe(id);
            if (!stateful.isEmpty()) view.put("dataConnector", stateful);
            String problem = NativeSnapshotWorkspace.providerProblem(id);
            if (SnapshotFiles.legacy(id) && file == null) problem = "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED";
            if (problem == null && product.getValue().stream().allMatch(role -> role.containsKey("providerProblem"))) {
                var firstRole = product.getValue().getFirst();
                if (CatalogSnapshots.hasCatalogProfile(id))
                    firstRole = product.getValue().stream().filter(role -> "SOURCE".equals(role.get("role"))).findFirst().orElse(firstRole);
                problem = firstRole.get("providerProblem");
            }
            if (problem != null) view.put("providerProblem", problem);
            return view;
        }).toList();
    }

    private static List<String> probeRoles(String product, List<Map<String, String>> roles) {
        String source = probeCapability(product);
        boolean catalogHttp = CatalogSnapshots.httpWorkspaceProfile(product) && !"UNAVAILABLE".equals(source);
        return roles.stream().map(profile -> profile.get("role")).filter(role ->
                "LOCAL_JDBC".equals(source) || catalogHttp || "LOCAL_DATA".equals(source) || ("SOURCE".equals(role) && source.endsWith("_SOURCE"))
                        || ("SINK".equals(role) && (MessageDestinationConnection.supports(product)
                                || "LOCAL_ANALYTICAL_PROVIDER".equals(source)))).toList();
    }

    private static String probeCapability(String product) {
        if (journalOnlySink(product)) return "LOCAL_JDBC";
        if (NativeSnapshots.supports(product))
            return !NativeSnapshotWorkspace.available(product) ? "UNAVAILABLE"
                    : NativeSnapshotWorkspace.usesDataWorkspace(product) ? "LOCAL_DATA" : "LOCAL_JDBC";
        if (AnalyticalTargets.external(product))
            return AnalyticalTargets.find(product).problem() == null ? "LOCAL_ANALYTICAL_PROVIDER" : "UNAVAILABLE";
        if (JdbcTargets.external(product))
            return JdbcTargets.find(product).problem() == null ? "LOCAL_JDBC" : "UNAVAILABLE";
        if (MessageSources.external(product)
                && InstalledProductRoles.problem(product, "SOURCE") == null) return "LOCAL_MESSAGE_SOURCE";
        if (MessageConnectors.externalProduct(product))
            return MessageDestinationConnection.supports(product) ? "LOCAL_MESSAGE_PROVIDER" : "UNAVAILABLE";
        if (MessageSources.external(product)) return "UNAVAILABLE";
        if (SnapshotFiles.supports(product))
            return MountedFileWorkspace.supports(product) ? "LOCAL_DATA" : "UNAVAILABLE";
        if (NativeDataWorkspace.supports(product)) return "LOCAL_DATA";
        var message = MessageConnectorV1.source(product);
        if (message != null) return message.probeCapability();
        String sourceProduct = BrokerMessageBindings.connectionSourceProduct(product);
        if (BrokerMessageBindings.source(sourceProduct)) return BrokerMessageBindings.probeCapability(sourceProduct);
        if (CatalogSnapshots.hasCatalogProfile(product) && CatalogSnapshots.find(product) == null
                || JdbcWorkspaces.legacy(product) && JdbcWorkspaces.find(product) == null) return "UNAVAILABLE";
        if (CatalogSnapshots.httpWorkspaceProfile(product)) return CatalogSnapshots.connectionProfile(product).browseProfile();
        if ((AnalyticalConnectionV1.known(product) || RelationalConnections.profile(product) != null)
                && InstalledProductRoles.problem(product, "SQL") != null)
            return "UNAVAILABLE";
        return jdbcProbe(product) ? "LOCAL_JDBC" : "UNAVAILABLE";
    }

    private static boolean jdbcProbe(String product) {
        return RelationalConnections.profile(product) != null || EndpointJdbcCatalog.supports(product) || CatalogSnapshots.jdbcWorkspaceProfile(product) || JdbcWorkspaces.profile(product) != null || AnalyticalConnectionV1.known(product);
    }

    static TargetProduct jdbcProduct(String product) {
        if (CatalogSnapshots.hasCatalogProfile(product)) return TargetProduct.PROVIDED_CATALOG;
        if (JdbcTargets.external(product)) return TargetProduct.PROVIDED_JDBC;
        return TargetProduct.fromName(product);
    }

    static Role role(String value) {
        if (value == null) throw new IllegalArgumentException("CONNECTION_ROLE_INVALID");
        try { return Role.valueOf(value); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("CONNECTION_ROLE_INVALID"); }
    }

    static boolean journalOnlySink(String product) {
        return JOURNAL_ONLY_SINK_ROLES.contains(product);
    }

    static boolean bindingAvailable(String product, Role role) {
        return PRODUCT_ROLES.getOrDefault(product, List.of()).stream()
                .anyMatch(profile -> role.name().equals(profile.get("role")) && !"PLANNED".equals(profile.get("status")));
    }

    private static Map<Role, RoleSettings> defaultRoles(String product) {
        Map<Role, RoleSettings> roles = new EnumMap<>(Role.class);
        for (var profile : PRODUCT_ROLES.getOrDefault(product, List.of()))
            roles.put(role(profile.get("role")), RoleSettings.DEFAULTS);
        return roles;
    }

    private static Map<Role, RoleSettings> implicitRoles(String product) {
        var relational = RelationalConnections.profile(product);
        if (relational != null && relational.defaultSqlRole()) return Map.of(Role.SQL, RoleSettings.DEFAULTS);
        var admission = BrokerMessageBindings.savedAdmission(product);
        if (admission != null && admission.implicitRole() != null)
            return Map.of(role(admission.implicitRole()), RoleSettings.DEFAULTS);
        if (BrokerMessageBindings.implicitSink(product))
            return Map.of(Role.SINK, RoleSettings.DEFAULTS);
        return defaultRoles(product);
    }

    private static Map<Role, RoleSettings> readRoles(String product, JsonNode requested, Definition prior) {
        var supported = defaultRoles(product);
        var previous = prior == null ? Map.<Role, RoleSettings>of() : prior.enabledRoles();
        if (supported.isEmpty()) throw new IllegalArgumentException("CONNECTION_PRODUCT_UNAVAILABLE");
        if (requested == null) return prior == null ? implicitRoles(product) : previous;
        // A workspace-only connection has no sync grants. Keep the existing history and probe scope.
        if (requested.isObject() && requested.isEmpty() && (NativeSqlWorkspace.supports(product)
                || NativeDataWorkspace.supports(product))) return Map.of(Role.SQL, RoleSettings.DEFAULTS);
        if (!requested.isObject() || requested.isEmpty() || requested.size() > Role.values().length)
            throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
        Map<Role, RoleSettings> result = new EnumMap<>(Role.class);
        for (var fields = requested.fields(); fields.hasNext();) {
            var field = fields.next();
            Role role = role(field.getKey());
            if (!supported.containsKey(role)) throw new IllegalArgumentException("CONNECTION_ROLE_UNAVAILABLE");
            JsonNode options = field.getValue();
            if (!options.isObject()) throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
            Set<String> allowed = allowedRoleFields(product, role);
            if (io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(product) && role != Role.SQL) {
                allowed = new java.util.HashSet<>(allowed);
                allowed.add("tlsTrustCertsFilePath");
            }
            for (var keys = options.fieldNames(); keys.hasNext();)
                if (!allowed.contains(keys.next())) throw new IllegalArgumentException("CONNECTION_ROLES_INVALID");
            RoleSettings settings = previous.getOrDefault(role, RoleSettings.DEFAULTS);
            result.put(role, new RoleSettings(
                    scope(options, "database", settings.database, 128),
                    scope(options, "businessSchema", settings.businessSchema, 63),
                    scope(options, "managementSchema", settings.managementSchema, 63),
                    savedSourceMembers(product, options, settings.sourceMembers), sourceVersion(product, options, settings.expectedVersion),
                    readMessageOptions(product, options, settings.messageOptions)));
        }
        return result;
    }

    private static Set<String> allowedRoleFields(String product, Role role) {
        if (SnapshotFiles.find(product) != null && !SnapshotFiles.legacy(product)) return Set.of();
        if (role == Role.SQL || role == Role.SINK && journalOnlySink(product))
            return Set.of();
        var brokerFields = BrokerMessageBindings.savedRoleFields(product, role == Role.SOURCE);
        if (brokerFields != null) return brokerFields;
        var legacy = MessageConnectorV1.source(product);
        if (role == Role.SOURCE && legacy != null && legacy.fallbackEndpoints()) return Set.of(legacy.group());
        if (role == Role.SOURCE) {
            String membersField = DatabaseSources.savedSourceMembersField(product);
            if (membersField != null && DatabaseSources.savedSourceBinding(product) != null)
                return Set.of("database", membersField, "expectedVersion");
            if (sourceVersionPattern(product) != null) return Set.of("database", "expectedVersion");
            return Set.of("database");
        }
        return Set.of("businessSchema", "managementSchema");
    }

    private static String sourceVersionPattern(String product) {
        var workspace = JdbcWorkspaces.profile(product);
        if (workspace != null && workspace.sourceVersionPattern() != null) return workspace.sourceVersionPattern();
        var relational = RelationalConnections.profile(product);
        if (relational != null && relational.sourceVersionPattern() != null) return relational.sourceVersionPattern();
        var binding = DatabaseSources.savedSourceBinding(product);
        return binding == null ? null : binding.versionPattern();
    }

    private static String sourceVersion(String product, JsonNode options, String previous) {
        String value = scope(options, "expectedVersion", previous, 40);
        if (value == null) return null;
        String declared = sourceVersionPattern(product);
        String pattern = declared == null ? "" : declared;
        if (!value.matches(pattern)) throw new IllegalArgumentException("CONNECTION_SOURCE_VERSION_INVALID");
        return value;
    }

    private static Members savedSourceMembers(String product, JsonNode options, Members previous) {
        String field = DatabaseSources.savedSourceMembersField(product);
        if (field == null || !options.has(field)) return previous;
        var binding = DatabaseSources.savedSourceBinding(product);
        if (binding == null) throw new IllegalArgumentException("CONNECTION_ROLE_OPTIONS_INVALID");
        return binding.members(options.get(field));
    }

    private static Map<String, JsonNode> readMessageOptions(String product, JsonNode options, Map<String, JsonNode> previous) {
        var result = new LinkedHashMap<>(previous);
        if (options.has("tlsTrustCertsFilePath")) {
            String value = options.get("tlsTrustCertsFilePath").isNull() ? "" : text(options, "tlsTrustCertsFilePath", 4096, true);
            if (!value.isEmpty() && !io.github.rivomesh.api.BrokerCa.valid(value))
                throw new IllegalArgumentException("PULSAR_TLS_TRUST_CONFIG_INVALID");
            if (value.isEmpty() && io.github.rivomesh.api.BrokerCa.BROKER_TLS.containsKey(product)) result.remove("tlsTrustCertsFilePath");
            else result.put("tlsTrustCertsFilePath", Model.JSON.getNodeFactory().textNode(value));
        }
        var providerOption = BrokerMessageBindings.savedProviderOption(product);
        if (providerOption != null && options.has(providerOption.field())) {
            // An empty string clears the task's option. An absent option leaves the task's value alone.
            JsonNode requested = options.get(providerOption.field());
            if (!requested.isNull() && !MessageConnectors.require(product).provider()
                    .validConnectionOption(providerOption.field(), requested.textValue()))
                throw new IllegalArgumentException(providerOption.invalidCode());
            result.put(providerOption.field(), Model.JSON.getNodeFactory().textNode(requested.isNull() ? "" : requested.textValue()));
        }
        var profile = BrokerMessageBindings.savedOptions(product);
        if (profile != null && options.has(profile.group()))
            mergeMessageGroup(result, profile, options.get(profile.group()));
        var legacy = MessageConnectorV1.source(product);
        if (legacy != null && options.has(legacy.group())) {
            JsonNode requested = options.get(legacy.group());
            if (requested.isNull()) result.remove(legacy.group());
            else {
                if (!requested.isObject() || requested.size() != 1)
                    throw new IllegalArgumentException(legacy.connectionOptionsCode());
                validateMessageAddresses(requested.path("endpoints"), 19, 4096, legacy.connectionOptionsCode());
                result.put(legacy.group(), requested.deepCopy());
            }
        }
        return result;
    }

    private static void mergeMessageGroup(Map<String, JsonNode> result, BrokerMessageBindings.SavedOptions profile, JsonNode requested) {
        if (requested.isNull() && profile.nullable()) {
            result.remove(profile.group());
            return;
        }
        if (!requested.isObject())
            throw new IllegalArgumentException(Objects.requireNonNullElse(profile.nonObjectCode(), profile.invalidCode()));
        if (profile.exactFieldCount() == null) {
            for (var names = requested.fieldNames(); names.hasNext();)
                if (!profile.fields().containsKey(names.next())) throw new IllegalArgumentException(profile.invalidCode());
        } else {
            int extra = profile.optionalCountField() != null && requested.has(profile.optionalCountField()) ? 1 : 0;
            if (requested.size() != profile.exactFieldCount() + extra
                    || profile.present() != null && !requested.hasNonNull(profile.present()))
                throw new IllegalArgumentException(profile.invalidCode());
        }

        var stored = result.get(profile.group());
        var updated = Model.JSON.createObjectNode();
        for (var field : profile.fields().entrySet()) {
            var name = field.getKey();
            var rule = field.getValue();
            if (rule.maxEntries() == 0) continue;
            if (requested.has(name)) {
                validateMessageAddresses(requested.get(name), rule.maxEntries(), rule.limit(), profile.invalidCode());
                updated.set(name, requested.get(name).deepCopy());
            } else if (profile.merge() && stored != null && stored.has(name)) updated.set(name, stored.get(name));
            else if (rule.emptyByDefault()) updated.putArray(name);
        }
        for (var field : profile.fields().entrySet()) {
            var name = field.getKey();
            var rule = field.getValue();
            if (rule.maxEntries() > 0) continue;
            var prior = profile.merge() && stored != null && stored.has(name)
                    ? stored.get(name).asText(null) : rule.defaultValue();
            var value = rule.required() ? text(requested, name, rule.limit(), false)
                    : scope(requested, name, prior, rule.limit());
            if (value != null || rule.showNull()) updated.put(name, value);
        }
        result.put(profile.group(), updated);
    }

    private static void validateMessageAddresses(JsonNode addresses, int maximumEntries, int maximumLength, String code) {
        if (!addresses.isArray() || addresses.size() > maximumEntries) throw new IllegalArgumentException(code);
        for (JsonNode address : addresses)
            if (!address.isTextual() || address.textValue().length() > maximumLength) throw new IllegalArgumentException(code);
    }

    private static String scope(JsonNode options, String name, String previous, int maxBytes) {
        if (!options.has(name)) return previous;
        if (!options.hasNonNull(name)) return null;
        String value = options.get(name).textValue();
        if (value == null || value.isBlank() || value.length() > maxBytes
                || value.getBytes(StandardCharsets.UTF_8).length > maxBytes || value.chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_ROLE_SCOPE_INVALID");
        return value;
    }

    @Override public void close() { probes.shutdownNow(); }

    private static void validateEndpoint(String product, String endpoint) {
        if (NativeSnapshots.supports(product)) {
            var provider = NativeSnapshots.require(product);
            try {
                if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                    throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
                provider.validateEndpoint(endpoint);
                return;
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            }
        }
        if (SnapshotFiles.supports(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            var file = SnapshotFiles.find(product);
            if (file != null) SnapshotFiles.require(product).provider().validateConnection(endpoint);
            else if (!SnapshotFiles.legacyEndpoint(product, endpoint))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if (AnalyticalTargets.external(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if (JdbcTargets.external(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            JdbcTargets.require(product).provider().validateEndpoint(endpoint);
            return;
        }
        if (journalOnlySink(product)) {
            String prefix = JournalStores.requireExternalConnection(product).endpointPrefix();
            if (!endpoint.startsWith(prefix) || endpoint.length() == prefix.length()
                    || endpoint.chars().anyMatch(Character::isWhitespace)
                    || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            JournalStores.require(product).validateEndpoint(endpoint);
            return;
        }
        if (MessageSources.external(product) || NativeDataWorkspace.externalSource(product)) {
            if (endpoint.chars().anyMatch(Character::isWhitespace)
                    || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            if (NativeDataWorkspace.externalSource(product)) NativeDataWorkspace.validateEndpoint(product, endpoint);
            return;
        }
        if (MessageConnectors.externalProduct(product)) {
            var address = java.net.URI.create(endpoint);
            if (address.getScheme()==null || address.getHost()==null || address.getRawUserInfo()!=null
                    || address.getRawQuery()!=null || address.getRawFragment()!=null
                    || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if (EndpointJdbcCatalog.supports(product)) {
            EndpointJdbcCatalog.database(product, endpoint);
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            return;
        }
        if (StatefulTargets.supports(product)) {
            if (ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
                throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
            if (StatefulTargets.external(product)) StatefulTargets.require(product).validateEndpoint(endpoint);
            else NativeDataWorkspace.validateEndpoint(product, endpoint);
            return;
        }
        if (NativeDataWorkspace.supports(product)) NativeDataWorkspace.validateEndpoint(product, endpoint);
        var legacy = MessageConnectorV1.destination(product);
        var catalog = CatalogSnapshots.connectionProfile(product);
        var workspace = JdbcWorkspaces.profile(product);
        var messageSchemes = BrokerMessageBindings.connectionSchemes(product);
        var analytical = AnalyticalConnectionV1.find(product);
        var relational = RelationalConnections.profile(product);
        String prefix = workspace != null ? Pattern.quote(workspace.endpointPrefix())
                : catalog != null ? String.join("|", catalog.endpointPrefixes().stream().map(Pattern::quote).toList())
                : legacy != null ? legacy.connectionPrefix()
                : !messageSchemes.isEmpty() ? String.join("|", messageSchemes.stream().map(scheme -> Pattern.quote(scheme + "://")).toList())
                : analytical != null ? Pattern.quote(analytical.endpointPrefix())
                : relational == null ? null : Pattern.quote(relational.endpointPrefix());
        if (prefix == null || !endpoint.matches("(?:" + prefix + ")[^\\s]+")
                || ConfigurationDocuments.sensitive("endpoint", Model.JSON.getNodeFactory().textNode(endpoint)))
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        var policy = endpointPolicy(product);
        if (policy != null && !policy.valid(endpoint)) throw new IllegalArgumentException(policy.invalidEndpointCode(endpoint));
        if (relational != null && relational.strictEndpoint()
                && !io.github.rivomesh.cdc.JdbcVendorProfiles.require(product).validEndpoint(endpoint))
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
    }

    private static io.github.rivomesh.api.JdbcSessionProvider.EndpointPolicy endpointPolicy(String product) {
        var relational = RelationalConnections.profile(product);
        if (relational != null && relational.requiresEndpointPolicy())
            return JdbcConnections.requireEndpointPolicy(JdbcVendorProfiles.require(product).driver());
        var vendor = JdbcVendorProfiles.find(product);
        return vendor == null ? null : JdbcConnections.endpointPolicy(vendor.driver());
    }

    static String text(JsonNode document, String field, int maximum, boolean optional) {
        var value = document.path(field);
        if (optional && value.isMissingNode()) return "";
        if (!value.isTextual() || value.textValue().length() > maximum || (!optional && value.textValue().isBlank())
                || value.textValue().chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        return value.textValue().strip();
    }

    private static String credential(JsonNode value) {
        if (value.isNull()) return null;
        if (!value.isTextual() || value.textValue().isEmpty() || value.textValue().length() > 4096
                || value.textValue().indexOf(0) >= 0) throw new IllegalArgumentException("CONNECTION_CREDENTIAL_INVALID");
        return value.textValue();
    }

    private static void requireId(String id) {
        if (id == null || !ID.matcher(id).matches()) throw new IllegalArgumentException("CONNECTION_ID_INVALID");
    }

    private static Definition require(Current value) {
        if (value.definition == null) throw new NoSuchElementException("CONNECTION_NOT_FOUND");
        return value.definition;
    }

    private Current read(String id) throws IOException {
        if (ratis == null) {
            try { return new Current(readLocal(id), 0); }
            catch (NoSuchFileException absent) { return new Current(null, 0); }
        }
        var value = ratis.value(PREFIX + id);
        if (value.revision() == 0) return new Current(null, 0);
        var row = decode(id, value.value());
        if (WorkspaceReadAccess.capability(row) != null)
            row = WorkspaceClusterAccess.attach(row, value.value(), cipher(), WorkspaceClusterAccess.read(ratis, id));
        return new Current(row, value.revision());
    }

    private Path path(String id) {
        return directory.resolve(id + ".connection");
    }

    // Offline inventory must never trigger cipher()'s first-use key creation.
    static void inspectBackup(Path directory, java.util.function.Consumer<Definition> inspect) throws IOException {
        try (var pending = Files.newDirectoryStream(directory, "*.pending")) {
            if (pending.iterator().hasNext()) throw new IOException("CONNECTION_CREATION_PENDING");
        }
        inspectRecords(directory,false,inspect);
    }

    static void inspectRecords(Path directory, boolean pending, java.util.function.Consumer<Definition> inspect) throws IOException {
        String suffix = pending ? ".pending" : ".connection";
        var key = directory.resolve("registry.key");
        ConnectionRegistry reader = null;
        try (var files = Files.newDirectoryStream(directory, "*"+suffix)) {
            for (var file : files) {
                String name = file.getFileName().toString();
                String id = name.substring(0,name.length() - suffix.length());
                if (!ID.matcher(id).matches() || !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                        || !Files.isRegularFile(key, LinkOption.NOFOLLOW_LINKS)) throw new IOException("CONNECTION_STORAGE_INVALID");
                if (reader == null) {
                    String encoded = new String(PrivateFiles.read(key,128),StandardCharsets.US_ASCII);
                    reader = new ConnectionRegistry(directory,null,new ControlCipher(encoded,"local","connection-registry"),() -> {});
                }
                inspect.accept(reader.readLocal(id,file));
            }
        } finally {
            if (reader != null) reader.close();
        }
    }

    private String seal(Definition definition) throws IOException {
        String document = ratis == null ? SavedConnectionV1.encode(definition) : SavedConnectionV1.encodeCluster(definition);
        return cipher().seal(PREFIX + definition.id, document);
    }

    private Definition readLocal(String id) throws IOException {
        return readLocal(id,path(id));
    }

    private Definition readLocal(String id, Path path) throws IOException {
        if (Files.isSymbolicLink(path)) throw new IOException("CONNECTION_STORAGE_INVALID");
        return decode(id, new String(PrivateFiles.read(path, MAX_RECORD_BYTES), StandardCharsets.US_ASCII));
    }

    private Definition decode(String id, String value) throws IOException {
        return SavedConnectionV1.decode(id, cipher().open(PREFIX + id, value));
    }

    private synchronized ControlCipher cipher() throws IOException {
        if (clusterCipher != null) return clusterCipher;
        if (localCipher != null) return localCipher;
        PrivateFiles.directory(directory);
        Path path = directory.resolve("registry.key");
        if (Files.isSymbolicLink(path)) throw new IOException("CONNECTION_STORAGE_INVALID");
        String encoded;
        try {
            encoded = new String(PrivateFiles.read(path, 128), StandardCharsets.US_ASCII);
        } catch (NoSuchFileException absent) {
            try (var definitions = Files.newDirectoryStream(directory, "*.connection")) {
                if (definitions.iterator().hasNext()) throw new IOException("CONNECTION_KEY_MISSING");
            }
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            encoded = Base64.getEncoder().encodeToString(key);
            java.util.Arrays.fill(key, (byte) 0);
            PrivateFiles.write(path, encoded.getBytes(StandardCharsets.US_ASCII));
        }
        localCipher = new ControlCipher(encoded, "local", "connection-registry");
        return localCipher;
    }
}
