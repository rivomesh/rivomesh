package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.SqlTokens;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;

import io.github.rivomesh.platform.AccountGrants.Permission;
import static io.github.rivomesh.platform.AccountGrants.Permission.*;

/** Node-local approval ledger for SQL changes bound to a saved connection revision. */
final class WorkspaceWrites {
    private static final Duration PROPOSAL_LIFETIME = Duration.ofHours(1);
    private static final int MAX_FIELDS = 8;
    private static final int MAX_BATCH_ROWS = 16;
    static final int MAX_BATCH_BYTES = 8192;

    enum Operation { INSERT, UPDATE, ADD_COLUMN, DELETE;
        boolean ddl() { return this == ADD_COLUMN; }
    }
    enum Decision { APPROVE, REJECT, CANCEL, EXECUTE }
    enum History { ALL, MINE, TO_APPROVE, TO_EXECUTE }
    enum State { PROPOSED, APPROVED, REJECTED, CANCELLED, EXPIRED, EXECUTING, COMMITTED, ROLLED_BACK, OUTCOME_UNKNOWN }
    enum Action {
        PROVISION, REVOKE, PROPOSE, APPROVE, REJECT, CANCEL, EXECUTE, EXECUTE_DIRECT,
        PROVISION_DDL, REVOKE_DDL, PROPOSE_DDL, APPROVE_DDL, REJECT_DDL, CANCEL_DDL, EXECUTE_DDL;
        Action scoped(boolean ddl) { return ddl ? valueOf(name() + "_DDL") : this; }
    }
    enum Stage { REQUESTED, FINISHED }

    record Actor(String id, String authorizationRevision, String browserSecurityRevision,
                 @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                 TenantDirectory.SessionScope writeScope) {
        Actor(String id,String authorizationRevision,String browserSecurityRevision) {
            this(id,authorizationRevision,browserSecurityRevision,null);
        }
    }
    private record Operator(Actor proof, PlatformConfig.Role role, String displayName) {
        String id() { return proof.id(); }
    }
    static final List<Permission> WRITE_PERMISSIONS = List.of(WORKSPACE_WRITE_SUBMIT, WORKSPACE_WRITE_APPROVE, WORKSPACE_WRITE_DIRECT);

    record AuditEvent(Action action, Stage stage, String actor, PlatformConfig.Role actorRole,
                      String connectionId, String correlation, String code,
                      String executor, WorkspaceSqlAudit sql, WorkspaceSqlDetail detail,
                      String eventId, String at, String table, Integer plannedRows, String actorDisplayName) {}

    @FunctionalInterface
    interface Accounts {
        AccessControl.Principal requireCurrent(Actor actor);
    }

    @FunctionalInterface
    interface Audit {
        void record(AuditEvent event);
    }

    @FunctionalInterface
    interface CredentialGuard {
        void requireDistinct(String connectionId, String login, String credential) throws IOException;
    }

    record TableSpec(BoundedSelect.Table name, String key, BoundedSelect.Type keyType, Map<String, BoundedSelect.Type> fields) {
        TableSpec { fields = Map.copyOf(fields); }
    }

    record Change(Operation operation, JsonNode key, Map<String, JsonNode> values, Map<String, JsonNode> expected) {
        Change { values = Map.copyOf(values); expected = Map.copyOf(expected); }
        @Override public String toString() { return operation.name(); }
    }

    record DdlColumn(String name, BoundedSelect.Type type) {}

    record Profile(String connectionId, String connectionRevision, String profileRevision, String login, String credential,
                   TableSpec table, JdbcWorkspaceWriteProvider.Identity identity, DdlColumn ddlColumn, int requestedMaxRows,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   String transport,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                   boolean allowDelete) {
        int maxRows() { return Math.max(1, requestedMaxRows); }
        Profile(String connectionId, String connectionRevision, String profileRevision, String login, String credential,
                TableSpec table, JdbcWorkspaceWriteProvider.Identity identity) {
            this(connectionId, connectionRevision, profileRevision, login, credential, table, identity, null, 0, null, false);
        }
        Profile(String connectionId, String connectionRevision, String profileRevision, String login, String credential,
                TableSpec table, JdbcWorkspaceWriteProvider.Identity identity, DdlColumn ddlColumn) {
            this(connectionId, connectionRevision, profileRevision, login, credential, table, identity, ddlColumn, 0, null, false);
        }
        @Override public String toString() { return "Workspace write profile " + profileRevision; }
    }

    record ReviewedSql(Operation operation, String sql, String database,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String role) {
        @Override public String toString() { return operation.name(); }
    }

    record PlanEvidence(String planId, int version, String database, String reason,
                        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                        JdbcWorkspaceWriteProvider.Identity identity) {
        @Override public String toString() { return "Workspace plan " + planId; }
    }

    private record Intent(String id, long version, String connectionId, String connectionRevision, String profileRevision,
                          Actor proposer, Actor approver, TableSpec table, Change change, State state, String code,
                          String proposedAt, String expiresAt, List<Change> rows, AuditEvent pendingAudit,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          String submittedSqlHash,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          ReviewedSql reviewedSql,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          Integer affectedRows,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          JdbcWorkspaceWriteProvider.SqlFailure failure,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                          boolean direct,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) PlanEvidence plan) {
        boolean connectionGrid() { return plan!=null && plan.identity()!=null; }

        Operation operation() { return reviewedSql == null ? change.operation() : reviewedSql.operation(); }

        List<Change> changes() { return rows == null ? List.of(change) : rows; }

        Intent withAudit(AuditEvent event) {
            return new Intent(id, version, connectionId, connectionRevision, profileRevision, proposer, approver,
                    table, change, state, code, proposedAt, expiresAt, rows, event, submittedSqlHash, reviewedSql, affectedRows, failure, direct, plan);
        }

        Intent transition(State next, Actor approvedBy, String code) {
            return transition(next, approvedBy, code, null, null);
        }

        Intent transition(State next, Actor approvedBy, String code, Integer affected,
                          JdbcWorkspaceWriteProvider.SqlFailure failure) {
            return new Intent(id, version + 1, connectionId, connectionRevision, profileRevision, proposer, approvedBy,
                    table, change, next, code, proposedAt, expiresAt, rows, null, submittedSqlHash, reviewedSql, affected, failure, direct, plan);
        }
    }

    record ProfileView(String connectionId, String connectionRevision, String profileRevision, String executor,
                       boolean active, TableSpec table, DdlColumn ddlColumn, int maxRows, boolean supportsDelete, boolean allowDelete) {}
    record ChangeView(Operation operation, String key, Map<String, String> values, Map<String, String> expected) {}
    record IntentView(String id, long version, String connectionId, String connectionRevision, String profileRevision,
                      String proposer, String approver, String executor, TableSpec table, ChangeView change,
                      State state, String code, String proposedAt, String expiresAt,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      List<ChangeView> rows, boolean canApprove,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      ReviewedSql reviewedSql,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      Integer affectedRows,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                      JdbcWorkspaceWriteProvider.SqlFailure failure, boolean direct,
                      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) PlanEvidence plan) {}
    record SqlTarget(String database, String role, String username) {}
    record Page(List<IntentView> intents, String next) {}

    private final WorkspaceWriteStore store;
    record Notice(String id, String connectionId, String proposer, State state, String proposedAt, String expiresAt) {}
    record Reads(Set<String> keys) {}

    private static String readKey(AccessControl.Principal actor) {
        String key = actor.writeScope == null ? actor.id : "tenant:"+actor.writeScope.tenant()+"\n"+actor.id;
        return "reads-" + AccountDirectory.hash(key);
    }

    synchronized Set<String> readNotices(AccessControl.Principal actor, List<Notice> items) throws IOException {
        if (items.isEmpty()) return Set.of();
        return visibleReads(store.read(readKey(actor), Reads.class), items);
    }

    static Set<String> visibleReads(Reads saved, List<Notice> items) {
        if (saved == null) return Set.of();
        var result = new HashSet<String>();
        for (var item : items) {
            var key = item.id() + "@" + item.state();
            if (saved.keys().contains(key)) result.add(key);
        }
        return result;
    }

    synchronized Set<String> markRead(AccessControl.Principal actor, JsonNode input) throws IOException {
        var items = notifications(actor);
        var previous = readNotices(actor, items);
        var seen = mergeReads(previous, input, items);
        if (!seen.equals(previous)) {
            store.put(readKey(actor), new Reads(seen));
            inboxRevision++;
        }
        return seen;
    }

    static Set<String> mergeReads(Set<String> previous, JsonNode input, List<Notice> items) {
        if (!input.isArray() || input.isEmpty() || input.size() > 100) throw invalid();
        var allowed = new HashSet<String>();
        for (var item : items) allowed.add(item.id() + "@" + item.state());
        var seen = new HashSet<>(previous);
        for (var value : input) {
            if (!value.isTextual() || !allowed.contains(value.textValue())) throw invalid();
            seen.add(value.textValue());
        }
        return seen;
    }

    private record ScopedNotice(Notice item, String gridTenant) {}

    private static String gridTenant(TenantDirectory.SessionScope scope) {
        return scope == null ? "@platform" : scope.tenant();
    }

    private static String gridTenant(AccessControl.Principal principal) {
        return gridTenant(principal.writeScope == null ? principal.tenantScope : principal.writeScope);
    }

    private Map<String, ScopedNotice> inbox;
    private volatile long inboxRevision;
    long inboxRevision() { return inboxRevision; }

    private ScopedNotice notice(Intent intent) {
        var item = new Notice(intent.id(), intent.connectionId(), intent.proposer().id(), state(intent),
                intent.proposedAt(), intent.expiresAt());
        return new ScopedNotice(item, intent.plan()==null ? null : gridTenant(intent.proposer().writeScope()));
    }

    private synchronized void remember(Intent intent) {
        if (intent.direct() || intent.operation().ddl()) return;
        if (inbox != null) inbox.put(intent.id(), notice(intent));
        inboxRevision++;
    }

    List<Notice> notifications(AccessControl.Principal actor) throws IOException {
        return notifications(actor, null);
    }

    synchronized List<Notice> notifications(AccessControl.Principal actor, String connection) throws IOException {
        if (!actor.node(executor)) return List.of();
        if (inbox == null) {
            var loaded = new HashMap<String, ScopedNotice>();
            for (var key : store.list("intent-", "intent-")) {
                var item = store.read(key, Intent.class);
                if (item != null && !item.direct() && !item.operation().ddl()) loaded.put(item.id(), notice(item));
            }
            inbox = loaded;
        }
        var now = clock.instant();
        return inbox.values().stream()
            .filter(entry -> entry.gridTenant()==null || entry.gridTenant().equals(gridTenant(actor)))
            .map(ScopedNotice::item)
            .filter(item -> connection == null || connection.equals(item.connectionId()))
            .filter(item -> actor.id.equals(item.proposer())
                ? canWriteSql(actor, item.connectionId(), WORKSPACE_WRITE_SUBMIT) && item.state() != State.PROPOSED
                : item.state() == State.PROPOSED && canWriteSql(actor, item.connectionId(), WORKSPACE_WRITE_APPROVE))
            .map(item -> (item.state() == State.PROPOSED || item.state() == State.APPROVED)
                    && !Instant.parse(item.expiresAt()).isAfter(now)
                    ? new Notice(item.id(), item.connectionId(), item.proposer(), State.EXPIRED, item.proposedAt(), item.expiresAt())
                    : item)
            .filter(item -> item.state() != State.EXPIRED || actor.id.equals(item.proposer()))
            .sorted(java.util.Comparator.comparing((Notice n) -> Instant.parse(n.proposedAt())).reversed()
                    .thenComparing(Notice::id))
            .limit(100).toList();
    }
    private final String executor;
    private final ConnectionRegistry connections;
    private final CredentialGuard credentialGuard;
    private final Accounts accounts;
    private final Audit audit;
    final WorkspaceResultReferences gridResults = new WorkspaceResultReferences(Clock.systemUTC());

    io.github.rivomesh.api.WorkspaceExtension.Planner gridPlanner(WorkspaceResultReferences.Scope scope,
            String id, AccessControl.Principal principal) throws IOException {
        var actor = participant(actor(principal).proof(),id,false);
        if (actor.tenantMode && (actor.writeScope == null || !actor.writeScope.equals(actor.tenantScope)))
            throw new SecurityException("FORBIDDEN");
        if (!id.equals(scope.connection()) || !actor.id.equals(scope.actor())
                || !scope.tenant().equals(gridTenant(actor))
                || WorkspacePlanAdmission.paths(actor,id,true).isEmpty()) throw new SecurityException("FORBIDDEN");
        var planner = WorkspaceExtensions.local().planner(connection(id,scope.revision()).product());
        if (planner == null) throw changed();
        return planner;
    }

    private final Clock clock;
    private final WorkspaceWriter writer;
    private final Semaphore slots = new Semaphore(2);
    private final Set<String> executing = new HashSet<>();

    WorkspaceWrites(Path directory, String executor, Path trustedRoot, Path trustDirectory, ConnectionRegistry connections,
                    CredentialGuard credentialGuard, Accounts accounts, Audit audit) {
        if (executor == null || !executor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw invalid();
        this.store = new WorkspaceWriteStore(directory, executor);
        this.executor = executor;
        this.connections = Objects.requireNonNull(connections);
        this.credentialGuard = Objects.requireNonNull(credentialGuard);
        this.accounts = Objects.requireNonNull(accounts);
        this.audit = Objects.requireNonNull(audit);
        this.clock = Clock.systemUTC();
        this.writer = new WorkspaceWriter(trustedRoot, trustDirectory, connections.managedFiles());
    }

    synchronized void requireDistinctReader(String connectionId, String login, String credential) throws IOException {
        if (sharesCredentials(savedProfile(connectionId, false), login, credential)
                || sharesCredentials(savedProfile(connectionId, true), login, credential)) {
            throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID");
        }
    }

    private static boolean sharesCredentials(Profile profile, String login, String credential) {
        return profile != null && (profile.login().equals(login) || ConnectionQueryProfiles.sameCredential(credential, profile.credential()));
    }

    synchronized ProfileView profile(String id, String revision, AccessControl.Principal principal) throws IOException {
        return profile(id, revision, principal, false);
    }

    synchronized ProfileView ddlProfile(String id, String revision, AccessControl.Principal principal) throws IOException {
        return profile(id, revision, principal, true);
    }

    private ProfileView profile(String id, String revision, AccessControl.Principal principal, boolean ddl) throws IOException {
        var actor = actor(principal);
        participant(actor.proof(), id, ddl);
        var definition = connection(id, revision);
        requireOperation(definition, ddl);
        Profile profile = savedProfile(id, ddl);
        return profile == null ? null : view(profile, definition);
    }

    ProfileView provision(String id, JsonNode input, AccessControl.Principal principal, boolean ddl,
                          ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), id, null);
        var expectedFields = new java.util.ArrayList<>(List.of("expectedRevision", "expectedProfileRevision",
                "login", "credential", "table"));
        if (ddl) expectedFields.add("column");
        else for (String field : List.of("maxRows", "allowDelete"))
            if (input.has(field)) expectedFields.add(field);
        fields(input, expectedFields.toArray(String[]::new));
        int maxRows = input.has("maxRows") ? input.path("maxRows").intValue() : 1;
        if (input.has("maxRows") && (!input.path("maxRows").isIntegralNumber()
                || !input.path("maxRows").canConvertToInt() || maxRows < 1 || maxRows > MAX_BATCH_ROWS)) throw invalid();
        if (input.has("allowDelete") && !input.path("allowDelete").isBoolean()) throw invalid();
        boolean allowDelete = input.path("allowDelete").asBoolean();
        String revision = revision(input.get("expectedRevision"));
        String expected = input.get("expectedProfileRevision").isNull() ? null : revision(input.get("expectedProfileRevision"));
        String login = text(input.get("login"), 63);
        String credential = text(input.get("credential"), 4096);
        TableSpec table = table(input.get("table"));
        DdlColumn column = ddl ? ddlColumn(input.get("column"), table) : null;
        var initial = connection(id, revision);
        requireOperation(initial, ddl);
        var address = address(initial);
        var provider = WorkspaceWriter.requireProvider(address.product());
        if (provider.gridOnly()) throw conflict("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        if (allowDelete && !provider.supportsDelete()) throw conflict("WORKSPACE_WRITE_DELETE_UNAVAILABLE");
        if (maxRows > 1 && !provider.supportsBatch())
            throw conflict("WORKSPACE_WRITE_BATCH_UNAVAILABLE");
        synchronized (this) {
            requireSeparate(connection(id, revision), login, credential, ddl);
            compare(id, expected, ddl);
        }
        if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
        try {
            Action action = Action.PROVISION.scoped(ddl);
            String profileRevision = UUID.randomUUID().toString();
            record(action, Stage.REQUESTED, actor, id, profileRevision, null);
            var identity = writer.inspect(address, login, credential, table, ddl, allowDelete);
            synchronized (this) {
                authorize(actor.proof(), id, null);
                var definition = connection(id, revision);
                requireSeparate(definition, login, credential, ddl);
                compare(id, expected, ddl);
                guard.check();
                Profile profile = new Profile(id, revision, profileRevision, login, credential, table, identity, column, maxRows,
                        writer.transport(address), allowDelete);
                store.put(profileKey(id, ddl), profile);
                record(action, Stage.FINISHED, actor, id, profileRevision, "WORKSPACE_WRITE_PROFILE_READY");
                return view(profile, definition);
            }
        } finally {
            slots.release();
        }
    }

    synchronized void revoke(String id, JsonNode input, AccessControl.Principal principal, boolean ddl,
                             ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), id, null);
        fields(input, "expectedRevision", "expectedProfileRevision");
        connection(id, revision(input.get("expectedRevision")));
        String expected = revision(input.get("expectedProfileRevision"));
        compare(id, expected, ddl);
        Action action = Action.REVOKE.scoped(ddl);
        guard.check();
        record(action, Stage.REQUESTED, actor, id, expected, null);
        store.delete(profileKey(id, ddl));
        record(action, Stage.FINISHED, actor, id, expected, "WORKSPACE_WRITE_PROFILE_REVOKED");
    }

    synchronized IntentView propose(String id, JsonNode input, AccessControl.Principal principal,
                                    String requestId, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), id, WORKSPACE_WRITE_SUBMIT);
        proposalFields(input);
        if (input.has("sql")) return proposeReviewedSql(id, input, actor, requestId, guard);
        Profile profile = activeProfile(id, revision(input.get("expectedRevision")), revision(input.get("expectedProfileRevision")), false);
        return propose(actor, profile, proposedChanges(input, profile), requestId, guard);
    }

    private static String grantKey(String id, Actor actor, String database) {
        return WorkspaceDatabaseGrant.key(id, actor.writeScope()==null ? "@platform" : actor.writeScope().tenant(), database);
    }

    record DatabaseAccess(String parent, String revision, WorkspaceDatabaseGrant.Rights rights) {}

    synchronized DatabaseAccess databaseAccess(String id, String revision, String database,
            AccessControl.Principal principal, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var operator = actor(principal);
        authorize(operator.proof(),id,null);
        guard.check();
        var definition = connection(id,revision);
        if (database==null || !database.matches("[a-zA-Z_][a-zA-Z_0-9]{0,62}")
                || database.equals(address(definition).database()) || WorkspaceExtensions.local().planner(definition.product())==null)
            throw invalid();
        var grant = store.read(grantKey(id,operator.proof(),database),WorkspaceDatabaseGrant.class);
        if (grant==null || !grant.parent().equals(revision)) return new DatabaseAccess(revision,null,null);
        return new DatabaseAccess(revision,grant.revision(),grant.rights());
    }

    // Only the write owner manages database grants. Null rights revoke a specific revision.
    String configureDatabase(String id, String revision, String database, String expected,
                             WorkspaceDatabaseGrant.Rights rights, AccessControl.Principal principal,
                             ConnectionRegistry.ProbeGuard guard) throws IOException {
        var operator = actor(principal);
        authorize(operator.proof(), id, null);
        if (database == null || !database.matches("[a-zA-Z_][a-zA-Z_0-9]{0,62}")) throw invalid();
        var definition = connection(id, revision);
        var base = address(definition);
        if (database.equals(base.database()) || WorkspaceExtensions.local().planner(definition.product()) == null)
            throw invalid();
        base.withDatabase(database);
        var key = grantKey(id, operator.proof(), database);
        var action = rights == null ? Action.REVOKE : Action.PROVISION;
        var next = UUID.randomUUID().toString();
        guard.check();
        if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
        try {
            record(action, Stage.REQUESTED, operator, id, next, null);
            synchronized (this) {
                authorize(operator.proof(), id, null);
                connection(id, revision);
                var old = store.read(key, WorkspaceDatabaseGrant.class);
                if (old!=null && !revision.equals(old.parent())) old=null;
                if (!Objects.equals(expected, old == null ? null : old.revision()) || rights == null && old == null)
                    throw changed();
                guard.check();
                if (rights == null) store.delete(key);
                else store.put(key, new WorkspaceDatabaseGrant(next, revision, database, rights, null));
                record(action, Stage.FINISHED, operator, id, next, rights == null
                        ? "WORKSPACE_DATABASE_REVOKED" : "WORKSPACE_DATABASE_GRANTED");
                return rights == null ? null : next;
            }
        } finally {
            slots.release();
        }
    }

    // Only the table identity and revisions survive approval. Credentials always come from the live connection.
    // Revoking and re-enabling a workspace must not revive an outstanding proposal.
    private static String gridRevision(ConnectionRegistry.Definition row, Actor actor, String revision) {
        if (!NativeQueryProfile.connectionRolesOnly(row.product())) return revision;
        if (row.archivedAt()!=null || !WorkspaceReadAccess.operations(row).contains(WorkspaceReadAccess.GRID)) return null;
        return java.util.UUID.nameUUIDFromBytes((revision + "/" + WorkspaceReadAccess.version(row,gridTenant(actor.writeScope())))
                .getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
    }

    private static boolean defaultGridCatalog(ConnectionQueryProfiles.Address address, String catalog) {
        return address.database().equals(catalog)
                || WorkspaceWriter.requireProvider(address.product()).gridCatalog(address.database()).equals(catalog);
    }

    private static ConnectionQueryProfiles.Address gridDestination(ConnectionQueryProfiles.Address address,String catalog) {
        return defaultGridCatalog(address,catalog) ? address : address.withDatabase(catalog);
    }

    private Profile gridBinding(ConnectionRegistry.Definition definition, String expected, String database,
                                Actor proposer, Actor reviewer, WorkspacePlanAdmission.Path path,
                                TableSpec table, JdbcWorkspaceWriteProvider.Identity identity) throws IOException {
        var id = definition.id();
        var target = writer.reviewedTarget(address(definition),definition.username(),definition.credential());
        if (identity == null || WorkspaceExtensions.local().planner(definition.product()) == null) throw changed();
        if (defaultGridCatalog(target.address(),database)) {
            if (!expected.equals(gridRevision(definition,proposer,definition.revision()))) throw changed();
        } else {
            var key = grantKey(id, proposer, database);
            var grant = store.read(key, WorkspaceDatabaseGrant.class);
            if (grant == null || !grant.parent().equals(definition.revision()) || !grant.database().equals(database)
                    || !expected.equals(gridRevision(definition,proposer,grant.revision())) || !grant.rights().allows(proposer.id(), path)
                    || reviewer != null && (!key.equals(grantKey(id, reviewer, database))
                    || !grant.rights().approve().contains(reviewer.id()))) throw changed();
        }
        return new Profile(id,definition.revision(),expected,target.login(),target.credential(),table,identity,
                null,MAX_BATCH_ROWS,target.address().transport(),WorkspaceWriter.supportsDelete(definition.product()));
    }

    // Pre-connection-account plans stored identity in the exact profile (or database grant).
    // Never substitute the live connection login if that binding is no longer present.
    private Profile legacyGridProfile(Intent intent, Actor reviewer) throws IOException {
        String id=intent.connectionId(), revision=intent.connectionRevision();
        var definition=connection(id,revision);
        String database=intent.plan().database();
        String expected=intent.profileRevision();
        WorkspaceDatabaseGrant grant=null;
        if (!address(definition).database().equals(database)) {
            String key=grantKey(id,intent.proposer(),database);
            grant=store.read(key,WorkspaceDatabaseGrant.class);
            if (grant==null || !database.equals(grant.database()) || !expected.equals(grant.revision())
                    || grant.identity()==null || !grant.rights().submit().contains(intent.proposer().id())
                    || reviewer==null || !key.equals(grantKey(id,reviewer,database))
                    || !grant.rights().approve().contains(reviewer.id())) throw changed();
            expected=grant.parent();
        }
        var profile=activeProfile(id,revision,expected,false);
        if (!id.equals(profile.connectionId()) || profile.identity()==null || !profile.table().equals(intent.table())
                || intent.changes().size()>profile.maxRows()
                || !profile.allowDelete() && intent.changes().stream().anyMatch(row->row.operation()==Operation.DELETE))
            throw changed();
        requireSeparate(definition,profile.login(),profile.credential(),false);
        return grant==null ? profile : new Profile(id,revision,grant.revision(),profile.login(),profile.credential(),
                profile.table(),grant.identity(),null,profile.requestedMaxRows(),profile.transport(),profile.allowDelete());
    }

    private Profile reviewedProfile(Intent intent, Actor reviewer) throws IOException {
        if (intent.plan() == null) return activeProfile(intent.connectionId(), intent.connectionRevision(),
                intent.profileRevision(), intent.operation().ddl());
        var plan = intent.plan();
        // A legacy approval must never be silently executed by a different account.
        if (!intent.connectionGrid()) return legacyGridProfile(intent,reviewer);
        return gridBinding(connection(intent.connectionId(),intent.connectionRevision()),intent.profileRevision(),
                plan.database(),intent.proposer(),reviewer,WorkspacePlanAdmission.Path.SUBMIT,intent.table(),plan.identity());
    }

    private record GridRoutes(ConnectionQueryProfiles.Address address, String binding,
                              Set<WorkspacePlanAdmission.Path> paths) {}

    private GridRoutes gridRoutes(WorkspaceResultReferences.Scope scope, ConnectionRegistry.Definition definition,
                                  Actor proof, AccessControl.Principal actor, Set<WorkspacePlanAdmission.Path> paths)
            throws IOException {
        String id = scope.connection();
        var address = address(definition);
        String binding = scope.revision();
        if (!defaultGridCatalog(address,scope.database())) {
            var grant = store.read(grantKey(id,proof,scope.database()), WorkspaceDatabaseGrant.class);
            if (grant == null || !grant.database().equals(scope.database()) || !grant.parent().equals(binding)) return null;
            paths = paths.stream().filter(path -> grant.rights().allows(actor.id,path))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (paths.isEmpty()) return null;
            binding = grant.revision();
            address = address.withDatabase(scope.database());
        }
        binding = gridRevision(definition,proof,binding);
        return binding == null ? null : new GridRoutes(address,binding,paths);
    }

    // Display only. Preview and execution independently recheck the current grants.
    synchronized List<String> gridRouteHints(WorkspaceResultReferences.Scope scope,
                                            AccessControl.Principal principal) throws IOException {
        var proof = actor(principal).proof();
        var actor = current(proof);
        if (!scope.actor().equals(actor.id) || !scope.tenant().equals(gridTenant(actor)))
            throw new SecurityException("FORBIDDEN");
        var paths = WorkspacePlanAdmission.paths(actor,scope.connection(),true);
        if (paths.isEmpty()) return List.of();
        var routes = gridRoutes(scope,connection(scope.connection(),scope.revision()),proof,actor,paths);
        return routes == null ? List.of() : routes.paths().stream().sorted().map(Enum::name).toList();
    }

    synchronized WorkspaceResultReferences.Plan authorizePlan(WorkspaceResultReferences snapshots,
            WorkspaceResultReferences.Scope scope, String result, WorkspaceResultReferences.Plan preview,
            AccessControl.Principal principal, boolean compatibleOwner, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var proof = actor(principal).proof();
        var actor = current(proof);
        if (!scope.actor().equals(actor.id) || !scope.tenant().equals(gridTenant(actor))) throw new SecurityException("FORBIDDEN");
        String id = scope.connection();
        var candidate = snapshots.requirePlan(scope,result,preview.planId(),preview.version());
        if (candidate.bindingRevision()!=null) throw changed();
        var paths = WorkspacePlanAdmission.paths(actor,id,compatibleOwner);
        if (paths.isEmpty()) return candidate;
        guard.check();
        var definition = connection(id,scope.revision());
        var origin = snapshots.origin(scope,result);
        var compiler = WorkspaceExtensions.local().planner(definition.product());
        if (origin.identity()==null || compiler==null) return candidate;
        var routes = gridRoutes(scope,definition,proof,actor,paths);
        if (routes == null) return candidate;
        paths = routes.paths();
        var binding = routes.binding();
        var address = routes.address();
        var profile = gridBinding(definition,binding,scope.database(),proof,null,
                paths.iterator().next(),WorkspacePlanAdmission.table(origin),origin.identity());
        writer.validateTransport(address,profile);
        WorkspacePlanAdmission.bind(candidate,snapshots.origin(scope,result),profile,scope.database(),compiler,clock.millis());
        guard.check();
        return snapshots.authorize(scope,result,candidate,binding,paths);
    }

    IntentView submitPlan(WorkspaceResultReferences snapshots, WorkspaceResultReferences.Scope scope,
                          JsonNode input, String requestId, AccessControl.Principal principal,
                          ConnectionRegistry.ProbeGuard guard) throws IOException {
        var submission = WorkspacePlanAdmission.resolve(snapshots,scope,input);
        var plan = submission.plan();
        return admitPlan(snapshots,scope,submission.result(),plan.planId(),plan.version(),plan.bindingRevision(),
                submission.path(),submission.reason(),requestId,principal,guard);
    }

    private static WorkspaceReviewPolicy.FrozenPlan<WorkspaceResultReferences.Plan> frozenGrid(
            WorkspaceResultReferences.Plan plan) {
        var paths = plan.availableActions().stream().map(io.github.rivomesh.api.WorkspaceMutation.Path::valueOf)
                .collect(java.util.stream.Collectors.toSet());
        return new WorkspaceReviewPolicy.FrozenPlan<>(plan, java.time.Instant.ofEpochMilli(plan.expiresAt()), paths);
    }

    // Internal owner-only entry point. The legacy HTTP SQL contracts do not accept result plans.
    IntentView admitPlan(WorkspaceResultReferences snapshots, WorkspaceResultReferences.Scope scope,
                         String result, String planId, int version, String expectedBinding,
                         WorkspacePlanAdmission.Path path, String reason, String requestId,
                         AccessControl.Principal principal, ConnectionRegistry.ProbeGuard guard) throws IOException {
        String id = scope.connection();
        boolean direct = path == WorkspacePlanAdmission.Path.DIRECT;
        var permission = direct ? WORKSPACE_WRITE_DIRECT : WORKSPACE_WRITE_SUBMIT;
        var actor = actor(principal);
        if (!scope.actor().equals(actor.id()) || !scope.tenant().equals(gridTenant(principal))) throw new SecurityException("FORBIDDEN");
        if (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")) throw invalid();
        Intent started;
        ConnectionQueryProfiles.Address address;
        Profile profile;
        WorkspaceSqlAudit observation;
        synchronized (this) {
            authorize(actor.proof(),id,permission);
            guard.check();
            var plan = snapshots.requirePlan(scope,result,planId,version);
            if (plan.bindingRevision()==null || !plan.bindingRevision().equals(expectedBinding)) throw changed();
            var origin = snapshots.origin(scope,result);
            var definition = connection(id,scope.revision());
            var compiler = WorkspaceExtensions.local().planner(definition.product());
            if (compiler == null || !scope.database().equals(plan.database())) throw changed();
            profile = gridBinding(definition,expectedBinding,scope.database(),actor.proof(),null,path,
                    WorkspacePlanAdmission.table(origin),origin.identity());
            address = gridDestination(address(definition),scope.database());
            writer.validateTransport(address,profile);
            var changes = WorkspacePlanAdmission.bind(plan,origin,profile,scope.database(),compiler,clock.millis());
            // Transport validation and typed binding can outlive the preview or a grant.
            guard.check();
            var current = snapshots.requirePlan(scope,result,planId,version);
            if (!frozenGrid(plan).accepts(frozenGrid(current),
                    io.github.rivomesh.api.WorkspaceMutation.Path.valueOf(path.name()),clock.instant())) throw changed();
            var claim = WorkspacePlanAdmission.reserve(store,scope,plan,expectedBinding,path,reason,requestId);
            String key = direct ? directKey(id,claim.intentId()) : intentKey(id,claim.intentId());
            var prior = store.read(key,Intent.class);
            if (prior != null) {
                if (prior.direct()!=direct || !prior.proposer().equals(actor.proof())
                        || !prior.changes().equals(changes)) throw conflict("REQUEST_ID_REUSED");
                return view(publishAudit(key,prior));
            }
            Instant now = clock.instant();
            started = new Intent(claim.intentId(),1,id,scope.revision(),expectedBinding,actor.proof(),null,
                    profile.table(),changes.getFirst(),direct?State.EXECUTING:State.PROPOSED,null,now.toString(),
                    now.plus(PROPOSAL_LIFETIME).toString(),changes,null,null,null,null,null,direct,
                    new PlanEvidence(plan.planId(),plan.version(),plan.database(),reason,origin.identity()));
            if (!direct) return recordProposal(key,started,actor);
            observation = executionObservation(started);
            if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
            try {
                record(Action.EXECUTE_DIRECT,Stage.REQUESTED,actor,id,started.id(),null,observation,null);
                store.put(key,started);
                executing.add(started.id());
            } catch (IOException | RuntimeException failure) {
                slots.release();
                throw failure;
            }
        }
        try {
            long began = System.nanoTime();
            var outcome = writer.execute(address,profile,started.changes(),()->{
                authorize(actor.proof(),id,permission);
                gridBinding(connection(id,scope.revision()),expectedBinding,scope.database(),actor.proof(),null,
                        path,profile.table(),profile.identity());
                guard.check();
            },true);
            return finishExecution(started,actor,Action.EXECUTE_DIRECT,observation,began,outcome);
        } finally {
            synchronized (this) { executing.remove(started.id()); }
            slots.release();
        }
    }

    private static Operation reviewedSqlOperation(JsonNode input) {
        String sql = text(input.get("sql"), 8192);
        var tokens = SqlTokens.read(sql, false, true, false);
        if (tokens.isEmpty() || sql.indexOf(0) >= 0) throw invalid();
        var first = tokens.getFirst();
        var operation = switch (first.text()) {
            case "INSERT" -> Operation.INSERT;
            case "UPDATE" -> Operation.UPDATE;
            case "DELETE" -> Operation.DELETE;
            default -> throw new IllegalArgumentException("WORKSPACE_WRITE_SQL_UNSUPPORTED");
        };
        for (var token : tokens) {
            if (token.text().equals(";") && (token != tokens.getLast() || token.depth() != 0)
                    || token.text().isEmpty() && sql.charAt(token.start()) == '`')
                throw new IllegalArgumentException("WORKSPACE_WRITE_SQL_UNSUPPORTED");
        }
        return operation;
    }

    static boolean canWriteSql(AccessControl.Principal actor, String connectionId, Permission permission) {
        return actor.administers() || actor.grants.scope(permission).contains(connectionId);
    }

    SqlTarget sqlTarget(String id, String revision, String requestedRole, AccessControl.Principal principal) throws IOException {
        var authorized = accounts.requireCurrent(actor(principal).proof());
        if (!authorized.administers() && !authorized.workspaceWriterReadScope().contains(id))
            throw new SecurityException("FORBIDDEN");
        var definition = connection(id, revision);
        var role = executionRole(definition, requestedRole, authorized);
        definition.roleSettings(role);
        return new SqlTarget(reviewedTarget(definition,role).database(), role.name(), definition.username());
    }

    void requireReviewedSqlConnection(String id, JsonNode input) throws IOException {
        reviewedSqlOperation(input);
        var definition = connection(id, revision(input.get("expectedRevision")));
        requireReviewedDatabase(address(definition).database(), input);
    }

    private IntentView proposeReviewedSql(String connectionId, JsonNode input, Operator actor, String requestId,
                                         ConnectionRegistry.ProbeGuard guard) throws IOException {
        var operation = reviewedSqlOperation(input);
        String revision = revision(input.get("expectedRevision"));
        var definition = connection(connectionId, revision);
        var role = reviewedRole(definition);
        var endpoint = reviewedTarget(definition, role);
        requireReviewedDatabase(endpoint.database(), input);
        var sql = new ReviewedSql(operation, input.get("sql").textValue(), endpoint.database(), null);
        String id = proposalId(connectionId, actor.id(), requestId);
        String key = intentKey(connectionId, id);
        guard.check();
        if (requestId != null) {
            var existing = store.read(key, Intent.class);
            if (existing != null) {
                if (!revision.equals(existing.connectionRevision()) || existing.reviewedSql() == null
                        || !sql.sql().equals(existing.reviewedSql().sql()) || !sql.database().equals(existing.reviewedSql().database()))
                    throw conflict("REQUEST_ID_REUSED");
                return view(publishAudit(key, existing));
            }
        }
        Instant now = clock.instant();
        var proposed = new Intent(id, 1, connectionId, revision, null, actor.proof(), null, null, null,
                State.PROPOSED, null, now.toString(), now.plus(PROPOSAL_LIFETIME).toString(), null, null,
                Codec.sha256(sql.sql()), sql, null, null, false, null);
        return recordProposal(key, proposed, actor);
    }

    private static String proposalId(String connectionId, String actor, String requestId) {
        return requestId == null ? UUID.randomUUID().toString()
                : UUID.nameUUIDFromBytes((connectionId + "\n" + actor + "\n" + requestId)
                        .getBytes(StandardCharsets.UTF_8)).toString();
    }

    static void sqlFields(JsonNode input) {
        var expected = new java.util.ArrayList<>(List.of("expectedRevision", "sql"));
        if (input.has("database")) expected.add("database");
        if (input.has("role")) expected.add("role");
        fields(input, expected.toArray(String[]::new));
    }

    IntentView executeDirect(String connectionId, JsonNode input, AccessControl.Principal principal,
                             String requestId, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), connectionId, WORKSPACE_WRITE_DIRECT);
        sqlFields(input);
        var operation = reviewedSqlOperation(input);
        String revision = revision(input.get("expectedRevision"));
        String sqlText = input.get("sql").textValue();
        String requestedDatabase = input.has("database") ? text(input.get("database"), 63) : null;
        String requestedRole = input.has("role") ? text(input.get("role"), 8) : null;
        String id = proposalId(connectionId, actor.id(), "direct:" + requestId);
        String key = directKey(connectionId, id);
        boolean admitted = false;
        try {
            Intent started;
            WorkspaceWriter.ReviewedTarget endpoint;
            WorkspaceSqlAudit observation;
            synchronized (this) {
                var authorized = authorize(actor.proof(), connectionId, WORKSPACE_WRITE_DIRECT);
                if (requestedRole != null && !authorized.administers()) throw new SecurityException("FORBIDDEN");
                guard.check();
                var existing = store.read(key, Intent.class);
                if (existing != null) {
                    var savedSql = existing.reviewedSql();
                    if (!existing.direct() || !actor.id().equals(existing.proposer().id())
                            || savedSql == null || !revision.equals(existing.connectionRevision()) || !sqlText.equals(savedSql.sql())
                            || requestedDatabase != null && !requestedDatabase.equals(savedSql.database())
                            || requestedRole != null && !requestedRole.equals(savedSql.role()))
                        throw conflict("REQUEST_ID_REUSED");
                    return view(publishAudit(key, existing));
                }
                if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
                admitted = true;
                var definition = connection(connectionId, revision);
                var role = executionRole(definition, requestedRole, authorized);
                endpoint = reviewedTarget(definition, role);
                if (requestedDatabase != null && !requestedDatabase.equals(endpoint.database()))
                    throw conflict("WORKSPACE_WRITE_DATABASE_MISMATCH");
                var sql = new ReviewedSql(operation, sqlText, endpoint.database(), role.name());
                started = new Intent(id, 1, connectionId, revision, null, actor.proof(), null, null, null,
                        State.EXECUTING, null, clock.instant().toString(), null, null, null,
                        Codec.sha256(sqlText), sql, null, null, true, null);
                observation = executionObservation(started);
                record(Action.EXECUTE_DIRECT, Stage.REQUESTED, actor, connectionId, id, null, observation, null);
                store.put(key, started);
                executing.add(id);
            }
            long began = System.nanoTime();
            var result = writer.executeReviewedSql(endpoint, sqlText, () -> {
                var authorized = authorize(actor.proof(), connectionId, WORKSPACE_WRITE_DIRECT);
                var current = connection(connectionId, revision);
                reviewedTarget(current, executionRole(current, requestedRole, authorized));
                guard.check();
            });
            return finishExecution(started, actor, Action.EXECUTE_DIRECT, observation, began, result);
        } finally {
            if (admitted) {
                synchronized (this) { executing.remove(id); }
                slots.release();
            }
        }
    }

    synchronized IntentView proposeDdl(String id, JsonNode input, AccessControl.Principal principal,
                                       String requestId, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), id, null);
        fields(input, "expectedRevision", "expectedProfileRevision");
        Profile profile = activeProfile(id, revision(input.get("expectedRevision")), revision(input.get("expectedProfileRevision")), true);
        DdlColumn column = profile.ddlColumn();
        var value = com.fasterxml.jackson.databind.node.TextNode.valueOf(column.name());
        var type = com.fasterxml.jackson.databind.node.TextNode.valueOf(column.type().name());
        return propose(actor, profile, List.of(new Change(Operation.ADD_COLUMN, value, Map.of(column.name(), type), Map.of())),
                requestId, guard);
    }

    private IntentView propose(Operator actor, Profile profile, List<Change> changes, String requestId,
                               ConnectionRegistry.ProbeGuard guard) throws IOException {
        String connectionId = profile.connectionId();
        String id = proposalId(connectionId, actor.id(), requestId);
        String key = intentKey(connectionId, id);
        guard.check();
        if (requestId != null) {
            var existing = store.read(key, Intent.class);
            if (existing != null) {
                if (!actor.id().equals(existing.proposer().id()) || !profile.profileRevision().equals(existing.profileRevision())
                        || !profile.connectionRevision().equals(existing.connectionRevision()) || !changes.equals(existing.changes())
                        || existing.submittedSqlHash() != null)
                    throw conflict("REQUEST_ID_REUSED");
                return view(publishAudit(key, existing));
            }
        }
        Instant now = clock.instant();
        Change change = changes.getFirst();
        Intent proposed = new Intent(id, 1, connectionId, profile.connectionRevision(), profile.profileRevision(), actor.proof(), null,
                profile.table(), change, State.PROPOSED, null, now.toString(), now.plus(PROPOSAL_LIFETIME).toString(),
                changes.size() > 1 ? changes : null, null, null, null, null, null, false, null);
        return recordProposal(key, proposed, actor);
    }

    private IntentView recordProposal(String key, Intent proposed, Operator actor) throws IOException {
        Action action = Action.PROPOSE.scoped(proposed.operation().ddl());
        var sql = proposed.reviewedSql();
        var summary = sql == null ? null : new WorkspaceSqlAudit(proposed.operation().name(),
                proposed.connectionRevision(), executor, "CONNECTION_ACCOUNT",
                Stage.REQUESTED.name(), null, null, null, null, null);
        record(action, Stage.REQUESTED, actor, proposed.connectionId(), proposed.id(), null, summary, null);
        return view(complete(key, proposed, action, actor, "WORKSPACE_WRITE_PROPOSED",
                summary == null ? null : summary.finished(State.PROPOSED.name(), 0, null, null, null, null),
                sql == null ? null : WorkspaceSqlDetail.statementOnly(sql.sql())));
    }

    synchronized IntentView intent(String connectionId, String id, AccessControl.Principal principal) throws IOException {
        var proof = actor(principal).proof();
        var current = participant(proof, connectionId, false);
        var stored = visibleIntent(connectionId, id, current);
        participant(proof, connectionId, false);
        return view(stored);
    }

    synchronized Page page(String connectionId, String after, int limit, History history,
                           AccessControl.Principal principal) throws IOException {
        var proof = actor(principal).proof();
        var current = participant(proof, connectionId, false);
        after = Objects.toString(after, "");
        if (!after.isEmpty() && !uuid(after) || limit < 1 || limit > 50) throw invalid();
        var order = java.util.Comparator.comparing((Intent record) -> Instant.parse(record.proposedAt())).reversed()
                .thenComparing(Intent::id);
        Intent cursor = after.isEmpty() ? null : savedIntent(connectionId, after);
        if (cursor != null && !visible(cursor, current)) throw invalid();
        var ranked = new java.util.PriorityQueue<Intent>(limit + 1, order.reversed());
        for (String key : store.list(prefix(connectionId), directPrefix(connectionId))) {
            var stored = store.read(key, Intent.class);
            if (stored == null) continue;
            if (!visible(stored, current) || cursor != null && order.compare(stored, cursor) <= 0
                    || !matchesHistory(stored, current, history)) continue;
            ranked.add(stored);
            if (ranked.size() > limit + 1) ranked.remove();
        }
        var records = ranked.stream().sorted(order).toList();
        var items = new java.util.ArrayList<IntentView>();
        for (var stored : records.stream().limit(limit).toList()) {
            items.add(view(publishAudit(receiptKey(stored), stored)));
        }
        participant(proof, connectionId, false);
        return new Page(List.copyOf(items), records.size() > limit ? items.getLast().id() : null);
    }

    private boolean matchesHistory(Intent intent, AccessControl.Principal actor, History history) {
        boolean mine = actor.id.equals(intent.proposer().id());
        return switch (history) {
            case ALL -> true;
            case MINE -> mine;
            case TO_APPROVE -> !mine && state(intent) == State.PROPOSED
                    && canWriteSql(actor, intent.connectionId(), WORKSPACE_WRITE_APPROVE);
            case TO_EXECUTE -> mine && state(intent) == State.APPROVED
                    && canWriteSql(actor, intent.connectionId(), WORKSPACE_WRITE_SUBMIT);
        };
    }

    private static boolean visible(Intent intent, AccessControl.Principal principal) {
        if (intent.plan()!=null && !gridTenant(intent.proposer().writeScope()).equals(gridTenant(principal))) return false;
        if (principal.administers()) return true;
        if (intent.direct()) return principal.id.equals(intent.proposer().id())
                && principal.grants.scope(WORKSPACE_WRITE_DIRECT).contains(intent.connectionId());
        return !intent.operation().ddl() && (principal.id.equals(intent.proposer().id())
                || principal.grants.scope(WORKSPACE_WRITE_APPROVE).contains(intent.connectionId()));
    }

    IntentView decide(String connectionId, String id, JsonNode input, AccessControl.Principal principal,
                      ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        participant(actor.proof(), connectionId, false);
        fields(input, "expectedVersion", "action");
        JsonNode version = input.get("expectedVersion");
        if (!version.isIntegralNumber() || !version.canConvertToLong() || version.longValue() < 1) throw invalid();
        Decision decision = enumeration(Decision.class, input.get("action"));
        return decision == Decision.EXECUTE ? execute(connectionId, id, version.longValue(), actor, guard)
                : review(connectionId, id, version.longValue(), decision, actor, guard);
    }

    private synchronized IntentView review(String connectionId, String id, long version, Decision decision, Operator actor,
                                           ConnectionRegistry.ProbeGuard guard) throws IOException {
        Permission permission = decision == Decision.CANCEL ? WORKSPACE_WRITE_SUBMIT : WORKSPACE_WRITE_APPROVE;
        var current = authorize(actor.proof(), connectionId, permission);
        Intent stored = expectedIntent(connectionId, id, version, current);
        if (stored.direct()) throw changed();
        boolean ddl = stored.operation().ddl();
        authorize(actor.proof(), connectionId, ddl ? null : permission);
        State state = state(stored);
        Action action = Action.valueOf(decision.name()).scoped(stored.operation().ddl());
        Intent updated;
        switch (decision) {
            case APPROVE -> {
                if (state != State.PROPOSED) throw changed();
                if (!WorkspaceReviewPolicy.independent(stored.proposer().id(),actor.id())) throw conflict("WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED");
                authorize(stored.proposer(), connectionId, ddl ? null : WORKSPACE_WRITE_SUBMIT);
                if (stored.reviewedSql() != null) {
                    reviewedTarget(connection(connectionId, stored.connectionRevision()));
                } else {
                    reviewedProfile(stored, actor.proof());
                }
                updated = stored.transition(State.APPROVED, actor.proof(), "WORKSPACE_WRITE_APPROVED");
            }
            case REJECT -> {
                if (state != State.PROPOSED || !WorkspaceReviewPolicy.independent(stored.proposer().id(),actor.id())) throw changed();
                updated = stored.transition(State.REJECTED, null, "WORKSPACE_WRITE_REJECTED");
            }
            case CANCEL -> {
                if (state != State.PROPOSED && state != State.APPROVED || !actor.id().equals(stored.proposer().id())) throw changed();
                updated = stored.transition(State.CANCELLED, stored.approver(), "WORKSPACE_WRITE_CANCELLED");
            }
            default -> throw invalid();
        }
        authorize(actor.proof(), connectionId, ddl ? null : permission);
        guard.check();
        record(action, Stage.REQUESTED, actor, connectionId, id, null);
        return view(complete(intentKey(connectionId, id), updated, action, actor, updated.code(), null, null));
    }

    private IntentView execute(String connectionId, String id, long version, Operator actor,
                               ConnectionRegistry.ProbeGuard guard) throws IOException {
        authorize(actor.proof(), connectionId, WORKSPACE_WRITE_SUBMIT);
        if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
        try {
            Intent started;
            Profile profile;
            ConnectionQueryProfiles.Address address;
            WorkspaceWriter.ReviewedTarget endpoint;
            WorkspaceSqlAudit observation;
            synchronized (this) {
                var current = authorize(actor.proof(), connectionId, WORKSPACE_WRITE_SUBMIT);
                Intent stored = expectedIntent(connectionId, id, version, current);
                if (stored.direct() || state(stored) != State.APPROVED || stored.approver()==null
                        || !WorkspaceReviewPolicy.mayExecute(stored.proposer().id(),stored.approver().id(),actor.id())) throw changed();
                profile = validateExecution(stored);
                var definition = connection(connectionId, stored.connectionRevision());
                address = address(definition);
                if (stored.plan()!=null) address = gridDestination(address,stored.plan().database());
                endpoint = profile == null ? reviewedTarget(definition) : null;
                if (profile != null) writer.validateTransport(address, profile);
                observation = executionObservation(stored);
                guard.check();
                record(Action.EXECUTE.scoped(stored.operation().ddl()), Stage.REQUESTED, actor, connectionId, id,
                        null, observation, null);
                started = stored.transition(State.EXECUTING, stored.approver(), null);
                // A restart that sees an admitted write without a terminal receipt must never submit it a second time.
                store.put(intentKey(connectionId, id), started);
                executing.add(id);
                remember(started);
            }
            try {
                long began = System.nanoTime();
                JdbcWorkspaceWriteProvider.BeforeCommit verify = () -> {
                    recheckExecution(started);
                    guard.check();
                };
                var result = started.reviewedSql() == null
                        ? writer.execute(address, profile, started.changes(), verify, started.connectionGrid())
                        : writer.executeReviewedSql(endpoint, started.reviewedSql().sql(), verify);
                return finishExecution(started, actor, Action.EXECUTE.scoped(started.operation().ddl()), observation, began, result);
            } finally {
                synchronized (this) {
                    executing.remove(id);
                    if (inbox != null && inbox.containsKey(id) && inbox.get(id).item().state() == State.EXECUTING) {
                        inbox = null;
                        inboxRevision++;
                    }
                }
            }
        } finally {
            slots.release();
        }
    }

    private synchronized IntentView finishExecution(Intent started, Operator actor, Action action,
                                                     WorkspaceSqlAudit observation, long began,
                                                     JdbcWorkspaceWriteProvider.Outcome result) throws IOException {
        State outcome = State.valueOf(result.state().name());
        Integer count = result.statement() == null ? null : result.statement().affectedRows();
        Intent completed = started.transition(outcome, started.approver(), result.code(),
                outcome != State.COMMITTED ? null : started.plan() != null
                        ? Integer.valueOf(started.changes().size()) : started.reviewedSql() != null ? count : null,
                result.failure());
        Long affected = started.operation().ddl() ? null : switch (outcome) {
            case COMMITTED -> started.reviewedSql() == null ? Long.valueOf(started.changes().size())
                    : count == null ? null : Long.valueOf(count);
            case ROLLED_BACK -> 0L;
            default -> null;
        };
        var detail = WorkspaceSqlDetail.workspaceWrite(result);
        String sqlState = result.failure() != null ? result.failure().sqlState()
                : detail == null ? null : detail.write().sqlState();
        return view(complete(receiptKey(started), completed, action, actor,
                completed.code(), observation.finished(completed.state().name(), WorkspaceSqlAudit.elapsed(began),
                null, affected, null, sqlState), detail));
    }

    private synchronized void recheckExecution(Intent started) throws IOException {
        if (!Instant.parse(started.expiresAt()).isAfter(clock.instant())) throw changed();
        validateExecution(started);
    }

    private Profile validateExecution(Intent stored) throws IOException {
        boolean ddl = stored.operation().ddl();
        String connectionId = stored.connectionId();
        authorize(stored.proposer(), connectionId, ddl ? null : WORKSPACE_WRITE_SUBMIT);
        authorize(stored.approver(), connectionId, ddl ? null : WORKSPACE_WRITE_APPROVE);
        if (stored.reviewedSql() != null) {
            reviewedTarget(connection(connectionId, stored.connectionRevision()));
            return null;
        }
        Profile profile = reviewedProfile(stored, stored.approver());
        if (stored.plan()==null) requireSeparate(connection(connectionId, stored.connectionRevision()), profile.login(), profile.credential(), ddl);
        return profile;
    }

    private State state(Intent stored) {
        if (stored.state() == State.EXECUTING && !executing.contains(stored.id())) return State.OUTCOME_UNKNOWN;
        return stateAt(stored,clock.instant());
    }

    private static State stateAt(Intent stored,Instant now) {
        if ((stored.state() == State.PROPOSED || stored.state() == State.APPROVED)
                && !Instant.parse(stored.expiresAt()).isAfter(now)) return State.EXPIRED;
        return stored.state();
    }

    static Map<String,Integer> inspectBackup(Path backup,Set<String> connections) throws IOException {
        var directory = backup.resolve("workspace-writes");
        int pending = 0, unknown = 0, unaudited = 0, total = 0;
        var now = Instant.now();
        if (!Files.notExists(directory,java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isDirectory(directory,java.nio.file.LinkOption.NOFOLLOW_LINKS)) throw new IOException("TENANT_LEDGER_INVALID");
            var ledger = new WorkspaceWriteStore(directory,NodeDirectory.readLocalId(backup));
            try {
                for (var key : ledger.list("intent-","direct-")) {
                    var intent = ledger.read(key,Intent.class);
                    if (intent == null || intent.state() == null || !uuid(intent.id())
                            || !connections.contains(intent.connectionId()) || !key.equals(receiptKey(intent)))
                        throw new IOException("TENANT_LEDGER_INVALID");
                    total++;
                    if (intent.pendingAudit() != null) unaudited++;
                    switch (stateAt(intent,now)) {
                        case PROPOSED, APPROVED -> pending++;
                        case EXECUTING, OUTCOME_UNKNOWN -> unknown++;
                        default -> {}
                    }
                }
            } catch (RuntimeException invalid) {
                throw new IOException("TENANT_LEDGER_INVALID");
            }
        }
        return Map.of("writeReceipts",total,"openWrites",pending,"uncertainWrites",unknown,"pendingWriteAudits",unaudited);
    }

    private Operator actor(AccessControl.Principal principal) {
        if (principal == null || principal.authorizationRevision == null || principal.id == null)
            throw new SecurityException("FORBIDDEN");
        return new Operator(new Actor(principal.id, principal.authorizationRevision, principal.browserSecurityRevision, principal.writeScope), principal.role, principal.auditDisplayName);
    }

    private AccessControl.Principal current(Actor proof) {
        if (proof == null) throw new SecurityException("FORBIDDEN");
        var principal = accounts.requireCurrent(proof);
        if (!principal.node(executor)) throw new SecurityException("FORBIDDEN");
        return principal;
    }

    private AccessControl.Principal participant(Actor proof, String connectionId, boolean ddl) {
        var principal = current(proof);
        if (!principal.administers() && (ddl || !principal.workspaceWriteScope().contains(connectionId)))
            throw new SecurityException("FORBIDDEN");
        return principal;
    }

    private AccessControl.Principal authorize(Actor proof, String connectionId, Permission permission) {
        var principal = current(proof);
        if (!principal.administers() && (permission == null || !principal.grants.scope(permission).contains(connectionId)))
            throw new SecurityException("FORBIDDEN");
        return principal;
    }

    private void record(Action action, Stage stage, Operator actor, String id, String correlation, String code) {
        record(action, stage, actor, id, correlation, code, null, null);
    }

    private void record(Action action, Stage stage, Operator actor, String id, String correlation, String code,
                        WorkspaceSqlAudit sql, WorkspaceSqlDetail detail) {
        audit.record(new AuditEvent(action, stage, actor.id(), actor.role(), id, correlation, code, executor,
                sql, detail, UUID.randomUUID().toString(), clock.instant().toString(), null, null, actor.displayName()));
    }

    private Intent complete(String key, Intent intent, Action action, Operator actor, String code,
                            WorkspaceSqlAudit sql, WorkspaceSqlDetail detail) throws IOException {
        var table = intent.table() == null ? null : intent.table().name();
        var event = new AuditEvent(action, Stage.FINISHED, actor.id(), actor.role(), intent.connectionId(),
                intent.id(), code, executor, sql, detail, UUID.randomUUID().toString(), clock.instant().toString(),
                table == null ? null : table.schema() + "." + table.name(),
                table == null || intent.operation().ddl() ? null : intent.changes().size(), actor.displayName());
        var pending = intent.withAudit(event);
        store.put(key, pending);
        remember(pending);
        return publishAudit(key, pending);
    }

    private Intent publishAudit(String key, Intent intent) throws IOException {
        if (intent.pendingAudit() == null) return intent;
        audit.record(intent.pendingAudit());
        var published = intent.withAudit(null);
        store.put(key, published);
        return published;
    }

    private boolean canApproveProposal(Intent intent) {
        try {
            authorize(intent.proposer(), intent.connectionId(), intent.operation().ddl() ? null : WORKSPACE_WRITE_SUBMIT);
            return true;
        } catch (SecurityException | TaskService.Conflict unavailable) {
            return false;
        }
    }

    private WorkspaceSqlAudit executionObservation(Intent intent) {
        if (intent.reviewedSql() != null) return new WorkspaceSqlAudit(intent.operation().name(),
                intent.connectionRevision(), executor, Objects.toString(intent.reviewedSql().role(), "CONNECTION_ACCOUNT"), "REQUESTED",
                null, null, null, null, null);
        String template = switch (intent.operation()) {
            case INSERT -> "INSERT INTO ? (?) VALUES (?)";
            case UPDATE -> "UPDATE ? SET ? = ? WHERE ? = ?";
            case DELETE -> "DELETE FROM ? WHERE ? = ?";
            case ADD_COLUMN -> "ALTER TABLE ? ADD COLUMN ?";
        };
        String role = intent.operation().ddl() ? "SCHEMA_OWNER" : "RESTRICTED_WRITER";
        return new WorkspaceSqlAudit(template, intent.connectionRevision(), executor, role, "REQUESTED",
                null, null, null, null, null);
    }

    private void requireSeparate(ConnectionRegistry.Definition definition, String login, String credential, boolean ddl) throws IOException {
        try {
            ConnectionQueryProfiles.validateCredentials(definition, login, credential);
            credentialGuard.requireDistinct(definition.id(), login, credential);
            if (sharesCredentials(savedProfile(definition.id(), !ddl), login, credential)) throw invalid();
        } catch (IllegalArgumentException invalidCredential) {
            throw new IllegalArgumentException("WORKSPACE_WRITE_CREDENTIALS_INVALID");
        }
    }

    private ConnectionRegistry.Definition connection(String id, String revision) throws IOException {
        connectionId(id);
        if (!uuid(revision)) throw invalid();
        var definition = connections.jdbcBinding(id, revision);
        if (definition.archivedAt() != null) throw conflict("CONNECTION_ARCHIVED");
        if (!WorkspaceWriter.supports(definition.product())) {
            if (JdbcWorkspaces.legacy(definition.product())) WorkspaceWriter.requireProvider(definition.product());
            throw conflict("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        }
        return definition;
    }

    private static ConnectionQueryProfiles.Address address(ConnectionRegistry.Definition definition) {
        try {
            return ConnectionQueryProfiles.address(definition);
        } catch (IllegalArgumentException unsupported) {
            throw new IllegalArgumentException("WORKSPACE_WRITE_ENDPOINT_UNSUPPORTED");
        }
    }

    private static void requireReviewedDatabase(String database, JsonNode input) {
        if (input.has("database") && !database.equals(text(input.get("database"), 63)))
            throw conflict("WORKSPACE_WRITE_DATABASE_MISMATCH");
    }

    private WorkspaceWriter.ReviewedTarget reviewedTarget(ConnectionRegistry.Definition definition) {
        return reviewedTarget(definition, reviewedRole(definition));
    }

    private WorkspaceWriter.ReviewedTarget reviewedTarget(ConnectionRegistry.Definition definition, ConnectionRegistry.Role role) {
        if (WorkspaceWriter.requireProvider(definition.product()).gridOnly())
            throw conflict("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        definition.roleSettings(role);
        return writer.reviewedTarget(address(definition), definition.username(), definition.credential());
    }

    private static ConnectionRegistry.Role executionRole(ConnectionRegistry.Definition definition, String requestedRole,
                                                          AccessControl.Principal actor) {
        if (requestedRole == null) return reviewedRole(definition);
        if (!actor.administers()) throw new SecurityException("FORBIDDEN");
        return ConnectionRegistry.role(requestedRole);
    }

    private static ConnectionRegistry.Role reviewedRole(ConnectionRegistry.Definition definition) {
        return definition.roleEnabled(ConnectionRegistry.Role.SINK) ? ConnectionRegistry.Role.SINK
                : definition.roleEnabled(ConnectionRegistry.Role.SQL) ? ConnectionRegistry.Role.SQL : ConnectionRegistry.Role.SOURCE;
    }

    private Profile activeProfile(String id, String revision, String profileRevision, boolean ddl) throws IOException {
        requireOperation(connection(id, revision), ddl);
        Profile profile = savedProfile(id, ddl);
        if (profile == null || !profileRevision.equals(profile.profileRevision()) || !revision.equals(profile.connectionRevision())) {
            throw conflict("WORKSPACE_WRITE_PROFILE_CHANGED");
        }
        return profile;
    }

    private static void requireOperation(ConnectionRegistry.Definition definition, boolean ddl) {
        if (ddl && !WorkspaceWriter.supportsDdl(definition.product()))
            throw conflict("WORKSPACE_WRITE_DDL_UNAVAILABLE");
    }

    private Profile savedProfile(String connectionId, boolean ddl) throws IOException {
        Profile stored = store.read(profileKey(connectionId, ddl), Profile.class);
        if (stored != null && ddl != (stored.ddlColumn() != null)) throw conflict("WORKSPACE_WRITE_STORE_CORRUPT");
        return stored;
    }

    private void compare(String id, String expected, boolean ddl) throws IOException {
        Profile prior = savedProfile(id, ddl);
        if (!Objects.equals(prior == null ? null : prior.profileRevision(), expected))
            throw conflict("WORKSPACE_WRITE_PROFILE_CHANGED");
    }

    private Intent savedIntent(String connectionId, String id) throws IOException {
        if (!uuid(id)) throw invalid();
        Intent result = store.read(intentKey(connectionId, id), Intent.class);
        if (result == null) result = store.read(directKey(connectionId, id), Intent.class);
        if (result == null) throw new NoSuchElementException("WORKSPACE_WRITE_INTENT_NOT_FOUND");
        return result;
    }

    private Intent visibleIntent(String connectionId, String id, AccessControl.Principal principal) throws IOException {
        Intent result = savedIntent(connectionId, id);
        if (!visible(result, principal)) throw new NoSuchElementException("WORKSPACE_WRITE_INTENT_NOT_FOUND");
        return publishAudit(receiptKey(result), result);
    }

    private Intent expectedIntent(String connectionId, String id, long version, AccessControl.Principal principal)
            throws IOException {
        Intent result = visibleIntent(connectionId, id, principal);
        if (result.version() != version) throw changed();
        return result;
    }

    private ProfileView view(Profile profile, ConnectionRegistry.Definition definition) {
        return new ProfileView(profile.connectionId(), profile.connectionRevision(), profile.profileRevision(), executor,
                definition.revision().equals(profile.connectionRevision()), profile.table(), profile.ddlColumn(), profile.maxRows(),
                profile.ddlColumn() == null && WorkspaceWriter.requireProvider(definition.product()).supportsDelete(),
                profile.allowDelete());
    }

    private IntentView view(Intent record) throws IOException {
        State state = state(record);
        String code = state == State.OUTCOME_UNKNOWN && record.code() == null ? "WORKSPACE_WRITE_OUTCOME_UNKNOWN" : record.code();
        return new IntentView(record.id(), record.version(), record.connectionId(), record.connectionRevision(),
                record.profileRevision(), record.proposer().id(), record.approver() == null ? null : record.approver().id(),
                executor, record.table(), record.change() == null ? null : changeView(record.change()), state, code, record.proposedAt(), record.expiresAt(),
                record.rows() == null ? null : record.rows().stream().map(WorkspaceWrites::changeView).toList(),
                state == State.PROPOSED && canApproveProposal(record), record.reviewedSql(), record.affectedRows(), record.failure(), record.direct(), record.plan());
    }

    private static ChangeView changeView(Change change) {
        return new ChangeView(change.operation(), change.key().asText(), reviewValues(change.values()), reviewValues(change.expected()));
    }

    private static Map<String, String> reviewValues(Map<String, JsonNode> values) {
        var review = new LinkedHashMap<String, String>();
        values.forEach((name, value) -> review.put(name, value.isNull() ? null : value.asText()));
        return java.util.Collections.unmodifiableMap(review);
    }

    private static TableSpec table(JsonNode node) {
        fields(node, "schema", "table", "key", "keyType", "fields");
        try {
            var name = new BoundedSelect.Table(text(node.get("schema"), 63), text(node.get("table"), 63));
            String key = text(node.get("key"), 63);
            var type = enumeration(BoundedSelect.Type.class, node.get("keyType"));
            var columns = node.get("fields");
            if (!BoundedSelect.identifier(key) || type != BoundedSelect.Type.INTEGER && type != BoundedSelect.Type.BIGINT
                    || !columns.isObject() || columns.isEmpty() || columns.size() > MAX_FIELDS) throw invalid();
            var values = new LinkedHashMap<String, BoundedSelect.Type>();
            columns.fields().forEachRemaining(column -> {
                if (!BoundedSelect.identifier(column.getKey()) || key.equals(column.getKey())) throw invalid();
                values.put(column.getKey(), enumeration(BoundedSelect.Type.class, column.getValue()));
            });
            return new TableSpec(name, key, type, values);
        } catch (ConnectionQuery.Failure invalid) {
            throw invalid();
        }
    }

    private static DdlColumn ddlColumn(JsonNode node, TableSpec table) {
        fields(node, "name", "type");
        String name = text(node.get("name"), 63);
        if (!BoundedSelect.identifier(name) || table.key().equals(name) || table.fields().containsKey(name)) throw invalid();
        return new DdlColumn(name, enumeration(BoundedSelect.Type.class, node.get("type")));
    }

    static void proposalFields(JsonNode input) {
        if (input.has("sql")) {
            if (input.has("database")) fields(input, "expectedRevision", "sql", "database");
            else fields(input, "expectedRevision", "sql");
        }
        else if (input.has("rows")) fields(input, "expectedRevision", "expectedProfileRevision", "operation", "rows");
        else fields(input, "expectedRevision", "expectedProfileRevision", "operation", "key", "values", "expected");
    }

    private static List<Change> proposedChanges(JsonNode input, Profile profile) {
        var operation = enumeration(Operation.class, input.get("operation"));
        if (operation.ddl()) throw invalid();
        if (operation == Operation.DELETE) throw conflict("WORKSPACE_WRITE_DELETE_UNAVAILABLE");
        if (!input.has("rows")) return List.of(change(input, profile.table(), operation));
        var rows = input.get("rows");
        if (!rows.isArray() || rows.isEmpty() || rows.size() > profile.maxRows()
                || rows.toString().getBytes(StandardCharsets.UTF_8).length > MAX_BATCH_BYTES)
            throw invalid();
        var changes = new java.util.ArrayList<Change>(rows.size());
        var keys = new HashSet<Long>();
        for (var row : rows) {
            fields(row, "key", "values", "expected");
            var change = change(row, profile.table(), operation);
            if (!keys.add(change.key().longValue())) throw invalid();
            changes.add(change);
        }
        return List.copyOf(changes);
    }

    private static Change change(JsonNode node, TableSpec spec, Operation operation) {
        JsonNode key = node.get("key");
        validateValue(spec.keyType(), key, false);
        var values = values(node.get("values"), spec);
        var expected = values(node.get("expected"), spec);
        boolean valid = switch (operation) {
            case INSERT -> values.keySet().equals(spec.fields().keySet()) && expected.isEmpty();
            case UPDATE -> !values.isEmpty() && expected.keySet().equals(values.keySet());
            case DELETE, ADD_COLUMN -> false;
        };
        if (!valid) throw invalid();
        return new Change(operation, key, values, expected);
    }

    private static Map<String, JsonNode> values(JsonNode node, TableSpec spec) {
        if (!node.isObject() || node.size() > MAX_FIELDS) throw invalid();
        var values = new LinkedHashMap<String, JsonNode>();
        node.fields().forEachRemaining(item -> {
            BoundedSelect.Type type = spec.fields().get(item.getKey());
            if (type == null) throw invalid();
            validateValue(type, item.getValue(), true);
            values.put(item.getKey(), item.getValue());
        });
        return values;
    }

    private static void validateValue(BoundedSelect.Type type, JsonNode value, boolean nullable) {
        if (nullable && value.isNull()) return;
        try {
            type.validate(value(value));
        } catch (ConnectionQuery.Failure invalid) {
            throw invalid();
        }
    }

    static Object value(JsonNode node) {
        if (node.isBoolean()) return node.booleanValue();
        if (node.isTextual()) return node.textValue();
        if (node.isIntegralNumber() && node.canConvertToInt()) return node.intValue();
        if (node.isIntegralNumber() && node.canConvertToLong()) return node.longValue();
        throw invalid();
    }

    static void fields(JsonNode node, String... fields) {
        if (node == null || !node.isObject() || node.size() != fields.length) throw invalid();
        for (String field : fields) if (!node.has(field)) throw invalid();
    }

    private static <E extends Enum<E>> E enumeration(Class<E> type, JsonNode node) {
        try {
            return Enum.valueOf(type, text(node, 40));
        } catch (IllegalArgumentException rejected) {
            throw invalid();
        }
    }

    private static String text(JsonNode node, int limit) {
        if (node == null || !node.isTextual() || node.textValue().isBlank() || node.textValue().length() > limit) throw invalid();
        return node.textValue();
    }

    private static String revision(JsonNode node) {
        String value = text(node, 36);
        if (!uuid(value)) throw invalid();
        return value;
    }

    static boolean uuid(String value) {
        return value != null && value.matches("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    }

    static String connectionId(String id) {
        if (id == null || !id.matches("[a-z0-9][a-z0-9._-]{0,63}")) throw invalid();
        return id;
    }

    private static String profileKey(String id, boolean ddl) { return (ddl ? "ddl-profile-" : "profile-") + connectionId(id); }
    private static String prefix(String id) { return "intent-" + connectionId(id) + "!"; }
    private static String intentKey(String id, String intent) { return prefix(id) + intent; }
    private static String directPrefix(String id) { return "direct-" + connectionId(id) + "!"; }
    private static String directKey(String id, String intent) { return directPrefix(id) + intent; }
    private static String receiptKey(Intent intent) {
        return intent.direct() ? directKey(intent.connectionId(), intent.id()) : intentKey(intent.connectionId(), intent.id());
    }
    private static TaskService.Conflict changed() { return conflict("WORKSPACE_WRITE_INTENT_CHANGED"); }
    private static TaskService.Conflict conflict(String code) { return new TaskService.Conflict(code); }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID"); }
}
