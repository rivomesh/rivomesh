package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;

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

/** Node-local approval ledger for a single precisely bound SQL INSERT or UPDATE. */
final class WorkspaceWrites {
    private static final Duration PROPOSAL_LIFETIME = Duration.ofHours(1);
    private static final int MAX_FIELDS = 8;

    enum Operation { INSERT, UPDATE, ADD_COLUMN;
        boolean ddl() { return this == ADD_COLUMN; }
    }
    enum Decision { APPROVE, REJECT, CANCEL, EXECUTE }
    enum State { PROPOSED, APPROVED, REJECTED, CANCELLED, EXPIRED, EXECUTING, COMMITTED, ROLLED_BACK, OUTCOME_UNKNOWN }
    enum Action {
        PROVISION, REVOKE, PROPOSE, APPROVE, REJECT, CANCEL, EXECUTE,
        PROVISION_DDL, REVOKE_DDL, PROPOSE_DDL, APPROVE_DDL, REJECT_DDL, CANCEL_DDL, EXECUTE_DDL;
        Action scoped(boolean ddl) { return ddl ? valueOf(name() + "_DDL") : this; }
    }
    enum Stage { REQUESTED, FINISHED }

    record Actor(String id, String authorizationRevision) {}
    private record Operator(Actor proof, PlatformConfig.Role role) {
        String id() { return proof.id(); }
    }
    static final List<Permission> WRITE_PERMISSIONS = List.of(WORKSPACE_WRITE_SUBMIT, WORKSPACE_WRITE_APPROVE, WORKSPACE_WRITE_EXECUTE);

    record AuditEvent(Action action, Stage stage, String actor, PlatformConfig.Role actorRole,
                      String connectionId, String correlation, String code,
                      String executor, WorkspaceSqlAudit sql, WorkspaceSqlDetail detail) {}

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
                   TableSpec table, JdbcWorkspaceWriteProvider.Identity identity, DdlColumn ddlColumn) {
        Profile(String connectionId, String connectionRevision, String profileRevision, String login, String credential,
                TableSpec table, JdbcWorkspaceWriteProvider.Identity identity) {
            this(connectionId, connectionRevision, profileRevision, login, credential, table, identity, null);
        }
        @Override public String toString() { return "Workspace write profile " + profileRevision; }
    }

    private record Intent(String id, long version, String connectionId, String connectionRevision, String profileRevision,
                          Actor proposer, Actor approver, TableSpec table, Change change, State state, String code,
                          String proposedAt, String expiresAt) {
        Intent transition(State next, Actor approvedBy, String code) {
            return new Intent(id, version + 1, connectionId, connectionRevision, profileRevision, proposer, approvedBy,
                    table, change, next, code, proposedAt, expiresAt);
        }
    }

    record ProfileView(String connectionId, String connectionRevision, String profileRevision, String executor,
                       boolean active, TableSpec table, DdlColumn ddlColumn) {}
    record ChangeView(Operation operation, String key, Map<String, String> values, Map<String, String> expected) {}
    record IntentView(String id, long version, String connectionId, String connectionRevision, String profileRevision,
                      String proposer, String approver, String executor, TableSpec table, ChangeView change,
                      State state, String code, String proposedAt, String expiresAt) {}
    record Page(List<IntentView> intents, String next) {}

    private final WorkspaceWriteStore store;
    private final String executor;
    private final ConnectionRegistry connections;
    private final CredentialGuard credentialGuard;
    private final Accounts accounts;
    private final Audit audit;
    private final Clock clock;
    private final WorkspaceWriter writer;
    private final Semaphore slots = new Semaphore(2);
    private final Set<String> executing = new HashSet<>();

    WorkspaceWrites(Path directory, String executor, Path trustedRoot, ConnectionRegistry connections,
                    CredentialGuard credentialGuard, Accounts accounts, Audit audit) {
        this(directory, executor, trustedRoot, connections, credentialGuard, accounts, audit, Clock.systemUTC());
    }

    WorkspaceWrites(Path directory, String executor, Path trustedRoot, ConnectionRegistry connections,
                    CredentialGuard credentialGuard, Accounts accounts, Audit audit, Clock clock) {
        if (trustedRoot == null || !Files.isRegularFile(trustedRoot) || executor == null
                || !executor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw invalid();
        this.store = new WorkspaceWriteStore(directory, executor);
        this.executor = executor;
        this.connections = Objects.requireNonNull(connections);
        this.credentialGuard = Objects.requireNonNull(credentialGuard);
        this.accounts = Objects.requireNonNull(accounts);
        this.audit = Objects.requireNonNull(audit);
        this.clock = Objects.requireNonNull(clock);
        this.writer = new WorkspaceWriter(trustedRoot);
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
        Profile profile = savedProfile(id, ddl);
        return profile == null ? null : view(profile, definition.revision().equals(profile.connectionRevision()));
    }

    ProfileView provision(String id, JsonNode input, AccessControl.Principal principal, boolean ddl,
                          ConnectionRegistry.ProbeGuard guard) throws IOException {
        var actor = actor(principal);
        authorize(actor.proof(), id, null);
        if (ddl) fields(input, "expectedRevision", "expectedProfileRevision", "login", "credential", "table", "column");
        else fields(input, "expectedRevision", "expectedProfileRevision", "login", "credential", "table");
        String revision = revision(input.get("expectedRevision"));
        String expected = input.get("expectedProfileRevision").isNull() ? null : revision(input.get("expectedProfileRevision"));
        String login = text(input.get("login"), 63);
        String credential = text(input.get("credential"), 4096);
        TableSpec table = table(input.get("table"));
        DdlColumn column = ddl ? ddlColumn(input.get("column"), table) : null;
        var address = address(connection(id, revision));
        synchronized (this) {
            requireSeparate(connection(id, revision), login, credential, ddl);
            compare(id, expected, ddl);
        }
        if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
        try {
            Action action = Action.PROVISION.scoped(ddl);
            String profileRevision = UUID.randomUUID().toString();
            record(action, Stage.REQUESTED, actor, id, profileRevision, null);
            var identity = writer.inspect(address, login, credential, table, ddl);
            synchronized (this) {
                authorize(actor.proof(), id, null);
                requireSeparate(connection(id, revision), login, credential, ddl);
                compare(id, expected, ddl);
                guard.check();
                Profile profile = new Profile(id, revision, profileRevision, login, credential, table, identity, column);
                store.put(profileKey(id, ddl), profile);
                record(action, Stage.FINISHED, actor, id, profileRevision, "WORKSPACE_WRITE_PROFILE_READY");
                return view(profile, true);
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
        fields(input, "expectedRevision", "expectedProfileRevision", "operation", "key", "values", "expected");
        Profile profile = activeProfile(id, revision(input.get("expectedRevision")), revision(input.get("expectedProfileRevision")), false);
        return propose(actor, profile, change(input, profile.table()), requestId, guard);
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
        return propose(actor, profile, new Change(Operation.ADD_COLUMN, value, Map.of(column.name(), type), Map.of()),
                requestId, guard);
    }

    private IntentView propose(Operator actor, Profile profile, Change change, String requestId,
                               ConnectionRegistry.ProbeGuard guard) throws IOException {
        String connectionId = profile.connectionId();
        String id = requestId == null ? UUID.randomUUID().toString()
                : UUID.nameUUIDFromBytes((connectionId + "\n" + actor.id() + "\n" + requestId)
                        .getBytes(StandardCharsets.UTF_8)).toString();
        String key = intentKey(connectionId, id);
        guard.check();
        if (requestId != null) {
            var existing = store.read(key, Intent.class);
            if (existing != null) {
                if (!actor.id().equals(existing.proposer().id()) || !profile.profileRevision().equals(existing.profileRevision())
                        || !profile.connectionRevision().equals(existing.connectionRevision()) || !change.equals(existing.change()))
                    throw conflict("REQUEST_ID_REUSED");
                return view(existing);
            }
        }
        Instant now = clock.instant();
        Intent proposed = new Intent(id, 1, connectionId, profile.connectionRevision(), profile.profileRevision(), actor.proof(), null,
                profile.table(), change, State.PROPOSED, null, now.toString(), now.plus(PROPOSAL_LIFETIME).toString());
        Action action = Action.PROPOSE.scoped(change.operation().ddl());
        record(action, Stage.REQUESTED, actor, connectionId, id, null);
        store.put(key, proposed);
        record(action, Stage.FINISHED, actor, connectionId, id, "WORKSPACE_WRITE_PROPOSED");
        return view(proposed);
    }

    synchronized IntentView intent(String connectionId, String id, AccessControl.Principal principal) throws IOException {
        var proof = actor(principal).proof();
        var current = participant(proof, connectionId, false);
        var stored = visibleIntent(connectionId, id, current);
        participant(proof, connectionId, false);
        return view(stored);
    }

    synchronized Page page(String connectionId, String after, int limit, AccessControl.Principal principal) throws IOException {
        var proof = actor(principal).proof();
        var current = participant(proof, connectionId, false);
        after = Objects.toString(after, "");
        if (!after.isEmpty() && !uuid(after) || limit < 1 || limit > 50) throw invalid();
        String prefix = prefix(connectionId);
        List<String> keys = store.list(prefix, after, current.administers() ? limit + 1 : Integer.MAX_VALUE);
        var items = new java.util.ArrayList<IntentView>();
        for (String key : keys) {
            var stored = savedIntent(connectionId, key.substring(prefix.length()));
            if (!visible(stored, current)) continue;
            if (items.size() == limit) {
                participant(proof, connectionId, false);
                return new Page(List.copyOf(items), items.getLast().id());
            }
            items.add(view(stored));
        }
        participant(proof, connectionId, false);
        return new Page(List.copyOf(items), null);
    }

    private static boolean visible(Intent intent, AccessControl.Principal principal) {
        return principal.administers() || !intent.change().operation().ddl()
                && (principal.id.equals(intent.proposer().id())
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
        boolean ddl = stored.change().operation().ddl();
        authorize(actor.proof(), connectionId, ddl ? null : permission);
        State state = state(stored);
        Action action = Action.valueOf(decision.name()).scoped(stored.change().operation().ddl());
        Intent updated;
        switch (decision) {
            case APPROVE -> {
                if (state != State.PROPOSED) throw changed();
                if (actor.id().equals(stored.proposer().id())) throw conflict("WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED");
                authorize(stored.proposer(), connectionId, ddl ? null : WORKSPACE_WRITE_SUBMIT);
                activeProfile(stored.connectionId(), stored.connectionRevision(), stored.profileRevision(), stored.change().operation().ddl());
                updated = stored.transition(State.APPROVED, actor.proof(), "WORKSPACE_WRITE_APPROVED");
            }
            case REJECT -> {
                if (state != State.PROPOSED || actor.id().equals(stored.proposer().id())) throw changed();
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
        store.put(intentKey(connectionId, id), updated);
        record(action, Stage.FINISHED, actor, connectionId, id, updated.code());
        return view(updated);
    }

    private IntentView execute(String connectionId, String id, long version, Operator actor,
                               ConnectionRegistry.ProbeGuard guard) throws IOException {
        authorize(actor.proof(), connectionId, WORKSPACE_WRITE_EXECUTE);
        if (!slots.tryAcquire()) throw conflict("WORKSPACE_WRITE_BUSY");
        try {
            Intent started;
            Profile profile;
            ConnectionQueryProfiles.Address address;
            WorkspaceSqlAudit observation;
            synchronized (this) {
                var current = authorize(actor.proof(), connectionId, WORKSPACE_WRITE_EXECUTE);
                Intent stored = expectedIntent(connectionId, id, version, current);
                if (state(stored) != State.APPROVED || !actor.proof().equals(stored.proposer())) throw changed();
                profile = validateExecution(stored);
                address = address(connection(connectionId, stored.connectionRevision()));
                WorkspaceWriter.requireProvider(address.product());
                observation = executionObservation(stored);
                guard.check();
                record(Action.EXECUTE.scoped(stored.change().operation().ddl()), Stage.REQUESTED, actor, connectionId, id,
                        null, observation, null);
                started = stored.transition(State.EXECUTING, stored.approver(), null);
                // A restart that sees an admitted write without a terminal receipt must never submit it a second time.
                store.put(intentKey(connectionId, id), started);
                executing.add(id);
            }
            try {
                long began = System.nanoTime();
                var result = writer.execute(address, profile, started.change(), () -> {
                    recheckExecution(started);
                    guard.check();
                });
                synchronized (this) {
                    Intent completed = started.transition(State.valueOf(result.state().name()), started.approver(), result.code());
                    store.put(intentKey(connectionId, id), completed);
                    boolean ddl = started.change().operation().ddl();
                    Long affected = ddl ? null : switch (completed.state()) {
                        case COMMITTED -> 1L;
                        case ROLLED_BACK -> 0L;
                        default -> null;
                    };
                    var detail = WorkspaceSqlDetail.approvedWrite(result);
                    String sqlState = detail == null ? null : detail.write().sqlState();
                    record(Action.EXECUTE.scoped(ddl), Stage.FINISHED, actor, connectionId, id, completed.code(),
                            observation.finished(completed.state().name(), WorkspaceSqlAudit.elapsed(began), null, affected, null, sqlState),
                            detail);
                    return view(completed);
                }
            } finally {
                synchronized (this) {
                    executing.remove(id);
                }
            }
        } finally {
            slots.release();
        }
    }

    private synchronized void recheckExecution(Intent started) throws IOException {
        if (!Instant.parse(started.expiresAt()).isAfter(clock.instant())) throw changed();
        validateExecution(started);
    }

    private Profile validateExecution(Intent stored) throws IOException {
        boolean ddl = stored.change().operation().ddl();
        String connectionId = stored.connectionId();
        var proposer = authorize(stored.proposer(), connectionId, ddl ? null : WORKSPACE_WRITE_EXECUTE);
        if (!ddl && !proposer.administers() && !proposer.grants.scope(WORKSPACE_WRITE_SUBMIT).contains(connectionId))
            throw new SecurityException("FORBIDDEN");
        authorize(stored.approver(), connectionId, ddl ? null : WORKSPACE_WRITE_APPROVE);
        Profile profile = activeProfile(connectionId, stored.connectionRevision(), stored.profileRevision(), ddl);
        requireSeparate(connection(connectionId, stored.connectionRevision()), profile.login(), profile.credential(), ddl);
        return profile;
    }

    private State state(Intent stored) {
        if (stored.state() == State.EXECUTING && !executing.contains(stored.id())) return State.OUTCOME_UNKNOWN;
        if ((stored.state() == State.PROPOSED || stored.state() == State.APPROVED)
                && !Instant.parse(stored.expiresAt()).isAfter(clock.instant())) return State.EXPIRED;
        return stored.state();
    }

    private Operator actor(AccessControl.Principal principal) {
        if (principal == null || principal.authorizationRevision == null || principal.id == null)
            throw new SecurityException("FORBIDDEN");
        return new Operator(new Actor(principal.id, principal.authorizationRevision), principal.role);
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
        audit.record(new AuditEvent(action, stage, actor.id(), actor.role(), id, correlation, code, executor, sql, detail));
    }

    private WorkspaceSqlAudit executionObservation(Intent intent) {
        String template = switch (intent.change().operation()) {
            case INSERT -> "INSERT INTO ? (?) VALUES (?)";
            case UPDATE -> "UPDATE ? SET ? = ? WHERE ? = ?";
            case ADD_COLUMN -> "ALTER TABLE ? ADD COLUMN ?";
        };
        String role = intent.change().operation().ddl() ? "SCHEMA_OWNER" : "RESTRICTED_WRITER";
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
        var definition = connections.binding(id, revision);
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

    private Profile activeProfile(String id, String revision, String profileRevision, boolean ddl) throws IOException {
        connection(id, revision);
        Profile profile = savedProfile(id, ddl);
        if (profile == null || !profileRevision.equals(profile.profileRevision()) || !revision.equals(profile.connectionRevision())) {
            throw conflict("WORKSPACE_WRITE_PROFILE_CHANGED");
        }
        return profile;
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
        if (result == null) throw new NoSuchElementException("WORKSPACE_WRITE_INTENT_NOT_FOUND");
        return result;
    }

    private Intent visibleIntent(String connectionId, String id, AccessControl.Principal principal) throws IOException {
        Intent result = savedIntent(connectionId, id);
        if (!visible(result, principal)) throw new NoSuchElementException("WORKSPACE_WRITE_INTENT_NOT_FOUND");
        return result;
    }

    private Intent expectedIntent(String connectionId, String id, long version, AccessControl.Principal principal)
            throws IOException {
        Intent result = visibleIntent(connectionId, id, principal);
        if (result.version() != version) throw changed();
        return result;
    }

    private ProfileView view(Profile profile, boolean active) {
        return new ProfileView(profile.connectionId(), profile.connectionRevision(), profile.profileRevision(), executor, active,
                profile.table(), profile.ddlColumn());
    }

    private IntentView view(Intent record) {
        State state = state(record);
        String code = state == State.OUTCOME_UNKNOWN && record.code() == null ? "WORKSPACE_WRITE_OUTCOME_UNKNOWN" : record.code();
        return new IntentView(record.id(), record.version(), record.connectionId(), record.connectionRevision(),
                record.profileRevision(), record.proposer().id(), record.approver() == null ? null : record.approver().id(),
                executor, record.table(), changeView(record.change()), state, code, record.proposedAt(), record.expiresAt());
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

    private static Change change(JsonNode node, TableSpec spec) {
        Operation operation = enumeration(Operation.class, node.get("operation"));
        if (operation.ddl()) throw invalid();
        JsonNode key = node.get("key");
        validateValue(spec.keyType(), key, false);
        var values = values(node.get("values"), spec);
        var expected = values(node.get("expected"), spec);
        if (values.isEmpty() || operation == Operation.INSERT && (!values.keySet().equals(spec.fields().keySet()) || !expected.isEmpty())
                || operation == Operation.UPDATE && !expected.keySet().equals(values.keySet())) throw invalid();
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
    private static TaskService.Conflict changed() { return conflict("WORKSPACE_WRITE_INTENT_CHANGED"); }
    private static TaskService.Conflict conflict(String code) { return new TaskService.Conflict(code); }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID"); }
}
