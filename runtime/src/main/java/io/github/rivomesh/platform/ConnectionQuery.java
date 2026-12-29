package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Scoped execution of the bounded query profile. The caller supplies authenticated principals and a durable audit sink. */
final class ConnectionQuery implements AutoCloseable {
    private static final int REQUEST_SECONDS = io.github.rivomesh.api.RestrictedJdbcQueryProvider.queryTimeoutSeconds() + 3;
    private static final int JDBC_SECONDS = REQUEST_SECONDS - 3;

    enum Action { EXECUTE, CANCEL }
    enum Stage { REQUESTED, FINISHED }
    enum Code {
        SUCCEEDED, INVALID, FORBIDDEN, READ_ONLY, PROFILE_UNAVAILABLE, PROFILE_REJECTED, TRUST_REJECTED, ALREADY_RUNNING,
        BUSY, CANCELLED, NOT_RUNNING, TIMEOUT, AUDIT_UNAVAILABLE, FAILED
    }

    static final class Failure extends RuntimeException {
        private final Code code;

        Failure(Code code) {
            super("CONNECTION_QUERY_" + code.name());
            this.code = code;
        }

        Code code() { return code; }
    }

    record Scope(String actor, PlatformConfig.Role actorRole, String connectionId, String revision, String executor,
                 String profileRevision, String database) {
        Scope(String actor, PlatformConfig.Role actorRole, String connectionId, String revision, String executor,
              String profileRevision) {
            this(actor, actorRole, connectionId, revision, executor, profileRevision, null);
        }
        Scope {
            if (database != null && !database.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}")) throw new Failure(Code.INVALID);
            if (!identifier(actor) || actorRole == null || !identifier(connectionId) || !identifier(revision) || !identifier(executor)
                    || profileRevision != null && !identifier(profileRevision)) {
                throw new Failure(Code.INVALID);
            }
        }

        private static boolean identifier(String value) {
            return value != null && !value.isBlank() && value.length() <= 128
                    && value.chars().noneMatch(Character::isISOControl);
        }
    }

    record AuditEvent(Scope scope, UUID queryId, Action action, Stage stage, Code code, Instant at, WorkspaceSqlAudit sql,
                      String historyScope, WorkspaceSqlDetail detail, String actorDisplayName) {}
    record OutputColumn(String name, boolean redacted) {}
    record Result(UUID queryId, String revision, String executor, Instant observedAt,
                  List<OutputColumn> columns, List<List<String>> rows, boolean truncated,
                  @com.fasterxml.jackson.annotation.JsonIgnore WorkspaceExtension.Origin origin, boolean moreRows, boolean clipped) {
        Result(UUID queryId,String revision,String executor,Instant observedAt,List<OutputColumn> columns,
               List<List<String>> rows,boolean truncated, WorkspaceExtension.Origin origin) {
            this(queryId,revision,executor,observedAt,columns,rows,truncated,origin,false,false);
        }
        Result(UUID queryId,String revision,String executor,Instant observedAt,List<OutputColumn> columns,
               List<List<String>> rows,boolean truncated) {
            this(queryId,revision,executor,observedAt,columns,rows,truncated,null);
        }
    }

    private record Inspection(WorkspaceExtension.Lineage provider, String sql) {
        WorkspaceExtension.Origin inspect(Connection connection, java.sql.ResultSet result, Profile profile,
                                          BoundedSelect query, List<OutputColumn> columns) {
            if (columns.stream().anyMatch(OutputColumn::redacted)) return null;
            try {
                var origin = query.plan == null ? provider.inspectRestricted(connection,query.restrictedSelect(),sql)
                        : provider.inspect(connection,result.getMetaData(),sql);
                if (origin.denial()!=null || !origin.database().equals(profile.database())
                        || !origin.schema().equals(query.table().schema()) || !origin.table().equals(query.table().name())
                        || !origin.columns().stream().map(WorkspaceExtension.Column::name).toList()
                                .equals(columns.stream().map(OutputColumn::name).toList())) return null;
                return origin;
            } catch (SQLException | RuntimeException | LinkageError unavailable) {
                // Missing lineage disables edits without dropping a successful bounded read.
                return null;
            }
        }
    }

    @FunctionalInterface
    interface Authorizer {
        boolean allowed(Scope scope, Action action);
    }

    sealed interface Profile permits StructuredProfile, JdbcProfile {
        default String database() { return null; }
        BoundedSelect parse(String sql, List<?> parameters, int limit);
        default boolean timedOut(SQLException failure) { return false; }
    }

    non-sealed interface StructuredProfile extends Profile {
        List<List<String>> structured(BoundedSelect query) throws SQLException;
    }

    non-sealed interface JdbcProfile extends Profile {
        Connection open() throws SQLException;
        void secure(Connection connection, Attempt attempt, BoundedSelect query) throws SQLException;
        String sql(BoundedSelect query);
        default void bind(BoundedSelect query, PreparedStatement statement) throws SQLException { query.bind(statement); }
    }

    @FunctionalInterface
    interface Profiles {
        /** Looks up the administrator-provisioned query login for the exact connection revision and executor. */
        Profile resolve(Scope scope);
    }

    @FunctionalInterface
    interface Audit {
        void record(AuditEvent event);
    }

    private record Key(Scope scope, UUID queryId) {}

    private final Authorizer auth;
    private final Profiles profiles;
    private final Audit audit;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ConcurrentHashMap<Key, Attempt> active = new ConcurrentHashMap<>();
    private final ThreadPoolExecutor reads = pool("rivomesh-connection-query");
    private final ThreadPoolExecutor cancels = pool("rivomesh-connection-query-cancel");

    ConnectionQuery(Authorizer auth, Profiles profiles, Audit audit) {
        this.auth = Objects.requireNonNull(auth);
        this.profiles = Objects.requireNonNull(profiles);
        this.audit = Objects.requireNonNull(audit);
    }

    Result execute(Scope scope, UUID queryId, String sql, List<?> parameters, int limit) {
        return execute(scope, queryId, sql, parameters, limit, () -> {}, null, null);
    }

    Result execute(Scope scope, UUID queryId, String sql, List<?> parameters, int limit, Runnable authorizeResult,
                   String historyScope) {
        return execute(scope, queryId, sql, parameters, limit, authorizeResult, historyScope, null);
    }

    Result execute(Scope scope, UUID queryId, String sql, List<?> parameters, int limit, Runnable authorizeResult,
                   String historyScope, String actorDisplayName) {
        return execute(scope,queryId,sql,parameters,limit,authorizeResult,historyScope,actorDisplayName,null);
    }

    Result execute(Scope scope, UUID queryId, String sql, List<?> parameters, int limit, Runnable authorizeResult,
                   String historyScope, String actorDisplayName, TenantInFlight.Permit permit) {
        return execute(scope,queryId,sql,parameters,limit,authorizeResult,historyScope,actorDisplayName,permit,null);
    }

    Result execute(Scope scope, UUID queryId, String sql, List<?> parameters, int limit, Runnable authorizeResult,
                   String historyScope, String actorDisplayName, TenantInFlight.Permit permit, WorkspaceExtension.Lineage lineage) {
        Key key = key(scope, queryId);
        long began=System.nanoTime();
        var summary=WorkspaceSqlAudit.start(sql,scope.revision(),scope.executor(),"READ_ONLY");
        record(key, Action.EXECUTE, Stage.REQUESTED, null, summary, null, null, actorDisplayName);
        Result result;
        boolean parsed = false;
        try {
            authorize(scope, Action.EXECUTE);
            if (closed.get()) throw new Failure(Code.PROFILE_UNAVAILABLE);
            Profile profile = profiles.resolve(scope);
            if (profile == null) throw new Failure(Code.PROFILE_UNAVAILABLE);
            summary = summary.withDatabase(profile.database());
            BoundedSelect query = profile.parse(sql, parameters, limit);
            parsed = true;
            result = run(key, profile, query, authorizeResult, permit, lineage == null ? null : new Inspection(lineage,sql));
            authorizeResult.run();
        } catch (RuntimeException failure) {
            Failure sanitized = failure instanceof Failure known ? known : new Failure(Code.FAILED);
            record(key, Action.EXECUTE, Stage.FINISHED, sanitized.code(),
                    summary.finished(sanitized.code().name(),WorkspaceSqlAudit.elapsed(began),null,null,null,null),
                    historyScope, parsed ? WorkspaceSqlDetail.statementOnly(sql) : null, actorDisplayName);
            throw sanitized;
        }
        record(key, Action.EXECUTE, Stage.FINISHED, Code.SUCCEEDED,
                summary.finished("READ",WorkspaceSqlAudit.elapsed(began),(long)result.rows().size(),null,result.truncated(),null),
                historyScope, WorkspaceSqlDetail.restricted(sql, result), actorDisplayName);
        return result;
    }

    boolean cancel(Scope scope, UUID queryId) { return cancel(scope, queryId, null); }

    boolean cancel(Scope scope, UUID queryId, String actorDisplayName) {
        Key key = key(scope, queryId);
        record(key, Action.CANCEL, Stage.REQUESTED, null, actorDisplayName);
        boolean cancelled;
        try {
            authorize(scope, Action.CANCEL);
            Attempt attempt = active.get(key);
            cancelled = attempt != null && stop(attempt, Code.CANCELLED);
        } catch (RuntimeException failure) {
            Failure sanitized = failure instanceof Failure known ? known : new Failure(Code.FAILED);
            record(key, Action.CANCEL, Stage.FINISHED, sanitized.code(), actorDisplayName);
            throw sanitized;
        }
        record(key, Action.CANCEL, Stage.FINISHED, cancelled ? Code.CANCELLED : Code.NOT_RUNNING, actorDisplayName);
        return cancelled;
    }

    private Result run(Key key, Profile profile, BoundedSelect query, Runnable authorize, TenantInFlight.Permit permit, Inspection inspection) {
        var attempt = new Attempt();
        if (active.putIfAbsent(key, attempt) != null) throw new Failure(Code.ALREADY_RUNNING);
        boolean submitted = false;
        try {
            if (closed.get()) throw new Failure(Code.PROFILE_UNAVAILABLE);
            try {
                reads.execute(() -> {
                    try {
                        Result result;
                        try (var worker = permit == null ? null : permit.transfer()) {
                            result = read(key, profile, query, attempt, authorize, inspection);
                        }
                        attempt.result.complete(result);
                    } catch (SQLException failure) {
                        attempt.result.completeExceptionally(sqlFailure(profile, failure));
                    } catch (RuntimeException failure) {
                        attempt.result.completeExceptionally(failure instanceof Failure ? failure : new Failure(Code.FAILED));
                    } finally {
                        active.remove(key, attempt);
                    }
                });
                submitted = true;
            } catch (RejectedExecutionException busy) {
                throw new Failure(Code.BUSY);
            }
            return attempt.result.get(REQUEST_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            stop(attempt, Code.TIMEOUT);
            throw new Failure(Code.TIMEOUT);
        } catch (InterruptedException interrupted) {
            stop(attempt, Code.CANCELLED);
            Thread.currentThread().interrupt();
            throw new Failure(Code.CANCELLED);
        } catch (ExecutionException failure) {
            throw failure.getCause() instanceof Failure known ? known : new Failure(Code.FAILED);
        } finally {
            if (!submitted) active.remove(key, attempt);
        }
    }

    private static Result read(Key key, Profile profile, BoundedSelect query, Attempt attempt, Runnable authorize, Inspection inspection) throws SQLException {
        attempt.ensureActive();
        if(profile instanceof StructuredProfile reader){
            authorize.run();
            var page=reader.structured(query);
            attempt.ensureActive();
            authorize.run();
            var columns=query.selections().stream().map(c->new OutputColumn(c.name(),c.column().redacted())).toList();
            var rows=new ArrayList<List<String>>();
            boolean clipped=false,more=page.size()>query.limit();
            for(var values:page){
                if(rows.size()==query.limit())break;
                if(values.size()!=columns.size())throw new SQLException("INVALID_RESULT_SHAPE");
                var row=new ArrayList<String>();
                for(int i=0;i<values.size();i++){
                    String value=columns.get(i).redacted()?null:values.get(i);
                    int max=BoundedSelect.MAX_CELL_CODE_POINTS;
                    if(value!=null&&value.codePointCount(0,value.length())>max){
                        value=value.substring(0,value.offsetByCodePoints(0,max));
                        clipped=true;
                    }
                    row.add(value);
                }
                rows.add(Collections.unmodifiableList(row));
            }
            return new Result(key.queryId(),key.scope().revision(),key.scope().executor(),Instant.now(),
                    columns,List.copyOf(rows),more||clipped,null,more,clipped);
        }
        var jdbc = (JdbcProfile) profile;
        try (var connection = jdbc.open()) {
            attempt.connection = connection;
            attempt.ensureActive();
            jdbc.secure(connection, attempt, query);
            authorize.run();
            Result read = rows(connection, key, jdbc, query, attempt, inspection);
            connection.rollback();
            return read;
        }
    }

    private static Result rows(Connection connection, Key key, JdbcProfile profile, BoundedSelect query, Attempt attempt, Inspection inspection) throws SQLException {
        var columns = query.selections().stream()
                .map(selection -> new OutputColumn(selection.name(), selection.column().redacted())).toList();
        List<List<String>> rows = new ArrayList<>();
        boolean truncated = false, moreRows = false, clipped = false;
        WorkspaceExtension.Origin origin = null;
        try (var statement = connection.prepareStatement(profile.sql(query))) {
            profile.bind(query, statement);
            statement.setMaxRows(query.limit() + 1);
            attempt.use(statement);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    attempt.ensureActive();
                    if (rows.size() == query.limit()) {
                        moreRows = truncated = true;
                        break;
                    }
                    List<String> row = new ArrayList<>(columns.size());
                    for (int i = 0; i < columns.size(); i++) {
                        String value = columns.get(i).redacted() ? null : result.getString(i + 1);
                        int max = BoundedSelect.MAX_CELL_CODE_POINTS;
                        if (value != null && value.codePointCount(0, value.length()) > max) {
                            value = value.substring(0, value.offsetByCodePoints(0, max));
                            clipped = truncated = true;
                        }
                        row.add(value);
                    }
                    rows.add(Collections.unmodifiableList(row));
                }
                if (!truncated && inspection != null)
                    origin = inspection.inspect(connection,result,profile,query,columns);
            }
        }
        return new Result(key.queryId(), key.scope().revision(), key.scope().executor(),
                Instant.now(), columns, List.copyOf(rows), truncated, origin,moreRows,clipped);
    }

    private void authorize(Scope scope, Action action) {
        if (!auth.allowed(scope, action)) throw new Failure(Code.FORBIDDEN);
    }

    private void record(Key key, Action action, Stage stage, Code code, String actorDisplayName) {
        record(key,action,stage,code,null,null,null,actorDisplayName);
    }

    private void record(Key key, Action action, Stage stage, Code code, WorkspaceSqlAudit sql, String historyScope,
                        WorkspaceSqlDetail detail, String actorDisplayName) {
        try {
            audit.record(new AuditEvent(key.scope(), key.queryId(), action, stage, code, Instant.now(),
                    sql, historyScope, detail, actorDisplayName));
        } catch (RuntimeException failure) {
            throw new Failure(Code.AUDIT_UNAVAILABLE);
        }
    }

    private boolean stop(Attempt attempt, Code reason) {
        if (!attempt.result.completeExceptionally(new Failure(reason))) return false;
        try {
            cancels.execute(attempt::cancelJdbc);
        } catch (RejectedExecutionException busy) {
            // The statement, network and server session deadlines still apply.
        }
        return true;
    }

    private static Key key(Scope scope, UUID queryId) {
        if (scope == null || queryId == null) throw new Failure(Code.INVALID);
        // Administrators can cancel their in-flight queries even after the profile is replaced.
        if (scope.actorRole() == PlatformConfig.Role.ADMIN && scope.profileRevision() != null)
            scope = new Scope(scope.actor(), scope.actorRole(), scope.connectionId(), scope.revision(), scope.executor(), null, scope.database());
        return new Key(scope, queryId);
    }

    private static Failure sqlFailure(Profile profile, SQLException failure) {
        if (failure instanceof SQLTimeoutException || "57014".equals(failure.getSQLState())
                || "55P03".equals(failure.getSQLState()) || profile.timedOut(failure)) return new Failure(Code.TIMEOUT);
        if ("42501".equals(failure.getSQLState())) return new Failure(Code.FORBIDDEN);
        return new Failure(Code.FAILED);
    }

    private static ThreadPoolExecutor pool(String name) {
        return new ThreadPoolExecutor(0, 2, 15, TimeUnit.SECONDS, new SynchronousQueue<>(), job -> {
            var thread = new Thread(job, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            active.values().forEach(attempt -> stop(attempt, Code.CANCELLED));
            reads.shutdownNow();
            cancels.shutdown();
        }
    }

    static final class Attempt {
        private final CompletableFuture<Result> result = new CompletableFuture<>();
        private volatile Connection connection;
        private volatile PreparedStatement statement;

        void ensureActive() {
            if (result.isCompletedExceptionally()) throw new Failure(Code.CANCELLED);
        }

        void use(PreparedStatement statement) throws SQLException {
            statement.setQueryTimeout(JDBC_SECONDS);
            this.statement = statement;
            ensureActive();
        }

        private void cancelJdbc() {
            try {
                var current = statement;
                if (current != null) current.cancel();
            } catch (SQLException | RuntimeException ignored) {
                // Abort the dedicated connection even if the statement already closed.
            }
            try {
                var current = connection;
                if (current != null) current.abort(Runnable::run);
            } catch (SQLException | RuntimeException ignored) {
                // The connection is also closed by the execution thread.
            }
        }
    }
}
