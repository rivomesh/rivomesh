package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.rivomesh.platform.BoundedSelect.Type.INTEGER;
import static io.github.rivomesh.platform.BoundedSelect.Type.TEXT;
import static io.github.rivomesh.platform.ConnectionQuery.Action.CANCEL;
import static io.github.rivomesh.platform.ConnectionQuery.Action.EXECUTE;
import static io.github.rivomesh.platform.ConnectionQuery.Code.AUDIT_UNAVAILABLE;
import static io.github.rivomesh.platform.ConnectionQuery.Code.CANCELLED;
import static io.github.rivomesh.platform.ConnectionQuery.Code.FAILED;
import static io.github.rivomesh.platform.ConnectionQuery.Code.FORBIDDEN;
import static io.github.rivomesh.platform.ConnectionQuery.Code.INVALID;
import static io.github.rivomesh.platform.ConnectionQuery.Code.READ_ONLY;
import static io.github.rivomesh.platform.ConnectionQuery.Code.PROFILE_REJECTED;
import static io.github.rivomesh.platform.ConnectionQuery.Code.SUCCEEDED;
import static io.github.rivomesh.platform.ConnectionQuery.Code.TIMEOUT;
import static io.github.rivomesh.platform.ConnectionQuery.Stage.FINISHED;
import static org.junit.jupiter.api.Assertions.*;

final class ConnectionQueryTest {
    private static final String READ = "SELECT id, message, private_note FROM reports.rows";
    private static final ConnectionQuery.Scope SCOPE = new ConnectionQuery.Scope("viewer", PlatformConfig.Role.VIEWER,
            "query-profile", "rev-1", "node-1", null);
    private static final BoundedSelect.Table TABLE = new BoundedSelect.Table("reports", "rows");
    private static final Map<String, BoundedSelect.Column> COLUMNS = Map.of(
            "id", new BoundedSelect.Column(INTEGER, false),
            "message", new BoundedSelect.Column(TEXT, false),
            "private_note", new BoundedSelect.Column(TEXT, true));
    private static final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> TABLES = Map.of(TABLE, COLUMNS);

    @Test void rejectsSqlOutsideTheGrammarAndObjectsOutsideTheAllowlistBeforeConnecting() {
        var opened = new AtomicInteger();
        var audited = new CopyOnWriteArrayList<ConnectionQuery.AuditEvent>();
        try (var service = new ConnectionQuery((scope, action) -> true,
                scope -> profile(() -> { opened.incrementAndGet(); throw new SQLException("unexpected connection"); }),
                audited::add)) {
            for (String sql : List.of(
                    "UPDATE reports.rows SET id = 2",
                    "/* change */ UPDATE irp_adapter.irp_banner SET name = \"111\" WHERE id = 1",
                    "CREATE TABLE reports.other (id int)",
                    "SELECT id FROM reports.rows; DELETE FROM reports.rows")) {
                assertCode(READ_ONLY, () -> service.execute(SCOPE, UUID.randomUUID(), sql, List.of(), 1), sql);
            }
            for (String sql : List.of(
                    "SELECT count(*) INTO reports.other FROM reports.rows",
                    "SELECT id FROM reports.rows WHERE id IN (DELETE FROM reports.rows)",
                    "SELECT id FROM reports.rows JOIN reports.rows b ON b.id = ? FOR UPDATE",
                    "SELECT pg_sleep(1) FROM reports.rows",
                    "SELECT nextval('other') FROM reports.rows",
                    "SELECT id INTO reports.other FROM reports.rows",
                    "SELECT id FROM reports.rows; SELECT id FROM reports.rows",
                    "SELECT id FROM reports.rows -- ignored",
                    "SELECT id FROM reports.rows FOR UPDATE",
                    "LOCK TABLE reports.rows IN ACCESS EXCLUSIVE MODE",
                    "SELECT id FROM reports.rows WHERE id = ? OR id = ?",
                    "SELECT id FROM reports.rows UNION SELECT id FROM reports.rows",
                    "SELECT id FROM reports.rows LIMIT 10000",
                    "WITH changed AS (DELETE FROM reports.rows RETURNING id) SELECT id FROM changed",
                    "SELECT " + "id,".repeat(500) + "id FROM reports.rows",
                    "SELECT id FROM reports.rows WHERE " + "id = ? AND ".repeat(100) + "id = ?")) {
                assertCode(INVALID, () -> service.execute(SCOPE, UUID.randomUUID(), sql, List.of(), 1), sql);
            }
            assertCode(FORBIDDEN, () -> service.execute(SCOPE, UUID.randomUUID(),
                    "SELECT id FROM reports.other", List.of(), 1), "unknown table");
            assertCode(FORBIDDEN, () -> service.execute(SCOPE, UUID.randomUUID(),
                    "SELECT unknown FROM reports.rows", List.of(), 1), "unknown column");
            assertCode(FORBIDDEN, () -> service.execute(SCOPE, UUID.randomUUID(),
                    READ + " WHERE private_note = ?", List.of("confidential"), 1), "redacted predicate");
            assertCode(INVALID, () -> service.execute(SCOPE, UUID.randomUUID(),
                    READ + " WHERE id = ?", List.of("1"), 1), "untyped number");
            assertCode(INVALID, () -> service.execute(SCOPE, UUID.randomUUID(),
                    READ + " WHERE message = ?", List.of("a".repeat(129)), 1), "oversized text parameter");
            assertCode(INVALID, () -> service.execute(SCOPE, UUID.randomUUID(),
                    READ, List.of(), BoundedSelect.MAX_ROWS + 1), "oversized row limit");
        }
        assertEquals(0, opened.get());
        assertFalse(audited.toString().contains("confidential"));
        assertTrue(audited.stream().anyMatch(event -> event.stage() == FINISHED && event.code() == FORBIDDEN));
        assertTrue(audited.stream().anyMatch(event -> event.stage() == FINISHED && event.code() == READ_ONLY));
    }

    @Test void postgresFamilySupportsTheSameBoundedReadGrammar() {
        for (String product : List.of("POSTGRESQL", "GAUSSDB", "OPENGAUSS")) {
            var profile = new NativeQueryProfile(NativeQueryProfile.provider(product), "report_db",
                    "cw10_reader", TABLES, () -> { throw new AssertionError(); });
            var parsed = profile.parse("SELECT message FROM \"reports\".\"rows\" WHERE id=2 OR id=? ORDER BY id DESC LIMIT 1;",
                    List.of(4),BoundedSelect.MAX_ROWS);
            assertTrue(profile.sql(parsed).contains("ORDER BY \"rows\".\"id\" DESC LIMIT 1"));
            assertEquals(2, parsed.plan.filters().size());
            assertCode(INVALID, () -> profile.parse("SELECT id FROM reports.rows LIMIT "
                    + (BoundedSelect.MAX_ROWS + 1),List.of(),1),product);
        }
    }

    @Test void expandedSelectRequiresEveryInputAndNeverUsesMaskedValues() {
        var profile = profile(() -> { throw new AssertionError(); });
        for (String sql : List.of("SELECT a.id FROM reports.rows a JOIN reports.other b ON a.id=b.id",
                "SELECT id FROM reports.rows WHERE id IN (SELECT id FROM reports.other)",
                "WITH x AS (SELECT private_note AS secret FROM reports.rows) SELECT secret FROM x ORDER BY secret",
                "SELECT count(private_note) FROM reports.rows", "SELECT id FROM reports.rows WHERE private_note IS NULL",
                "SELECT a.id FROM reports.rows a JOIN reports.rows b ON a.message=b.private_note"))
            assertCode(FORBIDDEN, () -> profile.parse(sql,List.of(),10),sql);
        var plan = profile.parse("SELECT * FROM reports.rows WHERE message LIKE 'O''Connor%' LIMIT 2",List.of(),10);
        assertFalse(profile.sql(plan).contains("Connor"));
        assertTrue(plan.selections().stream().anyMatch(c -> c.column().redacted()));
        assertEquals(1, profile.parse("SELECT message FROM \"reports\".\"rows\" ORDER BY id DESC LIMIT 1",List.of(),10)
                .selections().size());
    }

    @Test void usesTypedBindingsAndMasksBeforeTheDatabaseReturnsResults() throws Exception {
        var typed = BoundedSelect.parse(READ.toUpperCase(java.util.Locale.ROOT) + "\nWHERE ID = ? And MESSAGE = ?",
                List.of(42, "O'Connor"), 5, TABLES);
        String sql = profile(() -> { throw new AssertionError("Unexpected connection"); }).sql(typed);
        assertEquals("SELECT q.\"id\"::pg_catalog.text, pg_catalog.left(q.\"message\", 129), NULL::pg_catalog.text"
                + " FROM ONLY \"reports\".\"rows\" q WHERE q.\"id\" OPERATOR(pg_catalog.=) ?::pg_catalog.int4"
                + " AND q.\"message\" COLLATE pg_catalog.\"C\" OPERATOR(pg_catalog.=) ?::pg_catalog.text LIMIT ?", sql);
        assertFalse(sql.contains("O'Connor"));
        assertFalse(sql.contains("private_note"));
        List<List<Object>> methods = new CopyOnWriteArrayList<>();
        var statement = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {PreparedStatement.class}, (proxy, method, arguments) -> {
                    methods.add(List.of(method.getName(), arguments[0], arguments[1]));
                    return null;
                });
        typed.bind(statement);
        assertEquals(List.of(List.of("setInt", 1, 42), List.of("setString", 2, "O'Connor"), List.of("setInt", 3, 6)), methods);
    }

    @Test void queryPermissionAndAuditAreRequiredBeforeProfileResolution() {
        var profileLookups = new AtomicInteger();
        ConnectionQuery.Profiles resolver = ignored -> { profileLookups.incrementAndGet(); return null; };
        try (var denied = new ConnectionQuery((scope, action) -> action == CANCEL, resolver, event -> {})) {
            assertCode(FORBIDDEN, () -> denied.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 2), "query permission");
        }
        try (var noAudit = new ConnectionQuery((scope, action) -> true, resolver, event -> {
            throw new IllegalStateException("audit unavailable with sensitive details");
        })) {
            assertCode(AUDIT_UNAVAILABLE, () -> noAudit.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 2), "audit");
        }
        assertEquals(0, profileLookups.get());
    }

    @Test void jdbcFailuresReturnAndAuditOnlySafeCodes() {
        var audited = new CopyOnWriteArrayList<ConnectionQuery.AuditEvent>();
        try (var service = new ConnectionQuery((scope, action) -> true,
                scope -> profile(() -> { throw new SQLException("private-host private-query-value"); }), audited::add)) {
            assertCode(FAILED, () -> service.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 2), "JDBC error");
        }
        assertEquals(FAILED, audited.getLast().code());
        assertFalse(audited.toString().contains("private-host"));
        assertFalse(audited.toString().contains("private-query-value"));
    }

    @ParameterizedTest
    @EnumSource(value = PlatformConfig.Role.class, names = {"ADMIN", "VIEWER"})
    void cancellationUsesTheExactAuthorizedScopeAndCancelsAndAbortsJdbc(PlatformConfig.Role role) throws Exception {
        var submitted = new ConnectionQuery.Scope("reader", role, SCOPE.connectionId(), SCOPE.revision(), SCOPE.executor(), "profile-1");
        String cancellationProfile = role == PlatformConfig.Role.ADMIN ? null : submitted.profileRevision();
        var allowed = new ConnectionQuery.Scope(submitted.actor(), role, SCOPE.connectionId(), SCOPE.revision(),
                SCOPE.executor(), cancellationProfile);
        var running = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var aborted = new CountDownLatch(1);
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {PreparedStatement.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "execute" -> {
                        running.countDown();
                        if (!cancelled.await(4, TimeUnit.SECONDS)) throw new SQLException("test cancellation deadline");
                        yield false;
                    }
                    case "cancel" -> { cancelled.countDown(); yield null; }
                    case "setQueryTimeout", "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {Connection.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "prepareStatement" -> statement;
                    case "abort" -> { aborted.countDown(); yield null; }
                    case "setNetworkTimeout", "setAutoCommit", "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        var audited = new CopyOnWriteArrayList<ConnectionQuery.AuditEvent>();
        try (var service = new ConnectionQuery((scope, action) -> action == EXECUTE || !scope.actor().equals("denied"),
                scope -> profile(() -> connection), audited::add)) {
            UUID queryId = UUID.randomUUID();
            var requester = CompletableFuture.runAsync(() ->
                    assertCode(CANCELLED, () -> service.execute(submitted, queryId, READ, List.of(), 2), "cancelled"));
            assertTrue(running.await(2, TimeUnit.SECONDS));
            assertCode(FORBIDDEN, () -> service.cancel(new ConnectionQuery.Scope("denied", role, SCOPE.connectionId(),
                    SCOPE.revision(), SCOPE.executor(), cancellationProfile), queryId), "cancel permission");
            assertFalse(service.cancel(new ConnectionQuery.Scope("other", role, SCOPE.connectionId(),
                    SCOPE.revision(), SCOPE.executor(), cancellationProfile), queryId));
            assertFalse(service.cancel(new ConnectionQuery.Scope(submitted.actor(), role, SCOPE.connectionId(),
                    "other-revision", SCOPE.executor(), cancellationProfile), queryId));
            assertFalse(service.cancel(new ConnectionQuery.Scope(submitted.actor(), PlatformConfig.Role.OPERATOR,
                    SCOPE.connectionId(), SCOPE.revision(), SCOPE.executor(), cancellationProfile), queryId));
            if (role == PlatformConfig.Role.VIEWER)
                assertFalse(service.cancel(new ConnectionQuery.Scope(submitted.actor(), role, SCOPE.connectionId(),
                        SCOPE.revision(), SCOPE.executor(), "profile-2"), queryId));
            assertTrue(service.cancel(allowed, queryId));
            assertTrue(cancelled.await(2, TimeUnit.SECONDS));
            assertTrue(aborted.await(2, TimeUnit.SECONDS));
            requester.get(2, TimeUnit.SECONDS);
        }
        assertEquals(2, audited.stream().filter(event -> event.stage() == FINISHED && event.code() == CANCELLED).count());
        assertTrue(audited.stream().filter(event -> event.stage() == FINISHED && event.code() == CANCELLED)
                .allMatch(event -> event.scope().actorRole() == role));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW10_NATIVE_PORT", matches = "[0-9]+")
    void expandedQueriesUseReadOnlyTransactionsAndValidateJoinedTables() {
        var db = nativeProfile("cw10_reader", Map.of(TABLE,COLUMNS,
                new BoundedSelect.Table("reports","write_rows"),COLUMNS,
                new BoundedSelect.Table("reports","other_rows"),COLUMNS));
        try (var service = new ConnectionQuery((scope, action) -> true, scope -> db, event -> {})) {
            java.util.function.Function<String,List<List<String>>> rows = sql ->
                    service.execute(SCOPE, UUID.randomUUID(),sql,List.of(),BoundedSelect.MAX_ROWS).rows();
            assertEquals(List.of(List.of("2")),rows.apply("SELECT id FROM \"reports\".\"rows\" ORDER BY id DESC LIMIT 1"));
            assertEquals(List.of(List.of("1")),rows.apply("SELECT id FROM reports.rows ORDER BY id DESC LIMIT 1 OFFSET 1"));
            assertEquals(List.of(List.of("2")),rows.apply("SELECT id FROM reports.rows WHERE message LIKE 'O''Conn%'"));
            assertEquals(List.of(List.of("2","3")),rows.apply("SELECT count(*),sum(id) FROM reports.rows WHERE id BETWEEN 1 AND 2"));
            assertEquals(List.of(List.of("2","1")),rows.apply("WITH x AS (SELECT id FROM reports.rows WHERE id IN (1,2)) "
                    + "SELECT a.id,COUNT(*) AS n FROM x a JOIN reports.rows b ON a.id=b.id "
                    + "GROUP BY a.id HAVING COUNT(*) > 0 ORDER BY a.id DESC LIMIT 1"));
            assertEquals(List.of(List.of("2")),rows.apply("SELECT id FROM reports.rows WHERE id IN "
                    + "(SELECT id FROM reports.rows WHERE id=2)"));
            assertEquals(List.of(List.of("2")),rows.apply("SELECT a.id FROM reports.rows a "
                    + "JOIN reports.other_rows b ON a.id=b.id WHERE b.id > 1"));
            var capped = service.execute(SCOPE,UUID.randomUUID(),"SELECT * FROM reports.rows ORDER BY id",List.of(),1);
            assertTrue(capped.truncated());
            assertEquals(1,capped.rows().size());
            var all = rows.apply("SELECT * FROM reports.rows WHERE id=2");
            assertEquals(3,all.getFirst().size());
            assertNull(all.getFirst().get(2));
            assertCode(PROFILE_REJECTED, () -> rows.apply("SELECT a.id FROM reports.rows a JOIN reports.write_rows b ON a.id=b.id"), "second table");
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW10_NATIVE_PORT", matches = "[0-9]+")
    void readsThroughTheVerifiedPostgresLoginAndRejectsUnsupportedDatabaseProfiles() {
        var audited = new CopyOnWriteArrayList<ConnectionQuery.AuditEvent>();
        var tables = Map.of(TABLE, COLUMNS,
                new BoundedSelect.Table("reports", "view_rows"), COLUMNS,
                new BoundedSelect.Table("reports", "indexed_rows"), COLUMNS,
                new BoundedSelect.Table("reports", "rls_rows"), COLUMNS,
                new BoundedSelect.Table("reports", "wrong_type"), COLUMNS,
                new BoundedSelect.Table("reports", "write_rows"), COLUMNS);
        var database = nativeProfile("cw10_reader", tables);
        try (var service = new ConnectionQuery((scope, action) -> true, scope -> database, audited::add)) {
            UUID queryId = UUID.randomUUID();
            var row = service.execute(SCOPE, queryId, READ + " WHERE message = ?", List.of("O'Connor"), 1);
            assertEquals(queryId, row.queryId());
            assertEquals(SCOPE.revision(), row.revision());
            assertEquals(SCOPE.executor(), row.executor());
            assertEquals(List.of(new ConnectionQuery.OutputColumn("id", false),
                    new ConnectionQuery.OutputColumn("message", false), new ConnectionQuery.OutputColumn("private_note", true)),
                    row.columns());
            assertEquals(List.of(Arrays.asList("2", "O'Connor", null)), row.rows());
            assertFalse(row.truncated());
            var longRow = service.execute(SCOPE, UUID.randomUUID(), READ + " WHERE id = ?", List.of(1), 1);
            assertEquals(List.of(Arrays.asList("1", "🧭".repeat(128), null)), longRow.rows());
            assertTrue(longRow.truncated());
            var bounded = service.execute(SCOPE, UUID.randomUUID(), "SELECT id FROM reports.rows", List.of(), 1);
            assertEquals(1, bounded.rows().size());
            assertTrue(bounded.truncated());
            for (String table : List.of("view_rows", "indexed_rows", "rls_rows", "wrong_type", "write_rows")) {
                assertCode(PROFILE_REJECTED, () -> service.execute(SCOPE, UUID.randomUUID(),
                        "SELECT id FROM reports." + table, List.of(), 1), table);
            }
        }
        var unauthorizedRole = nativeProfile("cw10_member", tables);
        try (var service = new ConnectionQuery((scope, action) -> true, scope -> unauthorizedRole, audited::add)) {
            assertCode(PROFILE_REJECTED, () -> service.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 1), "role membership");
        }
        assertEquals(3, audited.stream().filter(event -> event.stage() == FINISHED && event.code() == SUCCEEDED).count());
        assertFalse(audited.toString().contains("O'Connor"));
        assertFalse(audited.toString().contains("private_note"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW10_NATIVE_PORT", matches = "[0-9]+")
    void refusesToWaitForAConflictingTableLock() throws SQLException {
        var reader = nativeProfile("cw10_reader", TABLES);
        try (var owner = nativeProfile("cw10_admin", TABLES).open();
             var service = new ConnectionQuery((scope, action) -> true, scope -> reader, event -> {})) {
            owner.setAutoCommit(false);
            try (var statement = owner.createStatement()) {
                statement.execute("LOCK TABLE reports.rows IN ACCESS EXCLUSIVE MODE");
            }
            assertCode(TIMEOUT, () -> service.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 1), "table lock");
            owner.rollback();
            assertEquals(1, service.execute(SCOPE, UUID.randomUUID(), READ, List.of(), 1).rows().size());
        }
    }

    private static NativeQueryProfile profile(NativeQueryProfile.Connector connector) {
        return new NativeQueryProfile(NativeQueryProfile.provider("POSTGRESQL"), "report_db", "cw10_reader", TABLES, connector);
    }

    private static NativeQueryProfile nativeProfile(String login,
                                                     Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> tables) {
        var provider = NativeQueryProfile.provider("POSTGRESQL");
        var ca = System.getenv("RIVOMESH_CW10_NATIVE_ROOT_CERT");
        var certificate = ca == null ? null : java.nio.file.Path.of(ca);
        int port = Integer.parseInt(System.getenv("RIVOMESH_CW10_NATIVE_PORT"));
        return new NativeQueryProfile(provider, "report_db", login, tables, () -> NativeQueryProfile.open(provider,
                "localhost", port, "report_db", login, "cw10-local-fixture", certificate, "verify-full"));
    }

    private static void assertCode(ConnectionQuery.Code code, Runnable operation, String description) {
        var failure = assertThrows(ConnectionQuery.Failure.class, operation::run, description);
        assertEquals(code, failure.code(), description);
        assertNull(failure.getCause(), description);
    }
}
