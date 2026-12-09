package io.github.rivomesh.platform;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.MessageSourceProvider.CatalogResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;
import redis.clients.jedis.resps.StreamEntry;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class ConnectionExplorerTest {
    @Test void sqlWorkspaceHidesOnlyRecognizedSystemNamespacesAndRelationTypes() {
        var catalog = ConnectionExplorer.Kind.CATALOG;
        var schema = ConnectionExplorer.Kind.SCHEMA;
        var table = ConnectionExplorer.Kind.TABLE;
        for (String system : List.of("information_schema", "performance_schema", "mysql", "sys"))
            assertFalse(NativeSqlWorkspace.visibleObject("MYSQL", catalog, system, null));
        assertTrue(NativeSqlWorkspace.visibleObject("MYSQL", catalog, "app_mysql", null));
        assertFalse(NativeSqlWorkspace.visibleObject("SQLSERVER", catalog, "MSDB", null));
        assertFalse(NativeSqlWorkspace.visibleObject("SQLSERVER", schema, "INFORMATION_SCHEMA", null));
        assertTrue(NativeSqlWorkspace.visibleObject("SQLSERVER", schema, "dbo", null));
        assertFalse(NativeSqlWorkspace.visibleObject("POSTGRESQL", catalog, "template1", null));
        assertTrue(NativeSqlWorkspace.visibleObject("POSTGRESQL", catalog, "postgres", null));
        assertFalse(NativeSqlWorkspace.visibleObject("POSTGRESQL", schema, "pg_temp_4", null));
        assertFalse(NativeSqlWorkspace.visibleObject("POSTGRESQL", schema, "pg_toast_temp_4", null));
        assertFalse(NativeSqlWorkspace.visibleObject("GAUSSDB", schema, "pg_catalog", null));
        for (String product : List.of("GAUSSDB", "OPENGAUSS")) {
            for (String system : List.of("DBE_LOB", "dbe_pldebugger", "dbe_xmlparser", "gql_temp", "pkg_service", "sys", "cstore"))
                assertFalse(NativeSqlWorkspace.visibleObject(product, schema, system, null));
            assertTrue(NativeSqlWorkspace.visibleObject(product, schema, "public", null));
            assertTrue(NativeSqlWorkspace.visibleObject(product, schema, "dbe_reports", null));
            assertTrue(NativeSqlWorkspace.visibleObject(product, table, "gql_temp", "BASE TABLE"));
        }
        assertTrue(NativeSqlWorkspace.visibleObject("POSTGRESQL", schema, "dbe_lob", null));
        assertFalse(NativeSqlWorkspace.visibleObject("ORACLE", schema, "MDSYS", null));
        assertTrue(NativeSqlWorkspace.visibleObject("ORACLE", schema, "APP_OWNER", null));
        assertFalse(NativeSqlWorkspace.visibleObject("CLICKHOUSE", table, ".inner.orders_mv", "TABLE"));
        assertFalse(NativeSqlWorkspace.visibleObject("MYSQL", table, "any", "SYSTEM VIEW"));
        assertTrue(NativeSqlWorkspace.visibleObject("POSTGRESQL", table, "pg_catalog", "BASE TABLE"));
        assertTrue(NativeSqlWorkspace.visibleObject("POSTGRESQL", table, "orders", "MATERIALIZED VIEW"));
    }

    @Test void workspaceDatabaseSwitchPreservesTheSavedRoleAndConnectionParameters() {
        var productUrls = java.util.Map.of(
                "GAUSSDB", "jdbc:gaussdb",
                "OPENGAUSS", "jdbc:opengauss",
                "KINGBASE", "jdbc:kingbase8",
                "GBASE_8C", "jdbc:postgresql",
                "GBASE_8A", "jdbc:gbase");
        productUrls.forEach((product, protocol) -> {
            assertTrue(NativeSqlWorkspace.listsDatabases(product));
            String server = protocol + "://db.example:3211";
            var saved = definition(product, server + "/initial?sslmode=require");
            var selected = NativeSqlWorkspace.database(saved, "report + 月");
            assertEquals(server + "/report%20%2B%20%E6%9C%88?sslmode=require", selected.endpoint());
            assertEquals(saved.id(), selected.id());
            assertEquals(saved.revision(), selected.revision());
            assertEquals(saved.username(), selected.username());
            assertEquals(saved.credential(), selected.credential());
        });
        var oracle = definition("ORACLE", "jdbc:oracle:thin:@//db.example:1521/service");
        assertFalse(NativeSqlWorkspace.listsDatabases("ORACLE"));
        assertSame(oracle, NativeSqlWorkspace.database(oracle, "owner"));
    }

    @Test void sqlWorkspaceKeepsTheUnderlyingCursorWhenASystemOnlyPageIsFiltered() {
        var kind = ConnectionExplorer.Kind.SCHEMA;
        var date = "2026-11-30T00:00:00Z";
        var system = new ConnectionExplorer.Item("pg_catalog", null, null);
        var business = new ConnectionExplorer.Item("public", null, null);
        var first = new ConnectionExplorer.Page("version", "node-a", date, kind, List.of(system), "pg_catalog");
        var second = new ConnectionExplorer.Page("version", "node-a", date, kind, List.of(business), null);
        var visibleFirst = NativeSqlWorkspace.visibleCatalog("POSTGRESQL", first);
        assertEquals(List.of(), visibleFirst.items());
        assertEquals(first.next(), visibleFirst.next());
        assertEquals(second, NativeSqlWorkspace.visibleCatalog("POSTGRESQL", second));
        assertEquals(List.of(system), first.items());
    }

    @Test void gaussBusinessSchemaCatalogOmitsProfilerArtifacts() {
        var kind = ConnectionExplorer.Kind.SCHEMA;
        var business = new ConnectionExplorer.Item("demo_gateway", null, null);
        var profiler = new ConnectionExplorer.Item("dbe_profiler", null, null);
        var custom = new ConnectionExplorer.Item("dbe_business", null, null);
        var page = new ConnectionExplorer.Page("version", "node-a", "2026-11-30T00:00:00Z", kind,
                List.of(business, profiler, custom), null);

        assertEquals(List.of(business, custom), NativeSqlWorkspace.visibleCatalog("GAUSSDB", page).items());
        assertEquals(page, NativeSqlWorkspace.visibleCatalog("POSTGRESQL", page));
    }

    @Test void kafkaPagesOnlyValidNonInternalTopicNamesFromMetadata() {
        var saved = anonymousKafka("kafka://broker.example:9092");
        try (var explorer = kafkaExplorer(endpoint -> {
            assertEquals(saved.endpoint(), endpoint);
            return List.of(topic("z.event", false), topic("__consumer_offsets", true), topic("a.event", false),
                    topic("a.event", false), topic("..", false), topic("invalid name", false));
        })) {
            assertEquals("LOCAL_KAFKA_TOPICS", ConnectionExplorer.capability("KAFKA"));
            var first = explorer.browse(saved, "node-a", null, null, null, null, 1);
            assertEquals(ConnectionExplorer.Kind.TOPIC, first.kind());
            assertEquals(List.of("a.event"), names(first));
            assertEquals("a.event", first.next());
            assertEquals(saved.revision(), first.revision());
            assertEquals("node-a", first.nodeId());
            assertDoesNotThrow(() -> Instant.parse(first.observedAt()));
            var next = explorer.browse(saved, "node-a", null, null, null, first.next(), 1);
            assertEquals(List.of("z.event"), names(next));
            assertNull(next.next());
        }
    }

    @Test void kafkaRejectsCredentialedAndInvalidRequestsBeforeOpeningMetadata() {
        try (var explorer = kafkaExplorer(ignored -> { throw new AssertionError("Unexpected metadata request"); })) {
            var credentialed = definition("KAFKA", "kafka://broker.example");
            assertEquals("CONNECTION_EXPLORER_KAFKA_SECURITY_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(credentialed, "local", null, null, null, null, 10)).getMessage());
            for (String endpoint : List.of("kafka://user:secret@broker.example", "kafka://broker.example/?transport=SSL",
                    "kafka://broker.example:0", "kafka://broker.example#fragment")) {
                assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", assertThrows(TaskService.Conflict.class,
                        () -> explorer.browse(anonymousKafka(endpoint), "local", null, null, null, null, 10)).getMessage());
            }
            var saved = anonymousKafka("kafka://broker.example");
            for (String scope : List.of("catalog", "schema", "table", "cursor", "limit")) {
                assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                        () -> explorer.browse(saved, "local", scope.equals("catalog") ? "db" : null,
                                scope.equals("schema") ? "schema" : null, scope.equals("table") ? "topic" : null,
                                scope.equals("cursor") ? "invalid\nname" : null, scope.equals("limit") ? 51 : 10)).getMessage());
            }
            assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.preview(saved, "local", null, null, "topic", 1)).getMessage());
        }
    }

    @Test void kafkaBoundsTheNamespaceAndDoesNotReturnBrokerErrorContents() {
        var saved = anonymousKafka("kafka://broker.example");
        try (var explorer = kafkaExplorer(ignored -> java.util.Collections.nCopies(1025, topic("event", false)))) {
            assertEquals("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(saved, "local", null, null, null, null, 50)).getMessage());
        }
        try (var explorer = kafkaExplorer(ignored -> {
            throw new java.util.concurrent.ExecutionException(new TopicAuthorizationException("private broker detail"));
        })) {
            var denied = assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(saved, "local", null, null, null, null, 10));
            assertEquals("CONNECTION_EXPLORER_FORBIDDEN", denied.getMessage());
            assertNull(denied.getCause());
        }
    }

    @FunctionalInterface
    private interface KafkaTopicListing {
        java.util.Collection<CatalogResource> list(String endpoint) throws Exception;
    }

    private static ConnectionExplorer kafkaExplorer(KafkaTopicListing kafka) {
        return new ConnectionExplorer(ignored -> { throw new AssertionError("Kafka is not JDBC"); },
                (provider, login, page) -> { throw new AssertionError("Kafka has no Redis catalog"); },
                (product, endpoint) -> kafka.list(endpoint));
    }

    private static ConnectionRegistry.Definition anonymousKafka(String endpoint) {
        return new ConnectionRegistry.Definition("kafka-1", "revision-1", "Kafka", "KAFKA", endpoint,
                "", null, "", "", null);
    }

    private static CatalogResource topic(String name, boolean internal) {
        return new CatalogResource(name, internal);
    }

    @Test void redisStreamsArePagedOnlyAfterTheSavedRoleCanReadEachKey() {
        var redis = new RedisFixture(cursor -> cursor.equals("0")
                ? new ScanResult<>("36", List.of("hidden", "streams:two", "deleted", "name with spaces", "write.only"))
                : new ScanResult<>("0", List.of("streams:one", "streams:two")));
        var saved = definition("REDIS_STREAMS", "rediss://cache.example/3");
        try (var explorer = new ConnectionExplorer(ignored -> { throw new AssertionError("Redis is not JDBC"); },
                (provider, login, scope) -> RedisStreamCatalog.browse(login, scope, observed -> {
                    assertEquals(ConnectionRegistry.messageLogin(saved), observed);
                    return redis;
                }))) {
            assertEquals("LOCAL_REDIS_STREAMS", ConnectionExplorer.capability("REDIS_STREAMS"));
            var first = explorer.browse(saved, "worker-b", null, null, null, null, 1);
            assertEquals(ConnectionExplorer.Kind.STREAM, first.kind());
            assertEquals(List.of("streams:one"), names(first));
            assertEquals("streams:one", first.next());
            assertEquals(saved.revision(), first.revision());
            assertEquals("worker-b", first.nodeId());
            assertDoesNotThrow(() -> Instant.parse(first.observedAt()));
            var next = explorer.browse(saved, "worker-b", null, null, null, first.next(), 1);
            assertEquals(List.of("streams:two"), names(next));
            assertNull(next.next());
            assertEquals(List.of("deleted", "hidden", "streams:one", "streams:two", "streams:two", "write.only"), redis.keyReads);
            assertEquals(2, redis.closed);
        }
    }

    @Test void redisRejectsUnexpectedScopeAndNeverOffersPayloadPreview() {
        var saved = definition("REDIS_STREAMS", "redis://cache.example/0");
        try (var explorer = new ConnectionExplorer(ignored -> { throw new AssertionError("This request cannot open JDBC"); },
                (provider, login, page) -> { throw new AssertionError("This request cannot open Redis"); })) {
            for (var scope : List.of("database", "schema", "table", "cursor", "page")) {
                assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                        () -> explorer.browse(saved, "local", scope.equals("database") ? "0" : null,
                                scope.equals("schema") ? "scope" : null, scope.equals("table") ? "stream" : null,
                                scope.equals("cursor") ? "hidden\nstream" : null, scope.equals("page") ? 51 : 10)).getMessage());
            }
            assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.preview(saved, "local", null, null, "stream", 1)).getMessage());
        }
    }

    @Test void redisBoundsDiscoveryAndRejectsClusterOrUnknownCommandPermissions() {
        var oversized = new RedisFixture(ignored -> new ScanResult<>("0", java.util.Collections.nCopies(513, "stream")));
        var incomplete = new RedisFixture(ignored -> new ScanResult<>("1", List.of()));
        var cluster = new RedisFixture(ignored -> { throw new AssertionError("Cluster must not be scanned"); });
        cluster.topology = "# Cluster\r\ncluster_enabled:1\r\n";
        var prohibited = new RedisFixture(ignored -> new ScanResult<>("0", List.of("stream")));
        prohibited.readFailure = "NOPERM User cannot run XRANGE on private-key";
        for (var test : List.of(oversized, incomplete, cluster, prohibited)) {
            String expected = test == cluster ? "PROFILE_MISMATCH" : test == prohibited ? "FORBIDDEN" : "NAMESPACE_TOO_LARGE";
            try (var explorer = new ConnectionExplorer(ignored -> { throw new AssertionError("Redis is not JDBC"); },
                    (provider, login, page) -> RedisStreamCatalog.browse(login, page, ignored -> test))) {
                var rejected = assertThrows(TaskService.Conflict.class, () -> explorer.browse(
                        definition("REDIS_STREAMS", "redis://cache.example"), "local", null, null, null, null, 50));
                assertEquals("CONNECTION_EXPLORER_" + expected, rejected.getMessage());
                assertNull(rejected.getCause());
            }
            assertEquals(test == prohibited ? List.of("stream") : List.of(), test.keyReads);
            assertEquals(1, test.closed);
        }
        assertEquals(32, incomplete.scans);
        for (String endpoint : List.of("redis://login:secret@cache.example/0", "rediss://cache.example/0?ssl=false",
                "redis://cache.example/0#fragment", "redis://cache.example/database", "redis://cache.example:0/0")) {
            assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", assertThrows(MessageSourceProvider.CatalogFailure.class,
                    () -> RedisStreamCatalog.connect(ConnectionRegistry.messageLogin(definition("REDIS_STREAMS", endpoint)))).getMessage());
        }
    }

    private static final class RedisFixture extends Jedis {
        private final Function<String, ScanResult<String>> response;
        private final List<String> keyReads = new ArrayList<>();
        private String topology = "# Cluster\r\ncluster_enabled:0\r\n";
        private String readFailure;
        private int scans;
        private int closed;

        private RedisFixture(Function<String, ScanResult<String>> response) { this.response = response; }

        @Override public String info(String section) {
            assertEquals("cluster", section);
            return topology;
        }

        @Override public ScanResult<String> scan(String cursor, ScanParams params, String type) {
            assertEquals("stream", type);
            scans++;
            return response.apply(cursor);
        }

        @Override public List<StreamEntry> xrange(String key, String start, String end, int count) {
            assertEquals(List.of("+", "-"), List.of(start, end));
            assertEquals(1, count);
            keyReads.add(key);
            if (readFailure != null) throw new JedisDataException(readFailure);
            if (key.equals("hidden")) throw new JedisDataException("NOPERM No permissions to access a key");
            if (key.equals("write.only")) throw new JedisDataException("NOPERM this user has no permissions to access one of the keys used as arguments");
            return List.of();
        }

        @Override public String type(String key) {
            if (key.equals("hidden") || key.equals("write.only")) throw new AssertionError("Read access was denied");
            return key.equals("deleted") ? "none" : "stream";
        }

        @Override public void close() { closed++; }
    }

    @Test void mysqlWithoutDefaultCatalogUsesBoundedCatalogAndOrdinalPages() {
        var database = new Database(null);
        database.rows(row("app", null, null), row("other", null, null));
        database.rows(row("line_%", "BASE TABLE", null));
        database.rows(row("second", "int", 4), row("third", "date", 7));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = definition("MYSQL", "jdbc:mysql://database.example:3306");
            var catalogs = explorer.browse(definition, "node-a", null, null, null, null, 1);
            assertEquals(ConnectionExplorer.Kind.CATALOG, catalogs.kind());
            assertEquals(List.of("app"), names(catalogs));
            assertEquals("app", catalogs.next());
            assertEquals("node-a", catalogs.nodeId());
            assertEquals(definition.revision(), catalogs.revision());
            assertDoesNotThrow(() -> Instant.parse(catalogs.observedAt()));

            var tables = explorer.browse(definition, "node-a", "app", null, null, "first", 5);
            assertEquals(ConnectionExplorer.Kind.TABLE, tables.kind());
            assertEquals(List.of("line_%"), names(tables));
            assertNull(tables.next());

            var columns = explorer.browse(definition, "node-a", "app", null, "line_%", "2", 1);
            assertEquals(ConnectionExplorer.Kind.COLUMN, columns.kind());
            assertEquals(List.of(new ConnectionExplorer.Item("second", "int", 4)), columns.items());
            assertEquals("4", columns.next());
            assertEquals(3, database.rollbacks);
        }
        assertEquals(0, database.catalogReads);
        assertEquals(List.of(), database.queries.get(0).parameters);
        assertTrue(database.queries.get(0).sql.contains("information_schema.schemata"));
        assertEquals(List.of("app", "first"), database.queries.get(1).parameters);
        assertTrue(database.queries.get(1).sql.contains("CAST(table_name AS BINARY) > CAST(? AS BINARY)"));
        assertEquals(List.of("app", "line_%", 2), database.queries.get(2).parameters);
        assertTrue(database.queries.get(2).sql.endsWith("ORDER BY ordinal_position LIMIT 2"));
        assertEquals(2, database.queries.get(2).maxRows);
        assertEquals(List.of("START TRANSACTION READ ONLY", "START TRANSACTION READ ONLY", "START TRANSACTION READ ONLY"),
                database.transactions);
    }

    @Test void oceanBaseUsesNativeTenantIdentityAndKeepsMySqlCatalogsAndReadOnlyBounds() {
        var database = new Database(null);
        database.rows(oceanBaseIdentity());
        database.rows(row("tenant_store", null, null), row("tenant_work", null, null));
        database.rows(oceanBaseIdentity());
        database.rows(row("table`%_界", "BASE TABLE", null));
        database.rows(row("value`", "varchar", 1), row("payload", "blob", 2));
        database.rows(row("🧭".repeat(257), "unused"), row("next", null));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = oceanBaseDefinition();
            assertTrue(ConnectionExplorer.supports(definition.product()));
            var catalogs = explorer.browse(definition, "local", null, null, null, null, 1);
            assertEquals(ConnectionExplorer.Kind.CATALOG, catalogs.kind());
            assertEquals(List.of("tenant_store"), names(catalogs));
            assertEquals("tenant_store", catalogs.next());
            var preview = explorer.preview(definition, "local", "tenant_store", null, "table`%_界", 1);
            assertEquals(List.of("value`", "payload"), preview.columns());
            assertEquals(List.of(List.of("🧭".repeat(256), "[value omitted]")), preview.rows());
            assertTrue(preview.truncated());
        }
        assertEquals(0, database.catalogReads);
        assertEquals(2, database.rollbacks);
        assertEquals(List.of("SET ob_read_consistency='STRONG'", "START TRANSACTION READ ONLY",
                "SET ob_read_consistency='STRONG'", "START TRANSACTION READ ONLY"), database.transactions);
        assertTrue(database.queries.getFirst().sql.contains("@@ob_compatibility_mode,effective_tenant_id()"));
        assertTrue(database.queries.get(1).sql.endsWith("ORDER BY CAST(schema_name AS BINARY) LIMIT 2"));
        var columns = database.queries.get(4);
        assertEquals(List.of("tenant_store", "table`%_界"), columns.parameters);
        assertTrue(columns.sql.contains("FIND_IN_SET('select', LOWER(privileges)) > 0"));
        assertTrue(columns.sql.contains("generation_expression = ''"));
        var data = database.queries.get(5);
        assertTrue(data.sql.contains("LEFT(CAST(`value``` AS CHAR CHARACTER SET utf8mb4), 257)"));
        assertTrue(data.sql.endsWith("FROM `tenant_store`.`table``%_界` LIMIT 2"));
    }

    @Test void oceanBaseRefusesMySqlLookalikesOracleModeAndSystemTenantsBeforeCatalogReads() {
        for (var identity : List.of(row("MySQL 8.4", "MYSQL", 1001L), row("OceanBase 4.3.5", "ORACLE", 1001L),
                row("OceanBase 4.3.5", "MYSQL", 1L))) {
            var database = new Database(null);
            database.rows(identity);
            try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
                var rejected = assertThrows(TaskService.Conflict.class, () ->
                        explorer.browse(oceanBaseDefinition(), "local", null, null, null, null, 1));
                assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", rejected.getMessage());
                assertNull(rejected.getCause());
            }
            assertEquals(1, database.queries.size());
            assertTrue(database.transactions.isEmpty());
        }
        try (var mysql = new ConnectionExplorer(ignored -> { throw new SQLException("private", "HY000", 1193); })) {
            assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", assertThrows(TaskService.Conflict.class,
                    () -> mysql.browse(oceanBaseDefinition(), "local", null, null, null, null, 1)).getMessage());
        }
    }

    @Test void oceanBaseRefusesPreviewsWithoutAnAuthorizedSupportedBaseColumn() {
        var database = new Database(null);
        database.rows(oceanBaseIdentity());
        database.rows(row("view_example", "VIEW", null));
        database.rows(oceanBaseIdentity());
        database.rows(row("unreadable", "BASE TABLE", null));
        database.rows();
        database.rows(oceanBaseIdentity());
        database.rows(row("binary_example", "BASE TABLE", null));
        database.rows(row("payload", "blob", 1));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            for (String table : List.of("view_example", "unreadable", "binary_example")) {
                assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                        () -> explorer.preview(oceanBaseDefinition(), "local", "tenant_store", null, table, 1)).getMessage());
            }
        }
        assertEquals(8, database.queries.size());
        assertTrue(database.queries.stream().noneMatch(query -> query.sql.contains("FROM `tenant_store`.")));
    }

    @Test void postgresOnlyExposesTheConnectedCatalogAndKeepsMetadataParametersLiteral() {
        var database = new Database("reporting");
        database.rows(row("Sales_%", null, null));
        database.rows(row("June", "VIEW", null));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = definition("POSTGRESQL", "jdbc:postgresql://database.example:5432/reporting");
            assertEquals(List.of("reporting"), names(explorer.browse(definition, "local", null, null, null, null, 10)));
            var other = assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(definition, "local", "other", null, null, null, 10));
            assertEquals("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE", other.getMessage());
            assertEquals(List.of("Sales_%"), names(explorer.browse(definition, "local", "reporting", null, null, null, 10)));
            assertEquals(List.of("June"), names(explorer.browse(definition, "local", "reporting", "Sales_%", null, null, 10)));
        }
        assertEquals(2, database.queries.size());
        assertEquals(List.of("Sales_%"), database.queries.get(1).parameters);
        assertTrue(database.queries.get(1).sql.contains("COLLATE \"C\""));
        assertFalse(database.queries.get(1).sql.contains("Sales_%"));
    }

    @Test void openGaussVerifiesNativeIdentityAndUsesReadOnlyDatabaseScopedPreview() {
        var database = new Database("driver-default");
        String schema = "Sales_%";
        String table = "quarter\"sales";
        database.rows(row("(openGauss 7.0.0-RC3)"));
        database.rows(row("reporting"));
        database.rows(row(table, "BASE TABLE", null));
        database.rows(row("report\"text", "text", 1), row("binary", "bytea", 2));
        database.rows(row("a".repeat(257), "omitted"), row("next", "omitted"));
        database.rows(row("(openGauss 7.0.0-RC3)"));
        database.rows(row("reporting"));
        database.rows(row(schema, null, null));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            assertTrue(ConnectionExplorer.supports("OPENGAUSS"));
            assertFalse(ConnectionExplorer.supports("GAUSS_POSTGRESQL"));
            var opened = definition("OPENGAUSS", "jdbc:postgresql://database.example:5432/reporting");
            var preview = explorer.preview(opened, "local", "reporting", schema, table, 1);
            assertEquals(List.of("report\"text", "binary"), preview.columns());
            assertEquals(List.of(List.of("a".repeat(256), "[value omitted]")), preview.rows());
            assertTrue(preview.truncated());
            assertEquals(List.of(schema), names(explorer.browse(opened, "local", "reporting", null, null, null, 1)));
        }
        assertEquals(0, database.catalogReads);
        assertEquals(List.of("SET TRANSACTION READ ONLY", "SET TRANSACTION READ ONLY"), database.transactions);
        assertEquals(2, database.rollbacks);
        assertEquals("SELECT pg_catalog.version()", database.queries.get(0).sql);
        assertEquals("SELECT pg_catalog.current_database()", database.queries.get(1).sql);
        assertEquals(List.of(schema, table), database.queries.get(3).parameters);
        assertTrue(database.queries.get(2).sql.contains("pg_catalog.has_schema_privilege(table_schema, 'USAGE')"));
        assertTrue(database.queries.get(3).sql.contains("pg_catalog.has_schema_privilege(table_schema, 'USAGE')"));
        assertTrue(database.queries.get(3).sql.contains("pg_catalog.has_column_privilege(pg_catalog.format('%I.%I'"));
        assertTrue(database.queries.get(4).sql.endsWith("FROM \"Sales_%\".\"quarter\"\"sales\" LIMIT 2"));
        assertTrue(database.queries.get(7).sql.contains("FROM pg_catalog.pg_namespace"));
        assertTrue(database.queries.get(7).sql.contains("pg_catalog.has_schema_privilege(oid, 'USAGE')"));
        assertEquals("5", ConnectionExplorer.timeoutProperties("OPENGAUSS").get("loginTimeout"));
    }

    @Test void openGaussRejectsOtherPostgresqlProtocolProductsBeforeCatalogRead() {
        var database = new Database("other");
        database.rows(row("PostgreSQL 17, unrelated private backend description"));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var rejected = assertThrows(TaskService.Conflict.class, () -> explorer.browse(
                    definition("OPENGAUSS", "jdbc:postgresql://database.example:5432/reporting"),
                    "local", null, null, null, null, 1));
            assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", rejected.getMessage());
            assertNull(rejected.getCause());
        }
        assertEquals(1, database.queries.size());
        assertEquals("SELECT pg_catalog.version()", database.queries.getFirst().sql);
    }

    @Test void huaweiCharacterProjectionKeepsLengthAndByteSemantics() {
        for (String type : List.of("character varying(8)", "varchar(8)", "varchar2(8)")) {
            var projected = OpenGaussCatalog.project(type, "varchar", "pg_catalog", "b", true);
            assertEquals("VARCHAR(8)", projected.type());
            assertEquals("CHECK_GAUSSDB_BYTE_LENGTH", projected.reason());
        }
        var national = OpenGaussCatalog.project("nvarchar2(8)", "nvarchar2", "pg_catalog", "b", true);
        assertEquals("VARCHAR(8)", national.type());
        assertEquals("MAPPED", national.status());
        assertEquals("TEXT", OpenGaussCatalog.project("clob", "clob", "pg_catalog", "b", true).type());
        assertEquals("text", OpenGaussCatalog.project("nvarchar2(8)", "nvarchar2", "pg_catalog", "b", false).type());
        assertEquals("UNMAPPED", OpenGaussCatalog.project("nvarchar2(8)", "nvarchar2", "custom", "d", true).status());
    }

    @Test void gaussBusinessSchemasAreFilteredBeforeThePageLimitAndUseAVisibleCursor() {
        var database = new Database("driver-default");
        for (int i = 0; i < 3; i++) {
            database.rows(row("gaussdb (GaussDB Kernel 8.x)"));
            database.rows(row(1L, 2L, 1L));
            database.rows(row("reporting"));
            if (i == 0) database.rows(row("bdp_hub", null, null), row("ecosystem", null, null), row("irp_adapter", null, null));
            if (i == 1) database.rows(row("irp_adapter", null, null));
            if (i == 2) database.rows(row("bdp_hub", null, null), row("dbe_lob", null, null));
        }
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var saved = definition("GAUSSDB", "jdbc:postgresql://cn.example:5432/reporting");
            var first = explorer.catalog(saved, "local",
                    new ConnectionExplorer.BrowseSelection("reporting", null, null, null, 2, null, true));
            assertEquals(List.of("bdp_hub", "ecosystem"), names(first));
            assertEquals("ecosystem", first.next());
            var second = explorer.catalog(saved, "local",
                    new ConnectionExplorer.BrowseSelection("reporting", null, null, first.next(), 2, null, true));
            assertEquals(List.of("irp_adapter"), names(second));
            assertNull(second.next());
            assertEquals(List.of("bdp_hub", "dbe_lob"), names(explorer.browse(saved, "local", "reporting", null, null, null, 2)));
        }
        var queries = database.queries.stream().filter(query -> query.sql.contains("FROM pg_catalog.pg_namespace")).toList();
        var filtered = queries.getFirst();
        assertTrue(filtered.sql.indexOf(" NOT IN (") < filtered.sql.indexOf(" ORDER BY "));
        assertTrue(filtered.sql.contains("pg_catalog.has_schema_privilege"));
        assertTrue(filtered.sql.contains("<> 'pg_temp_'"));
        assertTrue(filtered.sql.contains("<> 'pg_toast_temp_'"));
        assertTrue(filtered.parameters.containsAll(List.of("dbe_lob", "pg_catalog", "cstore")));
        assertEquals(3, filtered.maxRows);
        assertEquals("ecosystem", queries.get(1).parameters.getLast());
        assertFalse(queries.getLast().sql.contains(" NOT IN ("));
    }

    @Test void distributedGaussRejectsUnconfirmedNodesAndKeepsPreviewDisabled() {
        var database = new Database("driver-default");
        database.rows(row("gaussdb (GaussDB Kernel 8.x)"));
        database.rows(row(1L, 2L, 1L));
        database.rows(row("(openGauss 7.0.0-RC3)"));
        database.rows(row("gaussdb (GaussDB Kernel 8.x)"));
        database.rows(row(1L, 2L, 0L));
        database.rows();
        database.rows(row("gaussdb (GaussDB Kernel 8.x)"));
        database.rows(row(1L, 2L, 1L));
        database.rows(row("reporting"));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var saved = definition("GAUSSDB", "jdbc:postgresql://cn.example:5432/reporting");
            assertEquals("LOCAL_GAUSSDB", ConnectionExplorer.capability(saved.product()));
            assertTrue(ConnectionExplorer.previewSupported(saved.product()));
            assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.preview(saved, "local", "reporting", "sales", "orders", 1)).getMessage());
            for (int i = 0; i < 2; i++) {
                assertEquals("CONNECTION_EXPLORER_PROFILE_MISMATCH", assertThrows(TaskService.Conflict.class,
                        () -> explorer.browse(saved, "local", null, null, null, null, 3)).getMessage());
            }
            assertEquals(List.of("reporting"), names(explorer.browse(saved, "local", null, null, null, null, 3)));
        }
        assertEquals(0, database.catalogReads);
        assertEquals(List.of("SET TRANSACTION READ ONLY", "SET TRANSACTION READ ONLY"), database.transactions);
        assertEquals(1, database.rollbacks);
        assertEquals(9, database.queries.size());
        assertTrue(database.queries.get(4).sql.contains("pg_catalog.pgxc_node"));
        assertEquals("SELECT pg_catalog.current_database()", database.queries.getLast().sql);
    }

    @Test void oracleCatalogIsTheObservedContainerAndTablePagingUsesTheScopedDictionary() {
        var database = new Database(null);
        database.rows(row("APP_PDB"));
        database.rows(row("APP_PDB"));
        database.rows(row("APP", null, null));
        database.rows(row("APP_PDB"));
        database.rows(row("ORDERS", "TABLE", null));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = definition("ORACLE", "jdbc:oracle:thin:@//database.example:1521/app_service");
            assertEquals(List.of("APP_PDB"), names(explorer.browse(definition, "node-a", null, null, null, null, 10)));
            assertEquals(List.of("APP"), names(explorer.browse(definition, "node-a", "APP_PDB", null, null, null, 10)));
            assertEquals(List.of("ORDERS"), names(explorer.browse(definition, "node-a", "APP_PDB", "APP", null, null, 10)));
        }
        assertEquals(0, database.catalogReads);
        assertTrue(database.queries.get(0).sql.contains("SYS_CONTEXT('USERENV','CON_NAME')"));
        assertTrue(database.queries.get(4).sql.contains("all_objects"));
        assertTrue(database.queries.get(4).sql.endsWith("FETCH FIRST 11 ROWS ONLY"));
        assertEquals(List.of("APP"), database.queries.get(4).parameters);
    }

    @Test void sqlServerOnlyUsesTheCurrentDatabaseAndPagesNativeMetadataByExactUnicodeNames() {
        var database = new Database("driver-default");
        database.rows(row("Sales"));
        database.rows(row("Sales"));
        database.rows(row("Sales"));
        database.rows(row("Léger]", null, null));
        database.rows(row("Sales"));
        database.rows(row("line_%", "TABLE", null), row("view]", "VIEW", null));
        database.rows(row("Sales"));
        database.rows(row("line_number", "nvarchar", 4), row("ignored", "int", 9));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = sqlServerDefinition();
            assertTrue(ConnectionExplorer.supports(definition.product()));
            assertEquals(List.of("Sales"), names(explorer.browse(definition, "local", null, null, null, null, 5)));
            assertEquals("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(definition, "local", "sales", null, null, null, 5)).getMessage());
            assertEquals(List.of("Léger]"), names(explorer.browse(definition, "local", "Sales", null, null, null, 5)));
            var tables = explorer.browse(definition, "local", "Sales", "Léger]", null, "First%", 1);
            assertEquals(List.of(new ConnectionExplorer.Item("line_%", "TABLE", null)), tables.items());
            assertEquals("line_%", tables.next());
            var columns = explorer.browse(definition, "local", "Sales", "Léger]", "line_%", "2", 1);
            assertEquals(List.of(new ConnectionExplorer.Item("line_number", "nvarchar", 4)), columns.items());
            assertEquals("4", columns.next());
        }
        assertEquals(0, database.catalogReads);
        assertEquals(7000, database.networkTimeout);
        assertEquals(4, database.rollbacks);
        assertTrue(database.transactions.isEmpty());
        assertEquals("SELECT DB_NAME()", database.queries.getFirst().sql);
        assertTrue(database.queries.get(3).sql.contains("HAS_PERMS_BY_NAME(QUOTENAME(s.name), 'SCHEMA', 'ANY') = 1"));
        var tables = database.queries.get(5);
        assertTrue(tables.sql.startsWith("SELECT TOP (2)"));
        assertTrue(tables.sql.contains("o.type IN ('U', 'V') AND o.is_ms_shipped = 0"));
        assertTrue(tables.sql.contains("CONVERT(varbinary(256), o.name) > CONVERT(varbinary(256), ?)"));
        assertEquals(List.of("Léger]", "First%"), tables.parameters);
        assertEquals(List.of("setNString", "setNString"), tables.parameterMethods);
        var columns = database.queries.get(7);
        assertTrue(columns.sql.contains("JOIN sys.columns AS c"));
        assertTrue(columns.sql.endsWith("ORDER BY c.column_id"));
        assertEquals(List.of("Léger]", "line_%", 2), columns.parameters);
        assertEquals(List.of("setNString", "setNString", "setObject"), columns.parameterMethods);
    }

    @Test void sqlServerPreviewUsesSelectGrantsAndQuotesNamesWithinBoundedBaseTableRead() {
        var database = new Database(null);
        String schema = "App]Data";
        String table = "records]; DROP TABLE ledger; --";
        database.rows(row("Sales"));
        database.rows(row(table, "TABLE", null));
        database.rows(row("🧭]Text", "nvarchar", 1), row("encrypted", null, 4), row("nullable", "int", 6));
        database.rows(row("🧭".repeat(257), "ignored", null), row("next", null, "1"));
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var preview = explorer.preview(sqlServerDefinition(), "local", "Sales", schema, table, 1);
            assertEquals(List.of("🧭]Text", "encrypted", "nullable"), preview.columns());
            assertEquals(List.of(Arrays.asList("🧭".repeat(256), "[value omitted]", null)), preview.rows());
            assertTrue(preview.truncated());
        }
        var metadata = database.queries.get(2);
        assertEquals(List.of(schema, table), metadata.parameters);
        assertTrue(metadata.sql.contains("c.is_hidden = 0"));
        assertTrue(metadata.sql.contains("o.type = 'U' AND c.is_computed = 0"));
        assertTrue(metadata.sql.contains("DATALENGTH(QUOTENAME(s.name) + N'.' + QUOTENAME(o.name)) <= 256"));
        assertTrue(metadata.sql.contains("HAS_PERMS_BY_NAME(QUOTENAME(s.name) + N'.' + QUOTENAME(o.name), 'OBJECT', 'SELECT', CASE"));
        assertTrue(metadata.sql.contains("OR CHARINDEX(N']', c.name) > 0"));
        assertTrue(metadata.sql.contains("THEN QUOTENAME(c.name) ELSE c.name END) <= 256"));
        assertTrue(metadata.sql.contains("THEN QUOTENAME(c.name) ELSE c.name END, 'COLUMN') = 1"));
        assertTrue(metadata.sql.contains("t.is_user_defined = 0 AND t.is_assembly_type = 0 AND c.encryption_type IS NULL"));
        var query = database.queries.get(3);
        assertTrue(query.sql.startsWith("SELECT TOP (2) LEFT(CONVERT(nvarchar(max), [🧭]]Text]), 513)"));
        assertTrue(query.sql.contains("NULL AS preview_1"));
        assertTrue(query.sql.endsWith("FROM [App]]Data].[records]]; DROP TABLE ledger; --]"));
        assertEquals(5, query.timeout);
        assertEquals(2, query.maxRows);
    }

    @Test void sqlServerPreviewFailsClosedForViewsAndWhenNoAllowedColumnCanBeEstablished() {
        var database = new Database(null);
        database.rows(row("Sales"));
        database.rows(row("expensive_view", "VIEW", null));
        database.rows(row("Sales"));
        database.rows(row("no_select", "TABLE", null));
        database.rows();
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var definition = sqlServerDefinition();
            assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.preview(definition, "local", "Sales", "dbo", "expensive_view", 2)).getMessage());
            assertEquals("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.preview(definition, "local", "Sales", "dbo", "no_select", 2)).getMessage());
            assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> explorer.preview(definition, "local", "Sales", "dbo", "a".repeat(129), 1)).getMessage());
        }
        assertEquals(5, database.queries.size());
        assertTrue(database.queries.stream().noneMatch(query -> query.sql.contains("FROM [dbo].")));

        try (var denied = new ConnectionExplorer(ignored -> { throw new SQLException("private credential", "S0001", 229); })) {
            assertEquals("CONNECTION_EXPLORER_FORBIDDEN", assertThrows(TaskService.Conflict.class,
                    () -> denied.browse(sqlServerDefinition(), "local", null, null, null, null, 5)).getMessage());
        }
    }

    @Test void previewQuotesIdentifiersAndBoundsRowsColumnsAndCellText() {
        var database = new Database(null);
        String schema = "app`db";
        String table = "line`; DELETE FROM ledger; --";
        database.rows(row(table, "BASE TABLE", null));
        var columns = new ArrayList<List<Object>>();
        columns.add(row("big`text", "text", 1));
        columns.add(row("nullable", "int", 2));
        columns.add(row("payload", "blob", 3));
        for (int position = 4; position <= 34; position++) columns.add(row("col" + position, "int", position));
        database.results.add(columns);
        var values = new ArrayList<Object>();
        values.add("🧭".repeat(257));
        values.add(null);
        values.add("large payload placeholder");
        for (int position = 4; position <= 32; position++) values.add("0");
        database.rows(values, values);
        try (var explorer = new ConnectionExplorer(ignored -> database.open())) {
            var preview = explorer.preview(definition("MYSQL", "jdbc:mysql://database.example:3306"),
                    "node-a", schema, null, table, 1);
            assertEquals(32, preview.columns().size());
            assertEquals(List.of("big`text", "nullable", "payload"), preview.columns().subList(0, 3));
            assertEquals(1, preview.rows().size());
            assertEquals(Arrays.asList("🧭".repeat(256), null, "[value omitted]"), preview.rows().getFirst().subList(0, 3));
            assertTrue(preview.truncated());
        }
        assertEquals(List.of(schema, table), database.queries.get(0).parameters);
        assertEquals(List.of(schema, table), database.queries.get(1).parameters);
        assertTrue(database.queries.get(1).sql.contains("FIND_IN_SET('select', privileges) > 0"));
        assertEquals(33, database.queries.get(1).maxRows);
        var preview = database.queries.get(2);
        assertTrue(preview.sql.contains("LEFT(CAST(`big``text` AS CHAR CHARACTER SET utf8mb4), 257)"));
        assertTrue(preview.sql.contains("NULL AS preview_2"));
        assertFalse(preview.sql.contains("col33"));
        assertTrue(preview.sql.endsWith("FROM `app``db`.`line``; DELETE FROM ledger; --` LIMIT 2"));
        assertEquals(5, preview.timeout);
        assertEquals(2, preview.maxRows);
    }

    @Test void explorerRejectsInvalidScopesAndHidesDriverText() {
        try (var explorer = new ConnectionExplorer(ignored -> {
            throw new SQLException("jdbc:postgresql://private.host authorization failed: private-credential", "28000");
        })) {
            var postgres = definition("POSTGRESQL", "jdbc:postgresql://private.host:5432/main");
            assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> explorer.preview(postgres, "local", "main", null, "orders", 20)).getMessage());
            assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> explorer.browse(postgres, "local", "main", "public", "orders", "not-an-ordinal", 20)).getMessage());
            assertEquals("CONNECTION_EXPLORER_SELECTION_INVALID", assertThrows(IllegalArgumentException.class,
                    () -> explorer.preview(postgres, "local", "main", "public", "orders", 21)).getMessage());
            assertEquals("CONNECTION_EXPLORER_UNAVAILABLE", assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(definition("PULSAR", "pulsar://host:6650"), "local", null, null, null, null, 20)).getMessage());
            var rejected = assertThrows(TaskService.Conflict.class,
                    () -> explorer.browse(postgres, "local", null, null, null, null, 20));
            assertEquals("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED", rejected.getMessage());
            assertNull(rejected.getCause());
        }
    }

    private static List<String> names(ConnectionExplorer.Page page) {
        return page.items().stream().map(ConnectionExplorer.Item::name).toList();
    }

    private static ConnectionRegistry.Definition definition(String product, String endpoint) {
        return new ConnectionRegistry.Definition("reports", "revision-1", "Reports", product, endpoint,
                "reader", "private-credential", "", "", null);
    }

    private static ConnectionRegistry.Definition sqlServerDefinition() {
        return definition("SQLSERVER", "jdbc:sqlserver://db.example:1433;databaseName=Sales;sendStringParametersAsUnicode=false");
    }

    private static ConnectionRegistry.Definition oceanBaseDefinition() {
        return definition("OCEANBASE", "jdbc:mysql://ocean.example:2881");
    }

    private static List<Object> oceanBaseIdentity() {
        return row("5.7.25-OceanBase_CE-v4.3.5.6", "MYSQL", 1001L);
    }

    private static List<Object> row(Object... cells) {
        return Arrays.asList(cells);
    }

    private static final class Query {
        final String sql;
        final List<Object> parameters = new ArrayList<>();
        final List<String> parameterMethods = new ArrayList<>();
        int maxRows;
        int timeout;

        Query(String sql) {
            this.sql = sql;
        }
    }

    private static final class Database {
        final String catalog;
        final ArrayDeque<List<List<Object>>> results = new ArrayDeque<>();
        final List<Query> queries = new ArrayList<>();
        final List<String> transactions = new ArrayList<>();
        int rollbacks;
        int catalogReads;
        int networkTimeout;

        Database(String catalog) {
            this.catalog = catalog;
        }

        @SafeVarargs final void rows(List<Object>... rows) {
            results.add(Arrays.asList(rows));
        }

        Connection open() {
            return proxy(Connection.class, (method, args) -> switch (method) {
                case "getCatalog" -> {
                    catalogReads++;
                    yield catalog;
                }
                case "prepareStatement" -> statement((String) args[0]);
                case "createStatement" -> statement(null);
                case "setNetworkTimeout" -> {
                    networkTimeout = (Integer) args[1];
                    yield null;
                }
                case "getNetworkTimeout" -> networkTimeout;
                case "setAutoCommit", "close" -> null;
                case "rollback" -> {
                    rollbacks++;
                    yield null;
                }
                default -> throw new UnsupportedOperationException(method);
            });
        }

        private PreparedStatement statement(String sql) {
            var query = new Query(sql);
            return proxy(PreparedStatement.class, (method, args) -> switch (method) {
                case "setMaxRows" -> {
                    query.maxRows = (Integer) args[0];
                    yield null;
                }
                case "setQueryTimeout" -> {
                    query.timeout = (Integer) args[0];
                    yield null;
                }
                case "setObject", "setNString" -> {
                    query.parameters.add((Integer) args[0] - 1, args[1]);
                    query.parameterMethods.add(method);
                    yield null;
                }
                case "execute" -> {
                    transactions.add(sql == null ? (String) args[0] : sql);
                    yield false;
                }
                case "executeQuery" -> {
                    if (sql == null) {
                        var direct = new Query((String) args[0]);
                        direct.timeout = query.timeout;
                        queries.add(direct);
                    } else {
                        queries.add(query);
                    }
                    yield result(results.removeFirst());
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(method);
            });
        }

        private static ResultSet result(List<List<Object>> rows) {
            return proxy(ResultSet.class, new Calls() {
                int current = -1;

                @Override public Object invoke(String method, Object[] args) {
                    return switch (method) {
                        case "next" -> ++current < rows.size();
                        case "getString", "getInt", "getLong" -> rows.get(current).get((Integer) args[0] - 1);
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method);
                    };
                }
            });
        }
    }

    @FunctionalInterface
    private interface Calls {
        Object invoke(String method, Object[] args);
    }

    private static <T> T proxy(Class<T> type, Calls calls) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (self, method, args) -> calls.invoke(method.getName(), args)));
    }
}
