package io.github.rivomesh.platform;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.BoundedSelect.Type.INTEGER;
import static io.github.rivomesh.platform.BoundedSelect.Type.TEXT;
import static io.github.rivomesh.platform.ConnectionQueryProfiles.State.ACTIVE;
import static io.github.rivomesh.platform.ConnectionQueryProfiles.State.STALE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ConnectionQueryProfilesTest {
    private static final String NODE = "controller-a";
    private static final String ENDPOINT = "jdbc:postgresql://db.example/reporting";
    private static final String SELECT = "SELECT id, secret FROM reports.sales";
    private static final String DEDICATED_PASSWORD = "fixture-query-password";
    private static final BoundedSelect.Table REPORT = new BoundedSelect.Table("reports", "sales");
    private static final Map<BoundedSelect.Table, Map<String, BoundedSelect.Column>> RULES = Map.of(REPORT, Map.of(
            "id", new BoundedSelect.Column(INTEGER, false),
            "secret", new BoundedSelect.Column(TEXT, true)));

    @TempDir Path directory;

    @Test void boundedProjectionKeepsLateKeysWithinTheCatalogBudget() {
        var columns = new java.util.LinkedHashMap<String,BoundedSelect.Column>();
        for (int i=1;i<=31;i++) columns.put("field"+i,new BoundedSelect.Column(TEXT,false));
        columns.put("id",new BoundedSelect.Column(INTEGER,false));
        var names = String.join(",",columns.keySet());
        var rules = Map.of(REPORT,Map.copyOf(columns));
        var result = BoundedSelect.parse("SELECT "+names+" FROM reports.sales",List.of(),10,rules);
        assertEquals("id",result.selections().getLast().name());
        assertThrows(ConnectionQuery.Failure.class,()->BoundedSelect.parse(
                "SELECT "+names+",extra FROM reports.sales",List.of(),10,rules));
        assertThrows(ConnectionQuery.Failure.class,()->BoundedSelect.parse(
                "SELECT id,extra FROM reports.sales",List.of(),10,rules));
    }

    private static ConnectionQueryProfiles.ReaderAccess readOnly(String id) {
        return new ConnectionQueryProfiles.ReaderAccess("viewer",null,
                AccountGrants.ResourceScope.selected(List.of(id)),AccountGrants.ResourceScope.EMPTY);
    }

    @Test void mysqlServerOnlyAddressUsesTheSavedDatabaseWithoutOverridingAnExplicitPath() throws Exception {
        try (var registry = registry()) {
            for (var id : List.of("server","explicit")) {
                var input = Model.JSON.createObjectNode().put("id",id).put("name",id).put("product","MYSQL")
                        .put("endpoint","jdbc:mysql://localhost:3306"+(id.equals("server") ? "" : "/inventory")+"?sslMode=REQUIRED")
                        .put("username","analyst").put("credential","fixture-only");
                input.putObject("roles").putObject("SOURCE").put("database","reports");
                String revision = registry.save(null,input).get("revision").toString();
                var address = ConnectionQueryProfiles.address(registry.jdbcBinding(id,revision));
                assertEquals(id.equals("server") ? "reports" : "inventory",address.database());
                assertEquals("REQUIRED",address.transport());
            }
        }
    }

    @Test void scopedReadUsesOnlyTheSelectedConnectionAndNeverFallsBackFromStaleRules() throws Exception {
        try (var registry = registry()) {
            var profiles = profiles(registry,NODE,null);
            var revision = create(registry,"reporting",ENDPOINT,"POSTGRESQL");
            create(registry,"other",ENDPOINT,"POSTGRESQL");
            var reader = readOnly("reporting");
            assertEquals(List.of("reporting"),profiles.readerPage("",20,reader,true,false).connections()
                    .stream().map(ConnectionQueryProfiles.Entry::id).toList());
            assertTrue(profiles.readerView("reporting",revision,reader).usesConnectionCredential());
            assertThrows(SecurityException.class,()->profiles.readerView("other",revision,reader));
            profiles.provision("reporting",revision,null,"reader",DEDICATED_PASSWORD,RULES);
            assertFalse(profiles.readerView("reporting",revision,reader).usesConnectionCredential());
            var next = registry.save("reporting",Model.JSON.createObjectNode().put("name","New name")
                    .put("endpoint",ENDPOINT).put("username","base").put("expectedRevision",revision)).get("revision").toString();
            assertThrows(TaskService.Conflict.class,()->profiles.readerView("reporting",next,reader));
            assertTrue(profiles.readerPage("",20,reader,true,false).connections().isEmpty());
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW10_PROFILES_NATIVE_PORT", matches = "[0-9]+")
    void readOnlyGrantWithSavedWriterCanReadManagementTablesButCannotWrite() throws Exception {
        String port = System.getenv("RIVOMESH_CW10_PROFILES_NATIVE_PORT");
        Path ca = Path.of(System.getenv("RIVOMESH_CW10_PROFILES_NATIVE_ROOT_CERT"));
        try (var registry = registry()) {
            var input = Model.JSON.createObjectNode().put("id","workspace").put("name","Workspace")
                    .put("product","POSTGRESQL").put("endpoint","jdbc:postgresql://localhost:"+port+"/reporting")
                    .put("username","cw10_admin").put("credential","cw10-local-fixture");
            input.putObject("roles");
            String revision = registry.save(null,input).get("revision").toString();
            var profiles = profiles(registry,NODE,ca);
            var reader = readOnly("workspace");
            var view = profiles.readerView("workspace",revision,reader);
            var scope = new ConnectionQuery.Scope("viewer",PlatformConfig.Role.VIEWER,"workspace",revision,NODE,view.profileRevision());
            assertTrue(profiles.catalog(scope,null).schemas().contains("sync_meta"));
            assertTrue(profiles.catalog(scope,"sync_meta").relations().stream().anyMatch(t->t.name().equals("checkpoint")));
            try (var query = new ConnectionQuery((requested,action)->requested.equals(scope),profiles::resolve,ignored->{})) {
                var result = query.execute(scope,UUID.randomUUID(),"SELECT id FROM sync_meta.checkpoint",List.of(),1);
                assertEquals("42",result.rows().getFirst().getFirst());
                assertThrows(ConnectionQuery.Failure.class,()->query.execute(scope,UUID.randomUUID(),
                        "DELETE FROM sync_meta.checkpoint",List.of(),1));
            }
        }
    }

    @Test void savedReadOptionsAreValidatedAndDoNotChangeOtherProfiles() {
        // URL validation is independent of the optional SQL Server runtime driver.
        var providers = java.util.ServiceLoader.load(io.github.rivomesh.api.RestrictedJdbcQueryProvider.class)
                .stream().map(java.util.ServiceLoader.Provider::get)
                .collect(java.util.stream.Collectors.toMap(p -> p.product(),p -> p));
        for (var fixture : List.of(
                List.of("POSTGRESQL", "jdbc:postgresql://db/app?sslmode=verify-full",
                        "&currentSchema=reporting&prepareThreshold=0&loginTimeout=3&tcpKeepAlive=true",
                        "&currentSchema=x", "&sslfactory=custom", "&sslmode=disable", "&prepareThreshold=x"),
                List.of("MYSQL", "jdbc:mysql://db/app?sslMode=VERIFY_IDENTITY",
                        "&useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai&rewriteBatchedStatements=true",
                        "&characterEncoding=utf8", "&allowMultiQueries=true", "&useSSL=false", "&serverTimezone=invalid"),
                List.of("SQLSERVER", "jdbc:sqlserver://db;databaseName=Sales;encrypt=true",
                        ";sendStringParametersAsUnicode=false", ";encrypt=false", ";databaseName=other",
                        ";sendStringParametersAsUnicode=true", ";user=other"))) {
            var provider = providers.get(fixture.get(0));
            assertNotNull(provider, fixture.get(0));
            var saved = fixture.get(1) + fixture.get(2);
            assertEquals(provider.address(fixture.get(1)),provider.savedAddress(saved));
            assertThrows(IllegalArgumentException.class,()->provider.address(saved));
            for (String invalid : fixture.subList(3, fixture.size()))
                assertThrows(IllegalArgumentException.class,()->provider.savedAddress(saved+invalid));
        }
        var sqlServer = providers.get("SQLSERVER");
        assertEquals(sqlServer.address("jdbc:sqlserver://db;databaseName=Sales;encrypt=true"),
                sqlServer.savedAddress("jdbc:sqlserver://db;encrypt=true;databaseName=Sales;"));
        assertThrows(IllegalArgumentException.class,()->sqlServer.savedAddress("jdbc:sqlserver://db;databaseName=master;"));
    }

    @Test void scopedReaderCanResolveGaussWizardConnection() throws Exception {
        try (var registry = registry()) {
            var input = Model.JSON.createObjectNode().put("id","gauss").put("name","Gauss")
                    .put("product","GAUSSDB").put("endpoint","jdbc:postgresql://a:8001,b:8002,c:8003/Reports-1"
                            + "?currentSchema=reporting&autoBalance=true&characterEncoding=utf8&allowEncodingChanges=true"
                            + "&prepareThreshold=0&connectTimeout=10&socketTimeout=30")
                    .put("username","1.User-admin").put("credential","local-fixture");
            input.putObject("roles");
            String revision = registry.save(null,input).get("revision").toString();
            var profiles = profiles(registry,NODE,null);
            var resource = new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"gauss");
            var owners = new TenantOwnership(List.of(new TenantOwnership.Assignment(resource,"default")));
            var empty = new AccountGrants.Effective(List.of());
            var tenant = new TenantDirectory.ConnectionAccess("default",owners,"viewer",empty,empty,
                    java.util.Set.of(),java.util.Set.of());
            var reader = new ConnectionQueryProfiles.ReaderAccess("viewer",null,
                    AccountGrants.ResourceScope.selected(List.of("gauss")),AccountGrants.ResourceScope.EMPTY,tenant);
            assertEquals(1,profiles.readerPage("",20,reader,true,false).connections().size());
            var view = profiles.readerView("gauss",revision,reader);
            assertTrue(view.usesConnectionCredential());
            assertNotNull(profiles.resolve(new ConnectionQuery.Scope("viewer",PlatformConfig.Role.VIEWER,
                    "gauss",revision,NODE,view.profileRevision())));
            registry.save("gauss",Model.JSON.createObjectNode().put("expectedRevision",revision)
                    .put("name","Gauss").put("username","1.User-admin").put("credential","local-fixture")
                    .put("endpoint","jdbc:postgresql://a:8001/Reports-1?options=unsupported"));
            var page = profiles.readerPage("",20,reader,true,false);
            assertTrue(page.connections().isEmpty());
            assertEquals("ENDPOINT",page.unavailable().getFirst().reason());
        }
    }

    @Test void gaussFailoverKeepsAllPeersAndRejectsInvalidAuthorities() {
        var provider = NativeQueryProfile.provider("GAUSSDB");
        var address = provider.address("jdbc:postgresql://a:8001,b:8002,c/db?connectTimeout=10&sslmode=verify-full&loginTimeout=5");
        assertEquals("a:8001,b:8002,c:5432",address.host()+":"+address.port());
        assertEquals("verify-full",address.transport());
        var saved = provider.address("jdbc:postgresql://a:8001,b:8002,c:8003/db"
                + "?currentSchema=reporting&autoBalance=true&characterEncoding=utf8&allowEncodingChanges=true");
        assertEquals(provider.address("jdbc:postgresql://a:8001,b:8002,c:8003/db"),saved);
        for (String option : List.of("currentSchema=public%26options=test","autoBalance=1","characterEncoding=other",
                "allowEncodingChanges=yes","currentSchema=a&currentSchema=b","sslmode=disable&sslmode=require","connectTimeout=1&connectTimeout=2",
                "socketTimeout=-1","prepareThreshold=x","options=test","sslmode=verify-full&user=other"))
            assertThrows(IllegalArgumentException.class,()->provider.address("jdbc:postgresql://a/db?" + option));
        for (String invalid : List.of("a,,b","a,b:0","a,b:65536","a,user@b","a,b%2fc"))
            assertThrows(IllegalArgumentException.class,()->provider.address("jdbc:postgresql://"+invalid+"/db"));
    }

    @Test void usesPrivateEncryptedStorageAndRestoresTheTypedProfileAfterRestart() throws Exception {
        Path ca = policyPath();
        String connectionRevision;
        ConnectionQueryProfiles.View saved;
        try (var registry = registry()) {
            connectionRevision = create(registry, "reporting", ENDPOINT, "POSTGRESQL");
            var profiles = profiles(registry, NODE, ca);
            assertNull(profiles.view("reporting", connectionRevision));
            saved = profiles.provision("reporting", connectionRevision, null, "reader", DEDICATED_PASSWORD, RULES);
            assertEquals(ACTIVE, saved.state());
            assertEquals(1, saved.tableCount());
            assertEquals(connectionRevision, saved.connectionRevision());
            assertEquals(NODE, saved.executor());
            var view = Model.JSON.writeValueAsString(saved);
            assertFalse(view.contains(DEDICATED_PASSWORD));
            assertFalse(view.contains("\"reader\""));
            assertFalse(view.contains("db.example"));

            Path file = profileDirectory().resolve("reporting.query-profile");
            assertTrue(Files.readString(file).startsWith("v1."));
            assertFalse(Files.readString(file).contains(DEDICATED_PASSWORD));
            if (Files.getFileStore(file).supportsFileAttributeView("posix")) {
                assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(file));
                assertEquals(PosixFilePermissions.fromString("rw-------"),
                        Files.getPosixFilePermissions(profileDirectory().resolve("query-profile.key")));
            }
        }
        try (var registry = registry()) {
            var restored = profiles(registry, NODE, ca);
            assertEquals(saved, restored.view("reporting", connectionRevision));
            var profile = assertInstanceOf(ConnectionQuery.JdbcProfile.class, restored.resolve(scope("reporting", connectionRevision, NODE)));
            assertNotNull(profile);
            assertTrue(profile.sql(profile.parse(SELECT, List.of(), 1)).contains("NULL::pg_catalog.text"));
            assertThrows(ConnectionQuery.Failure.class,
                    () -> profile.parse(SELECT + " WHERE secret = ?", List.of("hidden"), 1));
            assertNull(restored.resolve(scope("reporting", connectionRevision, "controller-b")));
        }
    }

    @Test void rejectsStaleConnectionRevisionsAndRequiresExplicitProfileRotationAndRevocation() throws Exception {
        Path ca = policyPath();
        try (var registry = registry()) {
            String initial = create(registry, "reporting", ENDPOINT, "POSTGRESQL");
            var profiles = profiles(registry, NODE, ca);
            var first = profiles.provision("reporting", initial, null, "reader", DEDICATED_PASSWORD, RULES);
            var alreadyResolved = assertInstanceOf(ConnectionQuery.JdbcProfile.class, profiles.resolve(scope("reporting", initial, NODE)));
            assertNotNull(alreadyResolved);
            String latest = registry.save("reporting", Model.JSON.createObjectNode()
                    .put("name", "Display name changed").put("endpoint", ENDPOINT)
                    .put("username", "base").put("expectedRevision", initial)).get("revision").toString();

            assertNull(profiles.resolve(scope("reporting", initial, NODE)));
            assertNull(profiles.resolve(scope("reporting", latest, NODE)));
            assertEquals(STALE, profiles.view("reporting", latest).state());
            assertEquals(first.profileRevision(), profiles.view("reporting", latest).profileRevision());
            assertEquals("CONNECTION_REVISION_CHANGED", assertThrows(TaskService.Conflict.class, () ->
                    profiles.view("reporting", initial)).getMessage());
            assertEquals(ConnectionQuery.Code.PROFILE_UNAVAILABLE, assertThrows(ConnectionQuery.Failure.class,
                    alreadyResolved::open).code());
            assertChanged(() -> profiles.provision("reporting", latest, null, "reader", "second-secret", RULES));

            var second = profiles.provision("reporting", latest, first.profileRevision(), "reader", "second-secret", RULES);
            assertNotEquals(first.profileRevision(), second.profileRevision());
            assertEquals(ACTIVE, second.state());
            var beforeRevoke = assertInstanceOf(ConnectionQuery.JdbcProfile.class, profiles.resolve(scope("reporting", latest, NODE)));
            assertNotNull(beforeRevoke);
            assertChanged(() -> profiles.revoke("reporting", latest, first.profileRevision()));

            profiles.revoke("reporting", latest, second.profileRevision());
            assertNull(profiles.view("reporting", latest));
            assertNull(profiles.resolve(scope("reporting", latest, NODE)));
            assertEquals(ConnectionQuery.Code.PROFILE_UNAVAILABLE, assertThrows(ConnectionQuery.Failure.class,
                    beforeRevoke::open).code());
        }
        try (var registry = registry()) {
            try (var files = Files.newDirectoryStream(profileDirectory(), "*.query-profile")) {
                assertFalse(files.iterator().hasNext());
            }
        }
    }

    @Test void grantsArePinnedToTheAccountIdentityAndClearedOnProfileReplacement() throws Exception {
        try (var registry = registry()) {
            var profiles = profiles(registry, NODE, policyPath());
            String revision = create(registry, "reporting", ENDPOINT, "POSTGRESQL");
            String viewerKey = "a".repeat(64);
            String replacementKey = "b".repeat(64);
            var initial = profiles.provision("reporting", revision, null, "reader", DEDICATED_PASSWORD, RULES);
            var granted = profiles.grant("reporting", revision, initial.profileRevision(), Map.of("viewer", viewerKey));

            assertEquals(List.of("viewer"), granted.readers());
            assertEquals(List.of(), profiles.readerView("reporting", revision, "viewer", viewerKey).readers());
            assertEquals("reporting", profiles.readerPage("", 1, "viewer", viewerKey).connections().getFirst().id());
            assertTrue(profiles.readerPage("", 1, "viewer", replacementKey).connections().isEmpty());
            assertThrows(SecurityException.class, () -> profiles.readerView("reporting", revision, "viewer", replacementKey));
            assertChanged(() -> profiles.grant("reporting", revision, initial.profileRevision(), Map.of()));
            var pinned = new ConnectionQuery.Scope("viewer", PlatformConfig.Role.VIEWER,
                    "reporting", revision, NODE, granted.profileRevision());
            assertNotNull(profiles.resolve(pinned));

            var replaced = profiles.provision("reporting", revision, granted.profileRevision(), "reader", "replacement", RULES);
            assertEquals(List.of(), replaced.readers());
            assertNull(profiles.resolve(pinned));
            assertTrue(profiles.readerPage("", 1, "viewer", viewerKey).connections().isEmpty());
            assertThrows(SecurityException.class, () -> profiles.readerView("reporting", revision, "viewer", viewerKey));
        }
    }

    @Test void acceptsOptionalTrustAndKnownTransportOptionsButRequiresBoundedTypedRules() throws Exception {
        Path ca = policyPath();
        try (var registry = registry()) {
            var withoutTrust = profiles(registry, NODE, null);
            assertTrue(withoutTrust.supports("POSTGRESQL"));
            assertTrue(withoutTrust.supports("MYSQL"));
            assertFalse(profiles(registry, NODE, directory.resolve("missing-ca.pem")).supports("POSTGRESQL"));
            var profiles = profiles(registry, NODE, ca);
            int index = 0;
            for (String endpoint : List.of("jdbc:postgresql://db.example/reporting?sslmode=require&sslmode=disable",
                    "jdbc:postgresql://db.example/reporting?sslfactory=arbitrary.Class",
                    "jdbc:postgresql://db.example/reporting?sslmode=bogus",
                    "jdbc:postgresql://db.example,replica.example/reporting", "jdbc:postgresql://db.example/other/reporting",
                    "jdbc:postgresql://db.example/", "jdbc:postgresql://db.example/reporting#fragment",
                    "jdbc:postgresql://db.example:65536/reporting", "jdbc:postgresql://db.example/%72eporting")) {
                String id = "unsupported-" + index++;
                String revision = create(registry, id, endpoint, "POSTGRESQL");
                assertEquals("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED", assertThrows(IllegalArgumentException.class,
                        () -> profiles.provision(id, revision, null, "reader", DEDICATED_PASSWORD, RULES)).getMessage());
            }
            String mysql = create(registry, "mysql", "jdbc:mysql://db.example/reporting", "MYSQL");
            var mysqlTable = new BoundedSelect.Table("reporting", "rows");
            assertEquals(ConnectionQueryProfiles.State.ACTIVE, withoutTrust.provision("mysql", mysql, null, "reader",
                    DEDICATED_PASSWORD, Map.of(mysqlTable, RULES.get(REPORT))).state());
            String tls = create(registry, "custom-transport", ENDPOINT + "?sslmode=require&connectTimeout=8", "POSTGRESQL");
            assertEquals("require", ConnectionQueryProfiles.address(registry.binding("custom-transport", tls)).transport());

            String revision = create(registry, "reporting", ENDPOINT, "POSTGRESQL");
            var excess = new HashMap<BoundedSelect.Table, Map<String, BoundedSelect.Column>>();
            for (int i = 0; i < 33; i++) excess.put(new BoundedSelect.Table("reports", "table_" + i), RULES.get(REPORT));
            assertProfileInvalid(() -> profiles.provision("reporting", revision, null, "reader", DEDICATED_PASSWORD, excess));
            assertProfileInvalid(() -> profiles.provision("reporting", revision, null, "reader", DEDICATED_PASSWORD, Map.of()));
            assertProfileInvalid(() -> profiles.provision("reporting", revision, null, "reader", DEDICATED_PASSWORD,
                    Map.of(REPORT, Map.of("invalid;column", new BoundedSelect.Column(TEXT, true)))));
        }
    }

    @Test void requiresASeparateCredentialFromEveryOperationalRole() throws Exception {
        Path ca = policyPath();
        try (var registry = registry()) {
            String revision = registry.save(null, Model.JSON.readTree("""
                    {"id":"reporting","name":"Reporting","product":"POSTGRESQL","endpoint":"jdbc:postgresql://db.example/reporting",
                     "username":"base","credential":"base-password",
                     "roles":{"SOURCE":{},"SINK":{}}}
                    """)).get("revision").toString();
            var profiles = profiles(registry, NODE, ca);
            for (String login : List.of("base", "InvalidSqlUsername")) {
                assertCredentialsInvalid(() -> profiles.provision("reporting", revision, null, login, DEDICATED_PASSWORD, RULES));
            }
            for (String password : List.of("base-password", "", "a".repeat(4097))) {
                assertCredentialsInvalid(() -> profiles.provision("reporting", revision, null, "reader", password, RULES));
            }
            assertNull(profiles.view("reporting", revision));
        }
    }

    @Test void refusesTransplantedProfilesAndDoesNotReplaceAMissingKey() throws Exception {
        Path ca = policyPath();
        try (var registry = registry()) {
            String first = create(registry, "reporting", ENDPOINT, "POSTGRESQL");
            String second = create(registry, "other", ENDPOINT, "POSTGRESQL");
            var profiles = profiles(registry, NODE, ca);
            profiles.provision("reporting", first, null, "reader", DEDICATED_PASSWORD, RULES);
            Files.copy(profileDirectory().resolve("reporting.query-profile"), profileDirectory().resolve("other.query-profile"));
            assertNull(profiles.resolve(scope("other", second, NODE)));
            assertCorrupt(() -> profiles.view("other", second));

            var wrongExecutor = profiles(registry, "controller-b", ca);
            assertNull(wrongExecutor.resolve(scope("reporting", first, "controller-b")));
            assertCorrupt(() -> wrongExecutor.view("reporting", first));

            String third = create(registry, "third", ENDPOINT, "POSTGRESQL");
            Path key = profileDirectory().resolve("query-profile.key");
            Files.delete(key);
            assertNull(profiles.resolve(scope("reporting", first, NODE)));
            assertCorrupt(() -> profiles.provision("third", third, null, "reader", DEDICATED_PASSWORD, RULES));
            assertFalse(Files.exists(key));
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIVOMESH_CW10_PROFILES_NATIVE_PORT", matches = "[0-9]+")
    void executesThroughAnExactRevisionProfileWithNativeVerifiedTls() throws Exception {
        String port = System.getenv("RIVOMESH_CW10_PROFILES_NATIVE_PORT");
        Path ca = Path.of(System.getenv("RIVOMESH_CW10_PROFILES_NATIVE_ROOT_CERT"));
        try (var registry = registry()) {
            String revision = create(registry, "reporting", "jdbc:postgresql://localhost:" + port + "/reporting", "POSTGRESQL");
            var profiles = profiles(registry, NODE, ca);
            profiles.provision("reporting", revision, null, "cw10_query_reader", DEDICATED_PASSWORD, RULES);
            var scope = scope("reporting", revision, NODE);
            try (var query = new ConnectionQuery((requested, action) -> requested.equals(scope), profiles::resolve, ignored -> {})) {
                var result = query.execute(scope, UUID.randomUUID(), SELECT + " WHERE id = ?", List.of(42), 1);
                assertEquals(1, result.rows().size());
                assertEquals("42", result.rows().getFirst().getFirst());
                assertNull(result.rows().getFirst().getLast());
                assertTrue(result.columns().getLast().redacted());
            }
            String invalidCertificateHost = create(registry, "cert-mismatch",
                    "jdbc:postgresql://127.0.0.1:" + port + "/reporting", "POSTGRESQL");
            profiles.provision("cert-mismatch", invalidCertificateHost, null, "cw10_query_reader", DEDICATED_PASSWORD, RULES);
            var rejected = assertInstanceOf(ConnectionQuery.JdbcProfile.class, profiles.resolve(scope("cert-mismatch", invalidCertificateHost, NODE)));
            assertNotNull(rejected);
            assertThrows(java.sql.SQLException.class, rejected::open);
        }
    }

    private ConnectionRegistry registry() {
        return new ConnectionRegistry(directory.resolve("connections"), null, null, () -> {});
    }

    private ConnectionQueryProfiles profiles(ConnectionRegistry registry, String executor, Path ca) {
        return new ConnectionQueryProfiles(profileDirectory(), executor, registry, ca);
    }

    private Path profileDirectory() { return directory.resolve("query-profiles"); }

    private Path policyPath() throws Exception {
        return Files.writeString(directory.resolve("trusted-policy-ca.crt"), "The unit fixture does not connect through TLS.");
    }

    private static String create(ConnectionRegistry registry, String id, String endpoint, String product) throws Exception {
        return registry.save(null, Model.JSON.createObjectNode().put("id", id).put("name", id).put("product", product)
                .put("endpoint", endpoint).put("username", "base").put("credential", "base-password")).get("revision").toString();
    }

    private static ConnectionQuery.Scope scope(String id, String revision, String node) {
        return new ConnectionQuery.Scope("viewer", PlatformConfig.Role.VIEWER, id, revision, node, null);
    }

    private static void assertChanged(org.junit.jupiter.api.function.Executable call) {
        assertEquals("CONNECTION_QUERY_PROFILE_CHANGED", assertThrows(TaskService.Conflict.class, call).getMessage());
    }

    private static void assertCorrupt(org.junit.jupiter.api.function.Executable call) {
        assertEquals("CONNECTION_QUERY_PROFILE_CORRUPT", assertThrows(TaskService.Conflict.class, call).getMessage());
    }

    private static void assertProfileInvalid(org.junit.jupiter.api.function.Executable call) {
        assertEquals("CONNECTION_QUERY_PROFILE_INVALID", assertThrows(IllegalArgumentException.class, call).getMessage());
    }

    private static void assertCredentialsInvalid(org.junit.jupiter.api.function.Executable call) {
        assertEquals("CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID", assertThrows(IllegalArgumentException.class, call).getMessage());
    }
}
