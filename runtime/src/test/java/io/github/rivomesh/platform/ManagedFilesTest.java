package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ManagedFilesTest {
    @TempDir Path directory;

    @Test void standalonePreservesVersionsAndArchiveAcrossInstantiations() throws Exception {
        var store = new ManagedFiles(directory, null, null, () -> {});
        var file = store.upload(null, csv("version one"), null);
        var next = csv("version two").put("expectedVersion", 1);
        assertEquals(2, store.upload(file.id(), next, null).version());
        assertThrows(TaskService.Conflict.class, () -> store.upload(file.id(), next, null));

        var reader = new ManagedFiles(directory, null, null, () -> {});
        var version = reader.download(file.id(), 1);
        assertEquals("version one", new String(Base64.getDecoder().decode(version.base64()), StandardCharsets.UTF_8));
        assertEquals(List.of(2, 1), reader.versions(file.id()).stream().map(ManagedFiles.Version::version).toList());
        assertFalse(reader.list("").files().getFirst().archived());
        assertTrue(reader.archive(file.id(), next.put("expectedVersion", 2), null).archived());
        assertThrows(TaskService.Conflict.class, () -> reader.upload(file.id(), next, null));
        assertEquals(version, store.download(file.id(), 1));
        assertThrows(NoSuchElementException.class, () -> store.download(file.id(), 3));
    }

    @Test void invalidFileDoesNotCreateAResource() throws Exception {
        var store = new ManagedFiles(directory, null, null, () -> {});
        assertThrows(IllegalArgumentException.class, () -> store.upload(null, csv("bad\0CSV"), null));
        assertThrows(IllegalArgumentException.class, () -> store.upload(null,
                csv("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----").put("kind", "CA"), null));
        assertThrows(IllegalArgumentException.class, () -> store.upload(null,
                csv("x".repeat(1024 * 1024 + 1)), null));
        assertTrue(store.list("").files().isEmpty());
    }

    @Test void uploadsOrdinaryJsonUnderItsSelectedTypeAndPreservesTheOriginalBytes() throws Exception {
        var store = new ManagedFiles(directory, null, null, () -> {});
        String document = "{\"items\":[\"示例\",\"" + "x".repeat(69 * 1024) + "\"]}";
        var input = csv(document).put("name", "document.crt");
        var wrongType = assertThrows(IllegalArgumentException.class,
                () -> store.upload(null, input.put("kind", "CA"), null));
        assertEquals("MANAGED_FILE_CA_INVALID", wrongType.getMessage());

        var file = store.upload(null, input.put("kind", "JSON"), null);
        assertEquals(ManagedFiles.Kind.JSON, file.kind());
        assertEquals(input.path("base64").asText(), store.download(file.id(), 1).base64());
        assertNull(store.versions(file.id()).getFirst().expiresAt());
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.validateFile(store,
                new ManagedJdbcTrust.Selection("", file.id() + "@1"), false));

        for (String invalid : List.of("{", "{} []", " ", "\uFEFF")) {
            var result = assertThrows(IllegalArgumentException.class,
                    () -> store.upload(file.id(), csv(invalid).put("expectedVersion", 1), null));
            assertEquals("MANAGED_FILE_JSON_INVALID", result.getMessage());
        }
        assertEquals(2, store.upload(file.id(), csv("\uFEFF[1,2]").put("expectedVersion", 1), null).version());
    }

    @Test void ratisPersistsEncryptedContentAndVersionTogether() throws Exception {
        int port;
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) { port = socket.getLocalPort(); }
        var peer = RaftPeer.newBuilder().setId("files").setAddress("127.0.0.1:" + port).build();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peer);
        var cipher = new ControlCipher(Base64.getEncoder().encodeToString(new byte[32]), "test", "managed-files");
        ManagedFiles.Entry file;
        var input = csv("x".repeat(1024 * 1024));
        try (var ratis = new RatisControlStore(directory, group, peer, 20)) {
            var files = new ManagedFiles(null, ratis, cipher, () -> {});
            file = files.upload(null, input, null);
            String ciphertext = ratis.value("managed-files/content/" + file.id() + "/1").value();
            assertTrue(ciphertext.startsWith("v1."));
            assertFalse(ciphertext.contains(input.path("base64").asText()));
        }
        try (var ratis = new RatisControlStore(directory, group, peer, 20)) {
            var files = new ManagedFiles(null, ratis, cipher, () -> {});
            assertEquals(file.id(), files.list("").files().getFirst().id());
            assertEquals(input.path("base64").asText(), files.download(file.id(), 1).base64());
            assertEquals(2, files.upload(file.id(), csv("second").put("expectedVersion", 1), null).version());
        }
    }

    @Test void ratisSurvivorsKeepThePinnedVersionAfterLeaderLoss() throws Exception {
        var sockets = new java.util.ArrayList<ServerSocket>();
        var peers = new java.util.ArrayList<RaftPeer>();
        try {
            for (int i = 0; i < 3; i++) {
                var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                sockets.add(socket);
                peers.add(RaftPeer.newBuilder().setId("files-" + i)
                        .setAddress("127.0.0.1:" + socket.getLocalPort()).build());
            }
        } finally {
            for (var socket : sockets) socket.close();
        }
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var cipher = new ControlCipher(Base64.getEncoder().encodeToString(new byte[32]), "test", "managed-files");
        var stores = new java.util.ArrayList<RatisControlStore>();
        try {
            for (var peer : peers)
                stores.add(new RatisControlStore(directory.resolve(peer.getId().toString()), group, peer, 20));
            int leader = awaitLeader(stores);
            var files = new ManagedFiles(null, stores.get(leader), cipher, () -> {});
            var input = csv("x".repeat(1024 * 1024));
            var saved = files.upload(null, input, null);
            files.upload(saved.id(), csv("next").put("expectedVersion", 1), null);
            stores.set(leader, null).close();
            var survivor = new ManagedFiles(null, stores.get(awaitLeader(stores)), cipher, () -> {});
            assertEquals(2, survivor.entry(saved.id()).version());
            assertEquals(input.path("base64").asText(), survivor.download(saved.id(), 1).base64());
        } finally {
            for (var store : stores) if (store != null) store.close();
        }
    }

    private static int awaitLeader(List<RatisControlStore> stores) throws Exception {
        for (int attempt = 0; attempt < 100; attempt++) {
            for (int i = 0; i < stores.size(); i++) {
                if (stores.get(i) != null && stores.get(i).leader()) return i;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("No Ratis file store leader");
    }

    @Test void consoleGatesFileContentAndRecordsAuditWithoutPayload() throws Exception {
        var config = PlatformTest.config(directory);
        String viewer = "managed-files-reader-only-test-token-0000";
        config.users.add(PlatformTest.user("files-reader", PlatformConfig.Role.VIEWER, viewer));
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            var input = csv("x".repeat(1024 * 1024));
            var created = PlatformTest.http(base, "/api/managed-files", PlatformTest.TOKEN, input.toString(), "upload_managed_file_test");
            assertEquals(201, created.status);
            var file = Model.JSON.readTree(created.text);
            String url = "/api/managed-files/" + file.path("id").asText() + "/versions/1";
            assertEquals(403, PlatformTest.http(base, url, viewer, null, null).status);
            var allowed = PlatformTest.http(base, url, PlatformTest.TOKEN, null, null);
            assertEquals(200, allowed.status);
            assertEquals(input.path("base64"), Model.JSON.readTree(allowed.text).path("base64"));
            var second = PlatformTest.http(base, "/api/managed-files/" + file.path("id").asText() + "/versions",
                    PlatformTest.TOKEN, input.put("expectedVersion", 1).toString(), "upload_managed_file_version");
            assertEquals(201, second.status);
            var rejected = PlatformTest.http(base, "/api/managed-files", PlatformTest.TOKEN,
                    csv("x".repeat(1024 * 1024 + 1)).toString(), "upload_oversized_managed_file");
            assertEquals(400, rejected.status);
            assertEquals("MANAGED_FILE_TOO_LARGE", Model.JSON.readTree(rejected.text).path("code").asText());
            var audit = PlatformTest.http(base, "/api/audit/export?limit=100", PlatformTest.TOKEN, null, null);
            assertEquals(200, audit.status);
            assertTrue(audit.text.contains("UPLOAD_MANAGED_FILE"));
            assertTrue(audit.text.contains("DOWNLOAD_MANAGED_FILE"));
            assertFalse(audit.text.contains(input.path("base64").asText().substring(0, 60)));
        }
    }

    @Test void jdbcReferencesKeepNativeSyntaxAndRejectConflictingTrust() {
        String reference = UUID.randomUUID() + "@2";
        for (String product : ManagedJdbcTrust.parameters().keySet()) {
            String endpoint = switch (product) {
                case "SQLSERVER" -> "jdbc:sqlserver://db.example:1433;databaseName=app";
                case "MYSQL", "MARIADB", "OCEANBASE", "PERCONA_SERVER", "POLARDB", "TIDB" -> "jdbc:mysql://db.example:3306/app?connectTimeout=1500";
                case "ORACLE" -> "jdbc:oracle:thin:@tcps://db.example:2484/app";
                default -> "jdbc:postgresql://db.example:5432/app?connectTimeout=5";
            };
            String parameter = switch (product) {
                case "SQLSERVER" -> "trustStore";
                case "MYSQL", "MARIADB", "OCEANBASE", "PERCONA_SERVER", "POLARDB", "TIDB" -> "trustCertificateKeyStoreUrl";
                case "ORACLE" -> "javax.net.ssl.trustStore";
                default -> "sslrootcert";
            };
            String delimiter = product.equals("SQLSERVER") ? ";" : endpoint.contains("?") ? "&" : "?";
            String url = endpoint + delimiter + parameter + "=rivomesh://files/" + reference;
            var parsed = ManagedJdbcTrust.parse(product, url);
            var old = endpoint + delimiter + "rivomeshCa=" + reference;
            assertEquals(reference, ManagedJdbcTrust.parse(product, old).reference());
            assertEquals(old, ManagedJdbcTrust.parse(product, old).url(endpoint));
            assertEquals(url, parsed.url(endpoint));
            assertEquals(WorkerJdbcTrust.connectionIdentity(old), WorkerJdbcTrust.connectionIdentity(url));
            assertEquals(reference, parsed.reference());
            assertEquals(endpoint, parsed.endpoint());
            assertEquals(2, parsed.version());
            assertThrows(IllegalArgumentException.class, () ->
                    ManagedJdbcTrust.parse(product, url + (product.equals("SQLSERVER") ? ";" : "&") + "rivomeshCa=" + reference));
        }
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("MYSQL",
                "jdbc:mysql://db.example/app?rivomeshCa=" + reference + "&trustCertificateKeyStoreUrl=file:/tmp/trust"));
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("SQLSERVER",
                "jdbc:sqlserver://db.example;databaseName=app;rivomeshCa=" + reference + ";trustServerCertificate=true"));
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?rivomeshCa=" + reference + "&%73slmode=disable"));
        assertFalse(JdbcConnections.hasManagedCaReference("jdbc:postgresql://db.example/rivomeshca_archive"));
        assertFalse(JdbcConnections.hasManagedCaReference("jdbc:postgresql://db.example/app?note=%3FrivomeshCa%3Dold"));
        assertEquals(reference, ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?%72ivomeshCa=" + reference).reference());
        String mounted = "jdbc:postgresql://db.example/app?sslmode=verify-full&sslrootcert=/trust/root.crt";
        assertFalse(JdbcConnections.hasManagedCaReference(mounted));
        assertEquals(mounted, ManagedJdbcTrust.parse("POSTGRESQL", mounted).endpoint());
        assertEquals(reference, ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?%73slrootcert=rivomesh%3A%2F%2Ffiles%2F" + reference).reference());
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?sslrootcert=rivomesh://files/" + reference + "&sslmode=require"));
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?sslrootcert=rivomesh://files/../" + reference));
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("POSTGRESQL",
                "jdbc:postgresql://db.example/app?trustStore=rivomesh://files/" + reference));
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("UNKNOWN",
                "jdbc:postgresql://db.example/app?sslrootcert=rivomesh://files/" + reference));
    }

    @Test void aTaskCannotPassUnresolvedManagedTrustToItsWorker() {
        String reference = UUID.randomUUID() + "@1";
        String url = "jdbc:postgresql://localhost/app?sslrootcert=rivomesh://files/" + reference;
        var jdbc = assertThrows(java.sql.SQLException.class, () -> JdbcConnections.open("unused", url, null, null));
        assertEquals("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED", jdbc.getMessage());
        for (String config : List.of("targets: [{url: '" + url + "'}]",
                "source: {jdbcOptions: '%72ivomeshCa=" + reference + "'}")) {
            var invalid = assertThrows(IllegalArgumentException.class, () ->
                    PipelineConfig.parse("formatVersion: " + PipelineConfig.FORMAT_VERSION + "\n" + config, directory));
            assertEquals("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED", invalid.getMessage());
        }
    }

    @Test void brokerTrustRequiresPinnedRoleAndConvertsDerForBothDrivers() throws Exception {
        var files = new ManagedFiles(directory.resolve("managed-files"), null, null, () -> {});
        var ca = testCa();
        var file = files.upload(null, csv("").put("name", "root.crt").put("kind", "CA")
                .put("base64", Base64.getEncoder().encodeToString(ca.getEncoded())), null);
        var expiry = ca.getNotAfter().toInstant();
        assertTrue(files.certificateAlerts(expiry.minusSeconds(31L * 86400)).isEmpty());
        assertEquals(file.id(), files.certificateAlerts(expiry.minusSeconds(29L * 86400)).getFirst().id());
        var uri = "rivomesh://files/" + file.id() + "@1";
        try (var registry = new ConnectionRegistry(directory.resolve("connections"), null, null, () -> {}, files)) {
            var kafka = registry.save(null, Model.JSON.valueToTree(Map.of("id","source","name","Kafka","product","KAFKA",
                    "endpoint","kafka://broker:9093","roles", Map.of("SOURCE", Map.of("kafka",Map.of(
                            "securityProtocol","SSL","tlsTrustCertsFilePath",uri))))));
            var pulsar = registry.save(null, Model.JSON.valueToTree(Map.of("id","sink","name","Pulsar","product","PULSAR",
                    "endpoint","pulsar+ssl://broker:6651","roles", Map.of("SINK", Map.of("tlsTrustCertsFilePath",uri)))));
            assertEquals(2, registry.managedFileReferences(file.id()).size());
            for (String product : List.of("ACTIVEMQ_ARTEMIS", "ACTIVEMQ_CLASSIC", "IBM_MQ", "REDIS_STREAMS")) {
                var role = Model.JSON.createObjectNode()
                        .put("tlsTrustCertsFilePath", uri);
                if ("ACTIVEMQ_ARTEMIS".equals(product)) role.putObject("artemis").put("brokerName", "primary");
                if ("ACTIVEMQ_CLASSIC".equals(product)) role.putObject("classic").put("brokerName", "primary")
                        .put("adminUrl", "https://broker:8161/api/jolokia/");
                String address = switch (product) {
                    case "IBM_MQ" -> "ibmmqs://broker:1414/QM1/DEV.APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dbroker";
                    case "REDIS_STREAMS" -> "rediss://broker:6379/0";
                    default -> io.github.rivomesh.api.BrokerCa.BROKER_TLS.get(product) + "broker:61616";
                };
                registry.save(null, Model.JSON.valueToTree(Map.of("id",product.toLowerCase(java.util.Locale.ROOT),
                        "name",product,"product",product,"endpoint",address,"username","fixture","credential","fixture","roles",Map.of("SOURCE",role))));
            }
            assertEquals(6, registry.managedFileReferences(file.id()).size());
            var inventory = TenantPreflight.inspectResources(directory);
            assertEquals(6,inventory.get("connections"));
            assertEquals(6,inventory.get("certificateReferences"));
            assertEquals(0,inventory.get("unresolvedCertificateReferences"));
            assertEquals(inventory,TenantPreflight.inspectResources(directory));
            var permission = AccountGrants.Permission.CONNECTION_READ;
            var all = new AccountGrants.Effective(List.of(new AccountGrants.Grant(permission,AccountGrants.Scope.ALL,List.of())));
            var connection = new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"source");
            var certificate = new TenantOwnership.Resource(TenantOwnership.Kind.FILE,file.id());
            for (String owner : List.of("north","south")) {
                var assignments = new TenantOwnership(List.of(new TenantOwnership.Assignment(connection,"north"),
                        new TenantOwnership.Assignment(certificate,owner)));
                var access = new TenantDirectory.ConnectionAccess("north",assignments,null,all,all,java.util.Set.of(),java.util.Set.of());
                var visible = registry.tenantStatusPage(access,"",20,ConnectionRegistry.Filters.read(Map.of())).connections();
                var none = new AccountGrants.Effective(List.of());
                var admin = new TenantDirectory.ConnectionAccess("north",assignments,null,none,none,
                        java.util.Set.of(),java.util.Set.of("TENANT_ADMIN"));
                var catalog = registry.tenantStatusPage(admin,"",20,ConnectionRegistry.Filters.read(Map.of())).connections();
                assertFalse(admin.canCreate());
                assertFalse(admin.reader("manager").canDiscoverConnections());
                for (var operation : AccountGrants.Permission.values())
                    assertThrows(SecurityException.class,()->registry.requireTenantAccess(admin,"source",operation));
                if (owner.equals("south")) assertTrue(catalog.isEmpty());
                if (owner.equals("north")) {
                    assertEquals(1,catalog.size());
                    assertEquals(java.util.Set.of("id","product","name","roles","status"),catalog.getFirst().keySet());
                    assertEquals(1,visible.size());
                    assertEquals("source",visible.getFirst().get("id"));
                    registry.requireTenantAccess(access,"source",permission);
                    var test = AccountGrants.Permission.CONNECTION_TEST;
                    var granted = new AccountGrants.Effective(List.of(new AccountGrants.Grant(test,AccountGrants.Scope.ALL,List.of())));
                    var cannotUse = new TenantDirectory.ConnectionAccess("north",assignments,null,granted,granted,java.util.Set.of(),java.util.Set.of());
                    assertThrows(SecurityException.class,()->registry.requireTenantAccess(cannotUse,"source",test));
                    var canUse = new TenantDirectory.ConnectionAccess("north",assignments,null,granted,granted,java.util.Set.of(),java.util.Set.of("FILE_USER"));
                    registry.requireTenantAccess(canUse,"source",test);
                } else {
                    assertTrue(visible.isEmpty());
                    assertThrows(SecurityException.class,()->registry.requireTenantAccess(access,"source",permission));
                }
                assertThrows(SecurityException.class,()->registry.requireTenantAccess(access,"sink",permission));
            }
            Path temporary = WorkerJdbcTrust.withFiles(files, () -> {
                assertEquals(1, io.github.rivomesh.api.BrokerCa.trustStore(uri).size());
                return Path.of(io.github.rivomesh.api.BrokerCa.resolve(uri));
            });
            assertFalse(java.nio.file.Files.exists(temporary));
            var draft = Model.JSON.readTree("""
                    {"formatVersion":1,"source":{"type":"KAFKA","kafka":{"topic":"orders","groupId":"team","start":"LATEST"}},
                     "targets":[{"id":"events","product":"PULSAR","messaging":{"topic":"orders"}}]}
                    """);
            var pins = Model.JSON.valueToTree(Map.of("source", Map.of("id","source","revision",kafka.get("revision")),
                    "targets",Map.of("events",Map.of("id","sink","revision",pulsar.get("revision")))));
            var task = ConnectionTaskBindings.materialize(draft, pins, registry);
            assertEquals(uri, task.at("/source/kafka/tlsTrustCertsFilePath").asText());
            assertEquals(uri, task.at("/targets/0/messaging/tlsTrustCertsFilePath").asText());
            byte[] projection = Model.JSON.writeValueAsBytes(task);
            var grant = WorkerJdbcTrust.prepare(task, projection, files);
            assertEquals(1, grant.certificates().size());
            var manifest = directory.resolve("broker-grant.json");
            PrivateFiles.write(manifest, Model.JSON.writeValueAsBytes(grant));
            String old = System.getProperty(WorkerJdbcTrust.PROPERTY);
            try {
                System.setProperty(WorkerJdbcTrust.PROPERTY, manifest.toString());
                WorkerJdbcTrust.install(projection, task);
                var pem = Path.of(io.github.rivomesh.api.BrokerCa.resolve(uri));
                assertTrue(java.nio.file.Files.readString(pem).startsWith("-----BEGIN CERTIFICATE-----"));
                assertThrows(IllegalArgumentException.class, () -> io.github.rivomesh.api.BrokerCa.resolve(uri + "2"));
            } finally {
                io.github.rivomesh.api.BrokerCa.install(Map.of());
                if (old == null) System.clearProperty(WorkerJdbcTrust.PROPERTY);
                else System.setProperty(WorkerJdbcTrust.PROPERTY, old);
            }
            ((com.fasterxml.jackson.databind.node.ObjectNode) task).remove("connectionBindings");
            assertThrows(IllegalArgumentException.class, () -> WorkerJdbcTrust.validateTask(task));
        }
    }

    @Test void workerGrantIsBoundToProjectionBytesAndPinnedRoles() throws Exception {
        String reference = UUID.randomUUID() + "@1";
        var task = Model.JSON.createObjectNode();
        var source = task.putObject("source");
        source.put("type", "POSTGRESQL").putObject("postgresql")
                .put("url", "jdbc:postgresql://localhost/app?rivomeshCa=" + reference);
        var pin = task.putObject("connectionBindings").putObject("source")
                .put("id", "source-test").put("revision", UUID.randomUUID().toString()).put("role", "SOURCE");
        WorkerJdbcTrust.validateTask(task);
        source.put("type", "GAUSSDB");
        WorkerJdbcTrust.validateTask(task);
        pin.put("role", "SINK");
        assertThrows(IllegalArgumentException.class, () -> WorkerJdbcTrust.validateTask(task));
        pin.put("role", "SOURCE");
        source.put("type", "POSTGRESQL");
        source.put("endpoint", "jdbc:postgresql://localhost/other?rivomeshCa=" + reference);
        assertThrows(IllegalArgumentException.class, () -> WorkerJdbcTrust.validateTask(task));
        source.remove("endpoint");

        byte[] projection = Model.JSON.writeValueAsBytes(task);
        var manifest = new WorkerJdbcTrust.Manifest(io.github.rivomesh.cdc.Codec.sha256(projection),
                java.util.Map.of(reference, new ManagedJdbcTrust.CertificateVersion(new byte[]{1}, "2099-01-01T00:00:00Z")));
        Path projectionFile = directory.resolve("task.yml");
        PrivateFiles.write(projectionFile, "{}".getBytes(StandardCharsets.UTF_8));
        var options = new TaskWorker.LaunchOptions(null, null, false, manifest);
        var mismatch = assertThrows(IllegalStateException.class, () -> new TaskWorker.Jvm(projectionFile,
                directory.resolve("task.log"), 128, java.util.Set.of(), java.util.Map.of(), "io.github.rivomesh.Main", options));
        assertEquals("WORKER_CA_PROJECTION_CHANGED", mismatch.getMessage());
        Path manifestFile = directory.resolve("ca-manifest.json");
        PrivateFiles.write(manifestFile, Model.JSON.writeValueAsBytes(manifest));
        String old = System.getProperty(WorkerJdbcTrust.PROPERTY);
        System.setProperty(WorkerJdbcTrust.PROPERTY, manifestFile.toString());
        try {
            assertThrows(IllegalArgumentException.class, () -> WorkerJdbcTrust.install(new byte[]{2}, task));
            assertTrue(java.nio.file.Files.exists(manifestFile));
        } finally {
            if (old == null) System.clearProperty(WorkerJdbcTrust.PROPERTY);
            else System.setProperty(WorkerJdbcTrust.PROPERTY, old);
        }
    }

    @Test void replacingThePinnedCaPreservesThePhysicalConnectionIdentity() {
        var first = UUID.randomUUID() + "@1";
        var second = UUID.randomUUID() + "@2";
        for (var endpoint : List.of("jdbc:postgresql://localhost/app?connectTimeout=3&",
                "jdbc:sqlserver://localhost;databaseName=app;", "")) {
            assertEquals(WorkerJdbcTrust.connectionIdentity(endpoint + "rivomeshCa=" + first),
                    WorkerJdbcTrust.connectionIdentity(endpoint + "rivomeshCa=" + second));
            assertNotEquals(endpoint, WorkerJdbcTrust.connectionIdentity(endpoint + "rivomeshCa=" + second));
        }
    }

    static java.security.cert.X509Certificate testCa() throws Exception {
        var factory = javax.net.ssl.TrustManagerFactory.getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
        factory.init((java.security.KeyStore) null);
        return java.util.Arrays.stream(((javax.net.ssl.X509TrustManager) factory.getTrustManagers()[0]).getAcceptedIssuers())
                .filter(cert -> cert.getBasicConstraints() >= 0 && cert.getNotAfter().after(new java.util.Date()))
                .findFirst().orElseThrow();
    }

    private static ObjectNode csv(String value) {
        return Model.JSON.createObjectNode().put("kind", "CSV").put("name", "data.csv")
                .put("base64", Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    }
}
