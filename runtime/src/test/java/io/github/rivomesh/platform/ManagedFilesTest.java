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
        for (String product : List.of("POSTGRESQL", "OPENGAUSS", "MYSQL", "SQLSERVER", "ORACLE")) {
            String endpoint = switch (product) {
                case "SQLSERVER" -> "jdbc:sqlserver://db.example:1433;databaseName=app";
                case "MYSQL" -> "jdbc:mysql://db.example:3306/app?connectTimeout=1500";
                case "ORACLE" -> "jdbc:oracle:thin:@tcps://db.example:2484/app";
                default -> "jdbc:postgresql://db.example:5432/app?connectTimeout=5";
            };
            String parameter = switch (product) {
                case "SQLSERVER" -> "trustStore";
                case "MYSQL" -> "trustCertificateKeyStoreUrl";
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
        assertThrows(IllegalArgumentException.class, () -> ManagedJdbcTrust.parse("GAUSSDB",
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

    @Test void workerGrantIsBoundToProjectionBytesAndPinnedRoles() throws Exception {
        String reference = UUID.randomUUID() + "@1";
        var task = Model.JSON.createObjectNode();
        var source = task.putObject("source");
        source.put("type", "POSTGRESQL").putObject("postgresql")
                .put("url", "jdbc:postgresql://localhost/app?rivomeshCa=" + reference);
        var pin = task.putObject("connectionBindings").putObject("source")
                .put("id", "source-test").put("revision", UUID.randomUUID().toString()).put("role", "SOURCE");
        WorkerJdbcTrust.validateTask(task);
        pin.put("role", "SINK");
        assertThrows(IllegalArgumentException.class, () -> WorkerJdbcTrust.validateTask(task));
        pin.put("role", "SOURCE");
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

    private static ObjectNode csv(String value) {
        return Model.JSON.createObjectNode().put("kind", "CSV").put("name", "data.csv")
                .put("base64", Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    }
}
