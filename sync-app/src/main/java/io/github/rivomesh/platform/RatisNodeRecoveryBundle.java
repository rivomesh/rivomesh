package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.LinkOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A sealed dependency inventory for a separately captured Ratis node volume. */
public final class RatisNodeRecoveryBundle {
    private static final String TYPE = "RIVOMESH_RATIS_NODE_RECOVERY";
    private static final int MAX_FILE = 256 * 1024;
    static final int MAX_ARCHIVE = 170 * 1024;
    private static final String RAFT_IDENTITY = "ratis-control/identity";
    private static final String OWNER_IDENTITY = "owner-directory-id";
    private static final Map<String, String> TLS_FIELDS = Map.of(
            "certificate", "tls/peer.pem", "privateKey", "tls/peer.key", "caCertificate", "tls/ca.pem");

    record Profile(String node, String cluster, String volumeOwner, String raftIdentity, long appliedIndex,
                   String capturedAt, JsonNode platform, Map<String, String> files, Map<String, String> workerEnvironment) {}

    private RatisNodeRecoveryBundle() {}

    static Map<String, Object> create(PlatformConfig config, String owner, long appliedIndex, String key) throws IOException {
        if (config.cluster == null || config.cluster.ratis == null || config.cluster.ratis.commandKey == null) {
            throw new TaskService.Conflict("RATIS_RECOVERY_PROFILE_REQUIRED");
        }
        var data = Path.of(config.dataDirectory);
        String raft = identity(data, RAFT_IDENTITY);
        if (!owner.equals(identity(data, OWNER_IDENTITY).trim())) {
            throw new TaskService.Conflict("RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED");
        }
        var platform = Model.JSON.<ObjectNode>valueToTree(config);
        platform.remove("workerEnvironmentFile");
        var tls = platform.path("cluster").path("ratis").path("tls");
        Map<String, String> files = new LinkedHashMap<>();
        if (tls instanceof ObjectNode object) {
            for (var field : TLS_FIELDS.entrySet()) {
                var path = Path.of(object.path(field.getKey()).textValue());
                var contents = PrivateFiles.read(path, MAX_FILE);
                config.cluster.ratis.runtimeCredentials.verify(field.getKey(), contents);
                files.put(field.getValue(), Base64.getEncoder().encodeToString(contents));
                object.put(field.getKey(), field.getValue());
            }
        }
        Map<String, String> environment = new java.util.TreeMap<>();
        if (config.workerSecretReferences != null) {
            var effective = config.workerEnvironment();
            for (var approved : config.workerSecretReferences.values()) {
                for (String reference : approved) {
                    String value = effective.get(reference);
                    if (value != null) environment.put(reference, value);
                }
            }
        }
        if (Model.JSON.writeValueAsBytes(environment).length > MAX_FILE) {
            throw new IllegalArgumentException("RATIS_RECOVERY_WORKER_ENVIRONMENT_INVALID");
        }
        var cluster = config.cluster;
        return seal(new Profile(cluster.nodeId, cluster.id, owner, raft, appliedIndex,
                Instant.now().toString(), platform, files, environment), key);
    }

    private static Map<String, Object> seal(Profile profile, String key) throws IOException {
        var archive = new LinkedHashMap<String, Object>();
        archive.put("formatVersion", 1);
        archive.put("type", TYPE);
        archive.put("nodeId", profile.node());
        archive.put("clusterId", profile.cluster());
        archive.put("encryptedProfile", cipher(key).seal(scope(profile.cluster(), profile.node()), Model.JSON.writeValueAsString(profile)));
        if (Model.JSON.writeValueAsBytes(archive).length > MAX_ARCHIVE) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_LIMIT");
        }
        return archive;
    }

    static KeyPair newRecipient() throws GeneralSecurityException {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    static Map<String, Object> createForRecipient(PlatformConfig config, String owner, long appliedIndex,
                                                   String encodedRecipient) throws IOException {
        byte[] temporary = new byte[32];
        new SecureRandom().nextBytes(temporary);
        try {
            var recipient = KeyFactory.getInstance("RSA").generatePublic(
                    new X509EncodedKeySpec(Base64.getDecoder().decode(encodedRecipient)));
            if (!(recipient instanceof RSAPublicKey rsa) || rsa.getModulus().bitLength() != 2048) {
                throw new IllegalArgumentException("RATIS_RECOVERY_REQUEST_INVALID");
            }
            var archive = create(config, owner, appliedIndex, Base64.getEncoder().encodeToString(temporary));
            return Map.of("archive", archive, "wrappedKey", Base64.getEncoder().encodeToString(
                    oaep(Cipher.ENCRYPT_MODE, recipient).doFinal(temporary)));
        } catch (GeneralSecurityException invalid) {
            throw new IllegalArgumentException("RATIS_RECOVERY_REQUEST_INVALID");
        } finally {
            Arrays.fill(temporary, (byte) 0);
        }
    }

    static Map<String, Object> sealForUser(Map<String, Object> routed, KeyPair recipient, String userKey,
                                           String node, String directory) throws IOException {
        var envelope = Model.JSON.valueToTree(routed);
        byte[] temporary = null;
        try {
            temporary = oaep(Cipher.DECRYPT_MODE, recipient.getPrivate()).doFinal(
                    Base64.getDecoder().decode(envelope.path("wrappedKey").asText()));
            var profile = open(envelope.get("archive"), Base64.getEncoder().encodeToString(temporary));
            if (!node.equals(profile.node()) || !directory.equals(profile.volumeOwner())) {
                throw new TaskService.Conflict("RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED");
            }
            return seal(profile, userKey);
        } catch (GeneralSecurityException invalid) {
            throw new TaskService.Conflict("RATIS_RECOVERY_BUNDLE_AUTHENTICATION_FAILED");
        } finally {
            if (temporary != null) Arrays.fill(temporary, (byte) 0);
        }
    }

    private static Cipher oaep(int operation, Key key) throws GeneralSecurityException {
        var cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-256AndMGF1Padding");
        cipher.init(operation, key, new OAEPParameterSpec("SHA-256", "MGF1",
                MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT));
        return cipher;
    }

    static Map<String, Object> preview(JsonNode archive, String key) throws IOException {
        var profile = open(archive, key);
        var mode = profile.platform().path("cluster").path("ratis");
        return Map.of("nodeId", profile.node(), "clusterId", profile.cluster(), "volumeOwner", profile.volumeOwner(),
                "appliedIndex", Long.toString(profile.appliedIndex()), "capturedAt", profile.capturedAt(),
                "certificateFiles", profile.files().size(), "workerSecretNames", profile.workerEnvironment().keySet(),
                "dynamicVoters", mode.path("dynamicVoters").asBoolean());
    }

    public static Path restore(Path archiveFile, String key, Path data, Path tasks, Path destination) throws IOException {
        var archive = Model.JSON.readTree(PrivateFiles.read(archiveFile, MAX_ARCHIVE));
        var profile = open(archive, key);
        Path volume = data.toAbsolutePath().normalize(), taskDirectory = tasks.toAbsolutePath().normalize();
        if (!profile.raftIdentity().equals(identity(volume, RAFT_IDENTITY))
                || !profile.volumeOwner().equals(identity(volume, OWNER_IDENTITY).trim())
                || !Files.isDirectory(taskDirectory) || Files.isSymbolicLink(taskDirectory)
                || taskDirectory.equals(volume)) {
            throw new TaskService.Conflict("RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED");
        }
        String group = profile.raftIdentity().lines().findFirst().orElse("");
        if (!group.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || !Files.isDirectory(volume.resolve("ratis-control").resolve(group).resolve("current"), LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(volume.resolve("controller.lock"), LinkOption.NOFOLLOW_LINKS)) {
            throw new TaskService.Conflict("RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED");
        }
        Path output = destination.toAbsolutePath().normalize();
        try (var channel = FileChannel.open(volume.resolve("controller.lock"), StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = channel.tryLock()) {
            if (lock == null) throw new TaskService.Conflict("CONTROLLER_ALREADY_RUNNING");
            return writeConfiguration(profile, output);
        } catch (OverlappingFileLockException active) {
            throw new TaskService.Conflict("CONTROLLER_ALREADY_RUNNING");
        }
    }

    private static Path writeConfiguration(Profile profile, Path output) throws IOException {
        try {
            Files.createDirectory(output, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException unsupported) {
            Files.createDirectory(output);
        }
        try {
            if (!profile.files().isEmpty()) {
                try {
                    Files.createDirectory(output.resolve("tls"),
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                } catch (UnsupportedOperationException unsupported) {
                    Files.createDirectory(output.resolve("tls"));
                }
            }
            for (var entry : profile.files().entrySet()) {
                PrivateFiles.write(output.resolve(entry.getKey()), Base64.getDecoder().decode(entry.getValue()));
            }
            var platform = (ObjectNode) profile.platform().deepCopy();
            platform.put("autoStart", false);
            if (!profile.workerEnvironment().isEmpty()) {
                PrivateFiles.write(output.resolve("worker-environment.json"),
                        Model.JSON.writeValueAsBytes(profile.workerEnvironment()));
                platform.put("workerEnvironmentFile", "worker-environment.json");
            }
            Path configFile = output.resolve("platform.json");
            PrivateFiles.write(configFile, Model.JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(platform));
            return configFile;
        } catch (IOException | RuntimeException failure) {
            for (String file : List.of("platform.json", "worker-environment.json", "tls/peer.key", "tls/peer.pem", "tls/ca.pem", "tls")) {
                try { Files.deleteIfExists(output.resolve(file)); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            }
            try { Files.deleteIfExists(output); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private static Profile open(JsonNode archive, String key) throws IOException {
        if (archive == null || !archive.isObject() || archive.size() != 5 || !TYPE.equals(archive.path("type").textValue())
                || !archive.path("formatVersion").isIntegralNumber() || !archive.path("formatVersion").canConvertToInt()
                || archive.path("formatVersion").intValue() != 1) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_INVALID");
        }
        String node = archive.path("nodeId").textValue(), cluster = archive.path("clusterId").textValue();
        if (node == null || !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                || cluster == null || !cluster.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_INVALID");
        }
        Profile profile;
        try {
            profile = Model.JSON.readValue(cipher(key).open(scope(cluster, node), archive.path("encryptedProfile").textValue()), Profile.class);
        } catch (TaskService.Conflict invalid) {
            throw new TaskService.Conflict("RATIS_RECOVERY_BUNDLE_AUTHENTICATION_FAILED");
        }
        if (profile == null || !node.equals(profile.node()) || !cluster.equals(profile.cluster())
                || profile.platform() == null || !profile.platform().isObject() || profile.raftIdentity() == null
                || profile.capturedAt() == null || profile.files() == null || profile.workerEnvironment() == null
                || !node.equals(profile.platform().path("cluster").path("nodeId").textValue())
                || !cluster.equals(profile.platform().path("cluster").path("id").textValue())
                || profile.volumeOwner() == null
                || !profile.volumeOwner().matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || !profile.platform().path("cluster").path("ratis").isObject()
                || !TLS_FIELDS.values().containsAll(profile.files().keySet()) || profile.appliedIndex() < 0) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_INVALID");
        }
        var tls = profile.platform().path("cluster").path("ratis").path("tls");
        if (tls.isObject()) {
            for (var field : TLS_FIELDS.entrySet()) {
                String contents = profile.files().get(field.getValue());
                if (!field.getValue().equals(tls.path(field.getKey()).textValue()) || contents == null
                        || Base64.getDecoder().decode(contents).length > MAX_FILE) {
                    throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_INVALID");
                }
            }
        } else if (!profile.files().isEmpty()) {
            throw new IllegalArgumentException("RATIS_RECOVERY_BUNDLE_INVALID");
        }
        return profile;
    }

    private static String identity(Path data, String file) throws IOException {
        var path = data.resolve(file);
        if (Files.isSymbolicLink(data) || Files.isSymbolicLink(path) || !Files.isRegularFile(path)) {
            throw new TaskService.Conflict("RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED");
        }
        return new String(PrivateFiles.read(path, 1024), StandardCharsets.UTF_8);
    }

    private static String scope(String cluster, String node) {
        return cluster + "\n" + node;
    }

    private static ControlCipher cipher(String key) {
        return new ControlCipher(key, "portable-backup", "ratis-node-recovery");
    }
}
