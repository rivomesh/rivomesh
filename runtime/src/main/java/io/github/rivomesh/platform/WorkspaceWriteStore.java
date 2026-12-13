package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

/** Authenticated, atomically replaced records scoped to an executor's private directory. */
final class WorkspaceWriteStore {
    private static final int MAX_BYTES = 128 * 1024;
    private final Path directory;
    private final String executor;

    WorkspaceWriteStore(Path directory, String executor) {
        this.directory = directory.toAbsolutePath().normalize();
        this.executor = executor;
    }

    <T> T read(String key, Class<T> type) throws IOException {
        Path file = record(key);
        if (Files.isSymbolicLink(directory) || Files.isSymbolicLink(file)) throw corrupt();
        if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) return null;
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw corrupt();
        try {
            String encrypted = new String(PrivateFiles.read(file, MAX_BYTES), StandardCharsets.US_ASCII);
            String plain = cipher(false).open(key, encrypted);
            return Model.JSON.readValue(plain, type);
        } catch (IllegalArgumentException | TaskService.Conflict | com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw corrupt();
        }
    }

    void put(String key, Object value) throws IOException {
        byte[] bytes = cipher(true).seal(key, Model.JSON.writeValueAsString(value)).getBytes(StandardCharsets.US_ASCII);
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("WORKSPACE_WRITE_RECORD_TOO_LARGE");
        PrivateFiles.write(record(key), bytes);
    }

    String sealPreview(String purpose, Object preview) throws IOException {
        return cipher(false).seal(purpose, Model.JSON.writeValueAsString(preview));
    }

    <T> T openPreview(String purpose, String token, Class<T> type, String invalidCode) throws IOException {
        var cipher = cipher(false);
        try {
            return Model.JSON.readValue(cipher.open(purpose, token), type);
        } catch (TaskService.Conflict | com.fasterxml.jackson.core.JsonProcessingException invalid) {
            throw new TaskService.Conflict(invalidCode);
        }
    }

    void delete(String key) throws IOException {
        PrivateFiles.delete(record(key));
    }

    List<String> list(String prefix, String after, int limit) throws IOException {
        if (Files.isSymbolicLink(directory)) throw corrupt();
        if (Files.notExists(directory, LinkOption.NOFOLLOW_LINKS)) return List.of();
        try (var paths = Files.list(directory)) {
            return paths.map(path -> path.getFileName().toString())
                    .filter(name -> name.startsWith(prefix) && name.endsWith(".sealed"))
                    .map(name -> name.substring(0, name.length() - ".sealed".length()))
                    .filter(name -> name.compareTo(prefix + after) > 0).sorted().limit(limit).toList();
        }
    }

    private ControlCipher cipher(boolean create) throws IOException {
        if (Files.isSymbolicLink(directory)) throw corrupt();
        Path file = directory.resolve("workspace-write.key");
        if (Files.isSymbolicLink(file)) throw corrupt();
        if (create && Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
                try (var previous = Files.newDirectoryStream(directory, "*.sealed")) {
                    if (previous.iterator().hasNext()) throw corrupt();
                }
            }
            byte[] value = new byte[32];
            new SecureRandom().nextBytes(value);
            try {
                PrivateFiles.write(file, Base64.getEncoder().encode(value));
            } finally {
                Arrays.fill(value, (byte) 0);
            }
        }
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw corrupt();
        try {
            String encoded = new String(PrivateFiles.read(file, 128), StandardCharsets.US_ASCII);
            return new ControlCipher(encoded, "local", "workspace-write:" + executor);
        } catch (IllegalArgumentException wrongKey) {
            throw corrupt();
        }
    }

    private Path record(String key) {
        return directory.resolve(key + ".sealed");
    }

    private static TaskService.Conflict corrupt() { return new TaskService.Conflict("WORKSPACE_WRITE_STORE_CORRUPT"); }
}
