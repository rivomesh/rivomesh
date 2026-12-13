package io.github.rivomesh.example.csv;

import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Resolved operator-owned dataset paths and durable no-replace file installation. */
final class MountedCsv {
    static final int MAX_FILE_BYTES = 32 * 1024 * 1024;
    private static final String ENDPOINT = "csv://local/";
    private static final String IDENTITY_FILE = ".rivomesh-dataset-id";
    private static final java.util.regex.Pattern DATASET_ENDPOINT = java.util.regex.Pattern.compile(
            "([a-z][a-z0-9_]{0,62})(?:\\?datasetId=([a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})"
                    + "&preferredNode=([A-Za-z0-9][A-Za-z0-9._-]{0,63}))?");

    private MountedCsv() {}

    record Directory(Path path, Object fileKey, String identity) {
        void check() throws IOException {
            var attributes = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
            if (!attributes.isDirectory() || !path.equals(path.toRealPath())
                    || !Objects.equals(fileKey, attributes.fileKey()))
                throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
            if (identity != null) requireIdentity(path, identity);
        }
    }

    private static void requireIdentity(Path path, String expected) throws IOException {
        Path marker = path.resolve(IDENTITY_FILE);
        if (!Files.isRegularFile(marker, NOFOLLOW_LINKS))
            throw blocked("SNAPSHOT_FILE_DATASET_ID_MISMATCH");
        byte[] content;
        try (var input = Files.newInputStream(marker, NOFOLLOW_LINKS)) {
            content = input.readNBytes(39);
        }
        if (content.length > 38 || !expected.equals(new String(content, java.nio.charset.StandardCharsets.US_ASCII).strip()))
            throw blocked("SNAPSHOT_FILE_DATASET_ID_MISMATCH");
    }

    static boolean identifier(String name) {
        return name != null && name.matches("[a-z][a-z0-9_]{0,62}");
    }

    private static java.util.regex.Matcher endpoint(String value) {
        if (value == null || !value.startsWith(ENDPOINT))
            throw new IllegalArgumentException("SNAPSHOT_FILE_ENDPOINT_INVALID");
        var endpoint = DATASET_ENDPOINT.matcher(value.substring(ENDPOINT.length()));
        if (!endpoint.matches()) throw new IllegalArgumentException("SNAPSHOT_FILE_ENDPOINT_INVALID");
        return endpoint;
    }

    static String dataset(String value) { return endpoint(value).group(1); }
    static String preferredPreviewNode(String value) { return endpoint(value).group(3); }

    static Directory directory(String value) throws IOException {
        var endpoint = endpoint(value);
        String name = endpoint.group(1);
        String configured = System.getenv(CsvSnapshotProvider.ROOT_ENV);
        Path root = Path.of(configured == null || configured.isBlank() ? "data/csv" : configured);
        if (!Files.isDirectory(root)) throw blocked("SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE");
        var mounted = child(root.toRealPath(), name);
        var dataset = new Directory(mounted.path(), mounted.fileKey(), endpoint.group(2));
        dataset.check();
        return dataset;
    }

    static Directory child(Path parent, String name) throws IOException {
        Path path = parent.resolve(name);
        if (!Files.isDirectory(path, NOFOLLOW_LINKS)) throw blocked("SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE");
        Path real = path.toRealPath();
        if (!path.equals(real)) throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
        var attributes = Files.readAttributes(real, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isDirectory()) throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
        return new Directory(real, attributes.fileKey(), null);
    }

    static List<String> list(Directory directory) throws IOException {
        directory.check();
        try (var stream = Files.list(directory.path())) {
            var names = stream.filter(file -> Files.isRegularFile(file, NOFOLLOW_LINKS))
                    .map(Path::getFileName).map(Path::toString).filter(name -> name.endsWith(".csv"))
                    .map(name -> name.substring(0, name.length() - 4)).filter(MountedCsv::identifier).sorted().toList();
            directory.check();
            return names;
        }
    }

    static Path file(Directory directory, String stem) throws IOException {
        if (!identifier(stem)) throw new IllegalArgumentException("SNAPSHOT_FILE_OBJECT_INVALID");
        directory.check();
        return directory.path().resolve(stem + ".csv");
    }

    static byte[] read(Path path) throws IOException {
        return read(path, MAX_FILE_BYTES);
    }

    static byte[] read(Path path, int limit) throws IOException {
        if (!Files.isRegularFile(path, NOFOLLOW_LINKS)) throw blocked("SNAPSHOT_FILE_FILE_NOT_VISIBLE");
        if (Files.size(path) > limit) throw blocked("SNAPSHOT_FILE_FILE_LIMIT");
        try (var input = Files.newInputStream(path, NOFOLLOW_LINKS)) {
            byte[] content = input.readNBytes(limit + 1);
            if (content.length > limit) throw blocked("SNAPSHOT_FILE_FILE_LIMIT");
            return content;
        }
    }

    static boolean exists(Path path) {
        return Files.exists(path, NOFOLLOW_LINKS);
    }

    static String digest(Path path) throws IOException {
        return Codec.sha256(read(path));
    }

    static void writeOnce(Path path, byte[] content, boolean verifyExisting) throws IOException {
        Path temporary = Files.createTempFile(path.getParent(), ".csv-write-", ".tmp");
        try {
            Files.write(temporary, content);
            force(temporary);
            try { link(path, temporary); }
            catch (FileAlreadyExistsException existing) {
                if (verifyExisting && !Arrays.equals(content, read(path)))
                    throw blocked("SNAPSHOT_FILE_TARGET_RECEIPT_CHANGED");
                forceDirectory(path.getParent());
            }
        } finally { Files.deleteIfExists(temporary); }
    }

    static void force(Path path) throws IOException {
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            file.force(true);
        }
    }

    static void link(Path target, Path source) throws IOException {
        Files.createLink(target, source);
        forceDirectory(target.getParent());
    }

    static void forceDirectory(Path directory) throws IOException {
        try (var parent = FileChannel.open(directory, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            parent.force(true);
        }
    }

    static IllegalStateException blocked(String code) {
        return new IllegalStateException(code);
    }
}
