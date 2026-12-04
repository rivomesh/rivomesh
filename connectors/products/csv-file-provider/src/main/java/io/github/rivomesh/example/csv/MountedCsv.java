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

    private MountedCsv() {}

    record Directory(Path path, Object fileKey) {
        void check() throws IOException {
            var attributes = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
            if (!attributes.isDirectory() || !path.equals(path.toRealPath())
                    || !Objects.equals(fileKey, attributes.fileKey()))
                throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
        }
    }

    static boolean identifier(String name) {
        return name != null && name.matches("[a-z][a-z0-9_]{0,62}");
    }

    static String dataset(String endpoint) {
        if (endpoint == null || !endpoint.startsWith(ENDPOINT)
                || !identifier(endpoint.substring(ENDPOINT.length())))
            throw new IllegalArgumentException("SNAPSHOT_FILE_ENDPOINT_INVALID");
        return endpoint.substring(ENDPOINT.length());
    }

    static Directory directory(String endpoint) throws IOException {
        String name = dataset(endpoint);
        String configured = System.getenv(CsvSnapshotProvider.ROOT_ENV);
        Path root = Path.of(configured == null || configured.isBlank() ? "data/csv" : configured);
        if (!Files.isDirectory(root)) throw blocked("SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE");
        return child(root.toRealPath(), name);
    }

    static Directory child(Path parent, String name) throws IOException {
        Path path = parent.resolve(name);
        if (!Files.isDirectory(path, NOFOLLOW_LINKS)) throw blocked("SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE");
        Path real = path.toRealPath();
        if (!path.equals(real)) throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
        var attributes = Files.readAttributes(real, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isDirectory()) throw blocked("SNAPSHOT_FILE_DATASET_CHANGED");
        return new Directory(real, attributes.fileKey());
    }

    static List<String> list(Directory directory) throws IOException {
        directory.check();
        try (var stream = Files.list(directory.path())) {
            return stream.filter(file -> Files.isRegularFile(file, NOFOLLOW_LINKS))
                    .map(Path::getFileName).map(Path::toString).filter(name -> name.endsWith(".csv"))
                    .map(name -> name.substring(0, name.length() - 4)).filter(MountedCsv::identifier).sorted().toList();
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
