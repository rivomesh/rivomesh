package io.github.rivomesh.cdc;

import org.duckdb.DuckDBDriver;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

/** Dedicated dataset directories and bounded native Parquet I/O. */
public final class ParquetFiles {
    public static final long MAX_FILE_BYTES = 32L * 1024 * 1024;
    public static final int MAX_DOCUMENT_BYTES = 128 * 1024;

    private ParquetFiles() { }

    public static boolean identifier(String value) {
        return value != null && value.matches("[a-z][a-z0-9_]{0,62}") && !value.startsWith("rivo_parquet_");
    }

    public static boolean fileIdentifier(String value) {
        return value != null && value.matches("[a-z][a-z0-9_]{0,63}") && !value.startsWith("rivo_parquet_");
    }

    public static String dataset(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("parquet://local/")) throw invalid();
        String name = endpoint.substring("parquet://local/".length());
        if (!identifier(name)) throw invalid();
        return name;
    }

    public static Path directory(String endpoint) throws IOException {
        String configured = System.getenv("RIVOMESH_PARQUET_ROOT");
        var root = Path.of(configured == null || configured.isBlank() ? "data/parquet" : configured).toAbsolutePath();
        var directory = root.resolve(dataset(endpoint));
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS))
            throw new IllegalStateException("PARQUET_DATASET_NOT_VISIBLE");
        var resolved = directory.toRealPath();
        if (!resolved.getParent().equals(root.toRealPath())) throw invalid();
        return resolved;
    }

    public static Path file(Path root, String name) {
        if (!fileIdentifier(name)) throw invalid();
        var file = root.resolve(name + ".parquet");
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS))
            throw new IllegalStateException("PARQUET_FILE_NOT_VISIBLE");
        return file;
    }

    public static List<String> files(Path root) throws IOException {
        try (var stream = Files.list(root)) {
            return stream.filter(file -> Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS))
                    .map(Path::getFileName).map(Path::toString).filter(name -> name.endsWith(".parquet"))
                    .map(name -> name.substring(0, name.length() - 8)).filter(ParquetFiles::fileIdentifier).sorted().toList();
        }
    }

    public static Connection engine() throws SQLException {
        var properties = new Properties();
        properties.setProperty("autoload_known_extensions", "false");
        properties.setProperty("autoinstall_known_extensions", "false");
        properties.setProperty("threads", "1");
        properties.setProperty("memory_limit", "96MiB");
        properties.setProperty("temp_directory", "");
        return new DuckDBDriver().connect("jdbc:duckdb:", properties);
    }

    public static void checkFileSize(Path path) throws IOException {
        if (Files.size(path) > MAX_FILE_BYTES) throw new IllegalStateException("PARQUET_FILE_LIMIT");
    }

    public static java.sql.PreparedStatement select(Connection db, Path path) throws Exception {
        checkFileSize(path);
        var check = db.prepareStatement("SELECT * FROM read_parquet(?) LIMIT 0");
        try (check) {
            check.setString(1, path.toString());
            try (var rows = check.executeQuery()) {
                var meta = rows.getMetaData();
                if (meta.getColumnCount() != 2 || !"record_id".equals(meta.getColumnName(1)) || !"document".equals(meta.getColumnName(2))
                        || meta.getColumnType(1) != java.sql.Types.VARCHAR || meta.getColumnType(2) != java.sql.Types.VARCHAR)
                    throw new IllegalStateException("PARQUET_DOCUMENT_SCHEMA_REQUIRED");
            }
        }
        var query = db.prepareStatement("SELECT record_id, \"document\" FROM read_parquet(?)");
        query.setString(1, path.toString());
        return query;
    }

    public static void document(String id, String json) throws Exception {
        if (id == null || id.isEmpty() || id.indexOf(0) >= 0 || id.getBytes(StandardCharsets.UTF_8).length > 512 || json == null)
            throw new IllegalStateException("PARQUET_DOCUMENT_INVALID");
        if (json.getBytes(StandardCharsets.UTF_8).length > MAX_DOCUMENT_BYTES) throw new IllegalStateException("PARQUET_DOCUMENT_LIMIT");
        if (!Codec.JSON.readTree(json).isObject()) throw new IllegalStateException("PARQUET_DOCUMENT_INVALID");
    }

    public static String digest(Path path) throws Exception {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > MAX_FILE_BYTES)
            throw new IllegalStateException("PARQUET_FILE_NOT_VISIBLE_OR_LIMIT");
        var hash = MessageDigest.getInstance("SHA-256");
        try (InputStream source = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            byte[] buffer = new byte[32768];
            long total = 0;
            for (int length; (length = source.read(buffer)) >= 0;) {
                total += length;
                if (total > MAX_FILE_BYTES) throw new IllegalStateException("PARQUET_FILE_LIMIT");
                hash.update(buffer, 0, length);
            }
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    public static void durablyWrite(Path path, String content) throws IOException {
        Path temporary = Files.createTempFile(path.getParent(), ".rivo_parquet_", ".tmp");
        try {
            Files.writeString(temporary, content);
            force(temporary);
            link(path, temporary);
        } finally { Files.deleteIfExists(temporary); }
    }

    public static void force(Path path) throws IOException {
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) { file.force(true); }
    }

    public static void link(Path destination, Path existing) throws IOException {
        Files.createLink(destination, existing);
        try (var directory = FileChannel.open(destination.getParent(), StandardOpenOption.READ)) { directory.force(true); }
    }

    public static String literal(Path path) { return "'" + path.toString().replace("'", "''") + "'"; }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("PARQUET_ENDPOINT_INVALID"); }
}
