package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.JdbcConnections;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.zip.ZipInputStream;

/** Prepares a renamed copy of a stopped local journal before a standalone task is cut over. */
public final class LocalJournalNamespaceMigration {
    private static final String DATABASE = "rivomesh.mv.db";

    private LocalJournalNamespaceMigration() {}

    public record Result(String pipelineId, String fromNamespace, String toNamespace, String generation,
                         long lastSequence, long normalizedSequence, Map<String,Long> acknowledgments) {}

    private record Checkpoint(String digest, String generation, long lastSequence, long normalizedSequence,
                              Map<String,Long> acknowledgments, H2JournalObjects.Catalog catalog) {
        Checkpoint renamed() {
            return new Checkpoint(digest, generation, lastSequence, normalizedSequence, acknowledgments,
                    catalog.renamed());
        }
    }

    public static boolean supportsManaged(PipelineConfig config) {
        return "LOCAL".equals(config.journal.mode) && !config.journal.replicateLocalJournal
                && config.journal.writerAssignment == null && !config.kafkaHistoryFromFirstSend
                && !config.journal.managedWriter && !config.journal.splitStoreHandoff;
    }

    /** The managed path is private to the controller. Publish only after preparing and verifying a complete image. */
    public static Result migrateManaged(PipelineConfig config, String operation, Runnable authorize) throws Exception {
        if (!supportsManaged(config)) throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
        if (operation == null || !operation.matches("[A-Za-z0-9_-]{8,128}"))
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_OPERATION_INVALID");
        Objects.requireNonNull(authorize).run();
        Path directory = config.localDirectory();
        Path active = directory.resolve(DATABASE);
        Path retained = directory.resolve("before-rename-" + operation + ".mv.db");
        Path stage = directory.resolve(".rename-" + operation);
        if (!Files.isRegularFile(active, LinkOption.NOFOLLOW_LINKS) || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)
                || directory.toString().chars().anyMatch(ch -> ch == ';' || ch < 32))
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_PATH_INVALID");

        // H2's MVStore takes the same exclusive file lock. Keep it through atomic publication.
        try (var live = FileChannel.open(active, StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = exclusive(live)) {
            cleanStage(stage);
            boolean posix = Files.getFileStore(directory).supportsFileAttributeView("posix");
            if (posix) Files.createDirectory(stage, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            else Files.createDirectory(stage);
            Path pristine = stage.resolve("original.mv.db"), image = stage.resolve(DATABASE);
            try {
                try (var snapshot = FileChannel.open(pristine, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    long size = live.size(), offset = 0;
                    while (offset < size) {
                        long count = live.transferTo(offset, size - offset, snapshot);
                        if (count <= 0) throw new IOException("LOCAL_JOURNAL_MIGRATION_IMAGE_INVALID");
                        offset += count;
                    }
                    snapshot.force(true);
                }
                Files.copy(pristine, image);
                var previous = imageJob(config, stage);
                var before = imageCheckpoint(config, stage, previous.namespace());
                String renamed = config.journal.namespace;
                if (renamed.equals(previous.namespace()) && before.equals(before.renamed())) {
                    if (!Files.isRegularFile(retained, LinkOption.NOFOLLOW_LINKS))
                        throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_NO_CHANGES");
                    Files.copy(retained, image, StandardCopyOption.REPLACE_EXISTING);
                    var original = imageJob(config, stage);
                    var originalCut = imageCheckpoint(config, stage, original.namespace());
                    if (!before.equals(originalCut.renamed()))
                        throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
                    forceDirectory(directory);
                    return result(config, original.namespace(), renamed, originalCut);
                }

                prepareImage(config, config, stage, previous.namespace(), before);
                if (posix) {
                    var privateFile = PosixFilePermissions.fromString("rw-------");
                    Files.setPosixFilePermissions(pristine, privateFile);
                    Files.setPosixFilePermissions(image, privateFile);
                }
                authorize.run();
                if (Files.notExists(retained, LinkOption.NOFOLLOW_LINKS)) Files.createLink(retained, pristine);
                else if (!Files.isRegularFile(retained, LinkOption.NOFOLLOW_LINKS) || Files.mismatch(retained, pristine) != -1)
                    throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_BACKUP_CHANGED");
                forceDirectory(directory);
                try (var replacement = FileChannel.open(image, StandardOpenOption.WRITE); var reserved = exclusive(replacement)) {
                    replacement.force(true);
                    authorize.run();
                    Files.move(image, active, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    forceDirectory(directory);
                }
                return result(config, previous.namespace(), renamed, before);
            } finally {
                cleanStage(stage);
            }
        }
    }

    private static FileLock exclusive(FileChannel channel) throws IOException {
        try {
            FileLock lock = channel.tryLock();
            if (lock != null) return lock;
        } catch (OverlappingFileLockException occupied) {
            throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED", occupied);
        }
        throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
    }

    private static void cleanStage(Path stage) throws IOException {
        if (Files.notExists(stage, LinkOption.NOFOLLOW_LINKS)) return;
        if (!Files.isDirectory(stage, LinkOption.NOFOLLOW_LINKS)) throw new IOException("LOCAL_JOURNAL_MIGRATION_PATH_INVALID");
        Files.deleteIfExists(stage.resolve(DATABASE));
        Files.deleteIfExists(stage.resolve("original.mv.db"));
        Files.delete(stage);
    }

    private static JdbcJournal.LocalJob imageJob(PipelineConfig config, Path directory) throws Exception {
        var settings = offlineSettings(config, directory);
        try (var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password)) {
            var job = JdbcJournal.findLocalJob(connection, config.pipelineId);
            if (job == null) throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_JOB_MISSING");
            return job;
        }
    }

    private static Checkpoint imageCheckpoint(PipelineConfig config, Path directory, String namespace) throws Exception {
        var settings = offlineSettings(config, directory);
        settings.namespace = namespace;
        try (var journal = JdbcJournal.openForLocalMigration(settings); var connection = journal.connect()) {
            return checkpoint(config, journal, connection);
        }
    }

    public static Result copy(PipelineConfig original, PipelineConfig candidate) throws Exception {
        requireOfflineProfile(original);
        requireOfflineProfile(candidate);
        if (!original.fingerprint().equals(candidate.fingerprint()))
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_IDENTITY_CHANGED");

        String former = original.journal.namespace, renamed = candidate.journal.namespace;
        String identifier = "[A-Za-z_][A-Za-z0-9_]{0,62}";
        if (former == null || renamed == null || !former.matches(identifier) || !renamed.matches(identifier))
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_NAMESPACE_INVALID");

        Path source = original.localDirectory().toRealPath();
        Path configured = candidate.localDirectory();
        if (configured.getParent() == null)
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_PATH_INVALID");
        Path parent = configured.getParent().toRealPath();
        Path destination = parent.resolve(configured.getFileName());
        if (!Files.isRegularFile(source.resolve(DATABASE), LinkOption.NOFOLLOW_LINKS)
                || destination.startsWith(source) || !Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)
                || (source.toString()+parent).chars().anyMatch(ch -> ch==';' || ch<32))
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_PATH_INVALID");

        var privateDirectory = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));
        boolean posix = Files.getFileStore(parent).supportsFileAttributeView("posix");
        Path stage = posix ? Files.createTempDirectory(parent, ".rivomesh-migration-", privateDirectory)
                : Files.createTempDirectory(parent, ".rivomesh-migration-");
        Path archive = stage.resolve("backup.zip"), image = stage.resolve(DATABASE);
        try (var journal = JdbcJournal.openForLocalMigration(offlineSettings(original, source));
             var connection = journal.connect()) {
            requireExclusive(connection);
            Checkpoint before = checkpoint(original, journal, connection);
            Checkpoint expected = before.renamed();
            if (former.equals(renamed) && before.equals(expected))
                throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_NO_CHANGES");
            journal.backupLocal(connection, archive);
            extract(archive, image);
            prepareImage(original, candidate, stage, former, before);

            if (posix) Files.setPosixFilePermissions(image, PosixFilePermissions.fromString("rw-------"));
            try (var file = FileChannel.open(image, StandardOpenOption.WRITE)) { file.force(true); }
            if (posix) Files.createDirectory(destination, privateDirectory);
            else Files.createDirectory(destination);
            try {
                Files.createLink(destination.resolve(DATABASE), image);
            } catch (IOException | UnsupportedOperationException failure) {
                try { Files.delete(destination); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
            forceDirectory(destination);
            forceDirectory(parent);
            return result(original, former, renamed, before);
        } catch (SQLException failure) {
            if (failure.getErrorCode() == 90020)
                throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED", failure);
            throw failure;
        } finally {
            Files.deleteIfExists(archive);
            Files.deleteIfExists(image);
            Files.delete(stage);
        }
    }

    private static void prepareImage(PipelineConfig original, PipelineConfig candidate, Path stage,
                                     String former, Checkpoint before) throws Exception {
        var settings = offlineSettings(original, stage);
        settings.namespace = former;
        String renamed = candidate.journal.namespace;
        try (var copy = JdbcJournal.openForLocalMigration(settings);
             var db = copy.connect(); var command = db.createStatement()) {
            if (!before.equals(checkpoint(original, copy, db)))
                throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
            H2JournalObjects.rename(db, former, before.catalog);
            if (!former.equals(renamed))
                command.execute("ALTER SCHEMA " + H2JournalObjects.quote(former)
                        + " RENAME TO " + H2JournalObjects.quote(renamed));
        }
        try (var copy = new JdbcJournal(offlineSettings(candidate, stage)); var db = copy.connect()) {
            if (!before.renamed().equals(checkpoint(candidate, copy, db)))
                throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
        }
    }

    private static Result result(PipelineConfig config, String former, String renamed, Checkpoint cut) {
        return new Result(config.pipelineId, former, renamed, cut.generation, cut.lastSequence,
                cut.normalizedSequence, cut.acknowledgments);
    }

    private static void requireOfflineProfile(PipelineConfig config) {
        if (!"LOCAL".equals(config.journal.mode) || config.journal.replicateLocalJournal
                || config.journal.writerAssignment != null || config.kafkaHistoryFromFirstSend)
            throw new IllegalArgumentException("LOCAL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
    }

    private static JdbcJournal.Settings offlineSettings(PipelineConfig config, Path location) {
        JdbcJournal.Settings settings = config.journalSettings();
        settings.url = "jdbc:h2:file:" + location.resolve("rivomesh")
                + ";IFEXISTS=TRUE;AUTO_SERVER=FALSE;WRITE_DELAY=0;TRACE_LEVEL_FILE=0";
        return settings;
    }

    private static void requireExclusive(Connection connection) throws SQLException {
        try (var command = connection.createStatement()) {
            command.execute("SET EXCLUSIVE 1");
            try (var sessions = command.executeQuery("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS")) {
                sessions.next();
                // The journal owns an anchor and this connection.
                if (sessions.getLong(1) != 2)
                    throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
            }
        }
    }

    private static Checkpoint checkpoint(PipelineConfig config, JdbcJournal journal, Connection connection) throws Exception {
        journal.verifyIdentity(connection, config.fingerprint(), config.subscribers());
        try (var query = connection.createStatement();
             var tasks = query.executeQuery("SELECT COUNT(*) FROM " + journal.table("job"))) {
            tasks.next();
            if (tasks.getLong(1) != 1) throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_SHARED_NAMESPACE");
        }
        Map<String,Object> state = new TreeMap<>(journal.assignmentLock(connection));
        if (state.get("owner") != null && (long)state.get("lease") > journal.now(connection))
            throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
        List<Journal.Subscription> subscribers = journal.subscriptions(connection);
        var receipts = new TreeMap<String,Long>();
        for (var subscriber : subscribers) receipts.put(subscriber.id, subscriber.acknowledged);
        long next = (long)state.get("next"), normalized = (long)state.get("normalized");
        if (next < 1 || normalized < 0 || normalized >= next
                || receipts.values().stream().anyMatch(ack -> ack < 0 || ack >= next))
            throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
        try (var query = connection.prepareStatement("SELECT 1 FROM " + journal.table("log")
                + " WHERE pipeline_id=? AND stream_seq>=? LIMIT 1")) {
            query.setString(1, config.pipelineId);
            query.setLong(2, next);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
            }
        }

        return new Checkpoint(Codec.sha256(Codec.encode(List.of(state, subscribers))),
                (String)state.get("generation"), next - 1, normalized,
                Map.copyOf(receipts), H2JournalObjects.catalog(connection, journal.settings.namespace));
    }

    private static void extract(Path archive, Path image) throws IOException {
        try (var input = new ZipInputStream(Files.newInputStream(archive))) {
            var entry = input.getNextEntry();
            if (entry == null || entry.isDirectory()
                    || !(DATABASE.equals(entry.getName()) || ("/" + DATABASE).equals(entry.getName())))
                throw new IOException("LOCAL_JOURNAL_MIGRATION_IMAGE_INVALID");
            try (var output = Files.newOutputStream(image, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                if (input.transferTo(output) == 0 || input.getNextEntry() != null)
                    throw new IOException("LOCAL_JOURNAL_MIGRATION_IMAGE_INVALID");
            }
        }
    }

    private static void forceDirectory(Path path) throws IOException {
        try (var directory = FileChannel.open(path, StandardOpenOption.READ)) { directory.force(true); }
        catch (AccessDeniedException | UnsupportedOperationException ignored) { /* Some platforms cannot fsync directories. */ }
    }
}
