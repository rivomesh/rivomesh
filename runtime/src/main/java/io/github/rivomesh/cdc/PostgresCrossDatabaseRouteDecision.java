package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** The same canonical intent and resolution records are used by each durable coordinator. */
final class PostgresCrossDatabaseRouteDecision implements AutoCloseable {
    record Delivery(String job, String snapshot, String sourceSchemaSha256) {}
    record Intent(int version, UUID operation, String planDigest, UUID coordinator, String originalRole,
                  String candidateRole, Delivery delivery) {
        String witness() throws IOException { return Codec.sha256(Codec.JSON.writeValueAsBytes(this)); }
    }
    enum Outcome { OPEN, COMMIT, ABORT }
    record Attempt(int version, String intentWitness, String gid, String xid) {
        String witness() throws IOException { return Codec.sha256(Codec.JSON.writeValueAsBytes(this)); }
    }
    record Staged(int version, String attemptWitness, List<String> relationOids) {}
    private record Decision(int version, String intentWitness, Outcome outcome) {}

    private static final int MAX_STATE_BYTES = 64 * 1024;
    private static final int VERSION = 1;
    private final PostgresCrossDatabaseRouteExecution.Coordinator coordinator;

    PostgresCrossDatabaseRouteDecision(Path directory, String scope, UUID operation) throws IOException {
        this(new FilesCoordinator(directory, scope, operation));
    }

    PostgresCrossDatabaseRouteDecision(PostgresCrossDatabaseRouteExecution.Coordinator coordinator) {
        this.coordinator = java.util.Objects.requireNonNull(coordinator);
    }

    Intent intent(UUID operation, String expectedDigest) throws Exception {
        var intent = record("intent", Intent.class);
        if (intent != null && (intent.version != VERSION || !operation.equals(intent.operation)
                || !expectedDigest.equals(intent.planDigest) || intent.coordinator == null || intent.coordinator.version() != 4
                || intent.delivery == null || intent.originalRole == null || intent.candidateRole == null)) throw invalid();
        return intent;
    }

    Intent saveIntent(UUID operation, String digest, String originalRole, String candidateRole, Delivery delivery)
            throws Exception {
        if (coordinator.read("decision") != null || coordinator.read("settled") != null) throw invalid();
        var intent = new Intent(VERSION, operation, digest, UUID.randomUUID(), originalRole, candidateRole, delivery);
        write("intent", intent);
        return intent;
    }

    Outcome decision(Intent intent) throws Exception {
        var decision = record("decision", Decision.class);
        if (decision == null) return null;
        if (intent == null || decision.version != VERSION || decision.outcome == null
                || !intent.witness().equals(decision.intentWitness)) throw invalid();
        return decision.outcome;
    }

    void openDecision(Intent intent) throws Exception {
        write("decision", new Decision(VERSION, intent.witness(), Outcome.OPEN));
    }

    void decide(Intent intent, Outcome outcome) throws Exception {
        if (outcome == Outcome.OPEN || decision(intent) != Outcome.OPEN) throw invalid();
        String witness = intent.witness();
        coordinator.write("decision", Codec.JSON.writeValueAsBytes(new Decision(VERSION, witness, Outcome.OPEN)),
                Codec.JSON.writeValueAsBytes(new Decision(VERSION, witness, outcome)));
    }

    boolean abortSettled(Intent intent, Outcome outcome) throws Exception {
        var settled = record("settled", Decision.class);
        if (settled == null) return false;
        if (intent == null || outcome != Outcome.ABORT
                || !new Decision(VERSION, intent.witness(), outcome).equals(settled)) throw invalid();
        return true;
    }

    void settleAbort(Intent intent) throws Exception {
        write("settled", new Decision(VERSION, intent.witness(), Outcome.ABORT));
    }

    Attempt attempt(Intent intent, boolean original, String gid) throws Exception {
        return attempt(intent, original ? "original" : "candidate", gid);
    }

    Attempt attempt(Intent intent, String slot, String gid) throws Exception {
        var attempt = record(slot, Attempt.class);
        if (attempt != null && (!intent.witness().equals(attempt.intentWitness) || attempt.version != VERSION
                || !gid.equals(attempt.gid) || attempt.xid == null || !attempt.xid.matches("[0-9]{1,10}"))) throw invalid();
        return attempt;
    }

    Attempt saveAttempt(Intent intent, boolean original, String gid, String xid) throws Exception {
        return saveAttempt(intent, original ? "original" : "candidate", gid, xid);
    }

    Attempt saveAttempt(Intent intent, String slot, String gid, String xid) throws Exception {
        var attempt = new Attempt(VERSION, intent.witness(), gid, xid);
        write(slot, attempt);
        return attempt;
    }

    Staged staged(Attempt attempt, String slot) throws Exception {
        var record = record(slot, Staged.class);
        if (record != null && (record.version != VERSION || !attempt.witness().equals(record.attemptWitness)
                || record.relationOids == null || record.relationOids.size() != 3
                || record.relationOids.stream().anyMatch(oid -> oid == null || !oid.matches("[1-9][0-9]{0,9}")))) throw invalid();
        return record;
    }

    Staged saveStaged(Attempt attempt, String slot, List<String> relationOids) throws Exception {
        var evidence = new Staged(VERSION, attempt.witness(), relationOids);
        write(slot, evidence);
        return evidence;
    }

    private void write(String slot, Object record) throws Exception {
        byte[] bytes = Codec.JSON.writeValueAsBytes(record);
        if (bytes.length > MAX_STATE_BYTES) throw invalid();
        coordinator.write(slot, null, bytes);
    }

    private <T> T record(String slot, Class<T> type) throws Exception {
        byte[] bytes = coordinator.read(slot);
        if (bytes == null) return null;
        if (bytes.length == 0 || bytes.length > MAX_STATE_BYTES) throw invalid();
        T value;
        try {
            value = Codec.JSON.readerFor(type).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes);
        } catch (IOException malformed) {
            throw invalid();
        }
        if (value == null || !Arrays.equals(bytes, Codec.JSON.writeValueAsBytes(value))) throw invalid();
        return value;
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
    }

    @Override public void close() throws IOException {
        coordinator.close();
    }

    private static final class FilesCoordinator implements PostgresCrossDatabaseRouteExecution.Coordinator {
        private final Path directory;
        private final UUID operation;
        private final FileChannel lockFile;
        private final FileLock lock;

        FilesCoordinator(Path directory, String scope, UUID operation) throws IOException {
            this.directory = directory.toAbsolutePath().normalize();
            this.operation = operation;
            if (!Files.isDirectory(this.directory, NOFOLLOW_LINKS)
                    || !this.directory.equals(this.directory.toRealPath())
                    || !Files.getPosixFilePermissions(this.directory, NOFOLLOW_LINKS).equals(PosixFilePermissions.fromString("rwx------"))) {
                throw new IOException("CROSS_DATABASE_ROUTE_STATE_PRIVATE_DIRECTORY_REQUIRED");
            }
            // Refuse filesystems that cannot durably publish directory entries before any database preparation.
            forceDirectory();
            Path lockPath = this.directory.resolve(scope + ".lock");
            if (Files.exists(lockPath, NOFOLLOW_LINKS)) requirePrivateFile(lockPath);
            lockFile = FileChannel.open(lockPath, java.util.Set.of(CREATE, WRITE, NOFOLLOW_LINKS),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            try {
                lock = lockFile.tryLock();
                if (lock == null) throw new IOException("CROSS_DATABASE_ROUTE_COORDINATOR_BUSY");
            } catch (OverlappingFileLockException failure) {
                lockFile.close();
                throw new IOException("CROSS_DATABASE_ROUTE_COORDINATOR_BUSY");
            } catch (IOException | RuntimeException failure) {
                lockFile.close();
                throw failure;
            }
        }

        @Override public byte[] read(String slot) throws IOException {
            Path file = path(slot);
            if (Files.notExists(file, NOFOLLOW_LINKS)) return null;
            requirePrivateFile(file);
            // The previous process could have received an error just after publishing the file.
            try (var data = FileChannel.open(file, READ, NOFOLLOW_LINKS)) { data.force(true); }
            forceDirectory();
            try (var input = Files.newInputStream(file, READ, NOFOLLOW_LINKS)) {
                return input.readNBytes(MAX_STATE_BYTES + 1);
            }
        }

        @Override public void write(String slot, byte[] expected, byte[] value) throws IOException {
            Path file = path(slot);
            if (expected == null) {
                PostgresCrossDatabaseRoutePlan.writeNew(file, value);
                return;
            }
            if (!Arrays.equals(expected, read(slot))) throw invalid();
            Path temporary = Files.createTempFile(directory, ".rivomesh-route-decision-", ".tmp",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            try {
                try (var output = FileChannel.open(temporary, WRITE, NOFOLLOW_LINKS)) {
                    var data = ByteBuffer.wrap(value);
                    while (data.hasRemaining()) output.write(data);
                    output.force(true);
                }
                // Only the OPEN decision can be replaced. The scope lock covers the comparison and rename.
                Files.move(temporary, file, ATOMIC_MOVE, REPLACE_EXISTING);
                forceDirectory();
            } finally {
                Files.deleteIfExists(temporary);
            }
        }

        private Path path(String slot) { return directory.resolve(operation + "." + slot + ".json"); }

        private static void requirePrivateFile(Path file) throws IOException {
            if (!Files.isRegularFile(file, NOFOLLOW_LINKS)
                    || !Files.getPosixFilePermissions(file, NOFOLLOW_LINKS).equals(PosixFilePermissions.fromString("rw-------")))
                throw invalid();
        }

        private void forceDirectory() throws IOException {
            try (var channel = FileChannel.open(directory, READ)) { channel.force(true); }
        }

        @Override public void close() throws IOException {
            try (lockFile) { lock.release(); }
        }
    }
}
