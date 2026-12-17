package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;
import io.github.rivomesh.api.EmbeddedStorage.FileMode;

import io.github.rivomesh.Model;
import org.apache.ratis.io.MD5Hash;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.MD5FileUtil;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.zip.ZipInputStream;

import static io.github.rivomesh.platform.RatisControlStore.Item;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Page;
import static io.github.rivomesh.platform.RatisControlStore.Query;
import static io.github.rivomesh.platform.RatisControlStore.Result;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Keeps a private, rebuildable projection of committed Raft entries. */
final class RatisControlStateMachine extends BaseStateMachine {
    private static final String DATABASE_FILE = "state.mv.db";
    private static final String SNAPSHOT_MARKER = "snapshot-required";
    private static final int SCHEMA = 1;
    private final SimpleStateMachineStorage snapshots = new SimpleStateMachineStorage();
    private final RatisPeerAdmission admission;
    private Path snapshotDirectory;
    private Path projectionDirectory;
    private Connection connection;
    private boolean failed;

    RatisControlStateMachine(RatisPeerAdmission admission) {
        this.admission = admission;
    }

    @Override
    public synchronized void initialize(RaftServer server, RaftGroupId group, RaftStorage storage) throws IOException {
        super.initialize(server, group, storage);
        snapshots.init(storage);
        snapshotDirectory = storage.getStorageDir().getStateMachineDir().toPath();
        projectionDirectory = storage.getStorageDir().getRoot().toPath().resolve("control-projection");
        Files.createDirectories(projectionDirectory);
        restore();
        getLifeCycle().transition(LifeCycle.State.STARTING);
        getLifeCycle().transition(LifeCycle.State.RUNNING);
    }

    @Override
    public SimpleStateMachineStorage getStateMachineStorage() {
        return snapshots;
    }

    @Override
    public synchronized void pause() {
        getLifeCycle().transitionIfNotEqual(LifeCycle.State.PAUSING);
        getLifeCycle().transition(LifeCycle.State.PAUSED);
    }

    @Override
    public synchronized void reinitialize() throws IOException {
        restore();
        getLifeCycle().transition(LifeCycle.State.STARTING);
        getLifeCycle().transition(LifeCycle.State.RUNNING);
    }

    private void restore() throws IOException {
        closeProjection();
        var snapshot = snapshots.loadLatestSnapshot();
        // Refuse a missing newest checksum instead of silently rewinding to an older snapshot.
        try (var files = Files.list(snapshotDirectory)) {
            boolean unusable = files
                    .filter(file -> SimpleStateMachineStorage.SNAPSHOT_REGEX.matcher(file.getFileName().toString()).matches())
                    .anyMatch(file -> snapshot == null || SimpleStateMachineStorage
                            .getTermIndexFromSnapshotFile(file.toFile()).getIndex() > snapshot.getIndex());
            long minimumIndex = requiredSnapshotIndex();
            if (unusable || (snapshot == null ? minimumIndex >= 0 : snapshot.getIndex() < minimumIndex)) {
                throw new IOException("CONTROL_SNAPSHOT_MISSING");
            }
        }

        Path staged = Files.createTempDirectory(projectionDirectory, "restore-");
        try {
            if (snapshot != null) {
                var file = snapshot.getFile();
                var digest = file.getFileDigest();
                if (digest == null || !digest.equals(MD5FileUtil.computeMd5ForFile(file.getPath().toFile()))) {
                    throw new IOException("CONTROL_SNAPSHOT_CHECKSUM_INVALID");
                }
                try (var input = new ZipInputStream(Files.newInputStream(file.getPath()))) {
                    var entry = input.getNextEntry();
                    if (entry == null || !DATABASE_FILE.equals(entry.getName()) || entry.isDirectory()) {
                        throw new IOException("CONTROL_SNAPSHOT_FORMAT_INVALID");
                    }
                    Files.copy(input, staged.resolve(DATABASE_FILE));
                    if (input.getNextEntry() != null) {
                        throw new IOException("CONTROL_SNAPSHOT_FORMAT_INVALID");
                    }
                }
            }
            try (Connection next = open(staged)) {
                if (snapshot == null) {
                    createProjection(next);
                }
                RatisResourceAdmission.create(next);
                var index = projectionIndex(next);
                if (!index.equals(snapshot == null ? TermIndex.INITIAL_VALUE : snapshot.getTermIndex())) {
                    throw new IOException("CONTROL_SNAPSHOT_POSITION_MISMATCH");
                }
                setLastAppliedTermIndex(index);
            }
            Files.move(staged.resolve(DATABASE_FILE), projectionDirectory.resolve(DATABASE_FILE),
                    StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            if (snapshot != null) {
                markSnapshotRequired(snapshot.getIndex());
            }
            connection = open(projectionDirectory);
            connection.setAutoCommit(false);
            updateAdmission();
            failed = false;
        } catch (SQLException error) {
            closeProjection();
            throw new IOException("CONTROL_PROJECTION_RECOVERY_FAILED", error);
        } finally {
            Files.deleteIfExists(staged.resolve(DATABASE_FILE));
            Files.deleteIfExists(staged.resolve("state.trace.db"));
            Files.delete(staged);
        }
    }

    private static Connection open(Path directory) throws SQLException {
        String database = directory.resolve("state").toAbsolutePath().toString();
        if (database.indexOf(';') >= 0 || database.chars().anyMatch(c -> c == '\r' || c == '\n')) {
            throw new SQLException("CONTROL_PROJECTION_PATH_INVALID");
        }
        // Recovery rebuilds this projection from a durable snapshot and the Raft log.
        return DriverManager.getConnection(EmbeddedStorage.require().url(Path.of(database), FileMode.CONTROL), "sa", "");
    }

    private void createProjection(Connection db) throws SQLException {
        try (var ddl = db.createStatement()) {
            ddl.execute("CREATE TABLE control_root (singleton INT PRIMARY KEY, group_id VARCHAR(128) NOT NULL, "
                    + "schema_version INT NOT NULL, applied_term BIGINT NOT NULL, applied_index BIGINT NOT NULL)");
            ddl.execute("CREATE TABLE control_values (item_key VARCHAR(128) PRIMARY KEY, "
                    + "item_value CLOB NOT NULL, revision BIGINT NOT NULL)");
            ddl.execute("CREATE TABLE control_receipts (request_id UUID PRIMARY KEY, digest BINARY(32) NOT NULL, "
                    + "status VARCHAR(24) NOT NULL, revision BIGINT NOT NULL)");
        }
        try (var insert = db.prepareStatement("INSERT INTO control_root VALUES (1, ?, ?, ?, ?)")) {
            insert.setString(1, getGroupId().getUuid().toString());
            insert.setInt(2, SCHEMA);
            insert.setLong(3, TermIndex.INITIAL_VALUE.getTerm());
            insert.setLong(4, TermIndex.INITIAL_VALUE.getIndex());
            insert.executeUpdate();
        }
    }

    private TermIndex projectionIndex(Connection db) throws SQLException, IOException {
        try (var query = db.createStatement(); var root = query.executeQuery(
                "SELECT group_id, schema_version, applied_term, applied_index FROM control_root WHERE singleton=1")) {
            if (!root.next() || !getGroupId().getUuid().toString().equals(root.getString(1)) || root.getInt(2) != SCHEMA) {
                throw new IOException("CONTROL_PROJECTION_IDENTITY_MISMATCH");
            }
            return TermIndex.valueOf(root.getLong(3), root.getLong(4));
        }
    }

    @Override
    public TransactionContext startTransaction(RaftClientRequest request) throws IOException {
        var mutation = decodeMutation(request.getMessage());
        if (admission != null) {
            for (var change : mutation.changes()) {
                if (RatisVoterMembership.KEY.equals(change.key())) {
                    Model.JSON.readValue(change.value(), RatisVoterMembership.State.class);
                }
            }
        }
        return super.startTransaction(request);
    }

    @Override
    public synchronized CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        try {
            requireProjection();
            var log = transaction.getLogEntry();
            byte[] content = log.getStateMachineLogEntry().getLogData().toByteArray();
            Mutation mutation = decodeMutation(Message.valueOf(log.getStateMachineLogEntry().getLogData()));
            Result result = applyMutation(mutation, sha256(content), log.getIndex());
            commitIndex(log.getTerm(), log.getIndex());
            if (admission != null && mutation.changes().stream().anyMatch(change -> RatisVoterMembership.KEY.equals(change.key()))) {
                updateAdmission();
            }
            return CompletableFuture.completedFuture(RatisControlStore.message(result));
        } catch (IOException | SQLException failure) {
            invalidate(failure);
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void updateAdmission() throws SQLException, IOException {
        if (admission == null) return;
        var value = read(RatisVoterMembership.KEY);
        admission.membership(value.revision() == 0 ? null
                : Model.JSON.readValue(value.value(), RatisVoterMembership.State.class));
    }

    private static Mutation decodeMutation(Message message) throws IOException {
        var bytes = message.getContent();
        // JSON escaping can use up to six bytes per input byte.
        if (bytes.size() > RatisControlStore.MAX_MUTATION_BYTES) {
            throw new IOException("CONTROL_MUTATION_TOO_LARGE");
        }
        return Model.JSON.readValue(bytes.toByteArray(), Mutation.class);
    }

    private Result applyMutation(Mutation mutation, byte[] digest, long index) throws SQLException {
        // A heartbeat replay uses its observed version. It can renew again after reading a newer
        // registration, so retaining separate receipts for each renewal only grows snapshots.
        if (mutation.leaseHeartbeat()) return changeValues(mutation, index);
        try (var query = connection.prepareStatement(
                "SELECT digest, status, revision FROM control_receipts WHERE request_id=?")) {
            query.setObject(1, mutation.requestId());
            try (var row = query.executeQuery()) {
                if (row.next()) {
                    return MessageDigest.isEqual(row.getBytes(1), digest)
                            ? new Result(Status.valueOf(row.getString(2)), row.getLong(3))
                            : new Result(Status.REQUEST_ID_CONFLICT, 0);
                }
            }
        }

        Result result = changeValues(mutation, index);
        try (var insert = connection.prepareStatement("INSERT INTO control_receipts VALUES (?, ?, ?, ?)")) {
            insert.setObject(1, mutation.requestId());
            insert.setBytes(2, digest);
            insert.setString(3, result.status().name());
            insert.setLong(4, result.revision());
            insert.executeUpdate();
        }
        return result;
    }

    private Result changeValues(Mutation mutation, long index) throws SQLException {
        // Compare guard keys without rewriting owner records or refreshing registrations.
        if (!mutation.tenantChecks().isEmpty()) {
            try (var lookup = connection.prepareStatement("SELECT revision FROM control_values WHERE item_key=?")) {
                for (var expected : mutation.tenantChecks().entrySet()) {
                    lookup.setString(1, expected.getKey());
                    try (var row = lookup.executeQuery()) {
                        long actual = row.next() ? row.getLong(1) : 0L;
                        if (actual != expected.getValue()) return new Result(Status.REVISION_MISMATCH, actual);
                    }
                }
            }
        }
        for (var change : mutation.changes()) {
            long current = read(change.key()).revision();
            if (change.expectedRevision() != current) {
                return new Result(Status.REVISION_MISMATCH, current);
            }
        }
        if (mutation.resources() != null) {
            Status status = RatisResourceAdmission.reserve(connection, mutation.resources());
            if (status != Status.APPLIED) return new Result(status, index);
        }
        try (var update = connection.prepareStatement("MERGE INTO control_values KEY(item_key) VALUES (?, ?, ?)")) {
            for (var change : mutation.changes()) {
                update.setString(1, change.key());
                update.setString(2, change.value());
                update.setLong(3, index);
                update.addBatch();
            }
            update.executeBatch();
        }
        return new Result(Status.APPLIED, index);
    }

    @Override
    public synchronized void notifyTermIndexUpdated(long term, long index) {
        if (failed || index <= getLastAppliedTermIndex().getIndex()) {
            return;
        }
        try {
            requireProjection();
            commitIndex(term, index);
        } catch (SQLException | IOException failure) {
            invalidate(failure);
            throw new IllegalStateException("CONTROL_PROJECTION_UNAVAILABLE", failure);
        }
    }

    private void commitIndex(long term, long index) throws SQLException, IOException {
        if (index <= getLastAppliedTermIndex().getIndex()) {
            throw new IOException("CONTROL_PROJECTION_INDEX_REGRESSION");
        }
        try (var update = connection.prepareStatement(
                "UPDATE control_root SET applied_term=?, applied_index=? WHERE singleton=1")) {
            update.setLong(1, term);
            update.setLong(2, index);
            update.executeUpdate();
        }
        connection.commit();
        updateLastAppliedTermIndex(term, index);
    }

    @Override
    public synchronized CompletableFuture<Message> query(Message request) {
        Query query;
        try {
            if (request.getContent().size() > 1024) {
                throw new IOException("CONTROL_QUERY_INVALID");
            }
            query = Model.JSON.readValue(request.getContent().toByteArray(), Query.class);
        } catch (IOException | IllegalArgumentException invalid) {
            return CompletableFuture.failedFuture(invalid);
        }
        try {
            return CompletableFuture.completedFuture(RatisControlStore.message(readProjection(query)));
        } catch (IOException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    synchronized <T> T appliedHint(Query query, Class<T> type) throws IOException {
        if (getLifeCycle().getCurrentState() != LifeCycle.State.RUNNING)
            throw new IOException("CONTROL_PROJECTION_UNAVAILABLE");
        return type.cast(readProjection(query));
    }

    private Object readProjection(Query query) throws IOException {
        requireProjection();
        try {
            Object result = query.physicalClaim() != null ? RatisResourceAdmission.physicalClaimOccupied(connection, query.physicalClaim())
                    : query.limit() == 0 ? read(query.key()) : scan(query);
            connection.commit();
            return result;
        } catch (SQLException failure) {
            invalidate(failure);
            throw new IOException("CONTROL_PROJECTION_READ_FAILED", failure);
        }
    }

    private Value read(String key) throws SQLException {
        try (var query = connection.prepareStatement("SELECT revision, item_value FROM control_values WHERE item_key=?")) {
            query.setString(1, key);
            try (var result = query.executeQuery()) {
                return result.next() ? new Value(result.getLong(1), result.getString(2)) : new Value(0, null);
            }
        }
    }

    private Page scan(Query request) throws SQLException {
        var items = new ArrayList<Item>();
        String prefix = request.key();
        int last = prefix.length() - 1;
        // Control keys are ASCII. The next prefix bounds the indexed range, even when the cursor is empty.
        String upper = prefix.substring(0, last) + (char) (prefix.charAt(last) + 1);
        try (var query = connection.prepareStatement(
                "SELECT item_key, revision, item_value FROM control_values "
                        + "WHERE item_key>=? AND item_key<? AND item_key>? ORDER BY item_key LIMIT ?")) {
            query.setString(1, prefix);
            query.setString(2, upper);
            query.setString(3, request.after());
            query.setInt(4, request.limit());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    items.add(new Item(rows.getString(1), new Value(rows.getLong(2), rows.getString(3))));
                }
            }
        }
        return new Page(items);
    }

    @Override
    public synchronized long takeSnapshot() throws IOException {
        requireProjection();
        TermIndex index = getLastAppliedTermIndex();
        if (index.getIndex() < 0) {
            return index.getIndex();
        }
        if (snapshots.getLatestSnapshot() != null && snapshots.getLatestSnapshot().getTermIndex().equals(index)) {
            return index.getIndex();
        }
        Path temporary = Files.createTempFile(snapshotDirectory, "control-backup-", ".zip");
        try {
            try (var flush = connection.createStatement()) {
                flush.execute("CHECKPOINT SYNC");
            }
            try (var backup = connection.prepareStatement("BACKUP TO ?")) {
                backup.setString(1, temporary.toString());
                backup.execute();
            }
            try (var bytes = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                bytes.force(true);
            }
            MD5Hash digest = MD5FileUtil.computeMd5ForFile(temporary.toFile());
            var file = snapshots.getSnapshotFile(index.getTerm(), index.getIndex());
            MD5FileUtil.saveMD5File(file, digest);
            Files.move(temporary, file.toPath(), StandardCopyOption.ATOMIC_MOVE);
            try (var directory = FileChannel.open(snapshotDirectory, StandardOpenOption.READ)) {
                directory.force(true);
            }
            markSnapshotRequired(index.getIndex());
            snapshots.updateLatestSnapshot(new SingleFileSnapshotInfo(new FileInfo(file.toPath(), digest), index));
            return index.getIndex();
        } catch (SQLException failure) {
            throw new IOException("CONTROL_SNAPSHOT_WRITE_FAILED", failure);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private long requiredSnapshotIndex() throws IOException {
        Path marker = projectionDirectory.resolve(SNAPSHOT_MARKER);
        if (!Files.exists(marker)) {
            return -1;
        }
        try {
            long index = Long.parseLong(new String(PrivateFiles.read(marker, 32), StandardCharsets.US_ASCII));
            if (index >= 0) {
                return index;
            }
        } catch (NumberFormatException invalid) {
            throw new IOException("CONTROL_SNAPSHOT_MARKER_INVALID", invalid);
        }
        throw new IOException("CONTROL_SNAPSHOT_MARKER_INVALID");
    }

    private void markSnapshotRequired(long index) throws IOException {
        PrivateFiles.write(projectionDirectory.resolve(SNAPSHOT_MARKER),
                Long.toString(index).getBytes(StandardCharsets.US_ASCII));
    }

    private void requireProjection() throws IOException {
        if (failed || connection == null) {
            throw new IOException("CONTROL_PROJECTION_UNAVAILABLE");
        }
    }

    private void invalidate(Exception failure) {
        failed = true;
        if (connection != null) {
            try {
                connection.rollback();
            } catch (SQLException rollback) {
                failure.addSuppressed(rollback);
            }
        }
    }

    private void closeProjection() throws IOException {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException failure) {
                throw new IOException("CONTROL_PROJECTION_CLOSE_FAILED", failure);
            } finally {
                connection = null;
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        closeProjection();
    }

    private static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
