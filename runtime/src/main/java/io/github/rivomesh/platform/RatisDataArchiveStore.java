package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Query;
import static io.github.rivomesh.platform.RatisControlStore.Result;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Publishes immutable local journal images to a dedicated data group, using two bounded slots per pipeline. */
final class RatisDataArchiveStore {
    private static final int PART_BYTES = 96 * 1024;
    static final int MAX_ARCHIVE_BYTES = PART_BYTES * 64;

    record Image(UUID operation, int slot, String pipeline, String generation, String fingerprint,
                 long journalEpoch, long capturedSequence, int bytes, String sha256) {}
    record Head(Image committed, Image pending) {}
    record Download(Image image, byte[] content) {}
    record Writer(UUID incarnation, long epoch, long expiresAt) {}

    private final RaftClient client;
    private final ControlCipher cipher;
    private final UUID incarnation;

    RatisDataArchiveStore(RaftClient client, ControlCipher cipher) {
        this(client, cipher, null);
    }

    RatisDataArchiveStore(RaftClient client, ControlCipher cipher, UUID incarnation) {
        this.client = client;
        this.cipher = cipher;
        this.incarnation = incarnation;
    }

    boolean acquire(String pipeline, long leaseMillis) throws IOException {
        String key = writerKey(key(pipeline));
        for (int attempt = 0; attempt < 8; attempt++) {
            var before = read(key);
            var writer = writer(key, before);
            long now = System.currentTimeMillis();
            if (writer != null && writer.expiresAt() > now && !incarnation.equals(writer.incarnation())) return false;
            long epoch = writer == null ? 1 : writer.incarnation().equals(incarnation) && writer.expiresAt() > now
                    ? writer.epoch() : Math.addExact(writer.epoch(), 1);
            var proposed = new Writer(incarnation, epoch, Math.addExact(now, leaseMillis));
            if (commit(new Change(key, before.revision(), cipher.seal(key, Model.JSON.writeValueAsString(proposed))))) return true;
        }
        throw new IOException("DATA_REPLICA_WRITER_UNCONFIRMED");
    }

    boolean renew(String pipeline, long leaseMillis) throws IOException {
        String key = writerKey(key(pipeline));
        for (int attempt = 0; attempt < 8; attempt++) {
            var before = read(key);
            var writer = writer(key, before);
            long now = System.currentTimeMillis();
            if (writer == null || writer.expiresAt() <= now || !incarnation.equals(writer.incarnation())) return false;
            var next = new Writer(incarnation, writer.epoch(), Math.addExact(now, leaseMillis));
            if (commit(new Change(key, before.revision(), cipher.seal(key, Model.JSON.writeValueAsString(next))))) return true;
        }
        throw new IOException("DATA_REPLICA_WRITER_UNCONFIRMED");
    }

    void release(String pipeline) throws IOException {
        String key = writerKey(key(pipeline));
        for (int attempt = 0; attempt < 8; attempt++) {
            var before = read(key);
            var holder = writer(key, before);
            if (holder == null || !incarnation.equals(holder.incarnation())) return;
            var expired = new Writer(incarnation, holder.epoch(), 0);
            if (commit(new Change(key, before.revision(), cipher.seal(key, Model.JSON.writeValueAsString(expired))))) return;
        }
        throw new IOException("DATA_REPLICA_WRITER_UNCONFIRMED");
    }

    void discardInterruptedPublication(String pipeline) throws IOException {
        String root = key(pipeline);
        for (int attempt = 0; attempt < 8; attempt++) {
            var before = read(root);
            var head = head(root, before);
            if (head.pending() == null) return;
            if (commitPublication(root, new Change(root, before.revision(), sealHead(root, new Head(head.committed(), null))))) return;
        }
        throw new IOException("DATA_REPLICA_PUBLICATION_UNCONFIRMED");
    }

    private static String writerKey(String root) {
        return root + "/writer";
    }

    private Writer writer(String key, Value value) throws IOException {
        return value.value() == null || value.value().isEmpty() ? null
                : Model.JSON.readValue(cipher.open(key, value.value()), Writer.class);
    }

    private boolean commitPublication(String root, Change... changes) throws IOException {
        String guard = writerKey(root);
        var before = read(guard);
        var writer = writer(guard, before);
        if (incarnation == null ? writer != null
                : writer == null || !incarnation.equals(writer.incarnation()) || writer.expiresAt() <= System.currentTimeMillis()) {
            throw new TaskService.Conflict("DATA_REPLICA_WRITER_FENCED");
        }
        // Bind publication to this lease version. An unclaimed archive remains a separate explicit profile.
        var guarded = new java.util.ArrayList<>(List.of(changes));
        guarded.add(new Change(guard, before.revision(), before.value() == null ? "" : before.value()));
        return commit(guarded.toArray(Change[]::new));
    }

    void requireFixedOwner(String pipeline) throws IOException {
        String key = writerKey(key(pipeline));
        if (writer(key, read(key)) != null) throw new TaskService.Conflict("DATA_REPLICA_WRITER_FENCED");
    }

    Image current(String pipeline) throws IOException {
        String root = key(pipeline);
        return head(root, read(root)).committed();
    }

    Image publish(String pipeline, String generation, String fingerprint, long journalEpoch, long capturedSequence,
                  UUID expected, UUID operation, byte[] archive) throws IOException {
        if (archive.length == 0 || archive.length > MAX_ARCHIVE_BYTES || journalEpoch < 0 || capturedSequence < 0) {
            throw new IllegalArgumentException("DATA_REPLICA_ARCHIVE_LIMIT");
        }
        String root = key(pipeline), digest = io.github.rivomesh.cdc.Codec.sha256(archive);
        Image requested = null;
        for (int attempt = 0; attempt < 12; attempt++) {
            Value value = read(root);
            Head head = head(root, value);
            var current = head.committed();
            var pending = head.pending();
            if (current != null && operation.equals(current.operation())) {
                requireMatches(current, generation, fingerprint, journalEpoch, capturedSequence, digest, archive.length);
                return current;
            }
            if (!Objects.equals(expected, current == null ? null : current.operation())) {
                throw new TaskService.Conflict("DATA_REPLICA_HEAD_CHANGED");
            }
            if (current != null && (!generation.equals(current.generation()) || !fingerprint.equals(current.fingerprint())
                    || journalEpoch < current.journalEpoch() || capturedSequence < current.capturedSequence())) {
                throw new TaskService.Conflict("DATA_REPLICA_JOURNAL_CHANGED");
            }
            if (pending != null) {
                if (!operation.equals(pending.operation())) throw new TaskService.Conflict("DATA_REPLICA_PUBLICATION_IN_PROGRESS");
                requireMatches(pending, generation, fingerprint, journalEpoch, capturedSequence, digest, archive.length);
                requested = pending;
                break;
            }
            var next = new Image(operation, current == null ? 0 : 1 - current.slot(), pipeline,
                    generation, fingerprint, journalEpoch, capturedSequence, archive.length, digest);
            if (commitPublication(root, new Change(root, value.revision(), sealHead(root, new Head(current, next))))) {
                requested = next;
                break;
            }
        }
        if (requested == null) throw new IOException("DATA_REPLICA_PUBLICATION_UNCONFIRMED");
        for (int offset = 0, part = 0; offset < archive.length; offset += PART_BYTES, part++) {
            byte[] bytes = Arrays.copyOfRange(archive, offset, Math.min(offset + PART_BYTES, archive.length));
            replicatePart(root, requested, part, bytes);
        }
        return promote(root, requested);
    }

    void abort(String pipeline, UUID operation) throws IOException {
        String root = key(pipeline);
        for (int attempt = 0; attempt < 12; attempt++) {
            var before = read(root);
            var revision = head(root, before);
            if (revision.committed() != null && operation.equals(revision.committed().operation())) {
                throw new TaskService.Conflict("DATA_REPLICA_OPERATION_COMMITTED");
            }
            if (revision.pending() == null) return;
            if (!operation.equals(revision.pending().operation())) {
                throw new TaskService.Conflict("DATA_REPLICA_PUBLICATION_CHANGED");
            }
            if (commitPublication(root, new Change(root, before.revision(), sealHead(root, new Head(revision.committed(), null))))) return;
        }
        throw new IOException("DATA_REPLICA_PUBLICATION_UNCONFIRMED");
    }

    Download read(String pipeline, UUID operation, String fingerprint) throws IOException {
        String root = key(pipeline);
        var image = head(root, read(root)).committed();
        if (image == null || !operation.equals(image.operation()) || !fingerprint.equals(image.fingerprint())) {
            throw new TaskService.Conflict("DATA_REPLICA_HEAD_CHANGED");
        }
        if (image.bytes() < 1 || image.bytes() > MAX_ARCHIVE_BYTES || image.slot() < 0 || image.slot() > 1) {
            throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_INVALID");
        }
        var archive = new ByteArrayOutputStream(image.bytes());
        for (int part = 0; archive.size() < image.bytes(); part++) {
            String value = read(partKey(root, image.slot(), part)).value();
            if (value == null || !value.startsWith(image.operation() + "/")) {
                throw new TaskService.Conflict("DATA_REPLICA_HEAD_CHANGED");
            }
            byte[] bytes = openPart(root, image, part, value);
            if (bytes.length != Math.min(PART_BYTES, image.bytes() - archive.size())) {
                throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_INVALID");
            }
            archive.write(bytes);
        }
        byte[] bytes = archive.toByteArray();
        if (!image.sha256().equals(io.github.rivomesh.cdc.Codec.sha256(bytes))) {
            throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_INVALID");
        }
        if (!image.equals(head(root, read(root)).committed())) throw new TaskService.Conflict("DATA_REPLICA_HEAD_CHANGED");
        return new Download(image, bytes);
    }

    private void replicatePart(String root, Image image, int part, byte[] bytes) throws IOException {
        String key = partKey(root, image.slot(), part);
        String value = image.operation() + "/" + cipher.seal(scope(root, image, part), Base64.getEncoder().encodeToString(bytes));
        for (int attempt = 0; attempt < 12; attempt++) {
            var current = read(root);
            Head revision = head(root, current);
            if (image.equals(revision.committed())) return;
            if (!image.equals(revision.pending())) throw new TaskService.Conflict("DATA_REPLICA_PUBLICATION_CHANGED");
            var stored = read(key);
            if (stored.value() != null && stored.value().startsWith(image.operation() + "/")) {
                if (!Arrays.equals(bytes, openPart(root, image, part, stored.value()))) {
                    throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_INVALID");
                }
                return;
            }
            if (commitPublication(root, new Change(root, current.revision(), current.value()), new Change(key, stored.revision(), value))) return;
        }
        throw new IOException("DATA_REPLICA_PUBLICATION_UNCONFIRMED");
    }

    private Image promote(String root, Image image) throws IOException {
        for (int attempt = 0; attempt < 12; attempt++) {
            var current = read(root);
            Head revision = head(root, current);
            if (image.equals(revision.committed())) return image;
            if (!image.equals(revision.pending())) throw new TaskService.Conflict("DATA_REPLICA_PUBLICATION_CHANGED");
            if (commitPublication(root, new Change(root, current.revision(), sealHead(root, new Head(image, null))))) {
                return image;
            }
        }
        throw new IOException("DATA_REPLICA_PUBLICATION_UNCONFIRMED");
    }

    private byte[] openPart(String root, Image image, int part, String stored) {
        try {
            return Base64.getDecoder().decode(cipher.open(scope(root, image, part), stored.substring(37)));
        } catch (IllegalArgumentException invalid) {
            throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_INVALID");
        }
    }

    private static String key(String pipeline) {
        if (pipeline == null || !pipeline.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("DATA_REPLICA_PIPELINE_INVALID");
        }
        return "data-archive/" + AuditStore.hash(pipeline);
    }

    private static String partKey(String root, int slot, int part) {
        return root + "/" + slot + "/" + part;
    }

    private static String scope(String root, Image image, int part) {
        return root + "/" + image.operation() + "/" + part;
    }

    private static void requireMatches(Image image, String generation, String fingerprint, long epoch, long sequence,
                                       String digest, int bytes) {
        if (!image.generation().equals(generation) || !image.fingerprint().equals(fingerprint)
                || image.journalEpoch() != epoch || image.capturedSequence() != sequence || !image.sha256().equals(digest) || image.bytes() != bytes) {
            throw new TaskService.Conflict("DATA_REPLICA_OPERATION_REUSED");
        }
    }

    private boolean commit(Change... changes) throws IOException {
        var request = RatisControlStore.message(new Mutation(UUID.randomUUID(), List.of(changes)));
        return decode(client.io().send(request), Result.class).status() == Status.APPLIED;
    }

    private Value read(String key) throws IOException {
        return decode(client.io().sendReadOnly(RatisControlStore.message(new Query(key, "", 0))), Value.class);
    }

    private String sealHead(String root, Head value) throws IOException {
        return cipher.seal(root, Model.JSON.writeValueAsString(value));
    }

    private Head head(String root, Value value) throws IOException {
        return value.revision() == 0 ? new Head(null, null)
                : Model.JSON.readValue(cipher.open(root, value.value()), Head.class);
    }

    private static <T> T decode(RaftClientReply reply, Class<T> type) throws IOException {
        if (!reply.isSuccess() || reply.getMessage() == null) throw new IOException("DATA_REPLICA_QUORUM_UNAVAILABLE");
        return Model.JSON.readValue(reply.getMessage().getContent().toByteArray(), type);
    }
}
