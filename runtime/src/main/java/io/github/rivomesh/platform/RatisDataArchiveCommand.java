package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;
import io.github.rivomesh.api.EmbeddedStorage.FileMode;

import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.JdbcJournal;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.util.TimeDuration;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipInputStream;

/** Explicitly managed publication and recovery of a local journal archive in a separate data replica group. */
public final class RatisDataArchiveCommand {
    private static final String IMAGE = "rivomesh.mv.db";
    private static final long MAX_DATABASE_BYTES = 128L * 1024 * 1024;

    record Profile(String id, String nodeId, String dataDirectory, Map<String,String> peers,
                   ClusterConfig.Tls tls, String archiveKeyEnvironment) {
        static Profile load(Path file) throws IOException {
            var root = file.toAbsolutePath().normalize().getParent();
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory())
                    .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            var config = mapper.readValue(PrivateFiles.read(file, 128 * 1024), Profile.class);
            if (config == null || config.id() == null || !config.id().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                    || config.peers() == null || config.peers().isEmpty() || config.peers().size() > 9) {
                throw new IllegalArgumentException("DATA_REPLICA_PROFILE_INVALID");
            }
            var addresses = new java.util.HashSet<String>();
            for (var item : config.peers().entrySet()) {
                String name = item.getKey(), address = item.getValue();
                if (!name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}") || address == null
                        || config.tls() == null && !address.startsWith("127.0.0.1:") || !addresses.add(address)) {
                    throw new IllegalArgumentException("DATA_REPLICA_PEERS_INVALID");
                }
                ClusterConfig.Ratis.endpointPort(address);
            }
            if (config.tls() != null) {
                config.tls().resolve(root);
                for (String path : new String[]{config.tls().certificate, config.tls().privateKey, config.tls().caCertificate}) {
                    if (path == null || !Files.isRegularFile(Path.of(path))) {
                        throw new IllegalArgumentException("DATA_REPLICA_TLS_REQUIRED");
                    }
                }
            }
            return new Profile(config.id(), config.nodeId(),
                    config.dataDirectory() == null ? null : root.resolve(config.dataDirectory()).normalize().toString(),
                    config.peers(), config.tls(), config.archiveKeyEnvironment());
        }

        RaftGroup group() {
            var members = new TreeMap<>(peers);
            return RaftGroup.valueOf(RaftGroupId.valueOf(UUID.nameUUIDFromBytes(
                    ("rivomesh-data-archives/v1/" + id).getBytes(StandardCharsets.UTF_8))),
                    members.entrySet().stream().map(entry -> RaftPeer.newBuilder()
                            .setId(entry.getKey()).setAddress(entry.getValue()).build()).toList());
        }

        RaftClient client() {
            var parameters = new Parameters();
            var properties = new RaftProperties();
            RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
            if (tls != null) {
                GrpcConfigKeys.TLS.setConf(parameters, new GrpcTlsConfig(Path.of(tls.privateKey).toFile(),
                        Path.of(tls.certificate).toFile(), Path.of(tls.caCertificate).toFile(), true));
            }
            return RaftClient.newBuilder().setRaftGroup(group()).setProperties(properties).setParameters(parameters)
                    .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                            16, TimeDuration.valueOf(150, TimeUnit.MILLISECONDS))).build();
        }

        ControlCipher cipher() {
            if (archiveKeyEnvironment == null || !archiveKeyEnvironment.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("DATA_REPLICA_KEY_REQUIRED");
            }
            return new ControlCipher(System.getenv(archiveKeyEnvironment), id, "ratis-data-archive");
        }
    }

    record WorkerProfile(String path, String keyVariable, String encodedKey, String realm) {
        static WorkerProfile load(Path file, String controlKey) throws IOException {
            var profile = Profile.load(file);
            profile.cipher();
            String value = System.getenv(profile.archiveKeyEnvironment());
            if (value.equals(controlKey)) throw new IllegalArgumentException("DATA_REPLICA_KEY_REUSED");
            return new WorkerProfile(file.toAbsolutePath().toString(), profile.archiveKeyEnvironment(), value, realm(profile));
        }

        private static String realm(Profile profile) {
            return AuditStore.hash(profile.id() + "\n" + new TreeMap<>(profile.peers()));
        }

        boolean recoverable(PipelineConfig task) throws Exception {
            var profile = Profile.load(Path.of(path));
            if (!realm.equals(realm(profile))) return false;
            try (var client = profile.client()) {
                var archive = new RatisDataArchiveStore(client, profile.cipher()).current(task.pipelineId);
                return archive != null && task.fingerprint().equals(archive.fingerprint());
            }
        }
    }

    record JournalIdentity(String generation, long sequence, long epoch) {}
    record PendingImage(UUID operation, UUID previous, String fingerprint, JournalIdentity journal, String sha256) {}

    private RatisDataArchiveCommand() {}

    public static void execute(String[] args) throws Exception {
        switch (args[0]) {
            case "ratis-data-peer" -> {
                if (args.length != 2) throw new IllegalArgumentException("DATA_REPLICA_PROFILE_REQUIRED");
                serve(Profile.load(Path.of(args[1])));
            }
            case "ratis-data-capture" -> {
                if (args.length != 3) throw new IllegalArgumentException("DATA_REPLICA_CAPTURE_ARGUMENTS");
                capture(PipelineConfig.load(Path.of(args[1])), Path.of(args[2]));
            }
            case "ratis-data-publish" -> {
                if (args.length != 6) throw new IllegalArgumentException("DATA_REPLICA_PUBLICATION_ARGUMENTS");
                var profile = Profile.load(Path.of(args[1]));
                var pipeline = PipelineConfig.load(Path.of(args[2]));
                byte[] archive = PrivateFiles.read(Path.of(args[3]), RatisDataArchiveStore.MAX_ARCHIVE_BYTES);
                UUID expected = args[4].equals("-") ? null : UUID.fromString(args[4]);
                UUID operation = UUID.fromString(args[5]);
                try (var client = profile.client()) {
                    var store = new RatisDataArchiveStore(client, profile.cipher());
                    var journal = inspect(pipeline, archive);
                    var image = store.publish(pipeline.pipelineId, journal.generation(), pipeline.fingerprint(),
                            journal.epoch(), journal.sequence(), expected, operation, archive);
                    System.out.println(Model.JSON.writeValueAsString(image));
                }
            }
            case "ratis-data-run" -> {
                if (args.length != 3) throw new IllegalArgumentException("DATA_REPLICA_RUN_ARGUMENTS");
                runReplicated(Profile.load(Path.of(args[1])), PipelineConfig.load(Path.of(args[2])), false);
            }
            case "ratis-data-supervise" -> {
                if (args.length != 3) throw new IllegalArgumentException("DATA_REPLICA_RUN_ARGUMENTS");
                runReplicated(Profile.load(Path.of(args[1])), PipelineConfig.load(Path.of(args[2])), true);
            }
            case "ratis-data-follow" -> {
                if (args.length != 4) throw new IllegalArgumentException("DATA_REPLICA_FOLLOW_ARGUMENTS");
                follow(Profile.load(Path.of(args[1])), PipelineConfig.load(Path.of(args[2])), Integer.parseInt(args[3]));
            }
            case "ratis-data-head" -> {
                if (args.length != 3) throw new IllegalArgumentException("DATA_REPLICA_HEAD_ARGUMENTS");
                var profile = Profile.load(Path.of(args[1]));
                try (var client = profile.client()) {
                    var image = new RatisDataArchiveStore(client, profile.cipher()).current(args[2]);
                    System.out.println(Model.JSON.writeValueAsString(image));
                }
            }
            case "ratis-data-abort" -> {
                if (args.length != 4) throw new IllegalArgumentException("DATA_REPLICA_ABORT_ARGUMENTS");
                var profile = Profile.load(Path.of(args[1]));
                try (var client = profile.client()) {
                    new RatisDataArchiveStore(client, profile.cipher()).abort(args[2], UUID.fromString(args[3]));
                    System.out.println("RATIS_DATA_REPLICA_PUBLICATION_ABORTED");
                }
            }
            case "ratis-data-stage" -> {
                if (args.length != 5) throw new IllegalArgumentException("DATA_REPLICA_STAGE_ARGUMENTS");
                var profile = Profile.load(Path.of(args[1]));
                var pipeline = PipelineConfig.load(Path.of(args[2]));
                requireLocal(pipeline);
                try (var client = profile.client()) {
                    var store = new RatisDataArchiveStore(client, profile.cipher());
                    var archive = store.read(pipeline.pipelineId, UUID.fromString(args[3]), pipeline.fingerprint());
                    var output = Path.of(args[4]).toAbsolutePath().normalize();
                    newDirectory(output);
                    boolean verified = false;
                    try {
                        extract(archive.content(), output.resolve(IMAGE));
                        var restored = identity(pipeline, output);
                        if (!restored.generation().equals(archive.image().generation())
                                || restored.sequence() != archive.image().capturedSequence()
                                || restored.epoch() != archive.image().journalEpoch()) {
                            throw new IllegalArgumentException("DATA_REPLICA_JOURNAL_CHANGED");
                        }
                        verified = true;
                        System.out.println(Model.JSON.writeValueAsString(restored));
                    } finally {
                        if (!verified) removeImage(output);
                    }
                }
            }
            default -> throw new IllegalArgumentException("DATA_REPLICA_COMMAND_INVALID");
        }
    }

    private static void serve(Profile profile) throws Exception {
        var group = profile.group();
        var local = group.getPeers().stream().filter(peer -> peer.getId().toString().equals(profile.nodeId())).findFirst();
        if (local.isEmpty() || profile.dataDirectory() == null) {
            throw new IllegalArgumentException("DATA_REPLICA_LOCAL_PEER_REQUIRED");
        }
        Path volume = Path.of(profile.dataDirectory());
        if (Files.exists(volume.resolve("controller.json")) || Files.exists(volume.resolve("ratis-control"))) {
            throw new IllegalArgumentException("DATA_REPLICA_DEDICATED_VOLUME_REQUIRED");
        }
        var finished = new CountDownLatch(1);
        try (var server = new RatisControlStore(volume, group, local.get(), 192, profile.tls())) {
            var shutdown = new Thread(() -> {
                try { server.close(); } catch (IOException ignored) { /* The group replays committed data after restart. */ }
                finally { finished.countDown(); }
            }, "rivomesh-data-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            try {
                System.out.println("RATIS_DATA_REPLICA_LISTENING " + profile.nodeId());
                finished.await();
            } finally {
                try { Runtime.getRuntime().removeShutdownHook(shutdown); }
                catch (IllegalStateException ignored) { /* JVM is already shutting down. */ }
            }
        }
    }

    private static void capture(PipelineConfig pipeline, Path destination) throws Exception {
        requireLocal(pipeline);
        Path archive = destination.toAbsolutePath().normalize();
        var temp = Files.createTempFile(archive.getParent(), ".rivomesh-journal-", ".zip");
        try {
            PrivateFiles.ownerOnly(temp);
            try (var journal = new JdbcJournal(pipeline.existingJournalSettings())) {
                journal.verifyIdentity(pipeline.fingerprint(), pipeline.subscribers());
                if ("CLAIMED".equals(journal.status().get("captureLeaseState"))) {
                    throw new TaskService.Conflict("DATA_REPLICA_STOP_WORKER_REQUIRED");
                }
                journal.backupLocal(temp);
            }
            byte[] bytes = PrivateFiles.read(temp, RatisDataArchiveStore.MAX_ARCHIVE_BYTES);
            var copied = inspect(pipeline, bytes);
            PrivateFiles.ownerOnly(temp);
            try (var written = java.nio.channels.FileChannel.open(temp, java.nio.file.StandardOpenOption.WRITE)) {
                written.force(true);
            }
            Files.createLink(archive, temp);
            System.out.println(Model.JSON.writeValueAsString(copied));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static Path spool(PipelineConfig pipeline) throws IOException {
        Path directory = pipeline.localDirectory().resolve(".replica-pending");
        if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
            try { newDirectory(directory); }
            catch (java.nio.file.FileAlreadyExistsException started) { /* Another launcher won. */ }
        }
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) throw new IOException("DATA_REPLICA_PATH_INVALID");
        return directory;
    }

    private static void runReplicated(Profile profile, PipelineConfig pipeline, boolean supervised) throws Exception {
        requireLocal(pipeline);
        if (pipeline.targets.stream().anyMatch(target -> !target.product.jdbcSink())) {
            throw new IllegalArgumentException("DATA_REPLICA_TRANSACTIONAL_TARGET_REQUIRED");
        }
        pipeline.prepareLocalDirectory();
        Path spool = spool(pipeline);
        try (var channel = java.nio.channels.FileChannel.open(spool.resolve("follow.lock"),
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = channel.tryLock(); var client = profile.client()) {
            if (lock == null) throw new TaskService.Conflict("DATA_REPLICA_FOLLOW_ALREADY_RUNNING");
            var store = new RatisDataArchiveStore(client, profile.cipher(), supervised ? UUID.randomUUID() : null);
            if (supervised) {
                supervise(pipeline, spool, store);
            } else {
                store.requireFixedOwner(pipeline.pipelineId);
                // Existing local journals can contain newer durable entries than the last published copy.
                if (!Files.exists(pipeline.localDirectory().resolve(IMAGE), LinkOption.NOFOLLOW_LINKS)) {
                    installCommittedJournal(pipeline, spool, store);
                }
                try (var engine = replicatedEngine(pipeline, spool, store)) { runEngine(engine); }
            }
        }
    }

    private static io.github.rivomesh.PipelineEngine replicatedEngine(PipelineConfig pipeline, Path spool,
                                                                      RatisDataArchiveStore store) throws Exception {
        String fingerprint = pipeline.fingerprint();
        Object publicationLock = new Object();
        return new io.github.rivomesh.PipelineEngine(pipeline, (journal, lease) -> {
            synchronized (publicationLock) {
                // Finish a retained operation first. A new capture is still required after the caller's write.
                if (Files.isRegularFile(spool.resolve("operation.json"), LinkOption.NOFOLLOW_LINKS)) {
                    followOnce(pipeline, spool, fingerprint, store);
                }
                long pendingSequence = ((Number) journal.status().get("lastSequence")).longValue();
                var image = followOnce(pipeline, spool, fingerprint, store);
                if (image == null || image.journalEpoch() != lease.epoch || image.capturedSequence() < pendingSequence) {
                    throw new JdbcJournal.Fenced();
                }
            }
        });
    }

    private static void runEngine(io.github.rivomesh.PipelineEngine engine) throws Exception {
        var stop = new Thread(engine::close, "rivomesh-replicated-journal-shutdown");
        Runtime.getRuntime().addShutdownHook(stop);
        try { engine.run(); }
        finally {
            try { Runtime.getRuntime().removeShutdownHook(stop); }
            catch (IllegalStateException exiting) { /* JVM is already shutting down. */ }
        }
    }

    private static void supervise(PipelineConfig pipeline, Path spool, RatisDataArchiveStore store) throws Exception {
        final long leaseMillis = 20_000;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                if (store.acquire(pipeline.pipelineId, leaseMillis)) {
                    try (var engine = replicatedEngine(pipeline, spool, store)) {
                        var lost = new java.util.concurrent.atomic.AtomicBoolean();
                        var monitor = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
                        monitor.scheduleWithFixedDelay(() -> {
                            try {
                                if (store.renew(pipeline.pipelineId, leaseMillis)) return;
                            } catch (IOException unreachable) {
                                // End this tenure when the writer cannot confirm its lease.
                            }
                            lost.set(true);
                            engine.close();
                        }, 2, 2, TimeUnit.SECONDS);
                        try {
                            store.discardInterruptedPublication(pipeline.pipelineId);
                            installCommittedJournal(pipeline, spool, store);
                            if (!lost.get()) {
                                System.out.println("DATA_REPLICA_WRITER_ACTIVE " + pipeline.nodeId);
                                runEngine(engine);
                            }
                        } catch (Exception failure) {
                            if (!lost.get() && !hasWriterFence(failure)) throw failure;
                        } finally {
                            monitor.shutdownNow();
                            monitor.awaitTermination(8, TimeUnit.SECONDS);
                            try { store.release(pipeline.pipelineId); }
                            catch (IOException unavailable) { /* The data group's writer expires independently. */ }
                        }
                    }
                }
            } catch (IOException unavailable) {
                System.err.println("DATA_REPLICA_WRITER_RETRY");
            }
            TimeUnit.SECONDS.sleep(2);
        }
    }

    private static boolean hasWriterFence(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TaskService.Conflict
                    && "DATA_REPLICA_WRITER_FENCED".equals(cause.getMessage())) return true;
        }
        return false;
    }

    private static void installCommittedJournal(PipelineConfig pipeline, Path spool, RatisDataArchiveStore store) throws Exception {
        var current = store.current(pipeline.pipelineId);
        if (current == null) return;
        String fingerprint = pipeline.fingerprint();
        var archived = store.read(pipeline.pipelineId, current.operation(), fingerprint);
        Path local = pipeline.localDirectory().resolve(IMAGE);
        if (Files.exists(local, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(local, LinkOption.NOFOLLOW_LINKS)) throw new IOException("DATA_REPLICA_PATH_INVALID");
            try (var journal = new JdbcJournal(pipeline.existingJournalSettings())) {
                journal.verifyIdentity(fingerprint, pipeline.subscribers());
                var status = journal.status();
                if ("CLAIMED".equals(status.get("captureLeaseState"))) throw new IOException("DATA_REPLICA_STOP_WORKER_REQUIRED");
                if (!current.generation().equals(status.get("generation"))) {
                    throw new TaskService.Conflict("DATA_REPLICA_JOURNAL_CHANGED");
                }
            }
        }
        var stage = Files.createTempDirectory(spool, ".restore-");
        try {
            var image = stage.resolve(IMAGE);
            extract(archived.content(), image);
            var restored = identity(pipeline, stage);
            if (!restored.generation().equals(current.generation()) || restored.sequence() != current.capturedSequence()
                    || restored.epoch() != current.journalEpoch()) {
                throw new TaskService.Conflict("DATA_REPLICA_JOURNAL_CHANGED");
            }
            if (Files.isRegularFile(local, LinkOption.NOFOLLOW_LINKS)) {
                Path retained = spool.resolve("prior.mv.db");
                Path retainedCandidate = stage.resolve("prior.mv.db");
                Files.createLink(retainedCandidate, local);
                Files.move(retainedCandidate, retained, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
            Files.move(image, local, java.nio.file.StandardCopyOption.ATOMIC_MOVE, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Files.deleteIfExists(spool.resolve("operation.json"));
            Files.deleteIfExists(spool.resolve("image.zip"));
        } finally {
            removeImage(stage);
        }
    }

    private static void follow(Profile profile, PipelineConfig pipeline, int intervalSeconds) throws Exception {
        requireLocal(pipeline);
        if (intervalSeconds < 5 || intervalSeconds > 3600) throw new IllegalArgumentException("DATA_REPLICA_INTERVAL_INVALID");
        Path spool = spool(pipeline);
        Path lockPath = spool.resolve("follow.lock");
        try (var channel = java.nio.channels.FileChannel.open(lockPath, java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = channel.tryLock(); var client = profile.client()) {
            if (lock == null) throw new TaskService.Conflict("DATA_REPLICA_FOLLOW_ALREADY_RUNNING");
            var store = new RatisDataArchiveStore(client, profile.cipher());
            String fingerprint = pipeline.fingerprint();
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    var published = followOnce(pipeline, spool, fingerprint, store);
                    if (published != null) System.out.println(Model.JSON.writeValueAsString(published));
                } catch (IOException unavailable) {
                    System.err.println("DATA_REPLICA_ARCHIVE_RETRY");
                }
                TimeUnit.SECONDS.sleep(intervalSeconds);
            }
        }
    }

    private static RatisDataArchiveStore.Image followOnce(PipelineConfig pipeline, Path spool, String fingerprint,
                                                           RatisDataArchiveStore store) throws Exception {
        Path stage = spool.resolve("operation.json"), archive = spool.resolve("image.zip");
        PendingImage pending;
        byte[] bytes;
        if (Files.isRegularFile(stage, LinkOption.NOFOLLOW_LINKS)) {
            pending = Model.JSON.readValue(PrivateFiles.read(stage, 16 * 1024), PendingImage.class);
            bytes = PrivateFiles.read(archive, RatisDataArchiveStore.MAX_ARCHIVE_BYTES);
            if (!fingerprint.equals(pending.fingerprint())
                    || !io.github.rivomesh.cdc.Codec.sha256(bytes).equals(pending.sha256())) {
                throw new TaskService.Conflict("DATA_REPLICA_PENDING_ARCHIVE_CHANGED");
            }
        } else {
            var previous = store.current(pipeline.pipelineId);
            var temp = Files.createTempFile(spool, ".rivomesh-journal-", ".zip");
            try {
                try (var journal = new JdbcJournal(pipeline.existingJournalSettings())) {
                    journal.verifyIdentity(fingerprint, pipeline.subscribers());
                    if (!"CLAIMED".equals(journal.status().get("captureLeaseState"))) return null;
                    journal.backupLocal(temp);
                } catch (java.sql.SQLException interrupted) {
                    if (io.github.rivomesh.Sql.retryable(interrupted)) throw new IOException("DATA_REPLICA_STORAGE_RETRY", interrupted);
                    throw interrupted;
                }
                if (Files.size(temp) > RatisDataArchiveStore.MAX_ARCHIVE_BYTES) {
                    throw new TaskService.Conflict("DATA_REPLICA_ARCHIVE_LIMIT");
                }
                bytes = PrivateFiles.read(temp, RatisDataArchiveStore.MAX_ARCHIVE_BYTES);
            } finally {
                Files.deleteIfExists(temp);
            }
            var copied = inspect(pipeline, bytes);
            if (previous != null && (copied.epoch() < previous.journalEpoch() || copied.sequence() < previous.capturedSequence())) {
                throw new TaskService.Conflict("DATA_REPLICA_JOURNAL_CHANGED");
            }
            pending = new PendingImage(UUID.randomUUID(), previous == null ? null : previous.operation(), fingerprint,
                    copied, io.github.rivomesh.cdc.Codec.sha256(bytes));
            PrivateFiles.write(archive, bytes);
            PrivateFiles.write(stage, Model.JSON.writeValueAsBytes(pending));
        }
        var image = store.publish(pipeline.pipelineId, pending.journal().generation(), fingerprint,
                pending.journal().epoch(), pending.journal().sequence(), pending.previous(), pending.operation(), bytes);
        Files.delete(stage);
        Files.deleteIfExists(archive);
        return image;
    }

    private static JournalIdentity inspect(PipelineConfig pipeline, byte[] archive) throws Exception {
        requireLocal(pipeline);
        var dir = Files.createTempDirectory(".rivomesh-verify-journal-");
        try {
            extract(archive, dir.resolve(IMAGE));
            return identity(pipeline, dir);
        } finally {
            removeImage(dir);
        }
    }

    private static void requireLocal(PipelineConfig pipeline) {
        if (!"LOCAL".equals(pipeline.journal.mode) || pipeline.publicationHistoryFromFirstSend || pipeline.journal.managedWriter) {
            throw new IllegalArgumentException("DATA_REPLICA_LOCAL_JOURNAL_REQUIRED");
        }
    }

    private static JournalIdentity identity(PipelineConfig pipeline, Path dir) throws Exception {
        var configuration = pipeline.journalSettings();
        String database = dir.toAbsolutePath().resolve("rivomesh").toString();
        if (database.chars().anyMatch(c -> c == ';' || c < 32)) throw new IllegalArgumentException("DATA_REPLICA_PATH_INVALID");
        configuration.url = EmbeddedStorage.require().url(Path.of(database), FileMode.JOURNAL_ARCHIVED);
        try (var journal = new JdbcJournal(configuration)) {
            journal.verifyIdentity(pipeline.fingerprint(), pipeline.subscribers());
            var status = journal.status();
            return new JournalIdentity((String) status.get("generation"), (Long) status.get("lastSequence"),
                    (Long) status.get("epoch"));
        }
    }

    private static void extract(byte[] archive, Path image) throws IOException {
        try (var input = new ZipInputStream(new ByteArrayInputStream(archive))) {
            var entry = input.getNextEntry();
            if (entry == null || entry.isDirectory() || !(IMAGE.equals(entry.getName()) || ("/" + IMAGE).equals(entry.getName()))) {
                throw new IOException("DATA_REPLICA_ARCHIVE_INVALID");
            }
            try (var output = Files.newOutputStream(image, java.nio.file.StandardOpenOption.CREATE_NEW,
                    java.nio.file.StandardOpenOption.WRITE)) {
                PrivateFiles.ownerOnly(image);
                byte[] buffer = new byte[64 * 1024];
                long total = 0;
                for (int count; (count = input.read(buffer)) != -1; ) {
                    total += count;
                    if (total > MAX_DATABASE_BYTES) throw new IOException("DATA_REPLICA_ARCHIVE_LIMIT");
                    output.write(buffer, 0, count);
                }
                if (total == 0 || input.getNextEntry() != null) throw new IOException("DATA_REPLICA_ARCHIVE_INVALID");
            }
        }
    }

    private static void newDirectory(Path path) throws IOException {
        try {
            Files.createDirectory(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException unsupported) {
            Files.createDirectory(path);
        }
    }

    private static void removeImage(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            for (Path file : files.toList()) {
                if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw new IOException("DATA_REPLICA_PATH_INVALID");
                Files.delete(file);
            }
        }
        Files.delete(dir);
    }
}
