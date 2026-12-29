package io.github.rivomesh;
import com.mongodb.ConnectionString;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.github.rivomesh.cdc.*;
import org.bson.Document;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Disposable MongoDB 8.0 replica set and PostgreSQL 17. */
public class MongoCdcNative {
    private static final String FIXTURE_PASSWORD =
            System.getenv().getOrDefault("RIVOMESH_MONGO_FIXTURE_PASSWORD", "rivoMongoFixture");

    public static void main(String[] args) throws Exception {
        String mongo = args[0], postgres = args[1], journal = args[2];
        String database = new ConnectionString(mongo).getDatabase();
        String sourceUser = args.length > 3 ? args[3] : null;
        String adminUser = args.length > 4 ? args[4] : null;
        String phase = args.length > 5 ? args[5] : "complete";
        if ("boundaries".equals(phase)) {
            verifyBoundaries(mongo, database, sourceUser, adminUser);
            return;
        }
        if (!List.of("complete", "previous", "candidate").contains(phase))
            throw new IllegalArgumentException("Unknown MongoDB fixture phase");
        Path report = "complete".equals(phase) ? null : Path.of(args[6]);
        String pipelineId = report == null ? "mongo_" + UUID.randomUUID().toString().substring(0, 8) : database;
        var config = fixture(mongo, database, sourceUser, postgres, journal, pipelineId);
        try (var client = MongoConnections.open(mongo, adminUser, FIXTURE_PASSWORD, 10_000)) {
            var db = client.getDatabase(database).withWriteConcern(WriteConcern.MAJORITY);
            var orders = db.getCollection("orders");
            var lines = db.getCollection("lines");
            if (!"candidate".equals(phase)) {
                create(db, "orders", true);
                create(db, "lines", true);
                create(db, "without_images", false);
                orders.insertOne(new Document("_id", 1).append("note", "snapshot"));
                lines.insertOne(new Document("_id", 1).append("note", "original line"));
                assertPinnedSnapshotAndAtomicCommit(config, client, db);
                assertMissingImages(config);
                assertPreflight(config, database);
                runWorker(config, () -> {
                    awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".orders", 41);
                    awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".lines", 41);
                    orders.replaceOne(Filters.eq("_id", 1), new Document("_id", 1).append("note", "替换"));
                    lines.deleteOne(Filters.eq("_id", 1));
                    awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".orders WHERE document LIKE '%替换%'", 1);
                    awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".lines", 40);
                    writeMany(client, db, 100);
                    awaitAtomicCommit(postgres, config.pipelineId);
                });
            }
            var before = checkpoint(config);
            if ("previous".equals(phase)) {
                Files.writeString(report, Codec.encode(before));
                System.out.println("MONGODB_SOURCE_PREVIOUS_CHECKPOINT_WRITTEN");
                return;
            }
            if ("candidate".equals(phase)) {
                assertPreflight(config, database);
                if (!Files.readString(report).equals(Codec.encode(before)))
                    throw new AssertionError("The candidate did not reopen the original MongoDB journal checkpoint");
            }
            orders.deleteOne(Filters.eq("_id", 1));
            lines.insertOne(new Document("_id", 500).append("note", "written while worker was stopped"));
            runWorker(config, () -> {
                awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".orders", 80);
                awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".lines WHERE document LIKE '%worker was stopped%'", 1);
                awaitQuery(postgres, "SELECT count(*) FROM " + config.pipelineId + ".lines", 81);
            });
            var after = checkpoint(config);
            if (!before.fingerprint.equals(after.fingerprint) || !before.generation.equals(after.generation)
                    || !before.cut.equals(after.cut) || !before.collectionIdentity.equals(after.collectionIdentity)
                    || !before.snapshotPositions.equals(after.snapshotPositions)
                    || before.tokenHash.equals(after.tokenHash) || before.sequence >= after.sequence)
                throw new AssertionError("MongoDB resume did not advance the original checkpoint and snapshot cut");
            if (report != null) Files.writeString(report.resolveSibling(report.getFileName() + ".resumed"), Codec.encode(after));
            System.out.println("MONGODB_SOURCE_SNAPSHOT_CDC_COMMIT_AND_RESUME_VERIFIED");
        }
    }

    // Use a fresh collection owned by this test. Never drop a pre-existing collection.
    private static void verifyBoundaries(String url, String database, String reader, String admin) throws Exception {
        String name = "boundary_" + UUID.randomUUID().toString().replace("-", "");
        var settings = new MongoSnapshotSource.Settings("isolated", url, reader, FIXTURE_PASSWORD,
                List.of(database), java.util.Map.of(database, List.of(name)), true, true, 100);
        try (var client = MongoConnections.open(url, admin, FIXTURE_PASSWORD, 10000)) {
            var db = client.getDatabase(database).withWriteConcern(WriteConcern.MAJORITY);
            create(db, name, true);
            try (var source = new MongoSnapshotSource(settings, "native")) {
                var start = source.position();
                long cut = Long.parseUnsignedLong(start.getPayload().get("snapshotTime"));
                var oplog = client.getDatabase("local").getCollection("oplog.rs");
                var filler = db.getCollection(name + "_roll");
                byte[] block = new byte[256 * 1024];
                for (int i=0; i<12; i++) {
                    var first = oplog.find().sort(new Document("$natural",1)).first();
                    if (first != null && Long.compareUnsigned(((org.bson.BsonTimestamp)first.get("ts")).getValue(),cut)>0)
                        break;
                    if (i==11) throw new AssertionError("fixture oplog did not roll");
                    for (int n=0;n<8;n++) filler.insertOne(new Document("padding",block));
                    Thread.sleep(750);
                }
                try (var stream = source.stream(start, tx -> {throw new AssertionError("silent gap");})) {
                    for (int n=0;n<50;n++) { stream.check(); Thread.sleep(100); }
                    throw new AssertionError("accepted expired history");
                } catch (SyncFailure problem) {
                    if (!"MONGODB_CDC_HISTORY_EXPIRED".equals(problem.code)) throw problem;
                    System.out.println("PASS MongoDB expired oplog rejected");
                }
                db.getCollection(name).drop();
                create(db, name, true);
                try {
                    source.discover();
                    throw new AssertionError("accepted recreated collection");
                } catch (IllegalStateException problem) {
                    if (!"MONGODB_SOURCE_IDENTITY_CHANGED".equals(problem.getMessage())) throw problem;
                    System.out.println("PASS MongoDB recreated collection rejected");
                }
            }
        }
    }

    private static void assertPreflight(PipelineConfig config, String database) throws Exception {
        PipelineEngine.check(config);
        var sourceObjects = DatabaseStructure.read(config, new DatabaseStructure.Selection(null, database, null, null));
        if (!List.of("lines", "orders").equals(sourceObjects.get("tables")))
            throw new AssertionError("structure did not preserve the collection selection");
    }

    private record Checkpoint(String fingerprint, String generation, String cut, String collectionIdentity,
                              String tokenHash, List<String> snapshotPositions, long sequence) {}

    private static Checkpoint checkpoint(PipelineConfig config) throws Exception {
        try (var log = new JdbcJournal(config.existingJournalSettings())) {
            var captured = log.captured();
            if (captured == null || !captured.getPayload().containsKey("resumeToken"))
                throw new AssertionError("the resume token was not persisted");
            var position = captured.getPayload();
            var status = log.status();
            return new Checkpoint(config.fingerprint(), (String) status.get("generation"), position.get("snapshotTime"),
                    position.get("collections"), Codec.sha256(position.get("resumeToken")),
                    log.dependencies().stream().map(Codec::encode).sorted().toList(), (long) status.get("lastSequence"));
        }
    }

    private static PipelineConfig fixture(String mongo, String database, String sourceUser, String pg, String journal,
                                          String pipelineId) {
        var config = new PipelineConfig();
        config.pipelineId = pipelineId;
        config.nodeId = "native";
        config.source.type = "MONGODB";
        config.source.clusterId = config.pipelineId;
        config.source.topology = "SINGLE";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = mongo;
        config.source.username = sourceUser;
        config.source.password = FIXTURE_PASSWORD;
        config.databases = List.of(database);
        config.sourceTables.put(database, List.of("orders", "lines"));
        if (journal.startsWith("jdbc:")) {
            config.journal.mode = "EXTERNAL";
            config.journal.product = TargetProduct.fromName("POSTGRESQL");
            config.journal.url = journal;
            config.journal.username = "postgres";
            config.journal.password = FIXTURE_PASSWORD;
        } else {
            config.journal.mode = "LOCAL";
            config.journal.path = journal;
        }
        config.journal.namespace = config.pipelineId + "_log";
        var target = new PipelineConfig.Target();
        target.id = "pg";
        target.product = TargetProduct.fromName("POSTGRESQL");
        target.url = pg;
        target.username = "postgres";
        target.password = FIXTURE_PASSWORD;
        target.metadataSchema = config.pipelineId + "_meta";
        target.mappings.put(database, config.pipelineId);
        config.targets.add(target);
        config.validate();
        return config;
    }

    private static void create(MongoDatabase database, String collection, boolean images) {
        database.runCommand(new Document("create", collection).append("changeStreamPreAndPostImages", new Document("enabled", images)));
    }

    private static void assertPinnedSnapshotAndAtomicCommit(PipelineConfig config, MongoClient writer, MongoDatabase db) throws Exception {
        var queue = new LinkedBlockingQueue<SourceTransaction>();
        try (var source = PipelineSources.open(config, "native")) {
            var tables = source.discover();
            var cut = source.position();
            try (var stream = source.stream(cut, queue::add)) {
                writeMany(writer, db, 2);
                for (var table : tables) {
                    try (var rows = source.snapshot(table)) {
                        if (!cut.equals(rows.baseline()) || rows.next(100).size() != 1 || !rows.next(100).isEmpty())
                            throw new AssertionError("snapshot was not pinned across collections");
                    }
                }
                var transaction = take(queue, stream);
                if (transaction.changes.size() != 80
                        || transaction.changes.stream().map(change -> change.tableId).distinct().count() != 2
                        || source.includes(cut, transaction.id))
                    throw new AssertionError("expected one MongoDB commit with 80 changes across two collections, saw "
                            + transaction.changes.size());
                var orders = db.getCollection("orders");
                orders.updateOne(Filters.eq("_id", 1), Updates.set("note", "first update"));
                orders.updateOne(Filters.eq("_id", 1), Updates.set("note", "second update"));
                var first = take(queue, stream).changes.getFirst();
                var second = take(queue, stream).changes.getFirst();
                if (!first.before.getLast().value.contains("snapshot") || !first.after.getLast().value.contains("first update")
                        || !second.before.getLast().value.contains("first update") || !second.after.getLast().value.contains("second update"))
                    throw new AssertionError("updates lost their point-in-time images");
            }
        }
    }

    private static void writeMany(MongoClient writer, MongoDatabase db, int start) {
        try (var session = writer.startSession()) {
            session.startTransaction(com.mongodb.TransactionOptions.builder().writeConcern(WriteConcern.MAJORITY).build());
            db.getCollection("orders").insertMany(session, docs(start, 40, "transaction order"));
            db.getCollection("lines").insertMany(session, docs(start, 40, "transaction line"));
            session.commitTransaction();
        }
    }

    private static void awaitAtomicCommit(String postgres, String namespace) throws Exception {
        String sql = "SELECT (SELECT count(*) FROM " + namespace + ".orders), (SELECT count(*) FROM " + namespace + ".lines)";
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        try (var connection = JdbcConnections.open("org.postgresql.Driver", postgres, "postgres", FIXTURE_PASSWORD);
             var statement = connection.createStatement()) {
            while (System.nanoTime() < deadline) {
                try (var rows = statement.executeQuery(sql)) {
                    if (!rows.next()) throw new AssertionError("transaction count unavailable");
                    long orders = rows.getLong(1), lines = rows.getLong(2);
                    if (orders == 81 && lines == 80) return;
                    if (orders != 41 || lines != 40)
                        throw new AssertionError("PostgreSQL exposed a partial MongoDB commit");
                }
                Thread.sleep(100);
            }
        }
        throw new AssertionError("MongoDB commit never reached PostgreSQL");
    }

    private static List<Document> docs(int start, int count, String note) {
        return java.util.stream.IntStream.range(start, start + count)
                .mapToObj(id -> new Document("_id", id).append("note", note)).toList();
    }

    private static SourceTransaction take(LinkedBlockingQueue<SourceTransaction> queue, SourceAdapter.Stream stream) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            stream.check();
            var transaction = queue.poll(1, TimeUnit.SECONDS);
            if (transaction != null && !transaction.changes.isEmpty()) return transaction;
        }
        throw new AssertionError("timed out waiting for a complete MongoDB commit");
    }

    private static void assertMissingImages(PipelineConfig config) throws Exception {
        String database = config.databases.getFirst();
        var previous = config.sourceTables.put(database, List.of("without_images"));
        try {
            PipelineEngine.check(config);
            throw new AssertionError("accepted incremental mode without collection images");
        } catch (IllegalStateException expected) {
            if (!"MONGODB_CDC_IMAGES_REQUIRED".equals(expected.getMessage())) throw expected;
        } finally {
            config.sourceTables.put(database, previous);
        }
    }

    private static void awaitQuery(String postgres, String sql, long expected) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        try (Connection db = JdbcConnections.open("org.postgresql.Driver", postgres, "postgres", FIXTURE_PASSWORD);
             var statement = db.createStatement()) {
            while (System.nanoTime() < until) {
                try (ResultSet result = statement.executeQuery(sql)) {
                    if (result.next() && result.getLong(1) == expected) return;
                } catch (SQLException warmingUp) {
                    if (!"42P01".equals(warmingUp.getSQLState())) throw warmingUp;
                }
                Thread.sleep(150);
            }
        }
        throw new AssertionError("expected " + expected + " rows for " + sql);
    }

    private static void runWorker(PipelineConfig config, Checked action) throws Exception {
        try (var worker = new PipelineEngine(config); var executor = Executors.newSingleThreadExecutor()) {
            var running = executor.submit(() -> { worker.run(); return null; });
            try { action.run(); }
            finally {
                worker.close();
                running.get(15, TimeUnit.SECONDS);
            }
        }
    }

    private interface Checked { void run() throws Exception; }
}
