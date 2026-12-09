package io.github.rivomesh.cdc;

import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Drives the production publisher with ephemeral PostgreSQL or operator-provided 8a storage. */
public final class Gbase8aPublicationAcceptance {
    private static final String TABLE = "orders";
    private static final String RUN = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private static final String DATA = "rm8a_data_" + RUN;
    private static final String META = "rm8a_meta_" + RUN;
    private static final String SNAPSHOT = "128a8f53-b730-4888-992e-673495bc8c80";
    private static Gbase8aMaterializer.Settings settings;

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !List.of("model", "native").contains(args[0]))
            throw new IllegalArgumentException("Specify model or native");
        boolean nativeEngine = args[0].equals("native");
        String url = env("RIVO_GBASE8A_URL");
        if (!url.startsWith(nativeEngine ? "jdbc:gbase://" : "jdbc:postgresql://"))
            throw new IllegalArgumentException("Fixture JDBC family mismatch");
        var mappings = Map.of("source", DATA);
        settings = new Gbase8aMaterializer.Settings(url, env("RIVO_GBASE8A_USER"),
                env("RIVO_GBASE8A_PASSWORD"), "9.5.3", META, "approval", "gbase", "generation", "fingerprint", mappings,
                new TableRouting(mappings, List.of(), false, TargetProduct.PROVIDED_ANALYTICAL, META, "GBASE_8A"));
        Class.forName(nativeEngine ? Gbase8aMaterializer.DRIVER : "org.postgresql.Driver");
        try (Connection connection = open()) {
            DatabaseMetaData metadata = connection.getMetaData();
            String version = nativeEngine ? Gbase8aMaterializer.check(settings)
                    : metadata.getDatabaseProductVersion();
            System.out.println("ENGINE " + version + " JDBC " + metadata.getDriverVersion());
        }

        TableSchema schema = schema();
        Set<String> channels = Set.of(DATA + ".__schema", DATA + ".__transactions", DATA + "." + TABLE);
        String proof;
        MessageEvent update = event("ROW", "move-event", schema);
        try (Connection reader = open(); Gbase8aMaterializer writer = writer(nativeEngine)) {
            writer.prepare(channels);
            MessageEvent declare = event("SCHEMA", "define", schema);
            declare.schema = schema;
            writer.publish(List.of(message(declare)));
            MessageEvent initial = event("SNAPSHOT_ROW", "snapshot-row", schema);
            initial.snapshotId = SNAPSHOT;
            initial.afterKey = "key:1";
            initial.change = change(schema, Change.Operation.SNAPSHOT, null, row(1, "10.1200", "初始"));
            writer.publish(List.of(message(initial)));
            require(read(reader).isEmpty(), "staged snapshot must stay invisible");
            MessageEvent complete = event("SNAPSHOT_END", "snapshot-end", schema);
            complete.snapshotId = SNAPSHOT;
            complete.rows = 1;
            writer.publish(List.of(message(complete)));
            require(read(reader).equals(List.of("1|10.1200|初始")), "snapshot visibility marker");

            update.transactionId = "move";
            update.sequence = 1;
            update.beforeKey = "key:1";
            update.afterKey = "key:2";
            update.change = change(schema, Change.Operation.UPDATE, row(1, "10.1200", "初始"), row(2, "23.4500", "迁移"));
            writer.publish(List.of(message(update)));
            proof = writer.confirmedProgress();
            writer.publish(List.of(message(update)));
            require(proof.equals(writer.confirmedProgress()), "identical retry preserves confirmation");
            require(read(reader).equals(List.of("1|10.1200|初始")), "staged move must stay invisible");
        }
        try (Connection reader = open(); Gbase8aMaterializer restarted = writer(nativeEngine)) {
            restarted.resumeProgress(proof);
            restarted.require(channels);
            MessageEvent commit = event("COMMIT", "commit-move", schema);
            commit.transactionId = "move";
            commit.sequence = 1;
            commit.totalChanges = 2;
            commit.contentHash = Codec.sha256("transaction");
            try {
                restarted.publish(List.of(message(commit)));
                throw new AssertionError("Incomplete group appeared committed");
            } catch (IllegalStateException blocked) {
                require(blocked.getMessage().equals("GBASE8A_BATCH_INCOMPLETE"), blocked.getMessage());
            }
            require(read(reader).equals(List.of("1|10.1200|初始")), "incomplete marker changed the view");
            commit.totalChanges = 1;
            deleteStagedLeg(reader);
            try {
                restarted.publish(List.of(message(commit)));
                throw new AssertionError("Missing physical stage appeared committed");
            } catch (IllegalStateException blocked) {
                require(blocked.getMessage().equals("GBASE8A_BATCH_INCOMPLETE"), blocked.getMessage());
            }
            require(read(reader).equals(List.of("1|10.1200|初始")), "loss of a staged row exposed an incomplete move");
            restarted.publish(List.of(message(update)));
            restarted.publish(List.of(message(commit)));
            require(read(reader).equals(List.of("2|23.4500|迁移")), "committed key move preserves decimal and Unicode");
            proof = restarted.confirmedProgress();
            System.out.println("PASS original progress, incomplete marker refusal and commit-gated key move");
        }
        try (Gbase8aMaterializer reader = writer(nativeEngine)) {
            reader.resumeProgress(proof);
            reader.require(channels);
        }
        verifyJournalReconciliation(nativeEngine);
        if (nativeEngine) verifyStructure();
        System.out.println(nativeEngine ? "GBASE8A_NATIVE_PUBLICATION_PASS" : "GBASE8A_PUBLICATION_MODEL_PASS");
    }

    private static void verifyStructure() throws Exception {
        var config = new PipelineConfig();
        config.databases.add("source");
        var target = new PipelineConfig.Target();
        target.id = "gbase";
        target.setProductId("GBASE_8A");
        target.url = settings.url();
        target.username = settings.username();
        target.password = settings.password();
        target.mappings.put("source", DATA);
        config.targets.add(target);
        var page = DatabaseStructure.read(config, new DatabaseStructure.Selection(target.id, DATA, null, null));
        require(List.of(TABLE).equals(page.get("tables")), "business view is listed without metadata tables");
        var observation = DatabaseStructure.read(config, new DatabaseStructure.Selection(target.id, DATA, TABLE, null));
        var view = (Map<?, ?>) observation.get("table");
        var columns = (List<?>) view.get("columns");
        require(List.of("id", "amount", "label").equals(columns.stream()
                .map(row -> ((Map<?, ?>) row).get("name")).toList()), "visible GBase 8a columns");
        System.out.println("PASS GBase 8a business view and columns are visible in the configured namespace");
    }

    private static void verifyJournalReconciliation(boolean nativeEngine) throws Exception {
        String sales = DATA + "_sales", inventory = DATA + "_inventory", archive = DATA + "_archive";
        String pipeline = "gbase8a-journal-" + RUN, generation = "journal-generation", subscription = "gbase";
        String fingerprint = Codec.sha256(pipeline);
        Map<String,String> mappings = Map.of("source", sales, "inventory", inventory);
        var routing = new TableRouting(mappings, List.of(new TableRouting.Rule("source", TABLE, archive, "received")),
                false, TargetProduct.PROVIDED_ANALYTICAL, META, "GBASE_8A");
        var destination = new Gbase8aMaterializer.Settings(settings.url(), settings.username(), settings.password(),
                settings.version(), META, pipeline, subscription, generation, fingerprint, mappings, routing);
        var store = new JdbcJournal.Settings();
        store.driver = "org.h2.Driver";
        store.url = "jdbc:h2:file:" + Files.createTempDirectory("rivo-gbase8a-journal").resolve("state");
        store.pipelineId = pipeline;

        TableSchema orders = schema(), stock = schema();
        stock.database = "inventory";
        stock.name = "stock";
        stock.id = TableSchema.identity(stock.database, "", stock.name);
        var tables = List.of(orders, stock);
        var byId = Map.of(orders.id, orders, stock.id, stock);
        Map<String,Journal.SnapshotState> snapshots = new HashMap<>();
        var baseline = position(1);
        var transaction = new SourceTransaction();
        transaction.id = "model-source:2";
        transaction.streamGeneration = generation;
        transaction.position = position(2);
        Change order = change(orders, Change.Operation.UPDATE, row(1, "10.1200", "原始"), row(2, "11.2200", "订单"));
        order.eventId = "order-move";
        Change balance = change(stock, Change.Operation.UPDATE, row(1, "10.1200", "原始"), row(3, "12.3300", "库存"));
        balance.eventId = "stock-move";
        transaction.changes = List.of(order, balance);

        try (JdbcJournal journal = new JdbcJournal(store); Connection reader = open()) {
            journal.initialize(fingerprint, generation, List.of(subscription));
            Journal.Lease owner = journal.claim("first-owner", 30000);
            journal.baseline(owner, baseline);
            for (TableSchema table : tables) {
                journal.saveSchema(owner, table);
                var snapshot = journal.beginSnapshot(owner, "source", table, baseline);
                journal.appendSnapshot(owner, snapshot, 0, List.of(row(1, "10.1200", "原始")));
                journal.finishSnapshot(owner, snapshot);
                snapshots.put(table.id, journal.snapshot("source", table.id));
            }
            try (MessageSink sink = journalSink(journal, owner, destination, nativeEngine, true)) {
                SnapshotDispatcher.prepare(journal, owner, sink, tables, snapshots, () -> {}, new SubscriberFailure());
                require(journal.append(owner, transaction) == 1, "source transaction was not journaled");
                FanoutDispatcher dispatcher = new FanoutDispatcher(journal, owner, List.of(sink), byId, r -> r.transaction);
                require(dispatcher.drain(1) == 0, "lost confirmation unexpectedly acknowledged the transaction");
                require(journal.subscriptions().getFirst().acknowledged == 0 && sink.checkpoint().sequence == 0,
                        "durable source and publication checkpoints moved before confirmation");
                require(crossSchemaRows(reader, archive, inventory).equals(List.of(2, 3)),
                        "both namespace views must reflect the same commit");
            }
            journal.release(owner);
        }

        restartModelStorage();
        try (JdbcJournal journal = new JdbcJournal(store); Connection reader = open()) {
            journal.verifyIdentity(fingerprint, List.of(subscription));
            Journal.Lease owner = journal.claim("replacement-owner", 30000);
            try (MessageSink sink = journalSink(journal, owner, destination, nativeEngine, false)) {
                SnapshotDispatcher.prepare(journal, owner, sink, tables, snapshots, () -> {}, new SubscriberFailure());
                FanoutDispatcher dispatcher = new FanoutDispatcher(journal, owner, List.of(sink), byId, r -> r.transaction);
                require(dispatcher.drain(1) == 1 && dispatcher.drain(1) == 0, "replay did not converge to one acknowledgement");
                require(journal.subscriptions().getFirst().acknowledged == 1 && sink.checkpoint().sequence == 1
                        && transaction.id.equals(sink.checkpoint().transactionId), "replay changed the original transaction");
                require(crossSchemaRows(reader, archive, inventory).equals(List.of(2, 3)),
                        "replay duplicated or changed the committed rows");
            }
            journal.release(owner);
        }
        System.out.println("PASS cross-database rename, default route and original JDBC journal recovery after lost confirmation");
    }

    private static void restartModelStorage() throws Exception {
        String directory = System.getProperty("rivo.gbase8a.restartDirectory");
        if (directory == null) return;
        Path coordination = Path.of(directory);
        Files.createFile(coordination.resolve("restart-request"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.exists(coordination.resolve("restart-complete"))) {
            require(System.nanoTime() < deadline, "the model storage did not restart");
            Thread.sleep(200);
        }
        System.out.println("PASS model database process was restarted before journal replay");
    }

    private static MessageSink journalSink(JdbcJournal journal, Journal.Lease owner,
                                           Gbase8aMaterializer.Settings destination,
                                           boolean nativeEngine, boolean loseConfirmation) throws Exception {
        return new MessageSink(destination.subscription(), destination.mappings(),
                new JdbcPublicationStore(journal, destination.subscription(), owner), () -> {
                    Gbase8aMaterializer publisher = nativeEngine ? new Gbase8aMaterializer(destination)
                            : new Gbase8aMaterializer(destination, open(), false);
                    if (!loseConfirmation) return publisher;
                    return new ConfirmedPublisher() {
                        @Override public void prepare(Set<String> channels) throws Exception { publisher.prepare(channels); }
                        @Override public void require(Set<String> channels) throws Exception { publisher.require(channels); }
                        @Override public String identity() { return publisher.identity(); }
                        @Override public boolean requiresProgress() { return publisher.requiresProgress(); }
                        @Override public String confirmedProgress() { return publisher.confirmedProgress(); }
                        @Override public void resumeProgress(String value) { publisher.resumeProgress(value); }
                        @Override public void publish(List<Message> messages) throws Exception {
                            publisher.publish(messages);
                            if (messages.stream().anyMatch(message -> "COMMIT".equals(message.headers.get("rivomesh_kind"))))
                                throw new SQLTransientConnectionException("FIXTURE_CONFIRMATION_LOST", "08006");
                        }
                        @Override public void close() throws Exception { publisher.close(); }
                    };
                }, Gbase8aMaterializer.MAX_MESSAGE_BYTES, null, false, destination.routing());
    }

    private static SourcePosition position(long sequence) {
        return new SourcePosition(1, "MYSQL", "model-source",
                Map.of("gtidSet", "11111111-1111-1111-1111-111111111111:1-" + sequence));
    }

    private static List<Integer> crossSchemaRows(Connection reader, String archive, String inventory) throws SQLException {
        try (Statement statement = reader.createStatement(); ResultSet rows = statement.executeQuery(
                "SELECT id FROM " + archive + ".received UNION ALL SELECT id FROM " + inventory + ".stock ORDER BY id")) {
            List<Integer> ids = new ArrayList<>();
            while (rows.next()) ids.add(rows.getInt(1));
            return ids;
        }
    }

    private static Gbase8aMaterializer writer(boolean nativeEngine) throws SQLException {
        return nativeEngine ? new Gbase8aMaterializer(settings) : new Gbase8aMaterializer(settings, open(), false);
    }

    private static Connection open() throws SQLException {
        return DriverManager.getConnection(settings.url(), settings.username(), settings.password());
    }

    private static String env(String name) {
        return Objects.requireNonNull(System.getenv(name), name);
    }

    private static TableSchema schema() {
        TableSchema schema = new TableSchema();
        schema.database = "source";
        schema.name = TABLE;
        schema.id = TableSchema.identity(schema.database, "", TABLE);
        schema.primaryKey.add("id");
        schema.columns.add(column("id", TableSchema.Type.INT64));
        var amount = column("amount", TableSchema.Type.DECIMAL);
        amount.precision = 18;
        amount.scale = 4;
        schema.columns.add(amount);
        var name = column("label", TableSchema.Type.STRING);
        name.length = 48;
        schema.columns.add(name);
        schema.validate();
        return schema;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        return column;
    }

    private static MessageEvent event(String kind, String identifier, TableSchema schema) {
        MessageEvent event = new MessageEvent();
        event.kind = kind;
        event.id = identifier;
        event.tableId = schema.id;
        event.schemaVersion = schema.version;
        event.namespace = DATA;
        event.pipelineId = settings.pipeline();
        event.subscriptionId = settings.subscription();
        event.generation = settings.generation();
        return event;
    }

    private static ConfirmedPublisher.Message message(MessageEvent event) {
        var result = new ConfirmedPublisher.Message();
        result.id = event.id;
        result.destination = DATA + "." + TABLE;
        result.body = Codec.encode(event).getBytes(StandardCharsets.UTF_8);
        return result;
    }

    private static Change change(TableSchema schema, Change.Operation op, List<Cell> before, List<Cell> after) {
        Change change = new Change();
        change.tableId = schema.id;
        change.operation = op;
        change.before = before;
        change.after = after;
        return change;
    }

    private static List<Cell> row(long id, String decimal, String label) {
        return List.of(Cell.value(Long.toString(id)), Cell.value(decimal), Cell.value(label));
    }

    private static void deleteStagedLeg(Connection reader) throws SQLException {
        String history;
        try (PreparedStatement query = reader.prepareStatement("SELECT table_name FROM information_schema.tables WHERE table_schema=?")) {
            query.setString(1, META);
            try (ResultSet rows = query.executeQuery()) {
                history = null;
                while (rows.next()) if (rows.getString(1).startsWith("rm8a_row_")) history = rows.getString(1);
            }
        }
        require(history != null && history.matches("rm8a_row_[a-f0-9]+"), "fixture storage missing");
        try (PreparedStatement delete = reader.prepareStatement("DELETE FROM " + META + "." + history + " WHERE rm8a_group=? AND rm8a_leg=1")) {
            delete.setString(1, Codec.sha256("tx:move"));
            require(delete.executeUpdate() == 1, "expected one staged insert");
        }
    }

    private static List<String> read(Connection reader) throws SQLException {
        try (Statement statement = reader.createStatement(); ResultSet rows = statement.executeQuery("SELECT id,amount,label FROM " + DATA + "." + TABLE)) {
            List<String> result = new ArrayList<>();
            while (rows.next()) {
                BigDecimal amount = rows.getBigDecimal(2);
                result.add(rows.getLong(1) + "|" + amount.toPlainString() + "|" + rows.getString(3));
            }
            return result;
        }
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
