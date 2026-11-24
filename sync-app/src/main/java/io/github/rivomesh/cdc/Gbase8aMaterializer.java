package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

/** Append-only GBase 8a history with snapshot and transaction visibility markers. */
public final class Gbase8aMaterializer implements ConfirmedPublisher {
    public static final String DRIVER = "com.gbase.jdbc.Driver";
    public static final int MAX_MESSAGE_BYTES = 32 * 1024;
    private static final String PROFILE = "GBASE8A_HISTORY_V1";

    public record Settings(String url, String username, String password, String version, String metadata,
                           String pipeline, String subscription, String generation, String fingerprint,
                           Map<String,String> mappings) {}

    public record Layout(TableSchema table, String namespace, String history, String shape) {}

    private final Settings settings;
    private final Map<String,Layout> layouts = new HashMap<>();
    private final String ledger, owner;
    private final boolean nativeEngine;
    private final Connection connection;
    private String rootId, receiptId, receiptHash;

    public Gbase8aMaterializer(Settings settings) throws SQLException {
        this(settings, JdbcConnections.open(DRIVER, settings.url, settings.username, settings.password), true);
    }

    Gbase8aMaterializer(Settings settings, Connection connection, boolean nativeEngine) throws SQLException {
        this.settings = settings;
        this.connection = connection;
        this.nativeEngine = nativeEngine;
        String binding = settings.pipeline + ":" + settings.subscription;
        ledger = identifier(settings.metadata) + "." + identifier("rm8a_" + Codec.sha256(binding).substring(0, 24));
        owner = Codec.sha256(PROFILE + ":" + binding + ":" + settings.generation + ":" + settings.fingerprint);
        try {
            if (nativeEngine) check(connection, settings.version);
            connection.setAutoCommit(true);
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    public static String check(Settings settings) throws SQLException {
        try (Connection connection = JdbcConnections.open(DRIVER, settings.url, settings.username, settings.password)) {
            return check(connection, settings.version);
        }
    }

    private static String check(Connection connection, String expected) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery("SELECT VERSION()")) {
            if (!result.next()) throw new SQLException("GBASE8A_VERSION_UNAVAILABLE");
            String version = result.getString(1);
            if (version == null || !version.matches("(?i)v?9\\.5\\.3(?:[.\\-].*)?")
                    || expected == null || !version.replaceFirst("(?i)^v", "").matches(java.util.regex.Pattern.quote(expected) + "(?:[.\\-].*)?"))
                throw new IllegalStateException("GBASE8A_VERSION_UNSUPPORTED");
            return version;
        }
    }

    public static String identifier(String name) {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))
            throw new IllegalArgumentException("GBASE8A_IDENTIFIER_REQUIRES_PLAN");
        // Physical names are folded to lowercase in both the native and modeled profiles.
        return name.toLowerCase(Locale.ROOT);
    }

    public static String type(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "SMALLINT";
            case INT64 -> "BIGINT";
            case UINT64 -> "DECIMAL(20,0)";
            case DECIMAL -> {
                if (column.precision < 1 || column.precision > 38 || column.scale < 0 || column.scale > column.precision)
                    throw new IllegalArgumentException("GBASE8A_DECIMAL_REQUIRES_PLAN");
                yield "DECIMAL(" + column.precision + "," + column.scale + ")";
            }
            case STRING -> column.length > 0 && column.length <= 1024 ? "VARCHAR(" + column.length + ")" : "TEXT";
            case JSON -> "TEXT";
            default -> throw new IllegalArgumentException("GBASE8A_COLUMN_REQUIRES_PLAN");
        };
    }

    public static void validate(TableSchema table) {
        identifier(table.name);
        if (identifier(table.name).startsWith("rm8a_")) throw new IllegalArgumentException("GBASE8A_RESERVED_TABLE");
        Set<String> names = new HashSet<>();
        for (TableSchema.Column column : table.columns) {
            String name = identifier(column.name);
            if (name.startsWith("rm8a_") || !names.add(name)) throw new IllegalArgumentException("GBASE8A_COLUMN_COLLISION");
            type(column);
        }
    }

    @Override public boolean requiresProgress() { return true; }

    @Override public void resumeProgress(String value) {
        if (value == null) return;
        String[] fields = value.split(":", -1);
        if (fields.length != 4 || !PROFILE.equals(fields[0]) || !hex(fields[1], 32)
                || !hex(fields[2], 64) || !hex(fields[3], 64))
            throw new IllegalArgumentException("GBASE8A_PROGRESS_INVALID");
        rootId = fields[1];
        receiptId = fields[2];
        receiptHash = fields[3];
    }

    private static boolean hex(String value, int length) {
        return value != null && value.matches("[a-f0-9]{" + length + "}");
    }

    @Override public String confirmedProgress() {
        return receiptId == null ? null : PROFILE + ":" + rootId + ":" + receiptId + ":" + receiptHash;
    }

    @Override public String identity() { return rootId == null ? null : PROFILE + ":" + rootId; }

    @Override public void prepare(Set<String> destinations) throws SQLException {
        root(true);
        for (String destination : destinations) {
            if (control(destination)) continue;
            Layout registered = layout(destination);
            if (registered != null) requireLayout(registered);
        }
    }

    @Override public void require(Set<String> destinations) throws SQLException {
        root(false);
        for (String destination : destinations) {
            if (control(destination)) continue;
            Layout registered = layout(destination);
            if (registered == null) throw new IllegalStateException("GBASE8A_LAYOUT_MISSING");
            requireLayout(registered);
        }
    }

    private static boolean control(String destination) {
        return destination.endsWith(".__schema") || destination.endsWith(".__transactions");
    }

    private void root(boolean create) throws SQLException {
        String metadata = identifier(settings.metadata);
        String name = ledger.substring(ledger.indexOf('.') + 1);
        if (!exists(metadata, name)) {
            if (!create || rootId != null) throw new IllegalStateException("GBASE8A_ORIGINAL_STORE_MISSING");
            execute("CREATE " + (nativeEngine ? "DATABASE" : "SCHEMA") + " IF NOT EXISTS " + metadata);
            execute("CREATE TABLE IF NOT EXISTS " + ledger + " (kind VARCHAR(24) NOT NULL, entry_id VARCHAR(64) NOT NULL,"
                    + " group_id VARCHAR(64), digest VARCHAR(64) NOT NULL, payload TEXT)"
                    + distribution("entry_id"));
        }
        String stored = record("ROOT", owner, null, null);
        if (stored == null) {
            if (!create || rootId != null || number("SELECT COUNT(*) FROM " + ledger) != 0)
                throw new IllegalStateException("GBASE8A_STORE_OWNER_CHANGED");
            String fresh = UUID.randomUUID().toString().replace("-", "");
            insert("ROOT", owner, null, Codec.sha256(fresh), fresh);
            stored = record("ROOT", owner, null, null);
        }
        if (!hex(stored, 32) || rootId != null && !rootId.equals(stored))
            throw new IllegalStateException("GBASE8A_ORIGINAL_STORE_CHANGED");
        rootId = stored;
        if (receiptId != null && record("RECEIPT", receiptId, receiptHash, null) == null)
            throw new IllegalStateException("GBASE8A_ORIGINAL_RECEIPT_MISSING");
    }

    private String distribution(String field) { return nativeEngine ? " DISTRIBUTED BY ('" + field + "')" : ""; }

    private String record(String kind, String id, String hash, String group) throws SQLException {
        String found = null;
        try (PreparedStatement query = statement("SELECT digest,payload,group_id FROM " + ledger + " WHERE kind=? AND entry_id=?", kind, id);
             ResultSet result = query.executeQuery()) {
            while (result.next()) {
                String payload = result.getString(2);
                if (payload == null || !(hash == null ? Codec.sha256(payload) : hash).equals(result.getString(1))
                        || !Objects.equals(group, result.getString(3)) || found != null && !found.equals(payload))
                    throw new IllegalStateException("GBASE8A_HISTORY_CONFLICT");
                found = payload;
            }
        }
        return found;
    }

    private void insert(String kind, String id, String group, String digest, String payload) throws SQLException {
        try (PreparedStatement desired = statement("INSERT INTO " + ledger + " (kind,entry_id,group_id,digest,payload) VALUES(?,?,?,?,?)",
                kind, id, group, digest, payload)) {
            desired.executeUpdate();
        }
    }

    private void register(String kind, String id, String group, String digest, String payload) throws SQLException {
        if (record(kind, id, digest, group) == null) insert(kind, id, group, digest, payload);
        if (!payload.equals(record(kind, id, digest, group))) throw new IllegalStateException("GBASE8A_HISTORY_CONFLICT");
    }

    private Layout layout(String channel) throws SQLException {
        Layout found = layouts.get(channel);
        if (found != null) return found;
        String data = record("SCHEMA", Codec.sha256(channel), null, null);
        if (data == null) return null;
        found = Codec.decode(data, Layout.class);
        if (!channel.equals(MessageSink.channel(found.namespace, found.table))) throw new IllegalStateException("GBASE8A_LAYOUT_CHANGED");
        layouts.put(channel, found);
        return found;
    }

    private void requireLayout(Layout layout) throws SQLException {
        String view = identifier(layout.table.name);
        if (!exists(settings.metadata, layout.history) || !exists(layout.namespace, view))
            throw new IllegalStateException("GBASE8A_LAYOUT_MISSING");
        if (!layout.shape.equals(layoutShape(layout.namespace, view, layout.history))) throw new IllegalStateException("GBASE8A_LAYOUT_CHANGED");
    }

    private String layoutShape(String namespace, String view, String history) throws SQLException {
        String historyDefinition;
        if (nativeEngine) {
            try (PreparedStatement query = statement("SHOW CREATE TABLE " + identifier(settings.metadata) + "." + identifier(history));
                 ResultSet rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("GBASE8A_LAYOUT_MISSING");
                historyDefinition = rows.getString(2);
            }
        } else {
            List<List<String>> columns = new ArrayList<>();
            try (PreparedStatement query = statement("SELECT column_name,data_type FROM information_schema.columns"
                    + " WHERE table_schema=? AND table_name=? ORDER BY ordinal_position", identifier(settings.metadata), history);
                 ResultSet rows = query.executeQuery()) {
                while (rows.next()) columns.add(List.of(rows.getString(1), rows.getString(2)));
            }
            historyDefinition = Codec.encode(columns);
        }
        return Codec.sha256(shape(namespace, view) + "\n" + historyDefinition);
    }

    private String shape(String namespace, String table) throws SQLException {
        if (nativeEngine) {
            try (PreparedStatement query = statement("SHOW CREATE VIEW " + identifier(namespace) + "." + identifier(table));
                 ResultSet rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("GBASE8A_LAYOUT_MISSING");
                return Codec.sha256(rows.getString(2));
            }
        }
        try (PreparedStatement query = statement("SELECT view_definition FROM information_schema.views WHERE table_schema=? AND table_name=?",
                identifier(namespace), identifier(table)); ResultSet rows = query.executeQuery()) {
            if (!rows.next()) throw new IllegalStateException("GBASE8A_LAYOUT_MISSING");
            return Codec.sha256(rows.getString(1));
        }
    }

    private void create(MessageEvent event) throws SQLException {
        TableSchema table = Objects.requireNonNull(event.schema);
        validate(table);
        String namespace = identifier(event.namespace);
        if (!namespace.equals(identifier(settings.mappings.get(table.database))))
            throw new IllegalArgumentException("GBASE8A_MAPPING_CHANGED");
        String name = identifier(table.name);
        String channel = MessageSink.channel(event.namespace, table);
        String id = Codec.sha256(channel);
        Layout previous = layout(channel);
        if (previous != null) {
            if (!Codec.encode(previous.table).equals(Codec.encode(table))) throw new IllegalStateException("GBASE8A_SCHEMA_MIGRATION_REQUIRED");
            requireLayout(previous);
            return;
        }
        String physical = "rm8a_row_" + Codec.sha256(owner + ":" + table.id).substring(0, 24);
        String history = identifier(settings.metadata) + "." + physical;
        String intent = Codec.encode(table);
        if (record("CREATE", id, null, null) == null && (exists(settings.metadata, physical) || exists(namespace, name)))
            throw new IllegalStateException("GBASE8A_DESTINATION_ALREADY_EXISTS");
        register("CREATE", id, null, Codec.sha256(intent), intent);
        execute("CREATE " + (nativeEngine ? "DATABASE" : "SCHEMA") + " IF NOT EXISTS " + namespace);
        List<String> columns = table.columns.stream().map(column -> identifier(column.name)).toList();
        List<String> definitions = table.columns.stream().map(column -> identifier(column.name) + " " + type(column)).toList();
        execute("CREATE TABLE IF NOT EXISTS " + history
                + " (rm8a_group VARCHAR(64) NOT NULL, rm8a_event VARCHAR(64) NOT NULL, rm8a_key VARCHAR(64) NOT NULL,"
                + " rm8a_seq BIGINT NOT NULL, rm8a_ord INTEGER NOT NULL, rm8a_leg SMALLINT NOT NULL, rm8a_deleted SMALLINT NOT NULL,"
                + " rm8a_hash VARCHAR(64) NOT NULL," + String.join(",", definitions) + ")" + distribution("rm8a_key"));
        if (!exists(namespace, name)) {
            execute("CREATE VIEW " + namespace + "." + name + " AS SELECT " + String.join(",", columns)
                    + " FROM (SELECT h.*,ROW_NUMBER() OVER(PARTITION BY h.rm8a_key ORDER BY h.rm8a_seq DESC,h.rm8a_ord DESC,h.rm8a_leg DESC) AS rm8a_rank"
                    + " FROM " + history + " h JOIN (SELECT entry_id FROM " + ledger
                    + " WHERE kind='VISIBLE' GROUP BY entry_id HAVING MIN(digest)=MAX(digest)) committed"
                    + " ON h.rm8a_group=committed.entry_id) ordered_rows WHERE rm8a_rank=1 AND rm8a_deleted=0");
        }
        Layout created = new Layout(table, namespace, physical, layoutShape(namespace, name, physical));
        String data = Codec.encode(created);
        register("SCHEMA", id, null, Codec.sha256(data), data);
        layouts.put(channel, created);
    }

    @Override public void publish(List<Message> messages) throws SQLException {
        if (messages == null || messages.isEmpty() || messages.size() > 100) throw new IllegalArgumentException("GBASE8A_BATCH_INVALID");
        root(false);
        List<String> digests = new ArrayList<>();
        for (Message message : messages) {
            String body = new String(message.body, StandardCharsets.UTF_8);
            String digest = Codec.sha256(body);
            MessageEvent event = Codec.decode(body, MessageEvent.class);
            if (event.version != 1 || !settings.pipeline.equals(event.pipelineId) || !settings.subscription.equals(event.subscriptionId)
                    || !settings.generation.equals(event.generation) || !message.id.equals(event.id))
                throw new IllegalArgumentException("GBASE8A_EVENT_IDENTITY_MISMATCH");
            String id = Codec.sha256(event.id);
            switch (event.kind) {
                case "SCHEMA" -> create(event);
                case "ROW", "SNAPSHOT_ROW" -> row(message.destination, event, id, digest);
                case "BEGIN", "SNAPSHOT_BEGIN" -> { }
                case "COMMIT", "SNAPSHOT_END" -> visible(event);
                default -> throw new IllegalArgumentException("GBASE8A_EVENT_KIND_UNSUPPORTED");
            }
            digests.add(id + ":" + digest);
        }
        String last = Codec.sha256(messages.getLast().id), digest = Codec.sha256(String.join("\n", digests));
        register("RECEIPT", last, null, digest, digest);
        receiptId = last;
        receiptHash = digest;
    }

    private static String group(MessageEvent event) {
        return Codec.sha256(event.snapshotId == null ? "tx:" + event.transactionId : "snapshot:" + event.snapshotId);
    }

    private void row(String destination, MessageEvent event, String id, String digest) throws SQLException {
        Layout registered = layout(destination);
        if (registered == null || !registered.table.id.equals(event.tableId) || registered.table.version != event.schemaVersion)
            throw new IllegalStateException("GBASE8A_SCHEMA_NOT_PREPARED");
        String group = group(event);
        String history = identifier(settings.metadata) + "." + registered.history;
        if (event.beforeKey == null && event.afterKey == null)
            throw new IllegalStateException("GBASE8A_UNSUPPORTED_ROW_ACTION");
        boolean deletion = event.beforeKey != null && !event.beforeKey.equals(event.afterKey);
        if (deletion) write(history, registered.table, event, group, id, digest, event.beforeKey, event.change.before, 0);
        if (event.afterKey != null) write(history, registered.table, event, group, id, digest, event.afterKey, event.change.after, 1);
        int legs = deletion && event.afterKey != null ? 2 : 1;
        register("ROW", id, group, digest, Integer.toString(legs));
    }

    private void write(String history, TableSchema table, MessageEvent event, String group, String id,
                       String digest, String key, List<Cell> row, int leg) throws SQLException {
        if (row == null || row.size() != table.columns.size()) throw new IllegalArgumentException("GBASE8A_ROW_WIDTH");
        List<Object> cells = new ArrayList<>(List.of(group, id, Codec.sha256(key), event.sequence, event.ordinal, leg, leg == 0 ? 1 : 0, digest));
        for (int index = 0; index < row.size(); index++) {
            Cell cell = row.get(index);
            if (!cell.present) throw new IllegalStateException("GBASE8A_ROW_IMAGE_INCOMPLETE");
            TableSchema.Column column = table.columns.get(index);
            cells.add(cell.value == null ? null : switch (column.type) {
                case BOOLEAN -> switch (cell.value) {
                    case "true", "1" -> 1;
                    case "false", "0" -> 0;
                    default -> throw new IllegalStateException("GBASE8A_BOOLEAN_INVALID");
                };
                case INT64 -> Long.valueOf(cell.value);
                case UINT64, DECIMAL -> new BigDecimal(cell.value);
                default -> cell.value;
            });
        }
        List<String> columns = table.columns.stream().map(column -> identifier(column.name)).toList();
        List<Object> data = cells.subList(8, cells.size());
        if (!hasRow(history, id, leg, digest, columns, data)) {
            String placeholders = String.join(",", Collections.nCopies(cells.size(), "?"));
            try (PreparedStatement insert = statement("INSERT INTO " + history + " VALUES (" + placeholders + ")", cells.toArray())) {
                insert.executeUpdate();
            }
        }
        if (!hasRow(history, id, leg, digest, columns, data)) throw new IllegalStateException("GBASE8A_ROW_NOT_OBSERVED");
    }

    private boolean hasRow(String history, String id, int leg, String expected, List<String> columns,
                           List<Object> data) throws SQLException {
        boolean found = false;
        try (PreparedStatement query = statement("SELECT rm8a_hash," + String.join(",", columns) + " FROM " + history
                + " WHERE rm8a_event=? AND rm8a_leg=?", id, leg); ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                if (!expected.equals(rows.getString(1))) throw new IllegalStateException("GBASE8A_ROW_CONFLICT");
                for (int i = 0; i < data.size(); i++) {
                    Object value = data.get(i);
                    if (!retained(rows, i + 2, value)) throw new IllegalStateException("GBASE8A_ROW_VALUE_CHANGED");
                }
                found = true;
            }
        }
        return found;
    }

    private static boolean retained(ResultSet rows, int index, Object expected) throws SQLException {
        if (expected instanceof Number number) {
            BigDecimal actual = rows.getBigDecimal(index);
            return actual != null && new BigDecimal(number.toString()).compareTo(actual) == 0;
        }
        return Objects.equals(expected, rows.getString(index));
    }

    private void visible(MessageEvent event) throws SQLException {
        String id = group(event);
        long expected = event.snapshotId == null ? event.totalChanges : event.rows;
        long logicalRows = 0, plannedLegs = 0;
        try (PreparedStatement query = statement("SELECT entry_id,MIN(payload),MAX(payload),MIN(digest),MAX(digest) FROM " + ledger
                + " WHERE kind='ROW' AND group_id=? GROUP BY entry_id", id); ResultSet rows = query.executeQuery()) {
            while (rows.next()) {
                if (!Set.of("1", "2").contains(rows.getString(2)) || !rows.getString(2).equals(rows.getString(3))
                        || !rows.getString(4).equals(rows.getString(5))) throw new IllegalStateException("GBASE8A_ROW_CONFLICT");
                logicalRows++;
                plannedLegs += Integer.parseInt(rows.getString(2));
            }
        }
        long actualLegs = 0;
        for (Layout layout : layouts.values()) {
            String history = identifier(settings.metadata) + "." + layout.history;
            actualLegs += number("SELECT COUNT(*) FROM (SELECT rm8a_event,rm8a_leg FROM " + history
                    + " WHERE rm8a_group=? GROUP BY rm8a_event,rm8a_leg) legs", id);
        }
        if (expected != logicalRows || plannedLegs != actualLegs)
            throw new IllegalStateException("GBASE8A_BATCH_INCOMPLETE");
        String proof = event.snapshotId == null ? event.contentHash : Codec.sha256(event.snapshotId + ":" + expected + ":" + event.tableId);
        if (!hex(proof, 64)) throw new IllegalArgumentException("GBASE8A_COMMIT_PROOF_REQUIRED");
        register("VISIBLE", id, null, proof, proof);
    }

    private boolean exists(String namespace, String table) throws SQLException {
        return number("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
                identifier(namespace), identifier(table)) != 0;
    }

    private long number(String sql, Object... values) throws SQLException {
        try (PreparedStatement query = statement(sql, values); ResultSet rows = query.executeQuery()) {
            if (!rows.next()) throw new SQLException("GBASE8A_RESULT_MISSING");
            return rows.getLong(1);
        }
    }

    private void execute(String sql) throws SQLException {
        try (PreparedStatement command = statement(sql)) { command.execute(); }
    }

    private PreparedStatement statement(String sql, Object... values) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(30);
            for (int i = 0; i < values.length; i++) statement.setObject(i + 1, values[i]);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public void close() throws SQLException { connection.close(); }
}
