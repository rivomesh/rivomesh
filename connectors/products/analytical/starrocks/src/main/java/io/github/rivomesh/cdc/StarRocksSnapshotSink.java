package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Full load into private primary-key tables, exposed through views after each table is sealed. */
public final class StarRocksSnapshotSink implements SinkAdapter {
    private static final String MYSQL = "com.mysql.cj.jdbc.Driver";
    private static final Map<String, String> TIMEOUTS = Map.of("connectTimeout", "5000", "socketTimeout", "30000",
            "enableQueryTimeouts", "false", "useServerPrepStmts", "false");
    private static final String LAYOUT = " DISTRIBUTED BY HASH(_rm_id) BUCKETS 1 PROPERTIES ('replication_num'='1')";
    private static final int MAX_VARCHAR = 65_533;
    private static final int MAX_BATCH_BYTES = 512 * 1024;
    private final NativeSnapshotProvider.SinkSettings target;
    private final Predicate<SQLException> retryPolicy;
    private final PublicationStore store;
    private final String binding;
    private final String metadata;
    private final String root;
    private final Map<String, TableBinding> bindings = new HashMap<>();
    private Connection connection;
    private String origin;

    private record TableBinding(String data, String definition, TableSchema schema) {}

    public StarRocksSnapshotSink(NativeSnapshotProvider.SinkSettings target, PublicationStore store,
                                 Predicate<SQLException> retryPolicy) throws Exception {
        this.target = target;
        this.store = store;
        this.retryPolicy = retryPolicy;
        binding = Codec.sha256(Codec.encode(List.of(store.pipelineId(), target.subscriptionId(), store.generation(), target.fingerprint())));
        metadata = identifier(target.metadataNamespace());
        root = "_rm_snapshot_" + binding.substring(0, 40);
    }

    public static String identifier(String value) {
        if (value == null || !value.matches("[A-Za-z_][A-Za-z0-9_]{0,63}"))
            throw new IllegalArgumentException("STARROCKS_IDENTIFIER_INVALID");
        return value;
    }

    public static String businessIdentifier(String value) {
        if (identifier(value).toLowerCase(Locale.ROOT).startsWith("_rm_"))
            throw new IllegalArgumentException("STARROCKS_IDENTIFIER_RESERVED");
        return value;
    }

    public static String type(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "BOOLEAN";
            case INT64 -> "BIGINT";
            case UINT64 -> "LARGEINT";
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            // StarRocks 3.5 decimals up to precision 38 are native. Higher precision keeps its exact wire text.
            case DECIMAL -> column.precision > 0 && column.precision <= 38 && column.scale >= 0 && column.scale <= column.precision
                    ? "DECIMAL(" + column.precision + "," + column.scale + ")" : "VARCHAR(" + MAX_VARCHAR + ")";
            default -> "VARCHAR(" + MAX_VARCHAR + ")";
        };
    }

    private static String q(String name) { return "`" + identifier(name) + "`"; }
    private static String table(String database, String name) { return q(database) + "." + q(name); }
    private String root() { return table(metadata, root); }

    public static String check(NativeSnapshotProvider.Login login) throws Exception {
        try (var connection = open(login)) {
            return "StarRocks " + verifyVersion(connection);
        }
    }

    private static Connection open(NativeSnapshotProvider.Login login) throws SQLException {
        return login.jdbc().open(MYSQL, login.endpoint(), login.username(), login.credential(), TIMEOUTS);
    }

    private Connection connection() throws Exception {
        if (connection == null || connection.isClosed()) {
            var opened = open(target.login());
            try (var statement = opened.createStatement()) {
                verifyVersion(opened);
                statement.execute("SET enable_insert_strict = true");
                connection = opened;
            } catch (SQLException | RuntimeException failure) {
                try { opened.close(); } catch (SQLException close) { failure.addSuppressed(close); }
                throw failure;
            }
        }
        return connection;
    }

    public static String verifyVersion(Connection connection) throws SQLException {
        String version = StarRocksProfile.version(connection);
        if (!version.matches("3[.]5[.]8(?:-[a-f0-9]{7,40})?"))
            throw new IllegalStateException("STARROCKS_WRITER_VERSION_UNSUPPORTED");
        return version;
    }

    @Override public String id() { return target.subscriptionId(); }
    @Override public boolean includes(TableSchema table) { return target.mappings().containsKey(table.database); }
    @Override public Consistency consistency() { return Consistency.BATCH_PUBLICATION; }
    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public Checkpoint activate(long epoch) throws Exception {
        Checkpoint checkpoint = store.activate(epoch);
        if (!target.incremental() && checkpoint.sequence != 0) throw new IllegalStateException("STARROCKS_SNAPSHOT_ONLY");
        return checkpoint;
    }

    @Override public void prepare(long epoch, TableSchema schema) throws Exception {
        store.check(epoch);
        schema.validate();
        boolean recorded = store.schemaPrepared(schema);
        if (origin == null) prepareRoot(epoch, recorded);
        String namespace = identifier(target.mappings().get(schema.database));
        String name = businessIdentifier(schema.name);
        String physical = "_rm_data_" + Codec.sha256(binding + ":" + schema.id).substring(0, 40);
        String data = table(namespace, physical);
        String dataComment = "rivo_data_" + Codec.sha256(origin + ":" + Codec.encode(schema));
        Set<String> columns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (var column : schema.columns)
            if (!columns.add(businessIdentifier(column.name))) throw new IllegalArgumentException("STARROCKS_COLUMN_COLLISION");
        String key = key("schema", schema.id);
        String receipt = receipt(key);
        if (recorded && receipt == null) throw new IllegalStateException("STARROCKS_SCHEMA_RECEIPT_MISSING");
        if (receipt == null) {
            database(namespace);
            String definitions = schema.columns.stream().map(column -> q(column.name) + " " + type(column)
                    + (column.nullable ? " NULL" : " NOT NULL")).collect(Collectors.joining(", "));
            update("CREATE TABLE IF NOT EXISTS " + data
                    + " (_rm_id VARCHAR(64) NOT NULL, _rm_seal VARCHAR(64) NOT NULL, _rm_hash VARCHAR(64) NOT NULL, "
                    + definitions + ") ENGINE=OLAP PRIMARY KEY(_rm_id) COMMENT '" + dataComment + "'" + LAYOUT);
            String identity = physicalIdentity(namespace, physical, dataComment);
            String projection = schema.columns.stream().map(column -> "d." + q(column.name)).collect(Collectors.joining(", "));
            String from = " FROM " + data + " AS d INNER JOIN " + root() + " AS m ON d._rm_seal = m._rm_id";
            if (objectType(namespace, name) == null)
                update("CREATE VIEW IF NOT EXISTS " + table(namespace, name) + " AS SELECT " + projection + from);
            String definition = viewDefinition(namespace, name);
            String resolvedProjection = schema.columns.stream().map(column -> q(namespace) + ".`d`." + q(column.name))
                    .collect(Collectors.joining(", "));
            String expected = "SELECT " + resolvedProjection + " FROM " + data + " AS `d` INNER JOIN "
                    + root() + " AS `m` ON " + q(namespace) + ".`d`.`_rm_seal` = " + q(metadata) + ".`m`.`_rm_id`";
            if (!expected.equals(definition)) throw new IllegalStateException("STARROCKS_VIEW_OWNERSHIP_CONFLICT");
            confirm(key, identity + ":" + Codec.sha256(definition));
        }
        String definition = physicalIdentity(namespace, physical, dataComment) + ":" + Codec.sha256(viewDefinition(namespace, name));
        if (!definition.equals(receipt(key))) throw new IllegalStateException("STARROCKS_TARGET_OBJECT_CHANGED");
        store.schemaPrepared(epoch, schema);
        bindings.put(schema.id, new TableBinding(data, definition, Codec.decode(Codec.encode(schema),TableSchema.class)));
    }

    private void prepareRoot(long epoch, boolean recorded) throws Exception {
        String comment = comment(metadata, root);
        if (comment == null) {
            if (recorded || store.progress() != null) throw new IllegalStateException("STARROCKS_ORIGIN_MISSING");
            database(metadata);
            String newComment = "rivo_snapshot_" + binding + "_" + UUID.randomUUID().toString().replace("-", "");
            update("CREATE TABLE IF NOT EXISTS " + root() + " (_rm_id VARCHAR(64) NOT NULL,"
                    + " _rm_payload VARCHAR(512) NOT NULL) ENGINE=OLAP PRIMARY KEY(_rm_id) COMMENT '" + newComment + "'" + LAYOUT);
            comment = comment(metadata, root);
        }
        if (comment == null || !comment.matches("rivo_snapshot_" + binding + "_[a-f0-9]{32}"))
            throw new IllegalStateException("STARROCKS_ORIGIN_CONFLICT");
        String identity = "STARROCKS_SNAPSHOT_V1:" + physicalIdentity(metadata, root, comment) + ":" + comment;
        store.identity(epoch, identity);
        String pinned = store.progress();
        if (pinned == null) store.progress(epoch, null, identity);
        else if (!pinned.equals(identity)) throw new IllegalStateException("STARROCKS_ORIGIN_CONFLICT");
        origin = identity;
    }

    private void database(String namespace) throws Exception {
        if (scalar("SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME=?", namespace) == null)
            update("CREATE DATABASE IF NOT EXISTS " + q(namespace));
    }

    private String comment(String namespace, String name) throws Exception {
        return scalar("SELECT TABLE_COMMENT FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", namespace, name);
    }

    private String objectType(String namespace, String name) throws Exception {
        return scalar("SELECT TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", namespace, name);
    }

    private String physicalIdentity(String namespace, String name, String expectedComment) throws Exception {
        String id = scalar("SELECT TABLE_ID FROM information_schema.tables_config WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", namespace, name);
        if (id == null || !id.matches("[0-9]+") || !expectedComment.equals(comment(namespace, name)))
            throw new IllegalStateException("STARROCKS_TARGET_OBJECT_CHANGED");
        return id;
    }

    private String viewDefinition(String namespace, String name) throws Exception {
        String value = scalar("SELECT VIEW_DEFINITION FROM information_schema.views WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", namespace, name);
        if (value == null) throw new IllegalStateException("STARROCKS_VIEW_OWNERSHIP_CONFLICT");
        return value.replaceAll("\\s+", " ").trim();
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(table, snapshot);
        SnapshotCheckpoint checkpoint = store.snapshot(table.id);
        if (checkpoint == null) {
            store.begin(epoch, table, snapshot);
            checkpoint = store.snapshot(table.id);
        }
        if (!snapshot.snapshotId.equals(checkpoint.snapshotId)) throw new IllegalStateException("STARROCKS_SNAPSHOT_CHANGED");
        if (checkpoint.nextPart > 0 && receipt(key("part", snapshot.snapshotId, checkpoint.nextPart - 1)) == null)
            throw new IllegalStateException("STARROCKS_PART_RECEIPT_MISSING");
        return checkpoint;
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) throws Exception {
        store.check(epoch);
        SnapshotCheckpoint cp = store.snapshot(table.id);
        if (cp == null || !snapshotId.equals(cp.snapshotId) || part == null || part.rows == null || part.rows.isEmpty()
                || part.part < 0 || part.part < cp.nextPart - 1 || part.part > cp.nextPart || (part.part == cp.nextPart && !"BUILDING".equals(cp.state)))
            throw new IllegalStateException("STARROCKS_SNAPSHOT_PART_INVALID");
        String key = key("part", snapshotId, part.part);
        String hash = Codec.sha256(Codec.encode(part.rows));
        String nativeReceipt = receipt(key);
        if (nativeReceipt != null && !nativeReceipt.equals(hash))
            throw new IllegalStateException("STARROCKS_RECEIPT_CONTENT_CHANGED");
        if (nativeReceipt == null) {
            if (part.part < cp.nextPart) throw new IllegalStateException("STARROCKS_PART_RECEIPT_MISSING");
            writePart(epoch, table, snapshotId, part);
            store.check(epoch);
            confirm(key, hash);
        }
        store.part(epoch, table, snapshotId, part.part, part.rows.size(), hash);
    }

    private void writePart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) throws Exception {
        String data = prepared(table).data();
        String markers = "(" + String.join(",", Collections.nCopies(3 + table.columns.size(), "?")) + ")";
        String seal = key("seal", table.id, snapshotId);
        List<Object[]> batch = new ArrayList<>();
        int bytes = 0;
        for (int ordinal = 0; ordinal < part.rows.size(); ordinal++) {
            var cells = part.rows.get(ordinal);
            if (cells == null || cells.size() != table.columns.size())
                throw new IllegalArgumentException("STARROCKS_ROW_WIDTH_INVALID");
            String rowId = key("row", snapshotId, part.part, ordinal);
            String encoded = Codec.encode(cells);
            int size = encoded.getBytes(StandardCharsets.UTF_8).length;
            if (size > MAX_BATCH_BYTES) throw new IllegalArgumentException("STARROCKS_ROW_SIZE_LIMIT");
            if (batch.size() == 64 || bytes + size > MAX_BATCH_BYTES) {
                writeBatch(epoch, data, markers, batch);
                batch.clear();
                bytes = 0;
            }
            String hash = Codec.sha256(encoded);
            Object[] values = new Object[cells.size() + 3];
            values[0] = rowId;
            values[1] = seal;
            values[2] = hash;
            for (int index = 0; index < cells.size(); index++) {
                var column = table.columns.get(index);
                values[index + 3] = value(column, cells.get(index));
            }
            batch.add(values);
            bytes += size;
        }
        if (!batch.isEmpty()) writeBatch(epoch, data, markers, batch);
    }

    private void writeBatch(long epoch, String data, String markers, List<Object[]> batch) throws Exception {
        store.check(epoch);
        // Primary-key upserts are safe to resend after an unknown commit result.
        var ids = batch.stream().map(row -> row[0]).toArray();
        String read = "SELECT _rm_id, _rm_hash FROM " + data + " WHERE _rm_id IN ("
                + String.join(",", Collections.nCopies(ids.length, "?")) + ")";
        Map<String, String> existing = hashes(read, ids);
        List<Object[]> pending = new ArrayList<>();
        for (Object[] row : batch) {
            String found = existing.get(row[0]);
            if (found == null) pending.add(row);
            else if (!row[2].equals(found)) throw new IllegalStateException("STARROCKS_ROW_CONFIRMATION_MISMATCH");
        }
        if (!pending.isEmpty()) {
            String values = String.join(",", Collections.nCopies(pending.size(), markers));
            update("INSERT INTO " + data + " VALUES " + values, pending.stream().flatMap(Arrays::stream).toArray());
            existing = hashes(read, ids);
        }
        for (Object[] row : batch) {
            String observed = existing.get(row[0]);
            if (observed == null) throw visibilityPending();
            if (!row[2].equals(observed)) throw new IllegalStateException("STARROCKS_ROW_CONFIRMATION_MISMATCH");
        }
    }

    private Map<String, String> hashes(String read, Object[] ids) throws Exception {
        try (var statement = query(read, ids); var rows = statement.executeQuery()) {
            Map<String, String> result = new HashMap<>();
            while (rows.next()) result.put(rows.getString(1), rows.getString(2));
            return result;
        } catch (SQLException failure) {
            throw classified(failure);
        }
    }

    private static Object value(TableSchema.Column column, Cell cell) {
        if (cell == null || !cell.present || (cell.value == null && !column.nullable))
            throw new IllegalArgumentException("STARROCKS_CELL_MISSING");
        String value = cell.value;
        if (value == null) return null;
        return switch (column.type) {
            case BOOLEAN -> switch (value) {
                case "true", "1" -> true;
                case "false", "0" -> false;
                default -> throw new IllegalArgumentException("STARROCKS_BOOLEAN_INVALID");
            };
            case INT64 -> Long.parseLong(value);
            case UINT64 -> {
                BigInteger number = new BigInteger(value);
                if (number.signum() < 0 || number.bitLength() > 64) throw new IllegalArgumentException("STARROCKS_UINT64_INVALID");
                yield new BigDecimal(number);
            }
            case FLOAT32 -> {
                float number = Float.parseFloat(value);
                if (!Float.isFinite(number)) throw new IllegalArgumentException("STARROCKS_FLOAT_INVALID");
                yield number;
            }
            case FLOAT64 -> {
                double number = Double.parseDouble(value);
                if (!Double.isFinite(number)) throw new IllegalArgumentException("STARROCKS_FLOAT_INVALID");
                yield number;
            }
            case DECIMAL -> {
                if (!type(column).startsWith("DECIMAL")) yield wireText(value);
                BigDecimal decimal = new BigDecimal(value).setScale(column.scale, java.math.RoundingMode.UNNECESSARY);
                if (decimal.precision() > column.precision) throw new IllegalArgumentException("STARROCKS_DECIMAL_RANGE_INVALID");
                yield decimal;
            }
            default -> wireText(value);
        };
    }

    private static String wireText(String value) {
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_VARCHAR)
            throw new IllegalArgumentException("STARROCKS_TEXT_SIZE_OR_ENCODING_INVALID");
        return value;
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        store.check(epoch);
        requireManifest(table, snapshot);
        SnapshotCheckpoint cp = store.snapshot(table.id);
        if (cp == null || !snapshot.snapshotId.equals(cp.snapshotId) || cp.nextPart != snapshot.nextPart || cp.rows != snapshot.rows)
            throw new IllegalStateException("STARROCKS_SNAPSHOT_MANIFEST_MISMATCH");
        String seal = key("seal", table.id, snapshot.snapshotId);
        String manifest = Codec.sha256(Codec.encode(List.of(snapshot.rows, snapshot.nextPart, prepared(table).definition())));
        // A sealed baseline can have fewer or more rows after a keyed change.
        if ((!target.incremental() || !"COMPLETE".equals(cp.state))
                && !Long.toString(snapshot.rows).equals(scalar("SELECT count(*) FROM " + prepared(table).data() + " WHERE _rm_seal=?", seal)))
            throw new IllegalStateException("STARROCKS_SNAPSHOT_ROW_COUNT_MISMATCH");
        if ("COMPLETE".equals(cp.state)) {
            if (!manifest.equals(receipt(seal))) throw new IllegalStateException("STARROCKS_SEAL_MISSING");
            return;
        }
        confirm(seal, manifest);
        store.finish(epoch, table, snapshot);
    }

    private void requireManifest(TableSchema table, Journal.SnapshotState snapshot) {
        if (snapshot == null || !"COMPLETE".equals(snapshot.state) || !table.id.equals(snapshot.tableId)
                || snapshot.schemaVersion != table.version || snapshot.snapshotId == null)
            throw new IllegalArgumentException("STARROCKS_SNAPSHOT_MANIFEST_INVALID");
        prepared(table);
    }

    private TableBinding prepared(TableSchema table) {
        return Objects.requireNonNull(bindings.get(table.id), "STARROCKS_SCHEMA_NOT_PREPARED");
    }

    private static String key(Object... parts) { return Codec.sha256(Codec.encode(Arrays.asList(parts))); }
    private String receipt(String key) throws Exception { return scalar("SELECT _rm_payload FROM " + root() + " WHERE _rm_id=?", key); }

    private void confirm(String key, String content) throws Exception {
        String prior = receipt(key);
        if (prior == null) {
            update("INSERT INTO " + root() + " VALUES (?,?)", key, content);
            prior = receipt(key);
        }
        if (prior == null) throw visibilityPending();
        if (!content.equals(prior)) throw new IllegalStateException("STARROCKS_RECEIPT_CONTENT_CHANGED");
    }

    private PreparedStatement query(String sql, Object... parameters) throws Exception {
        PreparedStatement statement = connection().prepareStatement(sql);
        try {
            for (int index = 0; index < parameters.length; index++) statement.setObject(index + 1, parameters[index]);
            return statement;
        } catch (SQLException failure) {
            statement.close();
            throw failure;
        }
    }

    private String scalar(String sql, Object... parameters) throws Exception {
        try (var statement = query(sql, parameters); var rows = statement.executeQuery()) {
            if (!rows.next()) return null;
            String value = rows.getString(1);
            if (rows.next()) throw new IllegalStateException("STARROCKS_CATALOG_AMBIGUOUS");
            return value;
        } catch (SQLException failure) {
            throw classified(failure);
        }
    }

    private void update(String sql, Object... parameters) throws Exception {
        try (var statement = query(sql, parameters)) {
            statement.executeUpdate();
        } catch (SQLException failure) {
            throw classified(failure);
        }
    }

    private static SyncFailure visibilityPending() {
        return new SyncFailure("STARROCKS_VISIBILITY_PENDING", "STARROCKS_SQL", true, "STARROCKS_SQL",
                null, null, 0, null);
    }

    private SyncFailure classified(SQLException failure) {
        boolean retryable = retryPolicy.test(failure);
        String code = retryable ? "STARROCKS_SQL_RETRY" : "STARROCKS_SQL_REJECTED";
        return new SyncFailure(code, "STARROCKS_SQL", retryable, "STARROCKS_SQL", failure, null, 0, null);
    }

    // Keep the existing physical row and seal so snapshot and append receipts remain stable.
    private void replace(long epoch,long sequence,Change change,String digest)throws Exception {
        var binding=bindings.get(change.tableId);
        if(binding==null || binding.schema().version!=change.schemaVersion)
            throw new IllegalArgumentException("STARROCKS_PREPARED_KEY_REQUIRED");
        var table=binding.schema();
        boolean remove=change.operation==Change.Operation.DELETE;
        if(change.before.size()!=table.columns.size() || !remove && change.after.size()!=table.columns.size())
            throw new IllegalArgumentException("STARROCKS_ROW_WIDTH_INVALID");
        String before=Codec.sha256(Codec.encode(change.before));
        String data=binding.data();
        String intent=key("intent",sequence);
        String prior=receipt(intent);
        if(prior!=null && !prior.equals(digest))throw new IllegalStateException("STARROCKS_RECEIPT_CHANGED");
        String id;
        if(table.primaryKey.isEmpty()){
            if(!"STARROCKS".equals(table.sourceEngine))
                throw new IllegalArgumentException("STARROCKS_PREPARED_KEY_REQUIRED");
            // Pin one sealed occurrence before mutation. Replaying a delete must
            // never select the next identical row in a DUPLICATE KEY table.
            String choice=key("occurrence",sequence,digest);
            id=receipt(choice);
            if(id==null){
                if(prior!=null)throw new IllegalStateException("STARROCKS_BEFORE_MISMATCH");
                id=scalar("SELECT MIN(d._rm_id) FROM "+data+" d INNER JOIN "+root()
                        +" m ON d._rm_seal=m._rm_id WHERE d._rm_hash=?",before);
                if(id==null)throw new IllegalStateException("STARROCKS_BEFORE_MISMATCH");
                store.check(epoch);
                confirm(choice,id);
            }
        }else{
            var keys=new ArrayList<Object>();
            for(var column:table.primaryKey){
                int index=table.column(column);
                var cell=change.before.get(index);
                if(cell.value==null || !remove && !cell.equals(change.after.get(index)))
                    throw new IllegalArgumentException("STARROCKS_STABLE_KEY_REQUIRED");
                keys.add(value(table.columns.get(index),cell));
            }
            String predicate=table.primaryKey.stream().map(k->q(k)+"=?").collect(Collectors.joining(" AND "));
            id=scalar("SELECT _rm_id FROM "+data+" WHERE "+predicate,keys.toArray());
        }
        if(id==null){
            if(remove && prior!=null)return;
            throw new IllegalStateException("STARROCKS_BEFORE_MISMATCH");
        }
        String read="SELECT _rm_hash FROM "+data+" WHERE _rm_id=?";
        String observed=scalar(read,id);
        if(remove && prior!=null && observed==null)return;
        String after=remove?null:Codec.sha256(Codec.encode(change.after));
        if(!remove && prior!=null && after.equals(observed))return;
        if(!before.equals(observed))throw new IllegalStateException("STARROCKS_BEFORE_MISMATCH");
        var parameters=new ArrayList<Object>();
        String statement="DELETE FROM "+data;
        if(!remove){
            var assignments=new ArrayList<String>();
            assignments.add("_rm_hash=?");
            parameters.add(after);
            for(int i=0;i<table.columns.size();i++){
                var column=table.columns.get(i);
                if(table.primaryKey.contains(column.name))continue;
                assignments.add(q(column.name)+"=?");
                parameters.add(value(column,change.after.get(i)));
            }
            statement="UPDATE "+data+" SET "+String.join(",",assignments);
        }
        confirm(intent,digest);
        store.check(epoch);
        parameters.add(id);
        parameters.add(before);
        update(statement+" WHERE _rm_id=? AND _rm_hash=?",parameters.toArray());
        if(!Objects.equals(after,scalar(read,id)))throw visibilityPending();
    }

    @Override public void apply(long epoch,long sequence,SourceTransaction tx)throws Exception {
        if(!target.incremental())throw new UnsupportedOperationException("STARROCKS_SNAPSHOT_ONLY");
        store.check(epoch);
        tx.validate();
        if(tx.kind!=SourceTransaction.Kind.DATA && tx.kind!=SourceTransaction.Kind.BARRIER)
            throw new IllegalArgumentException("STARROCKS_SINGLE_TABLE_INSERT_REQUIRED");
        var checkpoint=store.checkpoint();
        if(sequence==checkpoint.sequence){
            checkpoint.requireTransaction(sequence,tx);
            return;
        }
        if(sequence!=checkpoint.sequence+1)throw new IllegalStateException("STARROCKS_SEQUENCE_GAP");
        var hash=Codec.sha256(Codec.encode(tx));
        if(tx.changes.size()==1){
            var change=tx.changes.getFirst();
            if(change.operation==Change.Operation.UPDATE||change.operation==Change.Operation.DELETE){
                replace(epoch,sequence,change,hash);
                store.check(epoch);
                store.committed(epoch,sequence,tx.id,hash);
                return;
            }
        }
        var part=new Journal.SnapshotPart();
        part.rows=new ArrayList<>();
        TableSchema table=null;
        for(var change:tx.changes){
            if(change.operation==Change.Operation.BARRIER)continue;
            var binding=bindings.get(change.tableId);
            if(change.operation!=Change.Operation.INSERT||binding==null||change.before!=null
                    ||change.schemaVersion!=binding.schema().version||table!=null&&!table.id.equals(change.tableId))
                throw new IllegalArgumentException("STARROCKS_SINGLE_TABLE_INSERT_REQUIRED");
            table=binding.schema();
            part.rows.add(change.after);
        }
        if(table!=null){
            // Bind the sequence to one immutable transaction before staging. Rows stay invisible until sealed.
            String batch=key("append",sequence);
            confirm(key("intent",sequence),hash);
            String seal=key("seal",table.id,batch);
            writePart(epoch,table,batch,part);
            store.check(epoch);
            String count=scalar("SELECT count(*) FROM "+prepared(table).data()+" WHERE _rm_seal=?",seal);
            if(!Integer.toString(part.rows.size()).equals(count))throw visibilityPending();
            confirm(seal,hash);
        }
        store.committed(epoch,sequence,tx.id,hash);
    }

    @Override public Map<String, Object> diagnostics() throws Exception {
        return Map.of("id", id(), "consistency", consistency().name(), "checkpoint", checkpoint());
    }

    @Override public void close() throws SQLException { if (connection != null) connection.close(); }
}
