package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.SyncFailure;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ScanParams;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** AOF-confirmed Redis row keys and a checkpoint updated in one bounded Lua invocation. */
public final class RedisKeyValueSink implements SinkAdapter {
    private static final int MAX_KEYS = 2048;
    public static final int MAX_SNAPSHOT_ROWS = MAX_KEYS - 2;
    private static final int MAX_BYTES = 8 * 1024 * 1024;
    private static final String CAS = """
            local writes = {}
            local deletes = {}
            for i,key in ipairs(KEYS) do
                local j = (i-1)*4
                local old = redis.call('GET',key)
                if (ARGV[j+1] == '1' and old ~= ARGV[j+2]) or (ARGV[j+1] == '0' and old ~= false) then
                    return 0
                end
                if redis.call('PTTL',key) >= 0 then return redis.error_reply('REDIS_TARGET_VOLATILE_KEY') end
                if ARGV[j+3] == '1' then
                    writes[#writes+1] = key
                    writes[#writes+1] = ARGV[j+4]
                elseif ARGV[j+3] == '0' and old then
                    deletes[#deletes+1] = key
                end
            end
            if not redis.acl_check_cmd('MSET',unpack(writes)) then return redis.error_reply('REDIS_TARGET_PERMISSION_DENIED') end
            if #deletes > 0 and not redis.acl_check_cmd('DEL',unpack(deletes)) then
                return redis.error_reply('REDIS_TARGET_PERMISSION_DENIED')
            end
            """ + RedisNativeKeys.STAGE + """
            redis.call('MSET',unpack(writes))
            if #deletes > 0 then redis.call('DEL',unpack(deletes)) end
            return 1
            """;

    private final StatefulTargetProvider.Settings target;
    private final StatefulTargetProvider.Authority authority;
    private final String generation;
    private final String binding;
    private final String prefix;
    private final String rootKey;
    private final boolean canCreate;
    private final Map<String, TableSchema> tables = new HashMap<>();
    private Jedis client;
    private String origin;
    private long activeEpoch = -1;

    public static final class Root {
        public String origin,binding,transaction,hash;
        public long epoch,sequence,revision;
    }
    public static final class TableState {
        public String schemaHash,snapshotId,lastHash,state;
        public int nextPart;
        public long rows;
    }

    @FunctionalInterface private interface RedisWork<T> { T run() throws Exception; }

    RedisKeyValueSink(StatefulTargetProvider.Settings target, StatefulTargetProvider.Authority authority,
                      boolean canCreate) {
        this.target = target;
        this.authority = authority;
        this.generation = target.generation();
        this.canCreate = canCreate;
        binding = Codec.sha256(Codec.encode(List.of(authority.pipelineId(), target.subscriptionId(), generation, target.fingerprint())));
        prefix = prefix(target.mappings().values().iterator().next());
        rootKey = prefix + "control";
    }

    public static URI address(String endpoint) {
        return RedisConnections.endpoint(endpoint, "REDIS_TARGET_ENDPOINT_INVALID");
    }

    public static String prefix(String namespace) {
        if (namespace == null || !namespace.matches("[A-Za-z_][A-Za-z0-9_-]{0,62}"))
            throw new IllegalArgumentException("REDIS_TARGET_NAMESPACE_INVALID");
        return "rivo:" + namespace + ":";
    }

    public static void validateTable(TableSchema table) {
        table.validate();
        if (table.primaryKey.isEmpty() || !table.name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))
            throw new IllegalArgumentException("REDIS_TARGET_KEYED_TABLE_REQUIRED");
    }

    private static Jedis open(StatefulTargetProvider.Settings target) {
        return RedisConnections.direct(address(target.login().endpoint()), target.login().username(), target.login().credential(), 3500, 8000);
    }

    private static String check(Jedis client) {
        String version = RedisConnections.info(client.info("server")).getOrDefault("redis_version", "");
        if (!version.matches("7\\.4\\.[0-9]+")
                || !"0".equals(RedisConnections.info(client.info("cluster")).get("cluster_enabled")))
            throw new IllegalStateException("REDIS_TARGET_STANDALONE_74_REQUIRED");
        var replica = RedisConnections.info(client.info("replication"));
        if (!"master".equals(replica.get("role")) || !"0".equals(replica.get("connected_slaves")))
            throw new IllegalStateException("REDIS_TARGET_STANDALONE_74_REQUIRED");
        var config = client.configGet("appendonly", "appendfsync", "no-appendfsync-on-rewrite", "maxmemory-policy");
        if (!"yes".equals(config.get("appendonly")) || !"always".equals(config.get("appendfsync"))
                || !"no".equals(config.get("no-appendfsync-on-rewrite")) || !"noeviction".equals(config.get("maxmemory-policy"))
                || !"1".equals(RedisConnections.info(client.info("persistence")).get("aof_enabled")))
            throw new IllegalStateException("REDIS_TARGET_DURABILITY_REQUIRED");
        return "Redis " + version + " standalone AOF";
    }

    static String check(StatefulTargetProvider.Settings target) throws SyncFailure {
        try (var client = open(target)) { return check(client); }
        catch (JedisConnectionException | JedisDataException problem) { throw classify(problem); }
    }

    private Jedis connection() {
        if (client == null) {
            var candidate = open(target);
            try {
                check(candidate);
                client = candidate;
            } catch (RuntimeException failure) {
                candidate.close();
                throw failure;
            }
        }
        return client;
    }

    @Override public String id() { return target.subscriptionId(); }
    @Override public boolean includes(TableSchema table) { return target.mappings().containsKey(table.database); }
    @Override public Consistency consistency() { return Consistency.TRANSACTIONAL; }

    @Override public Checkpoint activate(long epoch) throws Exception {
        authority.check(epoch);
        return redis(() -> {
            if (client != null && activeEpoch == epoch) {
                var checkpoint = checkpoint(readRoot());
                if (checkpoint.epoch != epoch) throw authority.fenced();
                return checkpoint;
            }
            var mutation = new Mutation();
            String raw = mutation.read(rootKey);
            Root root;
            String retained = authority.progress();
            if (raw == null) {
                if (retained != null || !canCreate) throw state("REDIS_TARGET_RECEIPT_MISSING");
                requireVacant();
                root = new Root();
                root.binding = binding;
                root.origin = UUID.randomUUID().toString();
            } else root = decodeRoot(raw);
            if (retained != null && !root.origin.equals(retained)) throw state("REDIS_TARGET_ORIGIN_CHANGED");
            if (root.epoch > epoch) throw authority.fenced();
            root.epoch = epoch;
            writeRoot(mutation, root);
            authority.identity(epoch, root.origin);
            if (retained == null) authority.progress(epoch, null, root.origin);
            origin = root.origin;
            activeEpoch = epoch;
            return checkpoint(root);
        });
    }

    private void requireVacant() {
        var params = new ScanParams().match(prefix + "*").count(256);
        String cursor = "0";
        for (int limit = 0; limit < 128; limit++) {
            var page = connection().scan(cursor, params);
            if (!page.getResult().isEmpty()) throw state("REDIS_TARGET_NAMESPACE_IN_USE");
            cursor = page.getCursor();
            if ("0".equals(cursor)) return;
        }
        throw state("REDIS_TARGET_NAMESPACE_SCAN_LIMIT");
    }

    private Root decodeRoot(String raw) {
        if (raw == null) throw state("REDIS_TARGET_RECEIPT_MISSING");
        Root root;
        try { root = Codec.decode(raw, Root.class); }
        catch (RuntimeException invalid) { throw state("REDIS_TARGET_NAMESPACE_IN_USE"); }
        if (!binding.equals(root.binding) || root.origin == null || !root.origin.matches("[a-f0-9-]{36}")
                || origin != null && !origin.equals(root.origin))
            throw state("REDIS_TARGET_ORIGIN_CHANGED");
        if (root.epoch < 0 || root.sequence < 0 || root.revision < 1
                || root.sequence > 0 && (root.transaction == null || root.hash == null || !root.hash.matches("[a-f0-9]{64}")))
            throw state("REDIS_TARGET_RECEIPT_INVALID");
        return root;
    }

    private Root readRoot() {
        Root root = decodeRoot(connection().get(rootKey));
        if (connection().pttl(rootKey) != -1L) throw state("REDIS_TARGET_VOLATILE_KEY");
        return root;
    }

    @Override public Checkpoint checkpoint() throws Exception { return redis(() -> checkpoint(readRoot())); }
    private static Checkpoint checkpoint(Root root) {
        var cp = new Checkpoint();
        cp.epoch = root.epoch;
        cp.sequence = root.sequence;
        cp.transactionId = root.transaction;
        cp.transactionHash = root.hash;
        return cp;
    }

    @Override public void prepare(long epoch, TableSchema table) throws Exception {
        validateTable(table);
        redis(() -> {
            var mutation = new Mutation();
            Root root = fenced(epoch, mutation);
            String key = tableKey(table);
            String hash = Codec.sha256(Codec.encode(table));
            var state = readTable(mutation, table);
            if (state == null) {
                state = new TableState();
                state.schemaHash = hash;
                mutation.put(key, Codec.encode(state));
                writeRoot(mutation, root);
            } else if (!hash.equals(state.schemaHash)) throw state("REDIS_TARGET_SCHEMA_CHANGED");
            tables.put(table.id, table);
            return null;
        });
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        requireManifest(table, manifest);
        return redis(() -> {
            var mutation = new Mutation();
            Root root = fenced(epoch, mutation);
            var state = requireTable(mutation, table);
            if (state.snapshotId == null) {
                state.snapshotId = manifest.snapshotId;
                state.state = "BUILDING";
                mutation.put(tableKey(table), Codec.encode(state));
                writeRoot(mutation, root);
            }
            return snapshot(state, manifest.snapshotId);
        });
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) throws Exception {
        if (part == null || part.rows == null || part.rows.isEmpty() || part.part < 0 || part.rows.size() > MAX_SNAPSHOT_ROWS)
            throw state("REDIS_TARGET_BATCH_LIMIT");
        redis(() -> {
            var mutation = new Mutation();
            Root root = fenced(epoch, mutation);
            var state = requireTable(mutation, table);
            snapshot(state, snapshotId);
            String hash = Codec.sha256(Codec.encode(part.rows));
            if (part.part == state.nextPart - 1) {
                if (!hash.equals(state.lastHash)) throw state("REDIS_TARGET_SNAPSHOT_CONTENT_CHANGED");
                return null;
            }
            if (part.part != state.nextPart || !"BUILDING".equals(state.state)) throw state("REDIS_TARGET_SNAPSHOT_PART_INVALID");
            for (var row : part.rows) insert(mutation, table, row, null);
            state.rows = Math.addExact(state.rows, part.rows.size());
            state.nextPart = Math.addExact(state.nextPart, 1);
            state.lastHash = hash;
            mutation.put(tableKey(table), Codec.encode(state));
            writeRoot(mutation, root);
            return null;
        });
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState manifest) throws Exception {
        requireManifest(table, manifest);
        redis(() -> {
            var mutation = new Mutation();
            Root root = fenced(epoch, mutation);
            var state = requireTable(mutation, table);
            var saved = snapshot(state, manifest.snapshotId);
            if (saved.rows != manifest.rows || saved.nextPart != manifest.nextPart)
                throw state("REDIS_TARGET_SNAPSHOT_MANIFEST_INVALID");
            if (!"COMPLETE".equals(saved.state)) {
                state.state = "COMPLETE";
                mutation.put(tableKey(table), Codec.encode(state));
                writeRoot(mutation, root);
            }
            return null;
        });
    }

    @Override public void apply(long epoch, long sequence, SourceTransaction tx) throws Exception {
        tx.validate();
        if (!generation.equals(tx.streamGeneration) || sequence < 1
                || tx.kind != SourceTransaction.Kind.DATA && tx.kind != SourceTransaction.Kind.BARRIER)
            throw state("REDIS_TARGET_TRANSACTION_INVALID");
        if (tx.changes.size() > MAX_KEYS - 2) throw state("REDIS_TARGET_BATCH_LIMIT");
        redis(() -> {
            var mutation = new Mutation();
            Root root = fenced(epoch, mutation);
            if (root.sequence == sequence) {
                checkpoint(root).requireTransaction(sequence, tx);
                return null;
            }
            if (sequence != Math.addExact(root.sequence, 1)) throw state("REDIS_TARGET_SEQUENCE_GAP");
            var checked = new HashSet<String>();
            for (var change : tx.changes) {
                if (change.operation == Change.Operation.BARRIER) continue;
                var table = tables.get(change.tableId);
                if (table == null || change.schemaVersion != table.version) throw state("REDIS_TARGET_SCHEMA_CHANGED");
                if (checked.add(table.id) && !"COMPLETE".equals(requireTable(mutation, table).state))
                    throw state("REDIS_TARGET_SNAPSHOT_INCOMPLETE");
                if(RedisNativeKeys.supports(table)){
                    if(change.before!=null) mutation.reserve(mutation.nativeKeys.change(table,change.before,true));
                    if(change.after!=null) mutation.reserve(mutation.nativeKeys.change(table,change.after,false));
                    continue;
                }
                switch (change.operation) {
                    case INSERT -> insert(mutation, table, change.after, null);
                    case DELETE -> {
                        String key = rowKey(table, change.before);
                        if (mutation.read(key) == null) throw state("REDIS_TARGET_ROW_MISSING");
                        mutation.put(key, null);
                    }
                    case UPDATE -> {
                        String before = rowKey(table, change.before);
                        String prior = mutation.read(before);
                        if (prior == null) throw state("REDIS_TARGET_ROW_MISSING");
                        mutation.put(before, null);
                        insert(mutation, table, change.after, Codec.decode(prior, ObjectNode.class));
                    }
                    default -> throw state("REDIS_TARGET_CHANGE_UNSUPPORTED");
                }
            }
            root.sequence = sequence;
            root.hash = Codec.sha256(Codec.encode(tx));
            root.transaction = tx.id;
            writeRoot(mutation, root);
            return null;
        });
    }

    private void insert(Mutation mutation, TableSchema schema, List<Cell> row, ObjectNode previous) {
        if(RedisNativeKeys.supports(schema)) {
            mutation.reserve(mutation.nativeKeys.change(schema,row,false));
            return;
        }
        String key = rowKey(schema, row);
        if (mutation.read(key) != null) throw state("REDIS_TARGET_ROW_ALREADY_EXISTS");
        var after = Codec.JSON.createObjectNode();
        for (int i = 0; i < schema.columns.size(); i++) {
            String name = schema.columns.get(i).name;
            Cell cell = row.get(i);
            if (cell.present) after.put(name, cell.value);
            else if (previous != null && previous.has(name)) after.set(name, previous.get(name));
            else throw state("REDIS_TARGET_IMAGE_INCOMPLETE");
        }
        mutation.put(key, Codec.encode(after));
    }

    private Root fenced(long epoch, Mutation mutation) throws Exception {
        if (activeEpoch != epoch) throw authority.fenced();
        authority.check(epoch);
        var root = decodeRoot(mutation.read(rootKey));
        if (root.epoch != epoch) throw authority.fenced();
        return root;
    }

    private void writeRoot(Mutation mutation, Root root) throws SyncFailure {
        root.revision = Math.addExact(root.revision, 1);
        mutation.put(rootKey, Codec.encode(root));
        mutation.commit();
        if (connection().waitAOF(1, 0, 5000).getKey() != 1L) {
            close();
            throw retry("REDIS_TARGET_AOF_UNCONFIRMED", null);
        }
    }

    private final class Mutation {
        final RedisNativeKeys nativeKeys=new RedisNativeKeys();
        final Map<String,String> original = new LinkedHashMap<>();
        final Map<String,String> fresh = new LinkedHashMap<>();
        private long payloadBytes;

        String read(String key) {
            if (!original.containsKey(key)) {
                if (original.size() >= MAX_KEYS) throw state("REDIS_TARGET_BATCH_LIMIT");
                String value = connection().get(key);
                reserve(bytes(key) + bytes(value));
                original.put(key, value);
            }
            return fresh.containsKey(key) ? fresh.get(key) : original.get(key);
        }

        void put(String key, String value) {
            read(key);
            reserve(bytes(value) - bytes(fresh.put(key, value)));
        }

        private void reserve(long amount) {
            payloadBytes += amount;
            if (payloadBytes > MAX_BYTES) throw state("REDIS_TARGET_BATCH_LIMIT");
        }

        void commit() throws SyncFailure {
            var args = new ArrayList<String>();
            for (var entry : original.entrySet()) {
                String key = entry.getKey(), before = entry.getValue();
                String after = fresh.get(key);
                args.add(before == null ? "0" : "1");
                args.add(before == null ? "" : before);
                args.add(!fresh.containsKey(key) ? "-" : after == null ? "0" : "1");
                args.add(after == null ? "" : after);
            }
            Object result = nativeKeys.commit(connection(),CAS,prefix,original.keySet(),args);
            if (!Long.valueOf(1).equals(result)) throw retry("REDIS_TARGET_WRITE_CONFLICT", null);
        }
    }

    private static long bytes(String value) { return value == null ? 0 : value.getBytes(StandardCharsets.UTF_8).length; }
    private String tableKey(TableSchema table) { return prefix + "state:" + table.name; }
    private String rowKey(TableSchema table, List<Cell> row) {
        return prefix + "row:" + table.name + ":" + authority.rowKey(table, row, null).substring(table.id.length() + 1);
    }
    private TableState readTable(Mutation mutation, TableSchema table) {
        String saved = mutation.read(tableKey(table));
        return saved == null ? null : Codec.decode(saved, TableState.class);
    }
    private TableState requireTable(Mutation mutation, TableSchema table) {
        var state = readTable(mutation, table);
        if (state == null || !Objects.equals(state.schemaHash, Codec.sha256(Codec.encode(table))))
            throw state("REDIS_TARGET_SCHEMA_CHANGED");
        return state;
    }
    private static SnapshotCheckpoint snapshot(TableState state, String id) {
        if (!id.equals(state.snapshotId)) throw state("REDIS_TARGET_SNAPSHOT_CHANGED");
        var checkpoint = new SnapshotCheckpoint();
        checkpoint.snapshotId = id;
        checkpoint.state = state.state;
        checkpoint.rows = state.rows;
        checkpoint.nextPart = state.nextPart;
        return checkpoint;
    }
    private static void requireManifest(TableSchema table, Journal.SnapshotState manifest) {
        if (manifest == null || !table.id.equals(manifest.tableId) || table.version != manifest.schemaVersion
                || manifest.snapshotId == null || !"COMPLETE".equals(manifest.state))
            throw state("REDIS_TARGET_SNAPSHOT_MANIFEST_INVALID");
    }

    private <T> T redis(RedisWork<T> work) throws Exception {
        try { return work.run(); }
        catch (JedisConnectionException | JedisDataException problem) {
            close();
            throw classify(problem);
        } catch (SyncFailure problem) {
            close();
            throw problem;
        }
    }
    private static SyncFailure classify(RuntimeException problem) {
        if (problem instanceof JedisConnectionException) return retry("REDIS_TARGET_CONNECTION_RETRY", problem);
        String message = Objects.toString(problem.getMessage(), "");
        if (message.startsWith("LOADING") || message.startsWith("MISCONF") || message.startsWith("BUSY"))
            return retry("REDIS_TARGET_UNAVAILABLE", problem);
        String code = message.contains("REDIS_TARGET_VOLATILE_KEY") ? "REDIS_TARGET_VOLATILE_KEY"
                : message.contains("REDIS_TARGET_PERMISSION_DENIED") || message.startsWith("NOPERM") || message.startsWith("WRONGPASS")
                || message.startsWith("NOAUTH") ? "REDIS_TARGET_PERMISSION_DENIED" : "REDIS_TARGET_COMMAND_REJECTED";
        return new SyncFailure(code, "REDIS_TARGET", false, code, problem, null, 0, null);
    }
    private static SyncFailure retry(String code, Throwable problem) {
        return new SyncFailure(code, "REDIS_TARGET", true, code, problem, null, 0, null);
    }
    private static IllegalStateException state(String code) { return new IllegalStateException(code); }

    @Override public Map<String,Object> diagnostics() throws Exception {
        return Map.of("id", id(), "consistency", consistency().name(), "checkpoint", checkpoint());
    }
    @Override public void close() {
        if (client != null) client.close();
        client = null;
        activeEpoch = -1;
    }
}
