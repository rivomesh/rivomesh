package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;

import java.util.Collection;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Single-shard Replicated databases with majority-confirmed table writes. */
final class ClickHouseKeeperProfile {
    private static final String TABLE_PATH = "/clickhouse/tables/";
    private static final Pattern DATABASE_PATH = Pattern.compile(
            "(?m)^ENGINE\\s*=\\s*Replicated\\(\\s*'((?:/[A-Za-z0-9_.-]+)+)'\\s*,");
    private static final Pattern REPLICA_NAME = Pattern.compile("[A-Za-z0-9_.-]+\\|[A-Za-z0-9_.-]+");
    private static final String DDL_PENDING = "CLICKHOUSE_KEEPER_RECEIPT_DDL_PENDING";
    private final ClickHouseHttpClient client;
    private final int replicas;

    ClickHouseKeeperProfile(ClickHouseHttpClient client, int replicas) {
        this.client = client;
        this.replicas = replicas;
    }

    static String engine(String engine, String version) {
        return "Replicated" + engine + (version == null ? "" : "(" + version + ")");
    }

    static String catalogEngine(String engine, String version) {
        return "Replicated" + engine + "('" + TABLE_PATH + "{uuid}/{shard}','{replica}'," + version + ")";
    }

    void checkDatabases(String metadata, Collection<String> mappings) throws Exception {
        if (metadata == null) throw new IllegalArgumentException("CLICKHOUSE_KEEPER_NAMESPACES_REQUIRED");
        var effective = rows("SELECT getSetting('insert_quorum'),getSetting('insert_quorum_parallel'),"
                + "getSetting('select_sequential_consistency')");
        if (effective.size() != 1 || effective.get(0).get(0).asInt() != replicas / 2 + 1
                || effective.get(0).get(1).asInt() != 0 || effective.get(0).get(2).asInt() != 1)
            throw new IllegalStateException("CLICKHOUSE_KEEPER_SETTINGS_REJECTED");
        var databases = new TreeSet<>(mappings);
        databases.add(metadata);
        Set<String> members = null;
        for (String database : databases) {
            var found = rows("SELECT engine FROM system.databases WHERE name=" + ClickHouseMaterializer.literal(database));
            if (found.size() != 1 || !"Replicated".equals(found.get(0).get(0).asText()))
                throw new IllegalStateException("CLICKHOUSE_REPLICATED_DATABASE_REQUIRED");
            Set<String> actual = new HashSet<>();
            int local = 0;
            var cluster = rows("SELECT shard_num,host_name,port,is_local FROM system.clusters WHERE cluster="
                    + ClickHouseMaterializer.literal(database));
            for (JsonNode member : cluster) {
                if (member.get(0).asInt() != 1 || !actual.add(member.get(1).asText() + ":" + member.get(2).asInt()))
                    throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
                local += member.get(3).asInt();
            }
            if (local != 1 || actual.size() != replicas || (members != null && !members.equals(actual)))
                throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
            members = actual;
        }
    }

    void verifyTable(String database, String table, String uuid) throws Exception {
        var result = rows("SELECT zookeeper_path,total_replicas,active_replicas,is_readonly,is_session_expired,"
                + "getMacro('shard'),getMacro('replica'),replica_name FROM system.replicas WHERE database=" + ClickHouseMaterializer.literal(database)
                + " AND table=" + ClickHouseMaterializer.literal(table));
        if (result.size() != 1) throw new IllegalStateException("CLICKHOUSE_KEEPER_TABLE_IDENTITY_CHANGED");
        JsonNode replica = result.get(0);
        String shard = replica.get(5).asText();
        String expectedPath = TABLE_PATH + UUID.fromString(uuid) + "/" + shard;
        if (!shard.matches("[A-Za-z0-9_.-]{1,128}") || !expectedPath.equals(replica.get(0).asText())
                || !replica.get(6).asText().equals(replica.get(7).asText()))
            throw new IllegalStateException("CLICKHOUSE_KEEPER_TABLE_IDENTITY_CHANGED");
        if (replica.get(3).asInt() != 0 || replica.get(4).asInt() != 0
                || replica.get(2).asInt() < replicas / 2 + 1 || replica.get(1).asInt() < replicas)
            throw new SyncFailure("CLICKHOUSE_KEEPER_REPLICA_UNAVAILABLE", "TARGET_HTTP", true,
                    "ClickHouse is waiting for its configured replicas and a write majority");
        if (replica.get(1).asInt() != replicas)
            throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
    }

    void requireReceiptDdlConverged(String database, long waitMillis) throws Exception {
        var definition = rows("SHOW CREATE DATABASE " + ClickHouseMaterializer.q(database));
        if (definition.size() != 1) throw new IllegalStateException("CLICKHOUSE_KEEPER_RECEIPT_PATH_UNSUPPORTED");
        var path = DATABASE_PATH.matcher(definition.get(0).get(0).asText());
        if (!path.find()) throw new IllegalStateException("CLICKHOUSE_KEEPER_RECEIPT_PATH_UNSUPPORTED");
        String root = path.group(1);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMillis);
        while (!replicaMetadataConverged(root)) {
            if (System.nanoTime() >= deadline) throw new IllegalStateException(DDL_PENDING);
            Thread.sleep(200);
        }
    }

    private boolean replicaMetadataConverged(String root) throws Exception {
        String members = root + "/replicas";
        String head = logHead(root);
        Set<String> expectedPaths = new TreeSet<>();
        for (JsonNode item : rows("SELECT name FROM system.zookeeper WHERE path="
                + ClickHouseMaterializer.literal(members))) {
            String name = item.get(0).asText();
            if (!REPLICA_NAME.matcher(name).matches() || !expectedPaths.add(members + "/" + name))
                throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
        }
        if (expectedPaths.size() != replicas)
            throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
        String paths = expectedPaths.stream().map(ClickHouseMaterializer::literal)
                .collect(java.util.stream.Collectors.joining(","));
        var observed = new HashMap<String,Map<String,String>>();
        for (JsonNode item : rows("SELECT path,name,value FROM system.zookeeper WHERE path IN (" + paths
                + ") AND name IN ('active','digest','log_ptr')")) {
            String path = item.get(0).asText();
            if (!expectedPaths.contains(path)) throw new IllegalStateException("CLICKHOUSE_KEEPER_TOPOLOGY_REQUIRES_PLAN");
            observed.computeIfAbsent(path, key -> new HashMap<>()).put(item.get(1).asText(), item.get(2).asText());
        }
        var digests = new HashSet<String>();
        for (String path : expectedPaths) {
            var replica = observed.getOrDefault(path, Map.of());
            String digest = replica.get("digest");
            if (replica.getOrDefault("active", "").isEmpty() || !head.equals(replica.get("log_ptr"))
                    || digest == null || !digest.matches("[0-9]+")) return false;
            digests.add(digest);
        }
        return digests.size() == 1 && head.equals(logHead(root));
    }

    private String logHead(String root) throws Exception {
        var result = rows("SELECT value FROM system.zookeeper WHERE path=" + ClickHouseMaterializer.literal(root)
                + " AND name='max_log_ptr'");
        if (result.size() != 1 || !result.get(0).get(0).asText().matches("[0-9]+"))
            throw new IllegalStateException("CLICKHOUSE_KEEPER_RECEIPT_PATH_UNSUPPORTED");
        return result.get(0).get(0).asText();
    }

    private JsonNode rows(String query) throws Exception {
        return client.query(query).path("data");
    }
}
