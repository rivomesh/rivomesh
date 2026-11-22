package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/** Single-shard Replicated databases with majority-confirmed table writes. */
final class ClickHouseKeeperProfile {
    private static final String TABLE_PATH = "/clickhouse/tables/";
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

    private JsonNode rows(String query) throws Exception {
        return client.query(query).path("data");
    }
}
