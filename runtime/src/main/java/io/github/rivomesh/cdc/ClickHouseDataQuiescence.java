package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;

/** Samples transport and background activity on a directly connected, exclusive Atomic server. */
public final class ClickHouseDataQuiescence {
    private static final String PREFIX = "CLICKHOUSE_DATA_QUIESCENCE";
    private static final String VERSION = "25.8.33.6";
    private static final List<String> UNOBSERVED_PORTS = List.of("https_port", "tcp_port_secure", "tcp_with_proxy_port",
            "tcp_ssh_port", "grpc_port", "arrowflight_port", "interserver_https_port");
    private static final List<String> METRICS = List.of("HTTPConnection", "TCPConnection", "MySQLConnection",
            "PostgreSQLConnection", "InterserverConnection", "PendingAsyncInsert", "PartMutation");

    private ClickHouseDataQuiescence() {}

    public enum Status {
        OBSERVED_CLEAR, OBSERVATION_CHANGED, PUBLISHER_LOGIN_OPEN, CLIENT_ACTIVITY_PRESENT, BACKGROUND_WORK_PRESENT
    }

    public record Sample(String serverUuid, String publisherUuid, boolean publisherLoginDisabled,
                         Map<String, Long> connectionAndWorkCounters, long publisherQueries, long pendingTargetMutations) {}

    public record Report(ClickHouseDataLayoutRecovery.Report recovery, Status status, Sample first, Sample last) {}

    static Report review(ClickHouseDataLayoutRecovery.Report recovery, Sample first, Sample last) {
        Status status;
        var counters = last.connectionAndWorkCounters();
        if (!first.equals(last)) status = Status.OBSERVATION_CHANGED;
        else if (!last.publisherLoginDisabled()) status = Status.PUBLISHER_LOGIN_OPEN;
        else if (last.publisherQueries() != 0 || counters.get("HTTPConnection") != 1
                || counters.get("TCPConnection") != 0 || counters.get("MySQLConnection") != 0
                || counters.get("PostgreSQLConnection") != 0 || counters.get("InterserverConnection") != 0)
            status = Status.CLIENT_ACTIVITY_PRESENT;
        else if (counters.get("PendingAsyncInsert") != 0 || counters.get("PartMutation") != 0
                || last.pendingTargetMutations() != 0)
            status = Status.BACKGROUND_WORK_PRESENT;
        else status = Status.OBSERVED_CLEAR;
        return new Report(recovery, status, first, last);
    }

    static void verifyProfile(ClickHouseHttpClient client, String observer, Runnable verify) throws Exception {
        var connection = single(query(client, verify, "SELECT currentUser(), version(), toString(serverUUID()),"
                + " toUInt8(getSetting('async_insert')), toUInt8(getSetting('wait_for_async_insert'))"), 5);
        if (!observer.equals(connection.get(0).asText()) || !VERSION.equals(connection.get(1).asText())
                || !uuid(connection.get(2)) || count(connection.get(3)) != 0 || count(connection.get(4)) != 1)
            throw new IllegalStateException(PREFIX + "_PROFILE_UNSUPPORTED");
        // A known optional listener is absent only when the pinned getServerPort function returns code 701.
        for (String port : UNOBSERVED_PORTS) {
            try {
                query(client, verify, "SELECT getServerPort(" + literal(port) + ")");
            } catch (SyncFailure failure) {
                if ("CLICKHOUSE_SERVER_701".equals(failure.code)) continue;
                throw failure;
            }
            throw new IllegalStateException(PREFIX + "_LISTENER_UNSUPPORTED");
        }
    }

    static Sample sample(ClickHouseHttpClient client, String publisher, AnalyticalReceiptMigration.DataRelation relation,
                         String receiptRoot, Runnable verify) throws Exception {
        String destination = literal(relation.namespace()), metadata = literal(relation.dataNamespace());
        long policies = count(single(query(client, verify, "SELECT count() FROM system.row_policies"
                + " WHERE database IN ('', 'system', " + destination + ", " + metadata + ")"), 1).get(0));
        if (policies != 0) throw new IllegalStateException(PREFIX + "_ROW_POLICIES_UNSUPPORTED");

        var account = single(query(client, verify, "SELECT toString(serverUUID()), toString(id), storage, host_ip,"
                + " host_names, host_names_regexp, host_names_like FROM system.users WHERE name=" + literal(publisher)
                + " LIMIT 2"), 7);
        if (!uuid(account.get(0)) || !uuid(account.get(1)) || !"local_directory".equals(account.get(2).asText()))
            throw new IllegalStateException(PREFIX + "_PUBLISHER_ACCOUNT_UNSUPPORTED");
        boolean disabled = true;
        for (int field = 3; field < account.size(); field++) {
            var hosts = account.get(field);
            if (!hosts.isArray()) throw invalid();
            disabled &= hosts.isEmpty();
        }

        long processes = count(single(query(client, verify, "SELECT count() FROM system.processes WHERE user="
                + literal(publisher) + " OR initial_user=" + literal(publisher)), 1).get(0));
        long mutations = count(single(query(client, verify, "SELECT count() FROM system.mutations WHERE database="
                + metadata + " AND table IN (" + literal(relation.dataName()) + ", "
                + literal(relation.currentDataName()) + ", " + literal(receiptRoot) + ") AND is_done=0"), 1).get(0));
        var values = query(client, verify, "SELECT metric,value FROM system.metrics WHERE metric IN ('"
                + String.join("','", METRICS) + "') LIMIT " + (METRICS.size() + 1));
        var counters = new TreeMap<String,Long>();
        for (var value : values) {
            String name = value.path(0).asText();
            if (value.size() != 2 || !METRICS.contains(name) || counters.putIfAbsent(name, count(value.get(1))) != null)
                throw invalid();
        }
        if (counters.size() != METRICS.size() || counters.get("HTTPConnection") < 1) throw invalid();
        return new Sample(account.get(0).asText(), account.get(1).asText(), disabled, Map.copyOf(counters), processes, mutations);
    }

    private static JsonNode query(ClickHouseHttpClient client, Runnable verify, String sql) throws Exception {
        verify.run();
        JsonNode data = client.query(sql).path("data");
        verify.run();
        return data;
    }

    private static JsonNode single(JsonNode rows, int columns) {
        if (rows.size() != 1 || rows.get(0).size() != columns) throw invalid();
        return rows.get(0);
    }

    private static boolean uuid(JsonNode value) {
        return value.isTextual() && !"00000000-0000-0000-0000-000000000000".equals(value.asText())
                && value.asText().matches("[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}");
    }

    private static long count(JsonNode value) {
        if (!(value.isIntegralNumber() && value.canConvertToLong()) && !value.isTextual()) throw invalid();
        if (!value.asText().matches("[0-9]{1,19}")) throw invalid();
        try {
            return Long.parseLong(value.asText());
        } catch (NumberFormatException overflow) {
            throw invalid();
        }
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException(PREFIX + "_OBSERVATION_INVALID");
    }
}
