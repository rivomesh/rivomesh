package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.network.SSLMode;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Predicate;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;

/** Runtime binding for the persisted V1 primary and failover endpoints. */
public record MysqlCaptureSettings(String type, String host, int port, String username, String password,
                                   String clusterId, String topology, List<Endpoint> nodes, long healthCheckMillis,
                                   long binlogIdleTimeoutMillis, long serverId, String sslMode, String jdbcOptions,
                                   String expectedVersion, JdbcAccess jdbc, Predicate<SQLException> retryable) {
    public record Endpoint(String host, int port) {
        @Override public String toString() { return host + ":" + port; }
    }

    List<Endpoint> endpoints() {
        return nodes.isEmpty() ? List.of(new Endpoint(host, port)) : nodes;
    }

    boolean originalTimingProfile() {
        return expectedVersion != null && expectedVersion.matches("8\\.4(?:\\.[0-9]{1,3})?")
                && !"GROUP_REPLICATION".equals(topology);
    }

    @Override public String toString() { return "MySQL capture settings"; }

    void validate(int maxTransactionRows) {
        if (nodes == null) throw new IllegalArgumentException("候选地址列表不能为空");
        required(host, "source.host");
        required(username, "source.username");
        required(clusterId, "source.clusterId");
        if (expectedVersion != null && !expectedVersion.matches("[1-9][0-9]{0,2}\\.(0|[1-9][0-9]{0,2})(\\.(0|[1-9][0-9]{0,3}))?"))
            throw new IllegalArgumentException("SOURCE_VERSION_PROFILE_INVALID");
        if (clusterId.length() > 128 || healthCheckMillis < 100 || binlogIdleTimeoutMillis < 3000)
            throw new IllegalArgumentException("源健康检查配置无效");
        if (!java.util.Arrays.asList("AUTO", "ASYNC", "GROUP_REPLICATION").contains(topology))
            throw new IllegalArgumentException("source.topology 必须为 AUTO、ASYNC 或 GROUP_REPLICATION");
        var addresses = new java.util.HashSet<String>();
        for (Endpoint endpoint : endpoints()) {
            if (endpoint == null) throw new IllegalArgumentException("源节点地址无效或重复");
            required(endpoint.host(), "source.nodes.host");
            if (endpoint.port() < 1 || endpoint.port() > 65535 || !addresses.add(endpoint.toString()))
                throw new IllegalArgumentException("源节点地址无效或重复");
        }
        if (maxTransactionRows < 1 || port < 1 || port > 65535 || serverId < 1 || serverId > 4294967295L)
            throw new IllegalArgumentException("任务配置数值超出范围");
        SSLMode.valueOf(sslMode);
    }

    private static void required(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("缺少配置: " + name);
    }
}
