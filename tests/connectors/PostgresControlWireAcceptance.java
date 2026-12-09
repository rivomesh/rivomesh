package io.github.rivomesh.platform;

import java.sql.Connection;

/** Compatible control storage across the bundled and standalone PostgreSQL-wire dialects. */
public final class PostgresControlWireAcceptance {
    public static void main(String[] args) throws Exception {
        var config = new ClusterConfig();
        config.id = "control-wire";
        config.nodeId = "wire-test";
        config.namespace = "wire_control";
        config.url = System.getenv("RIVOMESH_WIRE_JDBC");
        config.username = "postgres";
        config.password = System.getenv("RIVOMESH_WIRE_PASSWORD");
        var store = new JdbcControlStore(config);
        try (Connection connection = store.connect()) {
            require("UTC".equals(value(connection, "SHOW timezone")), "Session timezone");
            require(store.now(connection) > 0L, "Database clock");
            store.requireDurableTaskTable(connection, "cluster");
            store.bootstrapLock(connection);
            try (var contender = store.connect()) {
                require("f".equals(value(contender, "SELECT pg_try_advisory_lock(" + config.namespace.hashCode() + ")")),
                        "Shared advisory lock");
            }

            if ("seed".equals(args[0])) {
                store.update(connection, "INSERT INTO " + store.table("node_task")
                        + " (cluster_id,node_id,node_epoch,task_id,observation) VALUES (?,?,?,?,?)",
                        config.id, config.nodeId, 31, "retained", "previous observation");
            }
            require("31|previous observation".equals(value(connection, "SELECT node_epoch||'|'||observation FROM "
                    + store.table("node_task") + " WHERE task_id='retained'")), "Previous control record");
            require("1".equals(value(connection, "SELECT format_version FROM " + store.table("cluster"))),
                    "Previous control format");
        }
        System.out.println("POSTGRESQL_CONTROL_WIRE_ACCEPTED " + args[0]);
    }

    private static String value(Connection connection, String sql) throws Exception {
        try (var query = connection.createStatement(); var rows = query.executeQuery(sql)) {
            if (!rows.next()) throw new AssertionError("Missing control observation");
            return rows.getString(1);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
