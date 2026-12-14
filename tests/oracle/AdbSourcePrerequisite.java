package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.JdbcSourceRoleReview.Status;
import io.github.rivomesh.cdc.Codec;
import java.util.Map;

public final class AdbSourcePrerequisite {
    public static void main(String[] arguments) throws Exception {
        try (var connection = JdbcConnections.open("oracle.jdbc.OracleDriver", System.getenv("RIVOMESH_ADB_URL"),
                "ADMIN", System.getenv("RIVOMESH_ADB_ADMIN_PASSWORD"),
                Map.of("oracle.net.CONNECT_TIMEOUT", "7000", "oracle.jdbc.ReadTimeout", "10000"))) {
            connection.setReadOnly(true);
            var observations = ConnectionRoleChecks.inspect("ORACLE", ConnectionRoleChecks.Role.SOURCE,
                    connection, null, null, null);
            var root = observations.stream().filter(check -> check.id().equals("ORACLE_CDB_ROOT")).findFirst().orElseThrow();
            var cdc = observations.stream().filter(check -> check.id().equals("SOURCE_CDC")).findFirst().orElseThrow();
            if (root.status() != Status.FAILED
                    || !"ORACLE_ROOT_CONTAINER_MISMATCH".equals(root.evidence())
                    || cdc.status() != Status.FAILED
                    || !"CAPTURE_PREREQUISITE_FAILED".equals(cdc.evidence())) {
                throw new AssertionError("Unexpected Oracle archived CDC preflight result");
            }
            System.out.println(Codec.encode(Map.of("result", "APPLICATION_SERVICE_INCOMPATIBLE_WITH_ROOT_ARCHIVE_PROFILE",
                    "checks", observations)));
        }
    }
}
