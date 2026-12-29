package io.github.rivomesh.platform;

import io.github.rivomesh.api.ReplicationProfile;
import java.util.*;

public final class CapturePreference {
    public static void main(String... args) {
        var expected = new HashMap<>(Map.of(
            "KINGBASE","KINGBASE_DECODERBUFS_V1","GBASE_8C","GBASE8C_MPPDB_V1",
            "TIDB","TICDC_OPEN_V1","MARIADB","TRANSACTION_LOG","REDIS","REDIS_PSYNC_V1",
            "HBASE","WAL_REPLICATION","APACHE_AGE","AGE_PGOUTPUT_V1"));
        for (var row : AdapterCatalog.consoleEntries()) {
            String id = row.get("id").toString();
            String route = "SOURCE".equals(row.get("role")) ? expected.remove(id) : null;
            if (!Objects.equals(route,row.get("preferredCaptureRoute"))) throw new AssertionError(id);
            if (route==null) continue;
            var profiles = ((List<?>)row.get("replicationProfiles")).stream().map(ReplicationProfile.class::cast).toList();
            var installed = profiles.stream().map(ReplicationProfile::routeId).toList();
            if (!route.equals(CapturePolicy.preferred(profiles.reversed(),installed).orElseThrow())
                    || CapturePolicy.preferred(profiles,List.of(route)).isPresent()) throw new AssertionError(id);
            var review=(Map<?,?>)row.get("replicationReview");
            var routes=(Map<?,?>)review.get("routes");
            if (!"NATIVE_PREFERRED".equals(((Map<?,?>)routes.get(route)).get("selectionPolicy").toString()))
                throw new AssertionError(route);
            System.out.println(id+" "+route);
        }
        if (!expected.isEmpty()) throw new AssertionError(expected);
    }
}
