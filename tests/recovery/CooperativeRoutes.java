package io.github.rivomesh.platform;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Explicit binding must be available even for a product with only one capture route. */
public final class CooperativeRoutes {
    public static void main(String[] args) {
        for (String sink : List.of("POSTGRESQL", "MYSQL")) {
            ReplicationDirectory.validateTransfer("POSTGRESQL", sink, true, true);
            ReplicationDirectory.validateTransfer("POSTGRESQL", sink, false, true);
        }
        var required = new HashMap<String,String>();
        for (String name : List.of("IBM_DB2","OSCAR","SAP_HANA"))
            required.put(name, "TRANSACTIONAL_OUTBOX");
        for (String name : List.of("CLICKHOUSE","STARROCKS","DORIS","GBASE_8A","HIVE"))
            required.put(name, "APPEND_FEED");
        for (Map<String,Object> row : AdapterCatalog.consoleEntries()) {
            if (!"SOURCE".equals(row.get("role"))) continue;
            var route = required.remove(row.get("id"));
            if (route == null) continue;
            var expected="IBM_DB2".equals(row.get("id")) ? List.of(route,"DB2_READ_LOG_V1") : List.of(route);
            if (!expected.equals(row.get("selectableCaptureRoutes")) || row.containsKey("preferredCaptureRoute"))
                throw new AssertionError(row.get("id")+" "+row.get("selectableCaptureRoutes"));
            System.out.println("PASS "+row.get("id")+" explicit "+route);
        }
        if (!required.isEmpty()) throw new AssertionError(required);
    }
}
