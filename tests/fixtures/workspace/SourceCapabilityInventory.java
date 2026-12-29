package io.github.rivomesh.platform;

import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.cdc.Codec;
import java.util.List;
import static io.github.rivomesh.api.ReplicationProfile.ChangeOperation.*;
import static io.github.rivomesh.api.ReplicationProfile.ReplicationCapability.*;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Full distribution including the CSV extension. Checks advertised modes without opening a database. */
public final class SourceCapabilityInventory {
    private static void expectRejected(String source, String sink, String code) {
        try {
            ReplicationDirectory.validateTransfer(source,sink,true,true);
            throw new AssertionError("Unexpected transfer " + source + "/" + sink);
        } catch (IllegalArgumentException expected) {
            if (!code.equals(expected.getMessage())) throw expected;
        }
    }

    private static void reject(String code, Runnable check) {
        try {
            check.run();
            throw new AssertionError("Expected " + code);
        } catch (IllegalArgumentException rejected) {
            if (!code.equals(rejected.getMessage())) throw rejected;
        }
    }

    static void checkFanout(Map<String,ReplicationProfile> profiles) {
        var full = new ReplicationDirectory.Demand(List.of(profiles.get("CSV/SINK")),true,false,Set.of());
        var changes = new ReplicationDirectory.Demand(List.of(profiles.get("POSTGRESQL/SINK")),false,true,Set.of());
        var mixed = List.of(full,changes);
        var source = profiles.get("H2_DATABASE/SOURCE");
        var table = new io.github.rivomesh.cdc.TableSchema();
        ReplicationDirectory.validate(List.of(source),List.of(full),List.of(table));
        reject("SOURCE_CAPTURE_PRIMARY_KEY_REQUIRED",
                () -> ReplicationDirectory.validate(List.of(source),mixed,List.of(table)));
        table.primaryKey.add("id");
        ReplicationDirectory.validate(List.of(source),mixed,List.of(table));
        var incremental = new ReplicationProfile(Set.of(INCREMENTAL),source.mechanism(),
                source.operations(),source.requirements(),source.verification());
        var separate = List.of(profiles.get("CSV/SOURCE"),incremental);
        reject("SOURCE_COMMON_ROUTE_REQUIRED", () -> ReplicationDirectory.validate(separate,mixed,null));
        reject("SOURCE_COMMON_ROUTE_REQUIRED", () -> ReplicationDirectory.validate(separate,mixed.reversed(),null));
        var noHandoff = new ReplicationProfile(Set.of(SNAPSHOT,INCREMENTAL),source.mechanism(),
                source.operations(),source.requirements(),source.verification());
        reject("SOURCE_COMMON_ROUTE_REQUIRED", () -> ReplicationDirectory.validate(List.of(noHandoff),mixed,null));
        var append = new ReplicationDirectory.Demand(List.of(profiles.get("STARROCKS/SINK")),true,true,Set.of());
        ReplicationDirectory.validate(List.of(source),List.of(append),null);
        reject("REPLICATION_ROUTE_INCOMPATIBLE", () -> ReplicationDirectory.validate(
                List.of(profiles.get("POSTGRESQL/SOURCE")),List.of(append),null));
    }

    public static void main(String[] args) {
        ReplicationDirectory.validateTransfer("POSTGRESQL","STARROCKS",true,true);
        ReplicationDirectory.validateTransfer("POSTGRESQL","ELASTICSEARCH",true,false);
        ReplicationDirectory.validateTransfer("H2_DATABASE","POSTGRESQL",true,true);
        ReplicationDirectory.validateTransfer("MYSQL","POSTGRESQL",false,true);
        for (var product : List.of("ELASTICSEARCH","OPENSEARCH","APACHE_AGE","NEBULAGRAPH","QDRANT","HBASE","GREENPLUM","CLOUDBERRY","MONGODB","REDIS"))
            ReplicationDirectory.validateTransfer("POSTGRESQL",product,true,true);
        expectRejected("CSV","POSTGRESQL","SOURCE_INCREMENTAL_CAPTURE_UNSUPPORTED");
        expectRejected("POSTGRESQL","CSV","TARGET_INCREMENTAL_APPLY_UNSUPPORTED");
        var expected = Map.ofEntries(
            Map.entry("SNAPSHOT_ONLY", "CSV PARQUET"),
            Map.entry("DOCUMENT_FEED_V1", "ELASTICSEARCH OPENSEARCH"),
            Map.entry("PUBLISHED_BATCH_V1", "APACHE_AGE NEBULAGRAPH REDIS QDRANT"),
            Map.entry("CDC", "MYSQL POSTGRESQL OPENGAUSS SQLSERVER ORACLE MONGODB PERCONA_SERVER POLARDB"),
            Map.entry("EXPERIMENTAL_CDC", "GAUSSDB"),
            Map.entry("TRANSACTIONAL_OUTBOX_V1", "CLOUDBERRY GREENPLUM IBM_DB2 GBASE_8C KINGBASE H2_DATABASE OSCAR SAP_HANA"),
            Map.entry("DM_LOG_OR_OUTBOX","DM"),
            Map.entry("SQLI_CDC_OR_OUTBOX","GBASE_8S"),
            Map.entry("OBCDC_OR_OUTBOX", "OCEANBASE"),
            Map.entry("BINLOG_OR_OUTBOX", "MARIADB"),
            Map.entry("PUBLISHED_APPEND_V1", "CLICKHOUSE DORIS STARROCKS GBASE_8A HIVE"),
            Map.entry("HBASE_ORDERED_FEED_V1", "HBASE"),
            Map.entry("MESSAGE", "RABBITMQ_QUEUE RABBITMQ_STREAM IBM_MQ EMQX NATS_JETSTREAM REDIS_STREAMS KAFKA PULSAR ROCKETMQ ACTIVEMQ_ARTEMIS ACTIVEMQ_CLASSIC"),
            Map.entry("TICDC_OR_OUTBOX", "TIDB"));
        Map<String,ReplicationProfile> profiles = new TreeMap<>();
        var actual = new TreeMap<String, Set<String>>();
        for (var row : AdapterCatalog.consoleEntries()) {
            if ("JOURNAL".equals(row.get("role"))) continue;
            if (!(row.get("replicationProfiles") instanceof List<?> routes) || routes.isEmpty())
                throw new AssertionError("Missing role profile "+row.get("id"));
            if (!(row.get("replicationReview") instanceof Map<?,?> review)
                    || !row.get("status").equals(review.get("roleStatus"))
                    || !(review.get("routes") instanceof Map<?,?> byRoute)
                    || byRoute.size() != routes.size()) throw new AssertionError("Missing verification scope");
            for (Object value : routes) {
                var route = (ReplicationProfile)value;
                if (!byRoute.containsKey(route.routeId())) throw new AssertionError("Evidence route mismatch");
                if (routes.size() > 1) {
                    reject("CAPTURE_ROUTE_REQUIRED", () -> ReplicationDirectory.selectedSource(
                            routes.stream().map(ReplicationProfile.class::cast).toList(), new Object()));
                    var bound = new ReplicationProfile.BoundCapture() {
                        public String captureRouteId() {return route.routeId();}
                        public void validateCheckpoint(io.github.rivomesh.api.SourcePosition p) {}
                    };
                    if (ReplicationDirectory.selectedSource(routes.stream().map(ReplicationProfile.class::cast)
                            .toList().reversed(),bound) != route) throw new AssertionError("List-order dependent route");
                }
            }
            profiles.put(row.get("id") + "/" + row.get("role"), (ReplicationProfile) routes.getFirst());
            if ("SINK".equals(row.get("role"))) {
                for (Object entry : routes) {
                    var route = (ReplicationProfile) entry;
                    if (route.capabilities().containsAll(Set.of(SNAPSHOT_APPLY, INCREMENTAL_APPLY))
                            && route.operations().containsAll(Set.of(INSERT, UPDATE, DELETE)))
                        ReplicationDirectory.validateTransfer("POSTGRESQL",row.get("id").toString(),true,true);
                    if (route.capabilities().contains(TARGET_APPLY)
                            && (!route.capabilities().contains(SNAPSHOT_APPLY)
                            || route.capabilities().contains(INCREMENTAL_APPLY) != !route.operations().isEmpty()))
                        throw new AssertionError("Ambiguous target " + row.get("id"));
                }
                continue;
            }
            var id = row.get("id").toString();
            if (!Boolean.TRUE.equals(row.get("registered")) ||
                    row.get("note").toString().isBlank() || row.get("noteZh").toString().isBlank())
                throw new AssertionError("Incomplete source role " + id);
            var mode = row.get("sourceCapture").toString();
            boolean hasChanges = routes.stream().map(ReplicationProfile.class::cast).anyMatch(p->p.mechanism()!=null);
            if (hasChanges == mode.equals("SNAPSHOT_ONLY")) throw new AssertionError("Capture mismatch "+id);
            if (Set.of("HBASE","MARIADB","TIDB","REDIS","APACHE_AGE","KINGBASE","GBASE_8C","OCEANBASE","GBASE_8S","DM").contains(id) && routes.size()!=2)
                throw new AssertionError("Collapsed mechanisms "+id);
            if (!actual.computeIfAbsent(mode, k -> new TreeSet<>()).add(id))
                throw new AssertionError("Duplicate source role " + id);
        }
        checkFanout(profiles);
        var mysql = profiles.get("MYSQL/SOURCE");
        ReplicationProfile.Provider empty = (product, role) -> List.of();
        ReplicationProfile.Provider replacement = (product, role) -> List.of(mysql);
        if (!ReplicationDirectory.routes(empty,"MYSQL",Role.SOURCE).equals(List.of(mysql))
                || !ReplicationDirectory.routes(empty,"EXTENSION",Role.SOURCE).isEmpty()
                || !ReplicationDirectory.routes(replacement,"MARIADB",Role.SOURCE).equals(List.of(mysql)))
            throw new AssertionError("Role override and inheritance");
        ReplicationProfile.Provider duplicate = (product, role) -> List.of(mysql, mysql);
        try {
            ReplicationDirectory.routes(duplicate,"MYSQL",Role.SOURCE);
            throw new AssertionError("Accepted duplicate route");
        } catch (IllegalArgumentException expectedFailure) {
            if (!"DUPLICATE_REPLICATION_ROUTE".equals(expectedFailure.getMessage())) throw expectedFailure;
        }
        var star = profiles.get("STARROCKS/SINK");
        var elastic = profiles.get("ELASTICSEARCH/SINK");
        if (!mysql.supportsTransferTo(star, true, Set.of(INSERT))
                || !mysql.supportsTransferTo(star, true, Set.of(INSERT, DELETE))
                || !mysql.supportsTransferTo(star, false, Set.of(UPDATE))
                || !mysql.supportsTransferTo(elastic, true, Set.of())
                || !mysql.supportsTransferTo(elastic, false, Set.of(INSERT))
                || profiles.get("CSV/SOURCE").supportsTransferTo(star, true, Set.of(INSERT))
                || !mysql.supportsTransferTo(profiles.get("POSTGRESQL/SINK"), true, Set.of(INSERT, UPDATE, DELETE)))
            throw new AssertionError("Row operation compatibility");
        expected.forEach((mode, products) -> {
            if (!Set.of(products.split(" ")).equals(actual.get(mode)))
                throw new AssertionError(mode + " mismatch " + actual);
        });
        if (!expected.keySet().equals(actual.keySet())) throw new AssertionError(actual);
        if (args.length==1 && args[0].equals("--json")) {
            for (var row:AdapterCatalog.consoleEntries()) {
                if ("JOURNAL".equals(row.get("role"))) continue;
                var entry=new TreeMap<String,Object>();
                for (String key:List.of("id","role","status","note","noteZh","sourceCapture","replicationProfiles","replicationReview",
                        "workspaceFeatures","preferredCaptureRoute","selectableCaptureRoutes"))
                    entry.put(key,row.get(key));
                if ("SINK".equals(row.get("role"))) {
                    try {
                        ReplicationDirectory.validateTransfer("POSTGRESQL",row.get("id").toString(),true,true);
                        entry.put("postgresPreflight","ACCEPTED");
                    } catch (IllegalArgumentException incompatible) {
                        entry.put("postgresPreflight", incompatible.getMessage());
                    }
                }
                System.out.println(Codec.encode(entry));
            }
        } else System.out.println(actual);
    }
}
