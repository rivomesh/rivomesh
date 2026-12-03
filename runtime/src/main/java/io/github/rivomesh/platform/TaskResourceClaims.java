package io.github.rivomesh.platform;

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

/** Logical resource claims shared by the JDBC and Ratis control stores. */
final class TaskResourceClaims {
    static final int MAX_PLAN = 20_000;
    static final int MAX_CLAIMS = 2_000_000;
    static final int BUSINESS = 1;
    private static final int METADATA = 2;
    private static final int SOURCE = 4;

    enum Collision {
        DESTINATION_OVERLAP("DESTINATION_OVERLAP"),
        SOURCE_SERVER_ID_IN_USE("REPLICATION_SERVER_ID_COLLISION");

        final String code;

        Collision(String code) {
            this.code = code;
        }
    }

    private TaskResourceClaims() {}

    static Map<String, Integer> plan(TaskDefinition task, Function<String, String> hash) {
        var claims = new TreeMap<String, Integer>();
        namespaces(claims, hash, task.spaces(false), BUSINESS);
        namespaces(claims, hash, task.metadataSpaces(), METADATA);
        for (var target : task.pipeline.targets) {
            if (target.product != io.github.rivomesh.cdc.TargetProduct.PROVIDED_MESSAGE) continue;
            var provider = io.github.rivomesh.cdc.MessageConnectors.require(target.productId());
            add(claims,hash,"message-provider\n"+target.productId()+"\n"
                    +provider.provider().destinationKey(target.providedMessageSettings(provider)),BUSINESS);
        }
        var source = task.mysqlCapture();
        if (source != null) {
            if (!"default".equals(source.clusterId)) {
                add(claims, hash, "mysql-source\ncluster/" + source.clusterId + "\n" + source.serverId, SOURCE);
            }
            for (var endpoint : source.endpoints()) {
                add(claims, hash, "mysql-source\nendpoint/" + endpoint.host.toLowerCase(Locale.ROOT)
                        + ":" + endpoint.port + "\n" + source.serverId, SOURCE);
            }
        }
        if ("POSTGRESQL".equals(task.sourceType()) && task.source.postgresql.startSlot != null) {
            var postgres = task.source.postgresql;
            add(claims, hash, "postgresql-source\n" + postgres.startSystemId + "\n" + postgres.startSlot, SOURCE);
        }
        if (claims.size() > MAX_PLAN) throw new IllegalArgumentException("RESOURCE_PLAN_LIMIT");
        return claims;
    }

    static Map<String, Integer> ratisPlan(TaskDefinition task, Function<String, String> hash) {
        var claims = plan(task, hash);
        for (var route : io.github.rivomesh.cdc.JetStreamReservedRoutes.scopes(task.pipeline).values()) {
            add(claims, hash, route.streamClaim(), BUSINESS);
            route.subjectClaims().forEach(subject -> add(claims, hash, subject, BUSINESS));
        }
        // Broker-assigned IDs detect aliases among routes that declare a fixed identity.
        for (var target : task.pipeline.targets) {
            if (target.product == io.github.rivomesh.cdc.TargetProduct.RABBITMQ) {
                var claim = io.github.rivomesh.cdc.RabbitOfflineAppend.ratisVhostClaim(target);
                if (claim != null) add(claims, hash, claim, BUSINESS);
            }
            if (target.product == io.github.rivomesh.cdc.TargetProduct.PULSAR && target.messaging.pulsarDedicatedTopic) {
                add(claims, hash, "pulsar-dedicated-publication\n" + task.jobId + "\n" + target.id, BUSINESS);
            }
            if (target.product != io.github.rivomesh.cdc.TargetProduct.KAFKA) continue;
            var business = target.messaging.physicalTopic;
            if (business != null) {
                add(claims, hash, kafkaPhysicalTopic(business.clusterSha256(), business.topicId()), BUSINESS);
            }
            var notice = target.messaging.recoveryNotice;
            if (notice != null) {
                add(claims, hash, kafkaPhysicalTopic(notice.clusterSha256, notice.topicId), BUSINESS);
            }
        }
        if (claims.size() > MAX_PLAN) throw new IllegalArgumentException("RESOURCE_PLAN_LIMIT");
        return claims;
    }

    static String kafkaPhysicalTopic(String cluster,String topic) {
        return "kafka-physical-topic\n" + cluster + "\n" + topic;
    }

    static int businessConflictMask() {
        return BUSINESS | METADATA;
    }

    private static void namespaces(Map<String, Integer> claims, Function<String, String> hash,
                                   Map<String, Set<String>> destinations, int kind) {
        for (var destination : destinations.entrySet()) {
            for (String namespace : destination.getValue()) {
                if (namespace == null) throw new IllegalArgumentException("RESOURCE_NAMESPACE_REQUIRED");
                add(claims, hash, "target\n" + destination.getKey() + "\n" + namespace.toLowerCase(Locale.ROOT), kind);
            }
        }
    }

    private static void add(Map<String, Integer> claims, Function<String, String> hash, String purpose, int kind) {
        claims.merge(hash.apply(purpose), kind, (previous, next) -> previous | next);
    }

    static Collision conflict(int mine, int other) {
        if ((mine & SOURCE) != 0 && (other & SOURCE) != 0) return Collision.SOURCE_SERVER_ID_IN_USE;
        if ((mine & BUSINESS) != 0 && (other & (BUSINESS | METADATA)) != 0
                || (mine & METADATA) != 0 && (other & BUSINESS) != 0) return Collision.DESTINATION_OVERLAP;
        return null;
    }
}
