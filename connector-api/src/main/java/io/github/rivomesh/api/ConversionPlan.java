package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Codec;

import java.util.List;

/** Business-column plan for one source schema revision and one destination route. */
public record ConversionPlan(int version, SourceSchema source, Destination destination,
                             String uniquePolicy, Partition partition, List<Column> columns) {
    public ConversionPlan {
        ConnectorProtocol.CONVERSION_PLAN.requireSupported(version);
        columns = List.copyOf(columns);
    }

    public record SourceSchema(String tableId, int version, String sha256) {}

    public record Destination(String targetId, String product, String namespace, String table) {}

    public record Partition(String key, List<Route> partitions, Integer count, Integer bucket) {
        public Partition {
            partitions = List.copyOf(partitions);
        }
    }

    public record Route(String namespace, String table) {}

    /** A refusal carries a stable code and no physical type. It must not be used to construct DDL. */
    public record Column(String source, String destination, String type, boolean nullable, String refusal) {
        public String requireType() {
            if (refusal != null) throw new IllegalArgumentException(refusal);
            return type;
        }
    }

    /** Diagnostic identity only. Database and broker receipts establish actual physical ownership. */
    public String digest() {
        return Codec.sha256(Codec.encode(this));
    }
}
