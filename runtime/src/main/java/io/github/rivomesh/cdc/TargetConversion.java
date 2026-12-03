package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.List;

final class TargetConversion {
    private TargetConversion() {}

    static ConversionPlan plan(String targetId, TargetProduct product, JdbcSink.UniquePolicy uniquePolicy,
                               TableRouting routing, TableSchema schema, TableRouting.Destination destination,
                               JdbcTargets.Policy policy) {
        return plan(targetId, product, uniquePolicy, routing, schema, destination, policy, null);
    }

    static ConversionPlan plan(String targetId, TargetProduct product, JdbcSink.UniquePolicy uniquePolicy,
                               TableRouting routing, TableSchema schema, TableRouting.Destination destination,
                               JdbcTargets.Policy policy, AnalyticalTargets.Entry analytical) {
        return plan(targetId, product, uniquePolicy, routing, schema, destination, policy, analytical, null);
    }

    static ConversionPlan plan(String targetId, TargetProduct product, JdbcSink.UniquePolicy uniquePolicy,
                               TableRouting routing, TableSchema schema, TableRouting.Destination destination,
                               JdbcTargets.Policy policy, AnalyticalTargets.Entry analytical, NativeSnapshotProvider snapshot) {
        var source = new ConversionPlan.SourceSchema(schema.id, schema.version,
                Codec.sha256(Codec.encode(schema)));
        String productId = snapshot != null ? snapshot.profile().product() : analytical != null ? analytical.profile().product()
                : policy == null ? product.name() : policy.entry().profile().product();
        var target = new ConversionPlan.Destination(targetId, productId, destination.namespace(), destination.table());
        var columns = schema.columns.stream().map(column -> column(product, column, policy, analytical, snapshot)).toList();
        return new ConversionPlan(ConnectorProtocol.CONVERSION_PLAN.version(), source, target,
                uniquePolicy.name(), partition(routing, schema), columns);
    }

    private static ConversionPlan.Partition partition(TableRouting routing, TableSchema schema) {
        var shards = routing.shards(schema);
        if (shards != null) {
            var leaves = shards.partitions().stream()
                    .map(value -> new ConversionPlan.Route(value.namespace(), value.table())).toList();
            return new ConversionPlan.Partition(shards.key(), leaves, leaves.size(), null);
        }
        var bucket = routing.bucket(schema);
        return bucket == null ? null : new ConversionPlan.Partition(bucket.key(), List.of(), bucket.count(), bucket.bucket());
    }

    static ConversionPlan.Column column(TargetProduct product, TableSchema.Column column, JdbcTargets.Policy policy) {
        return column(product, column, policy, null, null);
    }

    private static ConversionPlan.Column column(TargetProduct product, TableSchema.Column column, JdbcTargets.Policy policy,
                                                AnalyticalTargets.Entry analytical, NativeSnapshotProvider snapshot) {
        String name = column.name;
        try {
            if (product == TargetProduct.GBASE_8A) name = Gbase8aMaterializer.identifier(name);
            if (product == TargetProduct.STARROCKS) name = StarRocksSnapshotSink.businessIdentifier(name);
            String type = snapshot != null ? snapshot.columnType(column)
                    : analytical == null ? type(product, column) : analytical.provider().columnType(column);
            if (policy != null) type = policy.type(column, type);
            return new ConversionPlan.Column(column.name, name, type, column.nullable, null);
        } catch (IllegalArgumentException blocked) {
            return new ConversionPlan.Column(column.name, name, null, column.nullable, reason(blocked));
        }
    }

    private static String type(TargetProduct product, TableSchema.Column column) {
        if (product.messaging()) return "CELL";
        if (StatefulTargets.supports(product.name())) return StatefulTargets.columnType(product.name(), column);
        if (NativeSnapshots.legacy(product.name())) return NativeSnapshots.require(product.name()).columnType(column);
        return switch (product) {
            case CLICKHOUSE, DORIS -> AnalyticalTargets.require(product.name()).provider().columnType(column);
            case STARROCKS -> StarRocksSnapshotSink.type(column);
            case PARQUET -> "Parquet UTF8";
            case PROVIDED_FILE -> "FILE_VALUE";
            case HIVE -> HiveRows.type(column);
            case GBASE_8A -> Gbase8aMaterializer.type(column);
            default -> JdbcSink.columnType(product, column);
        };
    }

    static String reason(IllegalArgumentException failure) {
        String message = failure.getMessage();
        return message != null && message.matches("[A-Z][A-Z0-9_]{1,120}") ? message : "PROJECTION_TYPE_UNAVAILABLE";
    }
}
