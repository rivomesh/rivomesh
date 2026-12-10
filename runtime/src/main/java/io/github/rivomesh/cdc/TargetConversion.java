package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.JdbcTargetPairing;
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
        return plan(targetId, product, product.wireId(), uniquePolicy, routing, schema, destination, policy, analytical, null, false, null, null);
    }

    static ConversionPlan plan(String targetId, TargetProduct product, String wireProduct, JdbcSink.UniquePolicy uniquePolicy,
                               TableRouting routing, TableSchema schema, TableRouting.Destination destination,
                               JdbcTargets.Policy policy, AnalyticalTargets.Entry analytical, NativeSnapshotProvider snapshot,
                               boolean preserveNativeTypes, String nativeTypeProfile, String sourceProduct) {
        var source = new ConversionPlan.SourceSchema(schema.id, schema.version,
                Codec.sha256(Codec.encode(schema)));
        String productId = snapshot != null ? snapshot.profile().product() : analytical != null ? analytical.profile().product()
                : policy == null ? wireProduct : policy.entry().profile().product();
        var target = new ConversionPlan.Destination(targetId, productId, destination.namespace(), destination.table());
        var columns = schema.columns.stream().map(column -> {
            var nativeType = nativeType(preserveNativeTypes, nativeTypeProfile, sourceProduct, productId, schema, column);
            return nativeType == null ? column(product, wireProduct, column, policy, analytical, snapshot)
                    : new ConversionPlan.Column(column.name, column.name, nativeType.declaration(), column.nullable, null);
        }).toList();
        return new ConversionPlan(ConnectorProtocol.CONVERSION_PLAN.version(), source, target,
                uniquePolicy.name(), partition(routing, schema), columns);
    }

    static JdbcTargetPairing.NativeType nativeType(boolean preserve, String profile, String sourceProduct,
                                                    String product, TableSchema table, TableSchema.Column column) {
        if (!preserve && profile == null) return null;
        var pairing = nativePairing(profile, sourceProduct, product, table);
        if (pairing == null) return null;
        return profile == null ? pairing.nativeType(table, column) : pairing.nativeType(profile, table, column);
    }

    static JdbcTargetPairing nativePairing(String profile, String sourceProduct, String product, TableSchema table) {
        // Named profiles are selected using the task's source product. Historical schemas can store an engine name.
        String source = profile != null && sourceProduct != null ? sourceProduct : table.sourceEngine;
        return JdbcTargetPairings.find(source, product);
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
        return column(product, product.wireId(), column, policy, null, null);
    }

    static ConversionPlan.Column column(TargetProduct product, String wireProduct, TableSchema.Column column, JdbcTargets.Policy policy) {
        return column(product, wireProduct, column, policy, null, null);
    }

    private static ConversionPlan.Column column(TargetProduct product, String wireProduct, TableSchema.Column column, JdbcTargets.Policy policy,
                                                AnalyticalTargets.Entry analytical, NativeSnapshotProvider snapshot) {
        String name = column.name;
        try {
            if (analytical != null && analytical.provider() instanceof io.github.rivomesh.api.AnalyticalOperations operations)
                name = operations.businessIdentifier(name);
            if (CatalogSnapshots.hasCatalogTargetProfile(wireProduct))
                name = CatalogSnapshots.target(wireProduct).businessIdentifier(name);
            String type = snapshot != null ? snapshot.columnType(column)
                    : analytical != null ? analytical.provider().columnType(column)
                    : policy != null && policy.entry().providerEngine()
                        ? JdbcSink.columnType(product, column, policy.entry().provider().dialect())
                        : type(product, wireProduct, column);
            if (policy != null) type = policy.type(column, type);
            return new ConversionPlan.Column(column.name, name, type, column.nullable, null);
        } catch (IllegalArgumentException blocked) {
            return new ConversionPlan.Column(column.name, name, null, column.nullable, reason(blocked));
        }
    }

    private static String type(TargetProduct product, String wireProduct, TableSchema.Column column) {
        if (product.messaging()) return "CELL";
        if (StatefulTargets.supports(wireProduct)) return StatefulTargets.columnType(wireProduct, column);
        if (CatalogSnapshots.hasCatalogTargetProfile(wireProduct)) return CatalogSnapshots.target(wireProduct).columnType(column);
        var sqlTarget = JdbcVendorProfiles.sqlTarget(wireProduct);
        if (sqlTarget != null) return sqlTarget.columnType(column);
        return switch (product) {
            case PROVIDED_ANALYTICAL -> AnalyticalTargets.require(wireProduct).provider().columnType(column);
            case PROVIDED_FILE -> SnapshotFiles.projectionType(wireProduct);
            default -> JdbcSink.columnType(product, column);
        };
    }

    static String reason(IllegalArgumentException failure) {
        String message = failure.getMessage();
        return message != null && message.matches("[A-Z][A-Z0-9_]{1,120}") ? message : "PROJECTION_TYPE_UNAVAILABLE";
    }
}
